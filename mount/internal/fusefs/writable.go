//go:build linux

package fusefs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"weak"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/projection"
	"github.com/greatliontech/ocifs/internal/upper"
)

// NewWritable builds the FUSE root node for a writable merged
// projection (writable.md): reads resolve through the merge, writes
// route through the provider's write engine, and handles opened
// before a copy-up observe the copied-up object afterwards — one
// logical object, whatever its storage (REQ-writable-copyup).
func NewWritable(m *projection.Merged, blobPath func(oci.Digest) string) fs.InodeEmbedder {
	return &wnode{
		s: &wshared{
			m:        m,
			blobPath: blobPath,
			nodes:    map[fs.StableAttr]weak.Pointer[wnode]{},
		},
		n: m.Root(),
	}
}

type wshared struct {
	m        *projection.Merged
	blobPath func(oci.Digest) string

	// mu is a leaf lock protecting nodes (never acquires any other lock).
	// Weak pointers avoid retaining a wnode discarded by go-fuse's addNewNode
	// on a Lookup/Forget race. Live inodes remain rooted by go-fuse itself.
	mu    sync.Mutex
	nodes map[fs.StableAttr]weak.Pointer[wnode]
}

// wnode serves one presented entry of the merge. n is the current
// point-in-time presentation, re-pointed under mu after mutation.
// Open handles register here so a copy-up can swap their backing.
type wnode struct {
	fs.Inode
	s       *wshared
	mounted atomic.Bool

	mu        sync.Mutex
	n         *projection.Node
	handles   map[*whandle]struct{}
	forgotten bool
	forgetGen uint64
}

// whandle is one open file handle. Base-backed handles read the CAS
// blob until a copy-up swaps them to the upper file.
type whandle struct {
	mu    sync.Mutex
	f     *os.File
	upper bool
}

func errno(err error) syscall.Errno {
	switch {
	case err == nil:
		return fs.OK
	case errors.Is(err, projection.ErrNotFound):
		return syscall.ENOENT
	case errors.Is(err, projection.ErrNotDir):
		return syscall.ENOTDIR
	case errors.Is(err, projection.ErrExists):
		return syscall.EEXIST
	case errors.Is(err, projection.ErrNotEmpty):
		return syscall.ENOTEMPTY
	case errors.Is(err, projection.ErrReadOnly):
		return syscall.EROFS
	case errors.Is(err, projection.ErrReserved):
		return syscall.EPERM
	case errors.Is(err, projection.ErrNotSupported):
		return syscall.ENOTSUP
	case errors.Is(err, projection.ErrInvalid):
		return syscall.EINVAL
	case errors.Is(err, projection.ErrIsDir):
		return syscall.EISDIR
	case errors.Is(err, projection.ErrCrossDevice):
		return syscall.EXDEV
	case errors.Is(err, projection.ErrNoAttr):
		return syscall.ENODATA
	case errors.Is(err, os.ErrNotExist):
		return syscall.ENOENT
	case errors.Is(err, os.ErrPermission):
		return syscall.EACCES
	}
	var e syscall.Errno
	if errors.As(err, &e) {
		return e
	}
	return syscall.EIO
}

var _ = (fs.NodeOnAdder)((*wnode)(nil))

func (w *wnode) OnAdd(ctx context.Context) {
	w.mounted.Store(true)
}

// cur returns the node's current presentation.
func (w *wnode) cur() *projection.Node {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.n
}

// livePath derives this inode's current relative path from go-fuse's
// authoritative parent chain. It returns ("", false) when the node is not
// mounted (standalone unit tests) or has been detached (unlinked or
// overwritten by a rename).
func (w *wnode) livePath() (string, bool) {
	if !w.mounted.Load() {
		return "", false
	}
	root := w.Root()
	cur := w.EmbeddedInode()
	if cur == root {
		return ".", true
	}
	var segs []string
	for cur != root {
		name, parent := cur.Parent()
		if parent == nil {
			return "", false
		}
		segs = append(segs, name)
		cur = parent
	}
	for i, j := 0, len(segs)-1; i < j; i, j = i+1, j-1 {
		segs[i], segs[j] = segs[j], segs[i]
	}
	return strings.Join(segs, "/"), true
}

// syncCur returns the node's up-to-date presentation and whether the inode is
// attached in the mounted FUSE tree. When a mounted inode's path diverged from
// w.n.Path() (for instance after a concurrent ancestor rename) or its upper pin
// was closed during an OnForget that raced with lookup revival, syncCur
// refreshes w.n from go-fuse's authoritative parent chain.
func (w *wnode) syncCur() (*projection.Node, bool) {
	w.mu.Lock()
	n := w.n
	// Root never holds an upper inode pin (Merged.Root constructs pin: nil),
	// so exclude "." from the missing-pin slow path.
	needPin := w.forgotten || (n != nil && n.Path() != "." && n.UpperBacked() && n.Pin() == nil)
	w.mu.Unlock()

	if !w.mounted.Load() {
		return n, true
	}
	lp, ok := w.livePath()
	if !ok {
		return n, false
	}
	if !needPin && n != nil && n.Path() == lp {
		return n, true
	}
	nn, err := w.s.m.NodeAt(lp)
	if err != nil {
		return n, true
	}
	w.repoint(nn)
	return w.cur(), true
}

// repointIfLive swaps the presentation if the node is still live (or has been
// revived by go-fuse after a racing OnForget), swapping registered base handles
// to the upper file on copy-up. It returns false without closing nn if the node
// remains forgotten.
func (w *wnode) repointIfLive(nn *projection.Node) bool {
	w.mu.Lock()
	if w.forgotten {
		fg := w.forgetGen
		mounted := w.mounted.Load()
		w.mu.Unlock()
		if !mounted || w.Forgotten() {
			return false
		}
		w.mu.Lock()
		if w.forgetGen != fg {
			w.mu.Unlock()
			return false
		}
		w.forgotten = false
		sa := w.StableAttr()
		w.s.mu.Lock()
		if w.s.nodes == nil {
			w.s.nodes = map[fs.StableAttr]weak.Pointer[wnode]{}
		}
		w.s.nodes[sa] = weak.Make(w)
		w.s.mu.Unlock()
	}
	defer w.mu.Unlock()
	old := w.n
	if old == nn {
		return true
	}
	w.n = nn
	if old != nil {
		old.Close()
	}
	if nn == nil || !nn.UpperBacked() {
		return true
	}
	for h := range w.handles {
		h.mu.Lock()
		if !h.upper {
			if nf, err := os.Open(nn.HostPath()); err == nil {
				if h.f != nil {
					h.f.Close()
				}
				h.f, h.upper = nf, true
			} else {
				// Loud, never silently stale: a handle that cannot
				// follow the copy-up turns EIO.
				if h.f != nil {
					h.f.Close()
				}
				h.f, h.upper = nil, true
			}
		}
		h.mu.Unlock()
	}
	return true
}

// repoint swaps the presentation after a mutation and, when the
// entry migrated into the upper, swaps registered base handles to
// the upper file — handle continuity across copy-up. If the node has
// already been forgotten, nn is closed immediately so its upper pin
// does not leak.
func (w *wnode) repoint(nn *projection.Node) {
	if !w.repointIfLive(nn) && nn != nil {
		_ = nn.Close()
	}
}

var _ = (fs.NodeOnForgetter)((*wnode)(nil))

// OnForget releases the upper inode pin when the kernel evicts this inode so
// O_PATH descriptors do not accumulate until GC finalization.
func (w *wnode) OnForget() {
	// If go-fuse revived this inode between removeRefInner and OnForget (for
	// instance via a racing Lookup/Link), preserve its live pin and registry
	// entry. A subsequent Forget will call OnForget again.
	if w.mounted.Load() && !w.Forgotten() {
		return
	}
	w.mu.Lock()
	w.forgotten = true
	w.forgetGen++
	if w.n != nil {
		_ = w.n.Close()
	}
	if w.mounted.Load() {
		sa := w.StableAttr()
		w.s.mu.Lock()
		if v := w.s.nodes[sa].Value(); v == w || v == nil {
			delete(w.s.nodes, sa)
		}
		w.s.mu.Unlock()
	}
	w.mu.Unlock()
}

// refresh re-resolves the node's live path and repoints.
func (w *wnode) refresh() error {
	path := w.cur().Path()
	if w.mounted.Load() {
		lp, ok := w.livePath()
		if !ok {
			return projection.ErrNotFound
		}
		path = lp
	}
	nn, err := w.s.m.NodeAt(path)
	if err != nil {
		return err
	}
	w.repoint(nn)
	return nil
}

func (w *wnode) register(h *whandle) {
	w.mu.Lock()
	if w.handles == nil {
		w.handles = map[*whandle]struct{}{}
	}
	w.handles[h] = struct{}{}
	w.mu.Unlock()
}

func (w *wnode) unregister(h *whandle) {
	w.mu.Lock()
	delete(w.handles, h)
	w.mu.Unlock()
}

func (w *wnode) fillAttr(out *fuse.Attr) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := w.n
	if n == nil {
		return
	}
	h := n.Header()
	out.Mode = typeMode(n.Kind()) | uint32(h.Mode)&0o7777
	out.Size = uint64(h.Size)
	out.Uid = uint32(h.Uid)
	out.Gid = uint32(h.Gid)
	out.Nlink = uint32(n.Nlink())
	mt := h.ModTime
	if mt.IsZero() {
		mt = time.Unix(0, 0)
	}
	// Live size and times for upper-backed files: content mutation
	// happens through handles, outside index maintenance. Holding w.mu
	// prevents repoint or OnForget from closing n.Pin() mid-Fstat.
	if n.UpperBacked() && n.Kind() == projection.KindFile && n.Pin() != nil {
		var st unix.Stat_t
		if err := unix.Fstat(int(n.Pin().Fd()), &st); err == nil {
			out.Size = uint64(st.Size)
			mt = time.Unix(st.Mtim.Sec, st.Mtim.Nsec)
		}
	}
	at, ct := h.AccessTime, h.ChangeTime
	if at.IsZero() {
		at = mt
	}
	if ct.IsZero() {
		ct = mt
	}
	out.SetTimes(&at, &mt, &ct)
}

var _ = (fs.NodeGetattrer)((*wnode)(nil))

func (w *wnode) Getattr(ctx context.Context, fh fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	w.syncCur()
	w.fillAttr(&out.Attr)
	return fs.OK
}

// newChild returns a mounted inode for n, reusing an already-live inode with
// the same StableAttr on non-exclusive operations (Lookup, Link) so go-fuse's
// addNewNode never silently drops a freshly constructed wnode and leaks its
// O_PATH upper inode pin.
func (w *wnode) newChild(ctx context.Context, name string, n *projection.Node, out *fuse.EntryOut, exclusive bool) *fs.Inode {
	sa := fs.StableAttr{
		Mode: typeMode(n.Kind()),
		Ino:  uint64(n.ID()),
	}
	if !exclusive {
		var prev *wnode
		if existing := w.GetChild(name); existing != nil && existing.StableAttr() == sa {
			prev, _ = existing.Operations().(*wnode)
		}
		if prev == nil {
			w.s.mu.Lock()
			prev = w.s.nodes[sa].Value()
			w.s.mu.Unlock()
		}
		if prev != nil && prev.repointIfLive(n) {
			prev.fillAttr(&out.Attr)
			return prev.EmbeddedInode()
		}
	}
	cn := &wnode{s: w.s, n: n}
	cn.fillAttr(&out.Attr)
	inode := w.NewInode(ctx, cn, sa)
	for {
		w.s.mu.Lock()
		if !exclusive {
			if existing := w.s.nodes[sa].Value(); existing != nil && existing != cn {
				w.s.mu.Unlock()
				if existing.repointIfLive(n) {
					// cn was never exposed to go-fuse's identity table, and
					// existing now owns n and its upper pin.
					cn.mu.Lock()
					cn.n = nil
					cn.mu.Unlock()
					existing.fillAttr(&out.Attr)
					return existing.EmbeddedInode()
				}
				continue
			}
		}
		if w.s.nodes == nil {
			w.s.nodes = map[fs.StableAttr]weak.Pointer[wnode]{}
		}
		w.s.nodes[sa] = weak.Make(cn)
		w.s.mu.Unlock()
		break
	}
	return inode
}

var _ = (fs.NodeLookuper)((*wnode)(nil))

func (w *wnode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	dir, attached := w.syncCur()
	if w.mounted.Load() && !attached {
		return nil, syscall.ENOENT
	}
	n, ok, err := w.s.m.Lookup(dir, name)
	if err != nil {
		return nil, errno(err)
	}
	if !ok {
		return nil, syscall.ENOENT
	}
	return w.newChild(ctx, name, n, out, false), fs.OK
}

var _ = (fs.NodeReaddirer)((*wnode)(nil))

func (w *wnode) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	dir, attached := w.syncCur()
	if w.mounted.Load() && !attached {
		return fs.NewListDirStream(nil), fs.OK
	}
	snap, err := w.s.m.OpenDir(dir)
	if err != nil {
		return nil, errno(err)
	}
	entries := make([]fuse.DirEntry, 0, snap.Len())
	for i := 0; i < snap.Len(); i++ {
		row := snap.At(i)
		entries = append(entries, fuse.DirEntry{
			Name: row.Name,
			Mode: typeMode(row.Kind),
			Ino:  uint64(row.ID),
		})
	}
	return fs.NewListDirStream(entries), fs.OK
}

var _ = (fs.NodeReadlinker)((*wnode)(nil))

func (w *wnode) Readlink(ctx context.Context) ([]byte, syscall.Errno) {
	n, _ := w.syncCur()
	if n.Kind() != projection.KindSymlink {
		return nil, syscall.EINVAL
	}
	return []byte(n.LinkTarget()), fs.OK
}

var _ = (fs.NodeOpener)((*wnode)(nil))

func (w *wnode) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	n, attached := w.syncCur()
	if w.mounted.Load() && !attached {
		return nil, 0, syscall.ENOENT
	}
	if n.Kind() != projection.KindFile {
		return nil, 0, syscall.EINVAL
	}
	writing := flags&uint32(os.O_WRONLY|os.O_RDWR) != 0
	if writing {
		var (
			nn  *projection.Node
			f   *os.File
			err error
		)
		if flags&uint32(os.O_TRUNC) != 0 {
			nn, f, err = w.s.m.OpenWriteTruncate(n)
		} else {
			nn, f, err = w.s.m.OpenWrite(n)
		}
		if err != nil {
			return nil, 0, errno(err)
		}
		w.repoint(nn)
		h := &whandle{f: f, upper: true}
		w.register(h)
		return h, 0, fs.OK
	}
	var f *os.File
	var err error
	upper := n.UpperBacked()
	if upper {
		f, err = os.Open(n.HostPath())
	} else {
		f, err = os.Open(w.s.blobPath(n.ContentDigest()))
	}
	if err != nil {
		return nil, 0, syscall.EIO
	}
	h := &whandle{f: f, upper: upper}
	w.register(h)
	return h, 0, fs.OK
}

var _ = (fs.NodeCreater)((*wnode)(nil))

func (w *wnode) Create(ctx context.Context, name string, flags uint32, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	dir, attached := w.syncCur()
	if w.mounted.Load() && !attached {
		return nil, nil, 0, syscall.ENOENT
	}
	n, f, err := w.s.m.Create(dir, name, mode&0o7777)
	if err != nil {
		return nil, nil, 0, errno(err)
	}
	inode := w.newChild(ctx, name, n, out, true)
	h := &whandle{f: f, upper: true}
	if cn, ok := inode.Operations().(*wnode); ok {
		cn.register(h)
	}
	return inode, h, 0, fs.OK
}

var _ = (fs.NodeMkdirer)((*wnode)(nil))

func (w *wnode) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	dir, attached := w.syncCur()
	if w.mounted.Load() && !attached {
		return nil, syscall.ENOENT
	}
	n, err := w.s.m.Mkdir(dir, name, mode&0o7777)
	if err != nil {
		return nil, errno(err)
	}
	return w.newChild(ctx, name, n, out, true), fs.OK
}

var _ = (fs.NodeSymlinker)((*wnode)(nil))

func (w *wnode) Symlink(ctx context.Context, target, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	dir, attached := w.syncCur()
	if w.mounted.Load() && !attached {
		return nil, syscall.ENOENT
	}
	n, err := w.s.m.Symlink(dir, name, target)
	if err != nil {
		return nil, errno(err)
	}
	return w.newChild(ctx, name, n, out, true), fs.OK
}

var _ = (fs.NodeUnlinker)((*wnode)(nil))

func (w *wnode) Unlink(ctx context.Context, name string) syscall.Errno {
	dir, attached := w.syncCur()
	if w.mounted.Load() && !attached {
		return syscall.ENOENT
	}
	return errno(w.s.m.Unlink(dir, name))
}

var _ = (fs.NodeRmdirer)((*wnode)(nil))

func (w *wnode) Rmdir(ctx context.Context, name string) syscall.Errno {
	dir, attached := w.syncCur()
	if w.mounted.Load() && !attached {
		return syscall.ENOENT
	}
	return errno(w.s.m.Rmdir(dir, name))
}

var _ = (fs.NodeSetattrer)((*wnode)(nil))

func (w *wnode) Setattr(ctx context.Context, fh fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	m := w.s.m
	n, attached := w.syncCur()
	detached := w.mounted.Load() && !attached
	h, _ := fh.(*whandle)
	// A path that no longer resolves (or an inode detached by unlink or
	// rename-over) with a live upper handle applies attribute ops through the
	// descriptor rather than mutating whatever replacement now occupies the
	// old path. The kernel sends SETATTR without a handle for fchmod/fchown,
	// so the node's registered upper handles serve as the fallback.
	isUpperHandle := func(hh *whandle) bool {
		if hh == nil {
			return false
		}
		hh.mu.Lock()
		u := hh.upper
		hh.mu.Unlock()
		return u
	}
	pickHandle := func() *whandle {
		if isUpperHandle(h) {
			return h
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		for hh := range w.handles {
			if isUpperHandle(hh) {
				return hh
			}
		}
		return nil
	}
	fdOp := func(err error, apply func(fd int) error) syscall.Errno {
		if !errors.Is(err, projection.ErrNotFound) {
			return errno(err)
		}
		hh := pickHandle()
		if hh == nil {
			return errno(err)
		}
		hh.mu.Lock()
		defer hh.mu.Unlock()
		if hh.f == nil {
			return syscall.EIO
		}
		if aerr := apply(int(hh.f.Fd())); aerr != nil {
			return errno(aerr)
		}
		return fs.OK
	}
	applyAttr := func(pathOp func() error, fdApply func(fd int) error) syscall.Errno {
		if detached {
			return fdOp(projection.ErrNotFound, fdApply)
		}
		if err := pathOp(); err != nil {
			return fdOp(err, fdApply)
		}
		return fs.OK
	}

	// Ownership before mode: a chown clears setuid/setgid, and a
	// mode in the same request then applies verbatim — the kernel's
	// own notify_change order.
	uid, uok := in.GetUID()
	gid, gok := in.GetGID()
	if uok || gok {
		hd := n.Header()
		nu, ng := hd.Uid, hd.Gid
		if uok {
			nu = int(uid)
		}
		if gok {
			ng = int(gid)
		}
		if e := applyAttr(
			func() error { return m.SetOwner(n, nu, ng) },
			func(fd int) error { return unix.Fchown(fd, nu, ng) },
		); e != fs.OK {
			return e
		}
	}
	if mode, ok := in.GetMode(); ok {
		if e := applyAttr(
			func() error { return m.SetMode(n, mode&0o7777) },
			func(fd int) error { return unix.Fchmod(fd, mode&0o7777) },
		); e != fs.OK {
			return e
		}
	}
	if sz, ok := in.GetSize(); ok {
		if e := applyAttr(
			func() error { return m.Truncate(n, int64(sz)) },
			func(fd int) error { return unix.Ftruncate(fd, int64(sz)) },
		); e != fs.OK {
			return e
		}
	}
	if mt, ok := in.GetMTime(); ok {
		if e := applyAttr(
			func() error { return m.SetTimes(n, mt) },
			func(fd int) error {
				ts := unix.NsecToTimespec(mt.UnixNano())
				return unix.UtimesNanoAt(unix.AT_FDCWD, fmt.Sprintf("/proc/self/fd/%d", fd), []unix.Timespec{ts, ts}, 0)
			},
		); e != fs.OK {
			return e
		}
	}
	if !detached {
		if err := w.refresh(); err != nil {
			if !errors.Is(err, projection.ErrNotFound) {
				return errno(err)
			}
			// Unlinked: attrs served from the descriptor where live
			// (size, times via the pin). Mode/owner of an unlinked file
			// are best-effort in the reply.
		}
	}
	w.fillAttr(&out.Attr)
	return fs.OK
}

var _ = (fs.NodeReader)((*wnode)(nil))

func (w *wnode) Read(ctx context.Context, fh fs.FileHandle, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	h, ok := fh.(*whandle)
	if !ok {
		return nil, syscall.EIO
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.f == nil {
		return nil, syscall.EIO
	}
	nr, err := h.f.ReadAt(dest, off)
	if err != nil && err != io.EOF {
		return nil, syscall.EIO
	}
	return fuse.ReadResultData(dest[:nr]), fs.OK
}

var _ = (fs.NodeWriter)((*wnode)(nil))

func (w *wnode) Write(ctx context.Context, fh fs.FileHandle, data []byte, off int64) (uint32, syscall.Errno) {
	h, ok := fh.(*whandle)
	if !ok {
		return 0, syscall.EIO
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.upper || h.f == nil {
		return 0, syscall.EBADF
	}
	nw, err := h.f.WriteAt(data, off)
	if err != nil {
		return uint32(nw), errno(err)
	}
	return uint32(nw), fs.OK
}

var _ = (fs.NodeFlusher)((*wnode)(nil))

func (w *wnode) Flush(ctx context.Context, fh fs.FileHandle) syscall.Errno {
	if h, ok := fh.(*whandle); ok {
		h.mu.Lock()
		isUpper := h.upper
		h.mu.Unlock()
		if isUpper {
			if n, attached := w.syncCur(); !w.mounted.Load() || attached {
				_ = w.s.m.Flushed(n.Path())
			}
		}
	}
	return fs.OK
}

var _ = (fs.NodeFsyncer)((*wnode)(nil))

func (w *wnode) Fsync(ctx context.Context, fh fs.FileHandle, flags uint32) syscall.Errno {
	h, ok := fh.(*whandle)
	if !ok {
		return syscall.EIO
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.f == nil {
		return syscall.EIO
	}
	if err := h.f.Sync(); err != nil {
		return syscall.EIO
	}
	return fs.OK
}

var _ = (fs.NodeReleaser)((*wnode)(nil))

func (w *wnode) Release(ctx context.Context, fh fs.FileHandle) syscall.Errno {
	h, ok := fh.(*whandle)
	if !ok {
		return fs.OK
	}
	w.unregister(h)
	h.mu.Lock()
	var err error
	if h.f != nil {
		err = h.f.Close()
		h.f = nil
	}
	isUpper := h.upper
	h.mu.Unlock()
	if isUpper {
		if n, attached := w.syncCur(); !w.mounted.Load() || attached {
			_ = w.s.m.Flushed(n.Path())
		}
	}
	if err != nil {
		return syscall.EIO
	}
	return fs.OK
}

var _ = (fs.NodeRenamer)((*wnode)(nil))

func joinRelPath(dir, name string) string {
	if dir == "" || dir == "." {
		return name
	}
	return dir + "/" + name
}

// repointRenamed updates cached wnode presentations for a renamed inode and any
// kernel-cached descendants under a renamed directory so subsequent Setattr,
// Setxattr, or Lookup calls resolve the post-rename path rather than ENOENT.
func (w *wnode) repointRenamed(inode *fs.Inode, newPath string) {
	if inode == nil {
		return
	}
	if wn, ok := inode.Operations().(*wnode); ok {
		if nn, err := w.s.m.NodeAt(newPath); err == nil {
			wn.repoint(nn)
		}
	}
	for childName, childInode := range inode.Children() {
		w.repointRenamed(childInode, joinRelPath(newPath, childName))
	}
}

func (w *wnode) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	if flags&^unix.RENAME_NOREPLACE != 0 {
		return syscall.ENOTSUP
	}
	np, ok := newParent.(*wnode)
	if !ok {
		return syscall.EXDEV
	}
	movedInode := w.GetChild(name)
	srcDir, srcAttached := w.syncCur()
	if w.mounted.Load() && !srcAttached {
		return syscall.ENOENT
	}
	dstDir, dstAttached := np.syncCur()
	if np.mounted.Load() && !dstAttached {
		return syscall.ENOENT
	}
	var err error
	if flags&unix.RENAME_NOREPLACE != 0 {
		err = w.s.m.RenameNoReplace(srcDir, name, dstDir, newName)
	} else {
		err = w.s.m.Rename(srcDir, name, dstDir, newName)
	}
	if errors.Is(err, projection.ErrCrossDevice) {
		return syscall.EXDEV
	}
	if err != nil {
		return errno(err)
	}
	if movedInode != nil {
		w.repointRenamed(movedInode, joinRelPath(dstDir.Path(), newName))
	}
	return fs.OK
}

var _ = (fs.NodeLinker)((*wnode)(nil))

func (w *wnode) Link(ctx context.Context, target fs.InodeEmbedder, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	tn, ok := target.(*wnode)
	if !ok {
		return nil, syscall.EXDEV
	}
	targetNode, targetAttached := tn.syncCur()
	if tn.mounted.Load() && !targetAttached {
		return nil, syscall.ENOENT
	}
	dirNode, dirAttached := w.syncCur()
	if w.mounted.Load() && !dirAttached {
		return nil, syscall.ENOENT
	}
	n, err := w.s.m.Link(targetNode, dirNode, name)
	if err != nil {
		return nil, errno(err)
	}
	// The link target migrated to the shared upper-born identity
	// (REQ-writable-hardlink): re-resolve it so its node carries the
	// new ID. The kernel re-looks-up on its own cadence.
	_ = tn.refresh()
	return w.newChild(ctx, name, n, out, false), fs.OK
}

var _ = (fs.NodeMknoder)((*wnode)(nil))

func (w *wnode) Mknod(ctx context.Context, name string, mode uint32, dev uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	dir, attached := w.syncCur()
	if w.mounted.Load() && !attached {
		return nil, syscall.ENOENT
	}
	var kind projection.Kind
	switch mode & syscall.S_IFMT {
	case syscall.S_IFIFO:
		kind = projection.KindFIFO
	case syscall.S_IFSOCK:
		kind = projection.KindSocket
	case syscall.S_IFCHR:
		kind = projection.KindCharDevice
	case syscall.S_IFBLK:
		kind = projection.KindBlockDevice
	case 0, syscall.S_IFREG:
		// mknod of a regular file is create-without-open.
		n, f, err := w.s.m.Create(dir, name, mode&0o7777)
		if err != nil {
			return nil, errno(err)
		}
		f.Close()
		return w.newChild(ctx, name, n, out, true), fs.OK
	default:
		return nil, syscall.EPERM
	}
	rdev := upper.Rdev{Major: unix.Major(uint64(dev)), Minor: unix.Minor(uint64(dev))}
	n, err := w.s.m.Mknod(dir, name, kind, mode&0o7777, rdev)
	if err != nil {
		return nil, errno(err)
	}
	return w.newChild(ctx, name, n, out, true), fs.OK
}

var _ = (fs.NodeGetxattrer)((*wnode)(nil))

func (w *wnode) Getxattr(ctx context.Context, attr string, dest []byte) (uint32, syscall.Errno) {
	n, _ := w.syncCur()
	return xattrGet(n.Xattrs(), attr, dest)
}

var _ = (fs.NodeListxattrer)((*wnode)(nil))

func (w *wnode) Listxattr(ctx context.Context, dest []byte) (uint32, syscall.Errno) {
	n, _ := w.syncCur()
	return xattrList(n.Xattrs(), dest)
}

var _ = (fs.NodeSetxattrer)((*wnode)(nil))

func (w *wnode) Setxattr(ctx context.Context, attr string, data []byte, flags uint32) syscall.Errno {
	n, attached := w.syncCur()
	if w.mounted.Load() && !attached {
		return syscall.ENOENT
	}
	if err := w.s.m.SetXattr(n, attr, data, flags); err != nil {
		if errors.Is(err, projection.ErrNoAttr) {
			return syscall.ENODATA
		}
		return errno(err)
	}
	_ = w.refresh()
	return fs.OK
}

var _ = (fs.NodeRemovexattrer)((*wnode)(nil))

func (w *wnode) Removexattr(ctx context.Context, attr string) syscall.Errno {
	n, attached := w.syncCur()
	if w.mounted.Load() && !attached {
		return syscall.ENOENT
	}
	err := w.s.m.RemoveXattr(n, attr)
	if errors.Is(err, projection.ErrNoAttr) {
		return syscall.ENODATA
	}
	if errors.Is(err, projection.ErrReserved) {
		// The machinery namespace is invisible: removing what cannot
		// be seen is "no such attribute", not a permission hint.
		return syscall.ENODATA
	}
	if err != nil {
		return errno(err)
	}
	_ = w.refresh()
	return fs.OK
}
