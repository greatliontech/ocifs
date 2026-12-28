//go:build linux

package fusefs

import (
	"archive/tar"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"github.com/greatliontech/ocifs/internal/layer"
	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/projection"
	"github.com/greatliontech/ocifs/internal/scratchtest"
)

// mountWritable builds a small base, a writable merge over a fresh
// upper, and a live private FUSE mount serving it. Mount-performing
// tests skip under mutation campaigns: mount(2) is a system-global
// side effect the observation bracket cannot contain.
func mountWritable(t *testing.T) (mnt, upperRoot string) {
	t.Helper()
	if os.Getenv("OCIFS_MUTATION_CAMPAIGN") != "" {
		t.Skip("mount-performing test under a mutation campaign")
	}
	dir := scratchtest.Dir(t, "fusefs")
	content := []byte("base-content")
	sum := sha256.Sum256(content)
	digest := oci.Digest{Algorithm: "sha256", Hex: hex.EncodeToString(sum[:])}
	blobPath := filepath.Join(dir, digest.Hex)
	if err := os.WriteFile(blobPath, content, 0o644); err != nil {
		t.Fatal(err)
	}
	// Entries carry the invoking user's ids: default_permissions
	// enforces the PRESENTED attributes, and an unprivileged caller
	// can only write beneath entries it could own (the uid-0 image
	// case is the user-namespace deployment, exercised by the
	// acceptance workloads).
	uid, gid := os.Getuid(), os.Getgid()
	view, err := layer.Unify([]layer.Layer{{
		{Header: tar.Header{Name: ".", Typeflag: tar.TypeDir, Mode: 0o755, Uid: uid, Gid: gid}},
		{Header: tar.Header{Name: "d", Typeflag: tar.TypeDir, Mode: 0o755, Uid: uid, Gid: gid}},
		{Header: tar.Header{Name: "d/f", Typeflag: tar.TypeReg, Mode: 0o644, Uid: uid, Gid: gid, Size: int64(len(content))}, Digest: digest},
	}})
	if err != nil {
		t.Fatal(err)
	}
	p, err := projection.New(view, nil, Capabilities())
	if err != nil {
		t.Fatal(err)
	}
	upperRoot = filepath.Join(dir, "u")
	if err := os.Mkdir(upperRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	m, err := projection.NewMergedWritable(p, upperRoot, func(h oci.Digest) (io.ReadCloser, error) {
		return os.Open(blobPath)
	})
	if err != nil {
		t.Fatal(err)
	}
	root := NewWritable(m, func(oci.Digest) string { return blobPath })
	mnt = filepath.Join(dir, "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	server, err := fs.Mount(mnt, root, &fs.Options{
		// Zero modes are presented truth, never rewritten to 644/755.
		NullPermissions: true,
		MountOptions: fuse.MountOptions{
			FsName: "ocifs-writable-test",
			Name:   "ocifs",
			// The kernel enforces the PRESENTED modes — host upper
			// bits are machinery (the mode fidelity override).
			Options: []string{"default_permissions"},
		},
	})
	if err != nil {
		t.Skipf("cannot mount fuse here: %v", err)
	}
	t.Cleanup(func() {
		_ = server.Unmount()
	})
	return mnt, upperRoot
}

// TestWritableMountCycle drives real syscalls against a live
// writable mount: create/write/read-back, copy-up on write with
// handle continuity, mkdir/symlink, unlink/rmdir semantics, chmod,
// truncate, utimes.
func TestWritableMountCycle(t *testing.T) {
	mnt, _ := mountWritable(t)

	// Create + write + read back.
	if err := os.WriteFile(filepath.Join(mnt, "new.txt"), []byte("hello"), 0o640); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(mnt, "new.txt"))
	if err != nil || string(b) != "hello" {
		t.Fatalf("read back: %q %v", b, err)
	}
	fi, err := os.Stat(filepath.Join(mnt, "new.txt"))
	if err != nil || fi.Mode().Perm() != 0o640 {
		t.Fatalf("created mode: %v %v", fi.Mode(), err)
	}

	// Copy-up with handle continuity: a read fd opened on the base
	// file observes the copied-up object after a write.
	bf := filepath.Join(mnt, "d", "f")
	rf, err := os.Open(bf)
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Close()
	wf, err := os.OpenFile(bf, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wf.WriteAt([]byte("MOD!"), 0); err != nil {
		t.Fatal(err)
	}
	wf.Close()
	got := make([]byte, 4)
	if _, err := rf.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if string(got) != "MOD!" {
		t.Fatalf("pre-copy-up handle reads %q", got)
	}

	// mkdir + symlink.
	if err := os.Mkdir(filepath.Join(mnt, "nd"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("target", filepath.Join(mnt, "nd", "sl")); err != nil {
		t.Fatal(err)
	}
	tgt, err := os.Readlink(filepath.Join(mnt, "nd", "sl"))
	if err != nil || tgt != "target" {
		t.Fatalf("readlink: %q %v", tgt, err)
	}

	// rmdir non-empty refused, then emptied and removed.
	if err := syscall.Rmdir(filepath.Join(mnt, "nd")); err != syscall.ENOTEMPTY {
		t.Fatalf("rmdir non-empty: %v", err)
	}
	if err := os.Remove(filepath.Join(mnt, "nd", "sl")); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Rmdir(filepath.Join(mnt, "nd")); err != nil {
		t.Fatalf("rmdir: %v", err)
	}

	// Unlink a base file: gone from the presentation.
	if err := os.Remove(bf); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(bf); !os.IsNotExist(err) {
		t.Fatalf("unlinked base file still there: %v", err)
	}

	// chmod + truncate + utimes.
	nt := filepath.Join(mnt, "new.txt")
	if err := os.Chmod(nt, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(nt, 2); err != nil {
		t.Fatal(err)
	}
	when := time.Date(2021, 3, 4, 5, 6, 7, 0, time.UTC)
	if err := os.Chtimes(nt, when, when); err != nil {
		t.Fatal(err)
	}
	fi, err = os.Stat(nt)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 || fi.Size() != 2 || !fi.ModTime().Equal(when) {
		t.Fatalf("attrs: %v %d %v", fi.Mode(), fi.Size(), fi.ModTime())
	}

	// Reserved names refused.
	if err := os.Mkdir(filepath.Join(mnt, ".wh.evil"), 0o755); err == nil {
		t.Fatal("reserved mkdir accepted")
	}

	// Enumeration reflects everything.
	ents, err := os.ReadDir(mnt)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range ents {
		names = append(names, e.Name())
	}
	want := map[string]bool{"d": true, "new.txt": true}
	if len(names) != len(want) {
		t.Fatalf("readdir %v", names)
	}
	for _, n := range names {
		if !want[n] {
			t.Fatalf("readdir %v", names)
		}
	}
}

// TestWritableMountModeEnforced pins the presented-mode enforcement
// seam: with the mode record in play (mode 0), the kernel — not the
// laundered host bits — denies access.
func TestWritableMountModeEnforced(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("privileged run: mode denial does not bind root")
	}
	mnt, upperRoot := mountWritable(t)
	p := filepath.Join(mnt, "secret")
	if err := os.WriteFile(p, []byte("s"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := os.ReadFile(p); !os.IsPermission(err) {
		t.Fatalf("mode-0 file readable: %v", err)
	}
	fi, err := os.Stat(p)
	if err != nil || fi.Mode().Perm() != 0 {
		t.Fatalf("presented mode: %v %v", fi.Mode(), err)
	}
	// The upper keeps provider access underneath.
	hfi, err := os.Stat(filepath.Join(upperRoot, "secret"))
	if err != nil {
		t.Fatal(err)
	}
	if hfi.Mode().Perm()&0o600 != 0o600 {
		t.Fatalf("host lost provider access: %v", hfi.Mode())
	}
	// And chmod back restores readability.
	if err := os.Chmod(p, 0o600); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(p); err != nil || string(b) != "s" {
		t.Fatalf("restored read: %q %v", b, err)
	}
}

// TestWritableUnlinkedHandleOps pins the mkstemp pattern: attribute
// and size operations through a handle whose path was unlinked
// succeed via the descriptor.
func TestWritableUnlinkedHandleOps(t *testing.T) {
	mnt, _ := mountWritable(t)
	p := filepath.Join(mnt, "tmpfile")
	f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("scratch"); err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(3); err != nil {
		t.Fatalf("ftruncate on unlinked: %v", err)
	}
	if err := f.Chmod(0o400); err != nil {
		t.Fatalf("fchmod on unlinked: %v", err)
	}
	var st syscall.Stat_t
	if err := syscall.Fstat(int(f.Fd()), &st); err != nil {
		t.Fatal(err)
	}
	if st.Size != 3 {
		t.Fatalf("size after ftruncate: %d", st.Size)
	}
	b := make([]byte, 8)
	n, err := f.ReadAt(b, 0)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if string(b[:n]) != "scr" {
		t.Fatalf("content: %q", b[:n])
	}
}

// TestWritableMountRenameLinkXattr drives the write-path-B surface
// through real syscalls: rename with EXDEV fallback semantics,
// hardlinks with shared inodes, FIFO creation, and the xattr
// surface with the machinery namespace unforgeable.
func TestWritableMountRenameLinkXattr(t *testing.T) {
	mnt, _ := mountWritable(t)

	// File rename: base file moves; inode content follows.
	if err := os.Rename(filepath.Join(mnt, "d", "f"), filepath.Join(mnt, "moved")); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(mnt, "moved"))
	if err != nil || string(b) != "base-content" {
		t.Fatalf("moved content: %q %v", b, err)
	}
	if _, err := os.Lstat(filepath.Join(mnt, "d", "f")); !os.IsNotExist(err) {
		t.Fatalf("rename source lingers: %v", err)
	}

	// Directory rename of a base-visible dir: EXDEV (mv falls back).
	err = os.Rename(filepath.Join(mnt, "d"), filepath.Join(mnt, "dmoved"))
	var le *os.LinkError
	if !errors.As(err, &le) || le.Err != syscall.EXDEV {
		t.Fatalf("base-visible dir rename: %v", err)
	}

	// Hardlink: one inode, two names.
	if err := os.Link(filepath.Join(mnt, "moved"), filepath.Join(mnt, "aka")); err != nil {
		t.Fatal(err)
	}
	var s1, s2 syscall.Stat_t
	if err := syscall.Lstat(filepath.Join(mnt, "moved"), &s1); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Lstat(filepath.Join(mnt, "aka"), &s2); err != nil {
		t.Fatal(err)
	}
	if s1.Ino != s2.Ino || s1.Nlink != 2 || s2.Nlink != 2 {
		t.Fatalf("link identity: ino %d/%d nlink %d/%d", s1.Ino, s2.Ino, s1.Nlink, s2.Nlink)
	}

	// FIFO through the mount.
	if err := syscall.Mkfifo(filepath.Join(mnt, "pipe"), 0o640); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Lstat(filepath.Join(mnt, "pipe"))
	if err != nil || fi.Mode()&os.ModeNamedPipe == 0 {
		t.Fatalf("fifo: %v %v", fi, err)
	}

	// Xattrs: store, list, get, remove; machinery unforgeable and
	// invisible.
	p := filepath.Join(mnt, "moved")
	if err := unix.Setxattr(p, "user.tag", []byte("v1"), 0); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	n, err := unix.Getxattr(p, "user.tag", buf)
	if err != nil || string(buf[:n]) != "v1" {
		t.Fatalf("getxattr: %q %v", buf[:n], err)
	}
	if err := unix.Setxattr(p, "user.ocifs.owner", []byte("0:0"), 0); err != syscall.EPERM {
		t.Fatalf("machinery setxattr: %v", err)
	}
	lb := make([]byte, 256)
	ln, err := unix.Listxattr(p, lb)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range strings.Split(strings.TrimRight(string(lb[:ln]), "\x00"), "\x00") {
		if strings.HasPrefix(name, "user.ocifs.") {
			t.Fatalf("machinery listed: %q", name)
		}
	}
	if err := unix.Removexattr(p, "user.tag"); err != nil {
		t.Fatal(err)
	}
	if _, err := unix.Getxattr(p, "user.tag", buf); err != syscall.ENODATA {
		t.Fatalf("removed xattr still served: %v", err)
	}
}

func TestWritableNodeReleaseNilHandleAndFillAttrRace(t *testing.T) {
	dir := scratchtest.Dir(t, "fusefs-wnode")
	content := []byte("base-content")
	sum := sha256.Sum256(content)
	digest := oci.Digest{Algorithm: "sha256", Hex: hex.EncodeToString(sum[:])}
	blobPath := filepath.Join(dir, digest.Hex)
	if err := os.WriteFile(blobPath, content, 0o644); err != nil {
		t.Fatal(err)
	}
	view, err := layer.Unify([]layer.Layer{{
		{Header: tar.Header{Name: "f", Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(content))}, Digest: digest},
	}})
	if err != nil {
		t.Fatal(err)
	}
	proj, err := projection.New(view, nil, Capabilities())
	if err != nil {
		t.Fatal(err)
	}
	upperRoot := filepath.Join(dir, "upper")
	if err := os.MkdirAll(upperRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	m, err := projection.NewMergedWritable(proj, upperRoot, func(oci.Digest) (io.ReadCloser, error) {
		return os.Open(blobPath)
	})
	if err != nil {
		t.Fatal(err)
	}

	// Create an upper-backed node and exercise concurrent fillAttr + repoint + OnForget.
	root := m.Root()
	defer root.Close()
	created, f, err := m.Create(root, "doc", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("hello"); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	wn := &wnode{s: &wshared{m: m, blobPath: func(oci.Digest) string { return blobPath }}, n: created}

	// Releasing a failed copy-up handle (h.f == nil, h.upper == true) must not panic.
	nilH := &whandle{f: nil, upper: true}
	wn.register(nilH)
	if errno := wn.Release(t.Context(), nilH); errno != fs.OK {
		t.Fatalf("Release(nil f) = %v, want OK", errno)
	}

	// Concurrent fillAttr + repoint must be race-free under -race.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		var out fuse.Attr
		for range 100 {
			wn.fillAttr(&out)
		}
	}()
	go func() {
		defer wg.Done()
		for range 100 {
			nn, err := m.NodeAt("doc")
			if err != nil {
				t.Errorf("NodeAt: %v", err)
				return
			}
			wn.repoint(nn)
		}
	}()
	wg.Wait()

	// OnForget closes the active upper pin FD cleanly and keeps fillAttr safe.
	// A subsequent repoint on the forgotten node must close the incoming node's
	// pin immediately rather than retaining it.
	wn.OnForget()
	if wn.cur().Pin() != nil {
		t.Fatal("OnForget did not release upper inode pin")
	}
	lateNode, err := m.NodeAt("doc")
	if err != nil {
		t.Fatal(err)
	}
	if lateNode.Pin() == nil {
		t.Fatal("NodeAt returned unpinned upper node")
	}
	wn.repoint(lateNode)
	if lateNode.Pin() != nil {
		t.Fatal("repoint after OnForget leaked incoming upper inode pin")
	}
	if wn.cur().Pin() != nil {
		t.Fatal("repoint after OnForget re-attached pin to forgotten wnode")
	}
	var out fuse.Attr
	wn.fillAttr(&out)

	// RenameNoReplace rejects existing and same-path targets atomically under
	// wmu, unknown rename flags return ENOTSUP, and FUSE-level RENAME_NOREPLACE
	// enforces EEXIST on collision while succeeding onto an absent target.
	if _, err := m.Mkdir(root, "dirA", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := m.RenameNoReplace(root, "doc", root, "dirA"); !errors.Is(err, projection.ErrExists) {
		t.Fatalf("RenameNoReplace onto existing = %v, want ErrExists", err)
	}
	if err := m.RenameNoReplace(root, "doc", root, "doc"); !errors.Is(err, projection.ErrExists) {
		t.Fatalf("RenameNoReplace onto self = %v, want ErrExists", err)
	}
	rootNode := &wnode{s: wn.s, n: root}
	if errno := rootNode.Rename(t.Context(), "doc", rootNode, "doc2", unix.RENAME_WHITEOUT); errno != syscall.ENOTSUP {
		t.Fatalf("Rename(RENAME_WHITEOUT) = %v, want ENOTSUP", errno)
	}
	if errno := rootNode.Rename(t.Context(), "doc", rootNode, "dirA", unix.RENAME_NOREPLACE); errno != syscall.EEXIST {
		t.Fatalf("Rename(RENAME_NOREPLACE existing) = %v, want EEXIST", errno)
	}
	if errno := rootNode.Rename(t.Context(), "doc", rootNode, "doc-moved", unix.RENAME_NOREPLACE); errno != fs.OK {
		t.Fatalf("Rename(RENAME_NOREPLACE absent) = %v, want OK", errno)
	}
	if _, err := m.NodeAt("doc"); !errors.Is(err, projection.ErrNotFound) {
		t.Fatalf("old path still present after RENAME_NOREPLACE: %v", err)
	}
	if movedNode, err := m.NodeAt("doc-moved"); err != nil {
		t.Fatalf("new path missing after RENAME_NOREPLACE: %v", err)
	} else {
		_ = movedNode.Close()
	}

	// Mounted go-fuse bridge deduplication: repeated Lookup on an already-live
	// upper inode must reuse the existing *wnode without leaking O_PATH pins.
	bridgeRoot := NewWritable(m, func(oci.Digest) string { return blobPath })
	_ = fs.NewNodeFS(bridgeRoot, nil)
	rw := bridgeRoot.(*wnode)
	var eout fuse.EntryOut
	in1, errn := rw.Lookup(t.Context(), "doc-moved", &eout)
	if errn != fs.OK {
		t.Fatalf("first Lookup(doc-moved) = %v", errn)
	}
	wn1 := in1.Operations().(*wnode)
	firstNode := wn1.cur()
	if firstNode.Pin() == nil {
		t.Fatal("first Lookup returned unpinned upper node")
	}
	in2, errn := rw.Lookup(t.Context(), "doc-moved", &eout)
	if errn != fs.OK {
		t.Fatalf("second Lookup(doc-moved) = %v", errn)
	}
	if in2 != in1 {
		t.Fatalf("second Lookup did not reuse existing inode (got %p, want %p)", in2, in1)
	}
	if firstNode.Pin() != nil {
		t.Fatal("old projection.Node pin remained open after re-Lookup")
	}
	wn1.OnForget()

	// Concurrent ancestor rename self-healing: if go-fuse moves an ancestor
	// directory in the inode tree after a child was created or missed
	// repointRenamed, syncCur derives the post-rename path from Parent().
	if _, err := m.Mkdir(root, "anc1", 0o755); err != nil {
		t.Fatal(err)
	}
	anc1Node, err := m.NodeAt("anc1")
	if err != nil {
		t.Fatal(err)
	}
	defer anc1Node.Close()
	if _, cf, err := m.Create(anc1Node, "kid", 0o644); err != nil {
		t.Fatal(err)
	} else {
		_ = cf.Close()
	}
	ancInode, errn := rw.Lookup(t.Context(), "anc1", &eout)
	if errn != fs.OK {
		t.Fatalf("Lookup(anc1) = %v", errn)
	}
	rw.AddChild("anc1", ancInode, true)
	ancW := ancInode.Operations().(*wnode)
	kidInode, errn := ancW.Lookup(t.Context(), "kid", &eout)
	if errn != fs.OK {
		t.Fatalf("Lookup(anc1/kid) = %v", errn)
	}
	ancInode.AddChild("kid", kidInode, true)
	kidW := kidInode.Operations().(*wnode)
	// Rename only in the projection and go-fuse tree (skipping repointRenamed
	// to simulate a concurrent create/rename race).
	if err := m.Rename(root, "anc1", root, "anc2"); err != nil {
		t.Fatal(err)
	}
	rw.MvChild("anc1", rw.EmbeddedInode(), "anc2", true)
	healed, attached := kidW.syncCur()
	if !attached || healed.Path() != "anc2/kid" {
		t.Fatalf("syncCur after missed ancestor rename = (%q, attached=%v), want (anc2/kid, true)", healed.Path(), attached)
	}

	// OnForget on a still-attached (revived) mounted inode must not close its
	// live upper pin or evict it from wshared.nodes.
	kidW.OnForget()
	if kidW.cur().Pin() == nil {
		t.Fatal("OnForget closed pin of live attached mounted inode")
	}

	// Detached mounted target passed to Link must fail ENOENT rather than
	// linking whatever now occupies the stale path.
	ancInode.RmChild("kid")
	if _, errn := rw.Link(t.Context(), kidW, "linked-kid", &eout); errn != syscall.ENOENT {
		t.Fatalf("Link(detached mounted target) = %v, want ENOENT", errn)
	}
	kidW.OnForget()
	if kidW.cur().Pin() != nil {
		t.Fatal("OnForget after detach did not close pin")
	}
	rw.RmChild("anc2")
	ancW.OnForget()

	// Root metadata mutation produces an upper-backed root with Pin() == nil;
	// syncCur must stay on its fast path (no repeated NodeAt allocations).
	if err := m.SetMode(root, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := rw.refresh(); err != nil {
		t.Fatal(err)
	}
	rootFirst, rootAtt := rw.syncCur()
	rootSecond, _ := rw.syncCur()
	if !rootAtt || !rootFirst.UpperBacked() || rootFirst != rootSecond {
		t.Fatalf("root syncCur took slow path after root metadata mutation (att=%v upper=%v samePtr=%v)", rootAtt, rootFirst.UpperBacked(), rootFirst == rootSecond)
	}
}

func TestWritableMountPostRenameMetadataAndSubtreeOps(t *testing.T) {
	mnt, _ := mountWritable(t)

	// Rename an existing file and immediately mutate its metadata/xattrs via
	// the kernel-cached inode (which previously kept stale pre-rename path).
	if err := os.WriteFile(filepath.Join(mnt, "orig.txt"), []byte("payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(mnt, "orig.txt"), filepath.Join(mnt, "renamed.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(mnt, "renamed.txt"), 0o600); err != nil {
		t.Fatalf("chmod renamed file: %v", err)
	}
	if err := unix.Setxattr(filepath.Join(mnt, "renamed.txt"), "user.k", []byte("v"), 0); err != nil {
		t.Fatalf("setxattr renamed file: %v", err)
	}
	fi, err := os.Stat(filepath.Join(mnt, "renamed.txt"))
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("renamed.txt stat mode = %v, err=%v, want 0600", fi, err)
	}
	xbuf := make([]byte, 32)
	xn, err := unix.Getxattr(filepath.Join(mnt, "renamed.txt"), "user.k", xbuf)
	if err != nil || string(xbuf[:xn]) != "v" {
		t.Fatalf("renamed.txt getxattr = %q, %v, want v", xbuf[:xn], err)
	}

	// Rename an upper directory with a cached child inode and mutate the child.
	if err := os.Mkdir(filepath.Join(mnt, "d1"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mnt, "d1", "child.txt"), []byte("kid"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(mnt, "d1"), filepath.Join(mnt, "d2")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(mnt, "d2", "child.txt"), 0o640); err != nil {
		t.Fatalf("chmod child under renamed dir: %v", err)
	}
	if err := unix.Setxattr(filepath.Join(mnt, "d2", "child.txt"), "user.k", []byte("kidv"), 0); err != nil {
		t.Fatalf("setxattr child under renamed dir: %v", err)
	}
	fi, err = os.Stat(filepath.Join(mnt, "d2", "child.txt"))
	if err != nil || fi.Mode().Perm() != 0o640 {
		t.Fatalf("d2/child.txt stat mode = %v, err=%v, want 0640", fi, err)
	}
	xn, err = unix.Getxattr(filepath.Join(mnt, "d2", "child.txt"), "user.k", xbuf)
	if err != nil || string(xbuf[:xn]) != "kidv" {
		t.Fatalf("d2/child.txt getxattr = %q, %v, want kidv", xbuf[:xn], err)
	}

	// Rename a base-only file while an open read handle exists: handle
	// continuity swaps the base handle to the copied-up upper file so subsequent
	// writes at the renamed path are visible through the pre-rename fd.
	rf, err := os.Open(filepath.Join(mnt, "d", "f"))
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Close()
	if err := os.Rename(filepath.Join(mnt, "d", "f"), filepath.Join(mnt, "moved-base.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mnt, "moved-base.txt"), []byte("AFTER"), 0o644); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 5)
	if _, err := rf.ReadAt(got, 0); err != nil {
		t.Fatalf("pre-rename read handle after base rename+write: %v", err)
	}
	if string(got) != "AFTER" {
		t.Fatalf("pre-rename read handle read %q, want AFTER", got)
	}

	// Overwrite an open file via rename, then fchmod/ftruncate the overwritten
	// fd: mutations must apply to the detached fd, not corrupt the replacement
	// file now occupying the destination path.
	victimPath := filepath.Join(mnt, "victim.txt")
	replPath := filepath.Join(mnt, "repl.txt")
	if err := os.WriteFile(victimPath, []byte("victim-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	vf, err := os.OpenFile(victimPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer vf.Close()
	if err := os.WriteFile(replPath, []byte("replacement"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replPath, victimPath); err != nil {
		t.Fatal(err)
	}
	if err := vf.Chmod(0o400); err != nil {
		t.Fatalf("fchmod overwritten fd: %v", err)
	}
	if err := vf.Truncate(2); err != nil {
		t.Fatalf("ftruncate overwritten fd: %v", err)
	}
	replData, err := os.ReadFile(victimPath)
	if err != nil || string(replData) != "replacement" {
		t.Fatalf("replacement file corrupted by detached fd ops: %q %v", replData, err)
	}
	replFI, err := os.Stat(victimPath)
	if err != nil || replFI.Mode().Perm() != 0o644 {
		t.Fatalf("replacement file mode altered by detached fd ops: %v %v", replFI, err)
	}
}
