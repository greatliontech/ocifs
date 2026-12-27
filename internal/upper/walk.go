//go:build linux || darwin

package upper

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

type xattrScratch struct {
	listBuf []byte
	valBuf  []byte
}

func hasPrefixString(b []byte, prefix string) bool {
	return len(b) >= len(prefix) && string(b[:len(prefix)]) == prefix
}

// Walk reads the dialect tree at root into its abstract state
// (REQ-writable-dialect). Reserved temporaries are ignored — they
// are inert garbage, not state — and never removed here: sweeping is
// the serving provider's act (Sweep), and a reader (commit) must not
// mutate an upper it may not own. A dialect impossibility — an
// unknown machinery xattr, a malformed stand-in, a degenerate
// marker — is damage and fails loudly: the provider authors every
// record, so no reachable state contains one (REQ-writable-crash).
func Walk(root string) (*State, error) {
	st := &State{
		Entries:   map[string]Entry{},
		Whiteouts: map[string]bool{},
		Opaque:    map[string]bool{},
	}
	cleanRoot := filepath.Clean(root)
	prefix := cleanRoot + "/"
	if cleanRoot == "/" {
		prefix = "/"
	}
	scratch := xattrScratch{
		listBuf: make([]byte, 1024),
		valBuf:  make([]byte, 256),
	}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		var rel string
		switch {
		case p == root:
			return nil
		case cleanRoot == ".":
			rel = p
		case strings.HasPrefix(p, prefix):
			rel = p[len(prefix):]
		default:
			var rerr error
			rel, rerr = filepath.Rel(root, p)
			if rerr != nil {
				return rerr
			}
		}
		if rel == "." {
			return nil
		}
		var dir, base string
		if slash := strings.LastIndexByte(rel, '/'); slash < 0 {
			base = rel
		} else {
			dir, base = rel[:slash], rel[slash+1:]
		}

		switch {
		case base == OpaqueMarker:
			if dir == "" {
				return &UpperError{Kind: UpperCorruptMarker, Path: OpaqueMarker, detail: "opaque marker at root"}
			}
			st.Opaque[dir] = true
			return nil
		case strings.HasPrefix(base, TempPrefix):
			// Inert orphan. Skip its subtree if a directory somehow
			// bears the name (temps are files, but inertness is by
			// name).
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		case strings.HasPrefix(base, WhiteoutPrefix):
			target := base[len(WhiteoutPrefix):]
			if target == "" || target == "." || target == ".." || strings.HasPrefix(target, WhiteoutPrefix) {
				return &UpperError{Kind: UpperCorruptMarker, Path: rel, detail: "degenerate whiteout marker"}
			}
			if d.IsDir() {
				return &UpperError{Kind: UpperCorruptMarker, Path: rel, detail: "whiteout marker is a directory"}
			}
			whPath := target
			if dir != "" {
				whPath = dir + "/" + target
			}
			st.Whiteouts[whPath] = true
			return nil
		}

		e, err := readEntry(rel, p, &scratch)
		if err != nil {
			return err
		}
		st.Entries[rel] = e
		return nil
	})
	if err != nil {
		return nil, err
	}
	r, err := statRootWithScratch(root, &scratch)
	if err != nil {
		return nil, err
	}
	st.Root = r
	return st, nil
}

// StatRoot reads the upper root's record (REQ-writable-dialect): nil
// when no record exists — the root then presents the base root.
// Machinery on the root without the record is damage — the provider
// stamps the record before any other root machinery.
func StatRoot(root string) (*Entry, error) {
	scratch := xattrScratch{
		listBuf: make([]byte, 1024),
		valBuf:  make([]byte, 256),
	}
	return statRootWithScratch(root, &scratch)
}

func statRootWithScratch(root string, scratch *xattrScratch) (*Entry, error) {
	raw, err := listXattrRaw(root, &scratch.listBuf)
	if err != nil {
		return nil, err
	}
	machinery, recorded := false, false
	for len(raw) > 0 {
		var nameBytes []byte
		if nul := bytes.IndexByte(raw, 0); nul >= 0 {
			nameBytes = raw[:nul]
			raw = raw[nul+1:]
		} else {
			nameBytes = raw
			raw = nil
		}
		if len(nameBytes) == 0 {
			continue
		}
		if hasPrefixString(nameBytes, XattrNS) {
			machinery = true
			if string(nameBytes) == XattrOwner {
				recorded = true
			}
		}
	}
	if !machinery {
		return nil, nil
	}
	if !recorded {
		return nil, &UpperError{Kind: UpperCorruptRoot, Path: ".", detail: "machinery without owner record"}
	}
	e, err := readEntry(".", root, scratch)
	if err != nil {
		return nil, err
	}
	if e.Kind != KindDir {
		return nil, &UpperError{Kind: UpperCorruptRoot, Path: ".", detail: "root is not a directory"}
	}
	return &e, nil
}

// Stat reads one dialect node's presented entry — the walker's
// per-path arm, for a provider maintaining its index incrementally
// (the index stays a cache rebuildable by Walk,
// REQ-proj-upper-truth). ok=false when no node exists at rel.
func Stat(root, rel string) (Entry, bool, error) {
	hostPath := filepath.Join(root, filepath.FromSlash(rel))
	var lst unix.Stat_t
	if err := unix.Lstat(hostPath, &lst); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return Entry{}, false, nil
		}
		return Entry{}, false, &os.PathError{Op: "lstat", Path: hostPath, Err: err}
	}
	scratch := xattrScratch{
		listBuf: make([]byte, 1024),
		valBuf:  make([]byte, 256),
	}
	e, err := readEntryStat(rel, hostPath, &lst, &scratch)
	if err != nil {
		return Entry{}, false, err
	}
	return e, true, nil
}

// readEntry resolves one non-marker node into its presented truth.
func readEntry(rel, hostPath string, scratch *xattrScratch) (Entry, error) {
	var lst unix.Stat_t
	if err := unix.Lstat(hostPath, &lst); err != nil {
		return Entry{}, &os.PathError{Op: "lstat", Path: hostPath, Err: err}
	}
	return readEntryStat(rel, hostPath, &lst, scratch)
}

func readEntryStat(rel, hostPath string, lst *unix.Stat_t, scratch *xattrScratch) (Entry, error) {
	e := Entry{
		Path:     rel,
		Mode:     uint32(lst.Mode) & 0o7777,
		UID:      int(lst.Uid),
		GID:      int(lst.Gid),
		Size:     lst.Size,
		ModTime:  time.Unix(int64(lst.Mtim.Sec), int64(lst.Mtim.Nsec)),
		Nlink:    uint64(lst.Nlink),
		Ino:      lst.Ino,
		HostPath: hostPath,
	}

	switch uint32(lst.Mode) & unix.S_IFMT {
	case unix.S_IFDIR:
		e.Kind = KindDir
	case unix.S_IFREG:
		e.Kind = KindFile
	case unix.S_IFLNK:
		target, err := os.Readlink(hostPath)
		if err != nil {
			return Entry{}, err
		}
		e.Kind, e.Target = KindSymlink, target
		// The kernel refuses user xattrs on symlinks. Nothing more
		// to resolve (an overridden symlink is a stand-in, which is
		// a regular file). A privileged writer could set security.*
		// xattrs on these kinds natively — outside the unprivileged
		// model this dialect serves. They would not present.
		return e, nil
	case unix.S_IFIFO:
		e.Kind = KindFifo
		return e, nil
	case unix.S_IFSOCK:
		e.Kind = KindSocket
		return e, nil
	default:
		return Entry{}, &UpperError{
			Kind:   UpperUnsupportedHostNode,
			Path:   rel,
			detail: "0o" + strconv.FormatUint(uint64(uint32(lst.Mode)&unix.S_IFMT), 8),
		}
	}

	raw, err := listXattrRaw(hostPath, &scratch.listBuf)
	if err != nil {
		return Entry{}, err
	}
	for len(raw) > 0 {
		var nameBytes []byte
		if nul := bytes.IndexByte(raw, 0); nul >= 0 {
			nameBytes = raw[:nul]
			raw = raw[nul+1:]
		} else {
			nameBytes = raw
			raw = nil
		}
		if len(nameBytes) == 0 {
			continue
		}
		name := string(nameBytes)
		if !hasPrefixString(nameBytes, XattrNS) {
			val, err := getXattrBuf(hostPath, name, &scratch.valBuf)
			if err != nil {
				return Entry{}, err
			}
			if e.Xattrs == nil {
				e.Xattrs = map[string]string{}
			}
			e.Xattrs[name] = val
			continue
		}
		val, err := getXattrBuf(hostPath, name, &scratch.valBuf)
		if err != nil {
			return Entry{}, err
		}
		switch {
		case name == XattrKind:
			if e.Kind != KindFile {
				return Entry{}, &UpperError{Kind: UpperCorruptStandIn, Path: rel, Attr: XattrKind, detail: "stand-in record on non-regular node"}
			}
			kind, ok := standInKind(val)
			if !ok {
				return Entry{}, &UpperError{Kind: UpperCorruptStandIn, Path: rel, Attr: XattrKind, detail: "unknown stand-in kind " + strconv.Quote(val)}
			}
			e.Kind, e.StandIn = kind, true
		case name == XattrTarget:
			e.Target = val
		case name == XattrRdev:
			maj, min, ok := strings.Cut(val, ":")
			if !ok {
				return Entry{}, &UpperError{Kind: UpperCorruptXattr, Path: rel, Attr: XattrRdev, detail: "malformed rdev " + strconv.Quote(val)}
			}
			ma, err1 := strconv.ParseUint(maj, 10, 32)
			mi, err2 := strconv.ParseUint(min, 10, 32)
			if err1 != nil || err2 != nil {
				return Entry{}, &UpperError{Kind: UpperCorruptXattr, Path: rel, Attr: XattrRdev, detail: "malformed rdev " + strconv.Quote(val)}
			}
			e.Rdev = Rdev{Major: uint32(ma), Minor: uint32(mi)}
		case name == XattrOwner:
			u, g, ok := strings.Cut(val, ":")
			uid, err1 := strconv.Atoi(u)
			gid, err2 := strconv.Atoi(g)
			if !ok || err1 != nil || err2 != nil {
				return Entry{}, &UpperError{Kind: UpperCorruptXattr, Path: rel, Attr: XattrOwner, detail: "malformed owner " + strconv.Quote(val)}
			}
			e.UID, e.GID = uid, gid
		case name == XattrMode:
			mv, err := strconv.ParseUint(val, 8, 32)
			if err != nil || mv > 0o7777 {
				return Entry{}, &UpperError{Kind: UpperCorruptXattr, Path: rel, Attr: XattrMode, detail: "malformed mode " + strconv.Quote(val)}
			}
			// The record is the presented mode. The host bits are
			// machinery (REQ-writable-fidelity's mode override).
			e.Mode = uint32(mv)
		case strings.HasPrefix(name, XattrEscapePrefix):
			real := name[len(XattrEscapePrefix):]
			if real == "" {
				return Entry{}, &UpperError{Kind: UpperCorruptXattr, Path: rel, Attr: name, detail: "empty escaped attribute name"}
			}
			if e.Xattrs == nil {
				e.Xattrs = map[string]string{}
			}
			// A native copy wins over the escape deterministically:
			// a crash between store and counterpart cleanup then
			// still presents one well-defined value.
			if _, native := e.Xattrs[real]; !native {
				e.Xattrs[real] = val
			}
		default:
			return Entry{}, &UpperError{Kind: UpperUnknownMachinery, Path: rel, Attr: name}
		}
	}
	if e.StandIn {
		if lst.Size != 0 {
			return Entry{}, &UpperError{Kind: UpperCorruptStandIn, Path: rel, detail: "non-empty stand-in file"}
		}
		switch e.Kind {
		case KindSymlink:
			if e.Target == "" {
				return Entry{}, &UpperError{Kind: UpperCorruptStandIn, Path: rel, Attr: XattrTarget, detail: "missing symlink target"}
			}
			e.Size = int64(len(e.Target))
		case KindCharDev, KindBlockDev:
			// Rdev may legitimately be 0:0. Nothing to validate.
			e.Size = 0
		default:
			e.Size = 0
		}
	} else if e.Target != "" || e.Rdev != (Rdev{}) {
		// A native node may not carry stand-in fields — files and
		// directories alike (the other kinds return before the xattr
		// loop).
		return Entry{}, &UpperError{Kind: UpperCorruptStandIn, Path: rel, Attr: XattrKind, detail: "stand-in fields without kind record"}
	}
	return e, nil
}

func standInKind(v string) (Kind, bool) {
	switch v {
	case "char":
		return KindCharDev, true
	case "block":
		return KindBlockDev, true
	case "fifo":
		return KindFifo, true
	case "socket":
		return KindSocket, true
	case "symlink":
		return KindSymlink, true
	}
	return 0, false
}

// listXattrRaw returns the raw NUL-separated xattr name list in *buf,
// growing *buf on ERANGE and tolerating filesystems without xattr support.
func listXattrRaw(p string, buf *[]byte) ([]byte, error) {
	if len(*buf) == 0 {
		*buf = make([]byte, 1024)
	}
	for {
		n, err := unix.Llistxattr(p, *buf)
		if errors.Is(err, unix.ERANGE) {
			*buf = make([]byte, len(*buf)*2)
			continue
		}
		if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EOPNOTSUPP) {
			return nil, nil
		}
		if err != nil {
			return nil, &os.PathError{Op: "llistxattr", Path: p, Err: err}
		}
		if n == 0 {
			return nil, nil
		}
		return (*buf)[:n], nil
	}
}

// listXattrs returns the node's xattr names, tolerating filesystems
// without xattr support (no names, not an error).
func listXattrs(p string) ([]string, error) {
	buf := make([]byte, 1024)
	raw, err := listXattrRaw(p, &buf)
	if err != nil || len(raw) == 0 {
		return nil, err
	}
	var names []string
	for len(raw) > 0 {
		var nameBytes []byte
		if nul := bytes.IndexByte(raw, 0); nul >= 0 {
			nameBytes = raw[:nul]
			raw = raw[nul+1:]
		} else {
			nameBytes = raw
			raw = nil
		}
		if len(nameBytes) > 0 {
			names = append(names, string(nameBytes))
		}
	}
	return names, nil
}

func getXattrBuf(p, name string, buf *[]byte) (string, error) {
	if len(*buf) == 0 {
		*buf = make([]byte, 256)
	}
	for {
		n, err := unix.Lgetxattr(p, name, *buf)
		if errors.Is(err, unix.ERANGE) {
			*buf = make([]byte, len(*buf)*2)
			continue
		}
		if err != nil {
			return "", &os.PathError{Op: "lgetxattr", Path: p + ":" + name, Err: err}
		}
		return string((*buf)[:n]), nil
	}
}

func getXattr(p, name string) (string, error) {
	buf := make([]byte, 256)
	return getXattrBuf(p, name, &buf)
}
