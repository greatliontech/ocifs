// Package export materializes a unified view (internal/layer) into a
// real directory tree — a prepared root filesystem
// (docs/specs/export.md). The materializer works entirely through an
// os.Root handle, so every write resolves inside the export root by
// construction (REQ-export-contained): no created path can traverse
// a symlink, and hardlinks can only name in-root targets. Content is
// copied out of the content CAS, never linked into it
// (REQ-export-copy, REQ-export-immutable).
package export

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path"
	"sort"
	"strings"

	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/greatliontech/ocifs/internal/layer"
)

// Error is an immutable sentinel error returned by package export.
type Error string

// Error implements error.
func (e Error) Error() string { return string(e) }

// ErrIntegrity reports unrecoverable corruption in content-addressed
// store blobs detected during verified export.
const ErrIntegrity Error = "ocifs: store content integrity failure"

// IntegrityError identifies the corrupted content digest and on-disk
// path when a content-CAS blob fails SHA-256 verification.
type IntegrityError struct {
	Digest v1.Hash
	Actual string
	Path   string
	Detail string
}

func (e *IntegrityError) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("ocifs: integrity check failed for %s (%s): %s", e.Digest, e.Path, e.Detail)
	}
	return fmt.Sprintf("ocifs: integrity check failed for %s (%s): got sha256:%s", e.Digest, e.Path, e.Actual)
}

func (e *IntegrityError) Is(target error) bool {
	return target == ErrIntegrity
}

// Materialize writes view into root. blobPath resolves a
// regular-file entry's digest to its content-CAS path. The caller
// provides a freshly created, empty root and renames it into place
// afterwards (REQ-export-atomic is the caller's obligation).
//
// Ordering: the sorted view yields parents before children, so one
// forward pass creates the tree. Hardlinks are deferred until every
// regular file exists (a link may sort before its target). Directory
// permissions and times are applied in a reverse pass, children
// first, so restrictive modes cannot block the export and creating
// children cannot disturb recorded directory times
// (REQ-export-fidelity).
//
// Cancellation: ctx is checked before each entry in every pass and
// per chunk inside blob copies, so cancellation aborts promptly even
// mid-way through a single large file (REQ-export-cancel). The
// caller's temporary-cleanup error path covers the abort.
func Materialize(ctx context.Context, root *os.Root, view *layer.View, blobPath func(v1.Hash) string) error {
	return materialize(ctx, root, view, blobPath, false)
}

// MaterializeVerified writes view into root while streaming SHA-256
// verification over the exact CAS bytes copied into each exported
// regular file in a single pass, returning *IntegrityError if any
// content-CAS blob fails verification.
func MaterializeVerified(ctx context.Context, root *os.Root, view *layer.View, blobPath func(v1.Hash) string) error {
	return materialize(ctx, root, view, blobPath, true)
}

type copyScratch struct {
	h      hash.Hash
	buf    []byte
	sum    [sha256.Size]byte
	hexBuf [sha256.Size * 2]byte
}

func materialize(ctx context.Context, root *os.Root, view *layer.View, blobPath func(v1.Hash) string, verify bool) error {
	// euid 0 includes user-namespace root: recorded ownership is
	// applied natively there too, and a recorded id outside the
	// namespace's mapping fails the chown (EINVAL) — surfaced, never
	// silently degraded to unprivileged export. A recorded id of -1
	// (reachable: tar base-256 encodings can carry negative ids)
	// makes that id's half of the chown a no-op rather than an
	// applied value.
	privileged := os.Geteuid() == 0
	var scratch *copyScratch
	if verify {
		scratch = &copyScratch{
			h:   sha256.New(),
			buf: make([]byte, 32*1024),
		}
	}

	var links []layer.Entry
	entries := view.Entries()
	for i := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		e := &entries[i]
		name := e.Header.Name
		if name == "." {
			// The root's own attributes, applied in the reverse pass.
			continue
		}
		switch e.Header.Typeflag {
		case tar.TypeDir:
			// Mode applied in the reverse pass, after contents.
			if err := root.Mkdir(name, 0o755); err != nil {
				return collisionError(entries[:i], nil, name, err)
			}
		case tar.TypeReg:
			if err := copyBlob(ctx, root, name, e, blobPath, scratch); err != nil {
				return collisionError(entries[:i], nil, name, err)
			}
			if err := applyFileAttrs(root, name, e, privileged); err != nil {
				return err
			}
		case tar.TypeLink:
			// Deferred: the target may sort after the link.
			links = append(links, *e)
			continue
		case tar.TypeSymlink:
			// The recorded target verbatim — absolute and dangling
			// targets are the consumer's to interpret inside their
			// root (REQ-export-fidelity).
			if err := root.Symlink(e.Header.Linkname, name); err != nil {
				return collisionError(entries[:i], nil, name, err)
			}
			if privileged {
				if err := root.Lchown(name, e.Header.Uid, e.Header.Gid); err != nil {
					return err
				}
			}
			if err := lchmod(root, name, e.Header.FileInfo().Mode().Perm()); err != nil {
				return err
			}
			if err := lchtimes(root, name, e.Header.ModTime); err != nil {
				return err
			}
		case tar.TypeFifo:
			if err := mkfifo(root, name); err != nil {
				return collisionError(entries[:i], nil, name, err)
			}
			if err := applyFileAttrs(root, name, e, privileged); err != nil {
				return err
			}
		case tar.TypeChar, tar.TypeBlock:
			// Omitted: device nodes need privilege and rootfs
			// consumers provide their own /dev (REQ-export-fidelity).
			continue
		default:
			return fmt.Errorf("entry %q has unsupported type %q", name, e.Header.Typeflag)
		}
	}

	// A deferred link's target may itself be a deferred link — the
	// view admits chains (REQ-unify-hardlink: an earlier resolved
	// hardlink carries regular content) and even cycles (a later
	// layer can re-link a chain member back onto another) — so links
	// materialize in chain-depth order, plain-file targets first,
	// and materializeLink's on-disk check breaks any remaining cycle:
	// the first member with no on-disk target becomes an independent
	// copy of its captured content — always faithful — and the rest
	// link onto it.
	sort.SliceStable(links, func(i, j int) bool {
		return linkDepth(view, &links[i]) < linkDepth(view, &links[j])
	})
	for i := range links {
		if err := ctx.Err(); err != nil {
			return err
		}
		collide := func(name string, err error) error {
			return collisionError(entries, links[:i], name, err)
		}
		if err := materializeLink(ctx, root, view, &links[i], blobPath, privileged, scratch, collide); err != nil {
			return err
		}
	}

	// Reverse pass: directory attributes, children before parents,
	// with "." strictly last (paths like "!dir" sort before "." in
	// plain byte order, so applying "." inside the loop would lock
	// out entries sorting ahead of it on restrictive root modes).
	var dotEntry *layer.Entry
	for i := view.Len() - 1; i >= 0; i-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		e := &entries[i]
		if e.Header.Name == "." {
			dotEntry = e
			continue
		}
		if e.Header.Typeflag != tar.TypeDir {
			continue
		}
		if err := applyDirAttrs(root, e.Header.Name, e, privileged); err != nil {
			return err
		}
	}
	if dotEntry != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := applyDirAttrs(root, ".", dotEntry, privileged); err != nil {
			return err
		}
	}
	return nil
}

func applyDirAttrs(root *os.Root, name string, e *layer.Entry, privileged bool) error {
	if privileged {
		if err := root.Chown(name, e.Header.Uid, e.Header.Gid); err != nil {
			return err
		}
	}
	// Apply times before final Chmod so restrictive directory modes (e.g.
	// 0000 on ".") do not block os.Root.Chtimes resolution. Chmod only
	// updates ctime, never mtime.
	if !e.Header.ModTime.IsZero() {
		if err := root.Chtimes(name, e.Header.ModTime, e.Header.ModTime); err != nil {
			return err
		}
	}
	return root.Chmod(name, e.Header.FileInfo().Mode().Perm()|modeSpecial(e))
}

// collisionError diagnoses a create failure: an EEXIST in a fresh
// export root means the target filesystem folded this path onto an
// earlier one (case-insensitive hosts), and the export refuses
// naming both paths — exact or refused, never silently substituted
// (REQ-export-fidelity). Prior entries are scanned only on EEXIST so
// the normal non-colliding path pays zero map or lowercasing work.
func collisionError(entries, links []layer.Entry, name string, err error) error {
	if !errors.Is(err, fs.ErrExist) {
		return err
	}
	want := strings.ToLower(name)
	for i := range entries {
		e := &entries[i]
		prior := e.Header.Name
		if prior == "." || prior == name {
			continue
		}
		switch e.Header.Typeflag {
		case tar.TypeDir, tar.TypeReg, tar.TypeSymlink, tar.TypeFifo:
		default:
			continue
		}
		if strings.ToLower(prior) == want {
			return fmt.Errorf("target filesystem cannot hold both %q and %q as distinct entries", prior, name)
		}
	}
	for i := range links {
		prior := links[i].Header.Name
		if prior != name && strings.ToLower(prior) == want {
			return fmt.Errorf("target filesystem cannot hold both %q and %q as distinct entries", prior, name)
		}
	}
	return err
}

// modeSpecial extracts the setuid/setgid/sticky bits from the
// recorded header (REQ-export-fidelity applies them verbatim).
func modeSpecial(e *layer.Entry) fs.FileMode {
	return e.Header.FileInfo().Mode() & (fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky)
}

// copyBlob copies the entry's content out of the CAS into a fresh
// exported file — a copy, never a link into the store
// (REQ-export-copy). The CAS entry itself is never opened for
// writing (REQ-export-immutable). A non-nil scratch enables single-pass
// SHA-256 verification reusing its hasher and copy buffer across files.
func copyBlob(ctx context.Context, root *os.Root, name string, e *layer.Entry, blobPath func(v1.Hash) string, scratch *copyScratch) error {
	verify := scratch != nil
	srcPath := blobPath(e.Digest)
	if verify && (e.Digest.Algorithm != "sha256" || e.Digest.Hex == "") {
		return &IntegrityError{Digest: e.Digest, Path: srcPath, Detail: fmt.Sprintf("missing or unsupported digest %q", e.Digest)}
	}
	src, err := os.Open(srcPath)
	if err != nil {
		return fmt.Errorf("entry %q: content %s: %w", name, e.Digest, err)
	}
	defer src.Close()
	dst, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if !verify {
		// Chunked copy: the per-chunk ctx check bounds cancellation
		// latency within a single large blob (REQ-export-cancel), while
		// each CopyN still reaches the kernel zero-copy path — os.File's
		// ReadFrom unwraps the LimitedReader, so copy_file_range is
		// preserved (a guard wrapping the reader itself would forfeit
		// it for every export).
		for {
			if err := ctx.Err(); err != nil {
				dst.Close()
				return fmt.Errorf("entry %q: %w", name, err)
			}
			if _, err := io.CopyN(dst, src, copyChunk); err != nil {
				if err == io.EOF {
					break
				}
				dst.Close()
				return fmt.Errorf("entry %q: %w", name, err)
			}
		}
		return dst.Close()
	}

	// Single-pass verified copy: hash the exact bytes written to dst,
	// halving CAS reads and closing the verify-to-copy TOCTOU window.
	h := scratch.h
	h.Reset()
	buf := scratch.buf
	var sinceCheck int64
	for {
		if sinceCheck == 0 || sinceCheck >= copyChunk {
			if err := ctx.Err(); err != nil {
				dst.Close()
				return fmt.Errorf("entry %q: %w", name, err)
			}
			sinceCheck = 0
		}
		nr, rerr := src.Read(buf)
		if nr > 0 {
			_, _ = h.Write(buf[:nr])
			if _, werr := dst.Write(buf[:nr]); werr != nil {
				dst.Close()
				return fmt.Errorf("entry %q: %w", name, werr)
			}
			sinceCheck += int64(nr)
		}
		if rerr != nil {
			if rerr == io.EOF {
				break
			}
			dst.Close()
			return fmt.Errorf("entry %q: %w", name, rerr)
		}
	}
	if err := dst.Close(); err != nil {
		return err
	}
	hex.Encode(scratch.hexBuf[:], h.Sum(scratch.sum[:0]))
	if string(scratch.hexBuf[:]) != e.Digest.Hex {
		return &IntegrityError{Digest: e.Digest, Actual: string(scratch.hexBuf[:]), Path: srcPath}
	}
	return nil
}

// copyChunk bounds how many bytes one cancellation check covers.
const copyChunk = 32 << 20

// applyFileAttrs applies ownership (privileged only), recorded times,
// and permissions including special bits to a non-directory,
// non-symlink entry. Ownership first (chown clears setuid/setgid),
// then times before restrictive modes (chmod only updates ctime).
func applyFileAttrs(root *os.Root, name string, e *layer.Entry, privileged bool) error {
	if privileged {
		if err := root.Chown(name, e.Header.Uid, e.Header.Gid); err != nil {
			return err
		}
	}
	if !e.Header.ModTime.IsZero() {
		if err := root.Chtimes(name, e.Header.ModTime, e.Header.ModTime); err != nil {
			return err
		}
	}
	return root.Chmod(name, e.Header.FileInfo().Mode().Perm()|modeSpecial(e))
}

// materializeLink places one hardlink entry: a link to the exported
// target when the target still carries the content identity the link
// captured, an independent copy of the captured content otherwise —
// fidelity within the tree, never a link into the CAS
// (REQ-export-copy).
func materializeLink(ctx context.Context, root *os.Root, view *layer.View, e *layer.Entry, blobPath func(v1.Hash) string, privileged bool, scratch *copyScratch, collide func(string, error) error) error {
	name := e.Header.Name
	target := e.Header.Linkname
	// Linking requires more than equal content identity: the two
	// entries would share one inode, so their recorded inode
	// attributes must agree too — a target replaced by a same-bytes
	// file with different attributes is a new inode, and the link
	// keeps its captured one via an independent copy
	// (REQ-export-fidelity over REQ-export-copy's permissive link).
	if te, ok := view.Lookup(target); ok &&
		(te.Header.Typeflag == tar.TypeReg || te.Header.Typeflag == tar.TypeLink) &&
		te.Digest == e.Digest && te.Header.Size == e.Header.Size &&
		te.Header.Mode == e.Header.Mode &&
		te.Header.Uid == e.Header.Uid && te.Header.Gid == e.Header.Gid &&
		te.Header.ModTime.Equal(e.Header.ModTime) {
		// The target must already be on disk (chain-depth ordering
		// guarantees it). Anything else falls through to the copy.
		if _, err := root.Lstat(target); err == nil {
			if err := root.Link(target, name); err != nil {
				return collide(name, err)
			}
			// The link shares the target's inode. The target's
			// attribute application covers it (the view gave both
			// the same inode attributes).
			return nil
		}
	}
	if err := copyBlob(ctx, root, name, e, blobPath, scratch); err != nil {
		return collide(name, err)
	}
	return applyFileAttrs(root, name, e, privileged)
}

// linkDepth counts the chain of link entries from e to a plain-file
// target: 0 for a regular target, 1 for a link onto it, and so on.
// The view-size bound terminates cyclic chains (a view can hold
// them). A bound-exceeding depth just sorts last, and the on-disk
// check at materialization breaks the cycle with a copy.
func linkDepth(view *layer.View, e *layer.Entry) int {
	depth := 0
	cur := *e
	for depth <= view.Len() {
		te, ok := view.Lookup(cur.Header.Linkname)
		if !ok || te.Header.Typeflag != tar.TypeLink {
			return depth
		}
		depth++
		cur = te
	}
	return depth
}

// dirOf returns the parent directory of a cleaned root-relative
// path, "." for a top-level name — the shape os.Root methods expect.
func dirOf(name string) string {
	d := path.Dir(name)
	if d == "/" || d == "" {
		return "."
	}
	return d
}
