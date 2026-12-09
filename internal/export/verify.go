package export

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"runtime"

	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/greatliontech/ocifs/internal/layer"
)

// ErrDirtyExport classifies any discrepancy between an on-disk export
// tree and its unified view (missing or extra entries, altered node
// types, symlink targets, permissions, sizes, or regular-file SHA-256
// content digests).
const ErrDirtyExport Error = "cached export does not match unified view"

// Verify checks that root holds an exact materialization of view:
// every materializable entry in view exists at its path with matching
// kind, permissions (on Unix), symlink target, size, and SHA-256
// content digest, and zero extra entries exist anywhere in root. All
// filesystem inspection runs through root (*os.Root) without following
// symlinks.
func Verify(ctx context.Context, root *os.Root, view *layer.View) error {
	return verify(ctx, root, view, true, nil)
}

// VerifyWithRootMode performs Verify while checking the "." entry against
// observedRootMode instead of root.Lstat("."), for callers that had to
// temporarily lift a restrictive root directory's mode to call os.OpenRoot.
func VerifyWithRootMode(ctx context.Context, root *os.Root, view *layer.View, observedRootMode fs.FileMode) error {
	return verify(ctx, root, view, true, &observedRootMode)
}

// VerifyReadOnly performs Verify without temporarily lifting permissions on
// mode-0000/0111 entries. Callers running unlocked fast-path checks use this
// so they never mutate modes concurrently with another verifier.
func VerifyReadOnly(ctx context.Context, root *os.Root, view *layer.View) error {
	return verify(ctx, root, view, false, nil)
}

func verify(ctx context.Context, root *os.Root, view *layer.View, allowChmod bool, observedRootMode *fs.FileMode) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	entries := view.Entries()
	expected := make(map[string]int, len(entries))
	var dotEntry *layer.Entry
	for i := range entries {
		e := &entries[i]
		if e.Header.Typeflag == tar.TypeChar || e.Header.Typeflag == tar.TypeBlock {
			continue
		}
		if e.Header.Name == "." {
			dotEntry = e
			continue
		}
		expected[e.Header.Name] = i
	}

	rootInfo, err := root.Lstat(".")
	if err != nil {
		return fmt.Errorf("%w: stat root: %v", ErrDirtyExport, err)
	}
	if !rootInfo.IsDir() {
		return fmt.Errorf("%w: root is not a directory", ErrDirtyExport)
	}
	liveRootMode := rootInfo.Mode() & (fs.ModePerm | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky)
	checkRootMode := liveRootMode
	if observedRootMode != nil {
		checkRootMode = *observedRootMode & (fs.ModePerm | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky)
	}
	if dotEntry != nil && runtime.GOOS != "windows" {
		wantMode := dotEntry.Header.FileInfo().Mode().Perm() | modeSpecial(dotEntry)
		if checkRootMode != wantMode {
			return fmt.Errorf("%w: root mode %v, want %v", ErrDirtyExport, checkRootMode, wantMode)
		}
	}

	scratch := &copyScratch{
		h:   sha256.New(),
		buf: make([]byte, 32*1024),
	}
	seen := make([]bool, len(entries))
	seenCount := 0
	var walkDir func(dir string, dirMode fs.FileMode) (retErr error)
	walkDir = func(dir string, dirMode fs.FileMode) (retErr error) {
		if err := ctx.Err(); err != nil {
			return err
		}
		lifted := false
		liftDir := func() bool {
			if lifted || !allowChmod || runtime.GOOS == "windows" || dirMode&0o500 == 0o500 {
				return false
			}
			if cerr := root.Chmod(dir, dirMode|0o500); cerr != nil {
				return false
			}
			lifted = true
			return true
		}
		defer func() {
			if lifted {
				if rerr := root.Chmod(dir, dirMode); rerr != nil && retErr == nil {
					retErr = fmt.Errorf("%w: restore dir %q mode: %v", ErrDirtyExport, dir, rerr)
				}
			}
		}()

		df, err := root.Open(dir)
		if err != nil && errors.Is(err, fs.ErrPermission) && liftDir() {
			df, err = root.Open(dir)
		}
		if err != nil {
			return fmt.Errorf("%w: open dir %q: %v", ErrDirtyExport, dir, err)
		}
		dirEntries, readErr := df.ReadDir(-1)
		_ = df.Close()
		if readErr != nil && errors.Is(readErr, fs.ErrPermission) && liftDir() {
			if df2, oerr := root.Open(dir); oerr == nil {
				dirEntries, readErr = df2.ReadDir(-1)
				_ = df2.Close()
			}
		}
		if readErr != nil {
			return fmt.Errorf("%w: readdir %q: %v", ErrDirtyExport, dir, readErr)
		}
		// A readable-but-non-searchable directory (e.g. 0400/0600/0644) may let
		// Open and ReadDir succeed via d_type while failing child Lstat with EACCES.
		if len(dirEntries) > 0 && dirMode&0o100 == 0 {
			liftDir()
		}
		for _, de := range dirEntries {
			if err := ctx.Err(); err != nil {
				return err
			}
			rel := de.Name()
			if dir != "." {
				rel = dir + "/" + rel
			}
			idx, ok := expected[rel]
			if !ok {
				return fmt.Errorf("%w: unexpected entry %q", ErrDirtyExport, rel)
			}
			if !seen[idx] {
				seen[idx] = true
				seenCount++
			}
			exp := &entries[idx]
			entryMode, err := verifyEntry(ctx, root, rel, exp, allowChmod, scratch)
			if err != nil {
				return err
			}
			if exp.Header.Typeflag == tar.TypeDir {
				if err := walkDir(rel, entryMode); err != nil {
					return err
				}
			}
		}
		return nil
	}

	if err := walkDir(".", liveRootMode); err != nil {
		return err
	}
	if seenCount != len(expected) {
		for rel, idx := range expected {
			if !seen[idx] {
				return fmt.Errorf("%w: missing entry %q", ErrDirtyExport, rel)
			}
		}
	}
	return nil
}

func verifyEntry(ctx context.Context, root *os.Root, rel string, exp *layer.Entry, allowChmod bool, scratch *copyScratch) (fs.FileMode, error) {
	fi, err := root.Lstat(rel)
	if err != nil {
		return 0, fmt.Errorf("%w: lstat %q: %v", ErrDirtyExport, rel, err)
	}
	mode := fi.Mode()
	fullMode := mode & (fs.ModePerm | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky)

	switch exp.Header.Typeflag {
	case tar.TypeDir:
		if !mode.IsDir() {
			return 0, fmt.Errorf("%w: %q is not a directory", ErrDirtyExport, rel)
		}
		if runtime.GOOS != "windows" {
			want := exp.Header.FileInfo().Mode().Perm() | modeSpecial(exp)
			if fullMode != want {
				return 0, fmt.Errorf("%w: dir %q mode %v, want %v", ErrDirtyExport, rel, fullMode, want)
			}
		}
		return fullMode, nil

	case tar.TypeSymlink:
		if mode&fs.ModeSymlink == 0 {
			return 0, fmt.Errorf("%w: %q is not a symlink", ErrDirtyExport, rel)
		}
		if runtime.GOOS == "darwin" {
			want := exp.Header.FileInfo().Mode().Perm()
			if mode.Perm() != want {
				return 0, fmt.Errorf("%w: symlink %q mode %v, want %v", ErrDirtyExport, rel, mode.Perm(), want)
			}
		}
		target, err := root.Readlink(rel)
		if err != nil {
			return 0, fmt.Errorf("%w: readlink %q: %v", ErrDirtyExport, rel, err)
		}
		if target != exp.Header.Linkname {
			return 0, fmt.Errorf("%w: symlink %q target %q, want %q", ErrDirtyExport, rel, target, exp.Header.Linkname)
		}
		return fullMode, nil

	case tar.TypeFifo:
		if mode&fs.ModeNamedPipe == 0 {
			return 0, fmt.Errorf("%w: %q is not a FIFO", ErrDirtyExport, rel)
		}
		if runtime.GOOS != "windows" {
			want := exp.Header.FileInfo().Mode().Perm() | modeSpecial(exp)
			if fullMode != want {
				return 0, fmt.Errorf("%w: fifo %q mode %v, want %v", ErrDirtyExport, rel, fullMode, want)
			}
		}
		return fullMode, nil

	case tar.TypeReg, tar.TypeLink:
		if !mode.IsRegular() {
			return 0, fmt.Errorf("%w: %q is not a regular file", ErrDirtyExport, rel)
		}
		if fi.Size() != exp.Header.Size {
			return 0, fmt.Errorf("%w: %q size %d, want %d", ErrDirtyExport, rel, fi.Size(), exp.Header.Size)
		}
		if runtime.GOOS != "windows" {
			want := exp.Header.FileInfo().Mode().Perm() | modeSpecial(exp)
			if fullMode != want {
				return 0, fmt.Errorf("%w: file %q mode %v, want %v", ErrDirtyExport, rel, fullMode, want)
			}
		}
		return fullMode, verifyRootFileDigest(ctx, root, rel, exp.Header.Size, exp.Digest, fullMode, allowChmod, scratch)

	default:
		return 0, fmt.Errorf("%w: unsupported entry type %q for %q", ErrDirtyExport, exp.Header.Typeflag, rel)
	}
}

func verifyRootFileDigest(ctx context.Context, root *os.Root, rel string, wantSize int64, want v1.Hash, fileMode fs.FileMode, allowChmod bool, scratch *copyScratch) (retErr error) {
	if want.Algorithm != "sha256" || want.Hex == "" {
		return fmt.Errorf("%w: missing or unsupported sha256 digest %q for %q", ErrDirtyExport, want, rel)
	}
	f, err := root.Open(rel)
	if err != nil && errors.Is(err, fs.ErrPermission) && allowChmod && runtime.GOOS != "windows" && fileMode&0o400 == 0 {
		if cerr := root.Chmod(rel, fileMode|0o400); cerr == nil {
			defer func() {
				if rerr := root.Chmod(rel, fileMode); rerr != nil && retErr == nil {
					retErr = fmt.Errorf("%w: restore file %q mode: %v", ErrDirtyExport, rel, rerr)
				}
			}()
			f, err = root.Open(rel)
		}
	}
	if err != nil {
		return fmt.Errorf("%w: open %q: %v", ErrDirtyExport, rel, err)
	}
	defer f.Close()

	h := scratch.h
	h.Reset()
	buf := scratch.buf
	var total, sinceCheck int64
	for {
		if sinceCheck == 0 || sinceCheck >= copyChunk {
			if err := ctx.Err(); err != nil {
				return err
			}
			sinceCheck = 0
		}
		nr, rerr := f.Read(buf)
		if nr > 0 {
			_, _ = h.Write(buf[:nr])
			total += int64(nr)
			sinceCheck += int64(nr)
		}
		if rerr != nil {
			if rerr == io.EOF {
				break
			}
			return fmt.Errorf("%w: read %q: %v", ErrDirtyExport, rel, rerr)
		}
	}
	if total != wantSize {
		return fmt.Errorf("%w: %q read %d bytes, want %d", ErrDirtyExport, rel, total, wantSize)
	}
	hex.Encode(scratch.hexBuf[:], h.Sum(scratch.sum[:0]))
	if string(scratch.hexBuf[:]) != want.Hex {
		return fmt.Errorf("%w: %q digest sha256:%s, want %s", ErrDirtyExport, rel, string(scratch.hexBuf[:]), want)
	}
	return nil
}
