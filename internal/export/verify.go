package export

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"runtime"
	"strconv"
	"strings"

	"github.com/greatliontech/ocifs/internal/layer"
	"github.com/greatliontech/ocifs/internal/oci"
)

// ErrDirtyExport classifies any discrepancy between an on-disk export
// tree and its unified view (missing or extra entries, altered node
// types, symlink targets, permissions, sizes, or regular-file SHA-256
// content digests).
const ErrDirtyExport Error = "cached export does not match unified view"

// DirtyExportKind classifies an on-disk discrepancy or inspection failure
// observed while verifying a cached export directory against a unified view.
type DirtyExportKind uint8

const (
	// DirtyIO reports an OS stat, open, read, readdir, or readlink failure
	// while inspecting the export tree.
	DirtyIO DirtyExportKind = iota
	// DirtyRestoreMode reports a failure restoring temporarily lifted permissions.
	DirtyRestoreMode
	// DirtyUnexpectedEntry reports an on-disk entry absent from the unified view.
	DirtyUnexpectedEntry
	// DirtyMissingEntry reports a unified-view entry missing from the export tree.
	DirtyMissingEntry
	// DirtyKindMismatch reports an on-disk node whose file type differs from the view.
	DirtyKindMismatch
	// DirtyModeMismatch reports an on-disk permission or special-bit mismatch.
	DirtyModeMismatch
	// DirtySymlinkTarget reports a symbolic link whose target differs from the view.
	DirtySymlinkTarget
	// DirtySizeMismatch reports a regular file whose size or read byte count differs from the view.
	DirtySizeMismatch
	// DirtyDigestMismatch reports a regular file whose SHA-256 content digest differs from the view.
	DirtyDigestMismatch
	// DirtyInvalidDigest reports a regular-file view entry with a missing or unsupported SHA-256 digest.
	DirtyInvalidDigest
	// DirtyUnsupportedType reports a view entry carrying an unsupported tar typeflag.
	DirtyUnsupportedType
)

// String returns a stable symbolic name for k.
func (k DirtyExportKind) String() string {
	switch k {
	case DirtyIO:
		return "io"
	case DirtyRestoreMode:
		return "restore_mode"
	case DirtyUnexpectedEntry:
		return "unexpected_entry"
	case DirtyMissingEntry:
		return "missing_entry"
	case DirtyKindMismatch:
		return "kind_mismatch"
	case DirtyModeMismatch:
		return "mode_mismatch"
	case DirtySymlinkTarget:
		return "symlink_target"
	case DirtySizeMismatch:
		return "size_mismatch"
	case DirtyDigestMismatch:
		return "digest_mismatch"
	case DirtyInvalidDigest:
		return "invalid_digest"
	case DirtyUnsupportedType:
		return "unsupported_type"
	default:
		return "dirty_export_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// DirtyExportError reports a structured cached-export verification mismatch
// or inspection failure.
type DirtyExportError struct {
	Kind   DirtyExportKind
	Path   string
	Err    error
	detail string
}

// Error formats the verification failure deterministically from Kind, Path,
// detail, and Err.
func (e *DirtyExportError) Error() string {
	if e == nil {
		return string(ErrDirtyExport)
	}
	var b strings.Builder
	b.WriteString("export verify: ")
	switch e.Kind {
	case DirtyIO:
		b.WriteString("inspection i/o failure")
	case DirtyRestoreMode:
		b.WriteString("restore mode failure")
	case DirtyUnexpectedEntry:
		b.WriteString("unexpected entry")
	case DirtyMissingEntry:
		b.WriteString("missing entry")
	case DirtyKindMismatch:
		b.WriteString("entry kind mismatch")
	case DirtyModeMismatch:
		b.WriteString("entry mode mismatch")
	case DirtySymlinkTarget:
		b.WriteString("symlink target mismatch")
	case DirtySizeMismatch:
		b.WriteString("regular file size mismatch")
	case DirtyDigestMismatch:
		b.WriteString("regular file digest mismatch")
	case DirtyInvalidDigest:
		b.WriteString("missing or unsupported sha256 digest")
	case DirtyUnsupportedType:
		b.WriteString("unsupported entry type")
	default:
		b.WriteString(e.Kind.String())
	}
	if e.Path != "" {
		b.WriteString(": path ")
		b.WriteString(strconv.Quote(e.Path))
	}
	if e.detail != "" {
		b.WriteString(": ")
		b.WriteString(e.detail)
	}
	if e.Err != nil {
		b.WriteString(": ")
		b.WriteString(e.Err.Error())
	}
	return b.String()
}

// Unwrap returns the underlying causal error, if any.
func (e *DirtyExportError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is matches ErrDirtyExport for every non-nil DirtyExportError.
func (e *DirtyExportError) Is(target error) bool {
	if e == nil {
		return false
	}
	return target == ErrDirtyExport
}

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
		return &DirtyExportError{Kind: DirtyIO, Path: ".", Err: err, detail: "lstat"}
	}
	if !rootInfo.IsDir() {
		return &DirtyExportError{Kind: DirtyKindMismatch, Path: ".", detail: "not a directory"}
	}
	liveRootMode := rootInfo.Mode() & (fs.ModePerm | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky)
	checkRootMode := liveRootMode
	if observedRootMode != nil {
		checkRootMode = *observedRootMode & (fs.ModePerm | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky)
	}
	if dotEntry != nil && runtime.GOOS != "windows" {
		wantMode := dotEntry.Header.FileInfo().Mode().Perm() | modeSpecial(dotEntry)
		if checkRootMode != wantMode {
			return &DirtyExportError{
				Kind:   DirtyModeMismatch,
				Path:   ".",
				detail: "got " + checkRootMode.String() + ", want " + wantMode.String(),
			}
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
					retErr = &DirtyExportError{Kind: DirtyRestoreMode, Path: dir, Err: rerr}
				}
			}
		}()

		df, err := root.Open(dir)
		if err != nil && errors.Is(err, fs.ErrPermission) && liftDir() {
			df, err = root.Open(dir)
		}
		if err != nil {
			return &DirtyExportError{Kind: DirtyIO, Path: dir, Err: err, detail: "open directory"}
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
			return &DirtyExportError{Kind: DirtyIO, Path: dir, Err: readErr, detail: "read directory"}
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
				return &DirtyExportError{Kind: DirtyUnexpectedEntry, Path: rel}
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
				return &DirtyExportError{Kind: DirtyMissingEntry, Path: rel}
			}
		}
	}
	return nil
}

func verifyEntry(ctx context.Context, root *os.Root, rel string, exp *layer.Entry, allowChmod bool, scratch *copyScratch) (fs.FileMode, error) {
	fi, err := root.Lstat(rel)
	if err != nil {
		return 0, &DirtyExportError{Kind: DirtyIO, Path: rel, Err: err, detail: "lstat"}
	}
	mode := fi.Mode()
	fullMode := mode & (fs.ModePerm | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky)

	switch exp.Header.Typeflag {
	case tar.TypeDir:
		if !mode.IsDir() {
			return 0, &DirtyExportError{Kind: DirtyKindMismatch, Path: rel, detail: "not a directory"}
		}
		if runtime.GOOS != "windows" {
			want := exp.Header.FileInfo().Mode().Perm() | modeSpecial(exp)
			if fullMode != want {
				return 0, &DirtyExportError{
					Kind:   DirtyModeMismatch,
					Path:   rel,
					detail: "got " + fullMode.String() + ", want " + want.String(),
				}
			}
		}
		return fullMode, nil

	case tar.TypeSymlink:
		if mode&fs.ModeSymlink == 0 {
			return 0, &DirtyExportError{Kind: DirtyKindMismatch, Path: rel, detail: "not a symlink"}
		}
		if runtime.GOOS == "darwin" {
			want := exp.Header.FileInfo().Mode().Perm()
			if mode.Perm() != want {
				return 0, &DirtyExportError{
					Kind:   DirtyModeMismatch,
					Path:   rel,
					detail: "got " + mode.Perm().String() + ", want " + want.String(),
				}
			}
		}
		target, err := root.Readlink(rel)
		if err != nil {
			return 0, &DirtyExportError{Kind: DirtyIO, Path: rel, Err: err, detail: "readlink"}
		}
		if target != exp.Header.Linkname {
			return 0, &DirtyExportError{
				Kind:   DirtySymlinkTarget,
				Path:   rel,
				detail: "got " + strconv.Quote(target) + ", want " + strconv.Quote(exp.Header.Linkname),
			}
		}
		return fullMode, nil

	case tar.TypeFifo:
		if mode&fs.ModeNamedPipe == 0 {
			return 0, &DirtyExportError{Kind: DirtyKindMismatch, Path: rel, detail: "not a FIFO"}
		}
		if runtime.GOOS != "windows" {
			want := exp.Header.FileInfo().Mode().Perm() | modeSpecial(exp)
			if fullMode != want {
				return 0, &DirtyExportError{
					Kind:   DirtyModeMismatch,
					Path:   rel,
					detail: "got " + fullMode.String() + ", want " + want.String(),
				}
			}
		}
		return fullMode, nil

	case tar.TypeReg, tar.TypeLink:
		if !mode.IsRegular() {
			return 0, &DirtyExportError{Kind: DirtyKindMismatch, Path: rel, detail: "not a regular file"}
		}
		if fi.Size() != exp.Header.Size {
			return 0, &DirtyExportError{
				Kind:   DirtySizeMismatch,
				Path:   rel,
				detail: "got " + strconv.FormatInt(fi.Size(), 10) + ", want " + strconv.FormatInt(exp.Header.Size, 10),
			}
		}
		if runtime.GOOS != "windows" {
			want := exp.Header.FileInfo().Mode().Perm() | modeSpecial(exp)
			if fullMode != want {
				return 0, &DirtyExportError{
					Kind:   DirtyModeMismatch,
					Path:   rel,
					detail: "got " + fullMode.String() + ", want " + want.String(),
				}
			}
		}
		return fullMode, verifyRootFileDigest(ctx, root, rel, exp.Header.Size, exp.Digest, fullMode, allowChmod, scratch)

	default:
		return 0, &DirtyExportError{
			Kind:   DirtyUnsupportedType,
			Path:   rel,
			detail: strconv.QuoteRuneToASCII(rune(exp.Header.Typeflag)),
		}
	}
}

func verifyRootFileDigest(ctx context.Context, root *os.Root, rel string, wantSize int64, want oci.Digest, fileMode fs.FileMode, allowChmod bool, scratch *copyScratch) (retErr error) {
	if !want.Valid() {
		return &DirtyExportError{
			Kind:   DirtyInvalidDigest,
			Path:   rel,
			detail: strconv.Quote(want.String()),
		}
	}
	f, err := root.Open(rel)
	if err != nil && errors.Is(err, fs.ErrPermission) && allowChmod && runtime.GOOS != "windows" && fileMode&0o400 == 0 {
		if cerr := root.Chmod(rel, fileMode|0o400); cerr == nil {
			defer func() {
				if rerr := root.Chmod(rel, fileMode); rerr != nil && retErr == nil {
					retErr = &DirtyExportError{Kind: DirtyRestoreMode, Path: rel, Err: rerr}
				}
			}()
			f, err = root.Open(rel)
		}
	}
	if err != nil {
		return &DirtyExportError{Kind: DirtyIO, Path: rel, Err: err, detail: "open"}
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
			return &DirtyExportError{Kind: DirtyIO, Path: rel, Err: rerr, detail: "read"}
		}
	}
	if total != wantSize {
		return &DirtyExportError{
			Kind:   DirtySizeMismatch,
			Path:   rel,
			detail: "read " + strconv.FormatInt(total, 10) + ", want " + strconv.FormatInt(wantSize, 10),
		}
	}
	hex.Encode(scratch.hexBuf[:], h.Sum(scratch.sum[:0]))
	if string(scratch.hexBuf[:]) != want.Hex {
		return &DirtyExportError{
			Kind:   DirtyDigestMismatch,
			Path:   rel,
			detail: "got sha256:" + string(scratch.hexBuf[:]) + ", want " + want.String(),
		}
	}
	return nil
}
