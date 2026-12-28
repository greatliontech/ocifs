package store

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"

	"github.com/google/uuid"
	"github.com/greatliontech/oslock"

	"github.com/greatliontech/ocifs/internal/export"
	"github.com/greatliontech/ocifs/internal/layer"
	"github.com/greatliontech/ocifs/internal/oci"
)

// ErrIntegrity reports unrecoverable corruption in content-addressed
// store blobs detected during verified export.
const ErrIntegrity = export.ErrIntegrity

// IntegrityError identifies the corrupted content digest and on-disk
// path when a content-CAS blob fails SHA-256 verification.
type IntegrityError = export.IntegrityError

// Export materializes img into the store-managed export cache and
// returns the export root. Entries are keyed by the digest of the
// manifest actually materialized — the platform-selected child — and
// images are immutable, so by default an existing entry is served
// as-is without re-materialization (REQ-export-cache). When the store
// was constructed with VerifyCachedExports, Export delegates to
// ExportVerified.
func (s *Store) Export(ctx context.Context, img *Image) (string, error) {
	if s == nil || s.bk == nil {
		return "", ErrNilStore
	}
	if img == nil {
		return "", ErrNilImage
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if s.verifyCachedExports {
		return s.ExportVerified(ctx, img)
	}
	h := img.Hash()
	final := filepath.Join(s.path, "exports", h.Algorithm, h.Hex)
	if _, err := os.Stat(final); err == nil {
		return final, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	view, err := img.Unify()
	if err != nil {
		return "", err
	}
	if restoreFailed, err := s.materializeAt(ctx, view, final, img.Hash(), false); err != nil {
		// Two exporters of one digest race benignly: the loser's
		// rename fails against the winner's complete directory, and
		// immutability makes the winner's tree the same tree. Never
		// swallow a post-rename mode restoration failure as a cache hit.
		if !restoreFailed {
			if _, statErr := os.Stat(final); statErr == nil {
				return final, nil
			}
		}
		return "", err
	}
	return final, nil
}

// verifyExistingExport checks whether final exists and passes
// export.Verify: present && clean means final is a pristine cache hit,
// while present && !clean && err == nil means final is dirtied and
// eligible for condemnation/replacement. A non-nil err is a context
// cancellation or filesystem stat failure that must propagate without
// condemning final.
func verifyExistingExport(ctx context.Context, final string, view *layer.View, allowChmod bool) (present, clean bool, err error) {
	fi, statErr := os.Lstat(final)
	if statErr != nil {
		if errors.Is(statErr, fs.ErrNotExist) {
			return false, false, nil
		}
		return false, false, statErr
	}
	if !fi.IsDir() {
		return true, false, nil
	}
	rootMode := fi.Mode() & dirPermMask
	var restoreRootMode bool
	if allowChmod && runtime.GOOS != "windows" && rootMode&0o500 != 0o500 {
		// Lift BEFORE os.OpenRoot so both non-readable (0000/0111) and
		// readable-but-non-searchable (0400/0600/0644) roots can resolve
		// "." and child paths inside root. Only lift when the view explicitly
		// declares "." at this exact restrictive mode. Omitted or mismatched
		// roots are treated as tampered.
		if dot, ok := view.Lookup("."); ok {
			want := dot.Header.FileInfo().Mode() & dirPermMask
			if rootMode == want {
				if cerr := os.Chmod(final, rootMode|0o500); cerr == nil {
					restoreRootMode = true
				}
			}
		}
	}
	if restoreRootMode {
		defer func() {
			if rerr := os.Chmod(final, rootMode); rerr != nil {
				clean = false
			}
		}()
	}
	root, openErr := os.OpenRoot(final)
	if openErr != nil {
		if errors.Is(openErr, fs.ErrNotExist) {
			return false, false, nil
		}
		return true, false, nil
	}
	var vErr error
	switch {
	case restoreRootMode:
		vErr = export.VerifyWithRootMode(ctx, root, view, rootMode)
	case allowChmod:
		vErr = export.Verify(ctx, root, view)
	default:
		vErr = export.VerifyReadOnly(ctx, root, view)
	}
	_ = root.Close()
	if vErr == nil {
		return true, true, nil
	}
	if ctxErr := ContextErr(ctx, vErr); ctxErr != nil {
		return true, false, ctxErr
	}
	return true, false, nil
}

// ExportVerified materializes or verifies img's store-managed export
// cache entry against img.Unify():
//   - If exports/<algo>/<hex> already exists and passes export.Verify,
//     it is returned in place with zero writes.
//   - If exports/<algo>/<hex> is absent or dirtied (modified, missing,
//     or unexpected entries), a clean sibling tree is materialized in a
//     single pass while verifying each referenced content-CAS blob's
//     SHA-256 (failing closed with *IntegrityError if any CAS blob's
//     bytes do not hash to its key), any still-dirtied directory at
//     final is moved to an ops-owned .export-condemned-<uuid> sibling
//     before removal (never disturbing a pristine tree published by a
//     concurrent racer), and the clean tree is renamed into place.
func (s *Store) ExportVerified(ctx context.Context, img *Image) (string, error) {
	if s == nil || s.bk == nil {
		return "", ErrNilStore
	}
	if img == nil {
		return "", ErrNilImage
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	view, err := img.Unify()
	if err != nil {
		return "", err
	}
	h := img.Hash()
	final := filepath.Join(s.path, "exports", h.Algorithm, h.Hex)

	// On Unix, the unlocked fast path stays strictly read-only so concurrent
	// verifiers never observe temporary mode lifts on 0000/0111 entries while
	// POSIX rename(2) still moves a dirty directory atomically. On Windows,
	// MoveFileExW rejects renaming a directory while any handle inside it is
	// open, so ExportVerified serializes verification under exportLock.
	if runtime.GOOS != "windows" {
		presentInitial, cleanInitial, err := verifyExistingExport(ctx, final, view, false)
		if err != nil {
			return "", err
		}
		if presentInitial && cleanInitial {
			return final, nil
		}
	}

	// Serialize verify+condemn+swap per manifest digest so two concurrent
	// ExportVerified callers racing on a dirty export cannot condemn and delete
	// each other's freshly published pristine tree.
	exportLock, err := oslock.Acquire(ctx, s.exportLockPath(h))
	if err != nil {
		return "", unwrapOSLockErr(ctx, err)
	}
	defer func() { _ = exportLock.Retire() }()

	// Re-check under the per-digest lock (permitting temporary mode lifts on
	// restrictive 0000/0111 entries): a peer that held exportLock ahead of us
	// may have already published a pristine tree, or the unlocked check may
	// have hit EACCES on a pristine 0000 entry.
	presentInitial, cleanInitial, err := verifyExistingExport(ctx, final, view, true)
	if err != nil {
		return "", err
	}
	if presentInitial && cleanInitial {
		return final, nil
	}
	dirtyInitial := presentInitial && !cleanInitial

	parent := filepath.Dir(final)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return "", err
	}
	uid1, err := uuid.NewRandom()
	if err != nil {
		return "", err
	}
	uid2, err := uuid.NewRandom()
	if err != nil {
		return "", err
	}
	tmp := filepath.Join(parent, ".export-"+uid1.String())
	condemned := filepath.Join(parent, ".export-condemned-"+uid2.String())

	opClaim, err := s.BeginOp(ctx, opKindExport, []oci.Digest{h}, []string{tmp, condemned})
	if err != nil {
		return "", err
	}
	defer func() { _ = s.EndOpWithTemps(context.WithoutCancel(ctx), opClaim, tmp, condemned) }()

	if err := os.Mkdir(tmp, 0o755); err != nil {
		return "", err
	}
	root, err := os.OpenRoot(tmp)
	if err != nil {
		return "", err
	}
	if err := export.MaterializeVerified(ctx, root, view, s.BlobPath); err != nil {
		_ = root.Close()
		// Condemn final ONLY if it was already dirty AND CAS failed
		// SHA-256 integrity (never on ctx cancellation or transient
		// errors, and never if a concurrent racer healed final).
		if dirtyInitial && errors.Is(err, ErrIntegrity) {
			if pNow, cleanNow, verr := verifyExistingExport(context.WithoutCancel(ctx), final, view, true); verr == nil && pNow && !cleanNow {
				_ = condemnDir(final, condemned)
			}
		}
		return "", err
	}
	if err := root.Close(); err != nil {
		return "", err
	}

	// Fast publication when final was absent: if a concurrent racer
	// won publishDir(tmp, final) ahead of us, verify the winner's tree
	// in place without ever condemning or unlinking it. Never fall
	// through when post-rename mode restoration failed, because a
	// rolled-back tmp still carries the temporarily lifted mode.
	if !dirtyInitial {
		restoreFailed, err := s.publishDir(tmp, final)
		if err == nil {
			return final, nil
		}
		if restoreFailed {
			return "", err
		}
	}

	// Either final was initially dirty or a racer published at final:
	// verify final first — if a concurrent racer already healed/published
	// a pristine tree, serve it untouched!
	presentNow, cleanNow, verr := verifyExistingExport(ctx, final, view, true)
	if verr != nil {
		return "", verr
	}
	if presentNow && cleanNow {
		return final, nil
	}
	if presentNow {
		if rerr := condemnDir(final, condemned); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			return "", rerr
		}
	}
	if restoreFailed, err := s.publishDir(tmp, final); err != nil {
		if !restoreFailed {
			if pWin, cleanWin, verr := verifyExistingExport(ctx, final, view, true); verr == nil && pWin && cleanWin {
				return final, nil
			}
		}
		return "", err
	}
	return final, nil
}

// ExportTo materializes view into targetDir, which must not exist:
// the completed tree is renamed into place without replacing caller
// state, and a target observable at its path is complete. The
// existence check up front spares a doomed materialization. The
// rename's own guard still governs the race window.
func (s *Store) ExportTo(ctx context.Context, view *layer.View, targetDir string, pin oci.Digest) error {
	return s.exportTo(ctx, view, targetDir, pin, s.verifyCachedExports)
}

// ExportVerifiedTo materializes view into targetDir after verifying
// that every referenced content-CAS blob hashes to its digest.
func (s *Store) ExportVerifiedTo(ctx context.Context, view *layer.View, targetDir string, pin oci.Digest) error {
	return s.exportTo(ctx, view, targetDir, pin, true)
}

func (s *Store) exportTo(ctx context.Context, view *layer.View, targetDir string, pin oci.Digest, verify bool) error {
	if s == nil || s.bk == nil {
		return ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := os.Lstat(targetDir); err == nil {
		return &os.PathError{Op: "export", Path: targetDir, Err: fs.ErrExist}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	parent := filepath.Dir(targetDir)
	_, parentStatErr := os.Stat(parent)
	parentExisted := parentStatErr == nil
	_, err := s.materializeAt(ctx, view, targetDir, pin, verify)
	if err != nil && !parentExisted {
		_ = os.Remove(parent)
	}
	return err
}

// materializeAt runs the materializer in a temporary sibling of
// final and renames it into place, so a directory observable at the
// final path is complete — a crash leaves no directory or a stale
// temporary, never a partial tree (REQ-export-atomic).
func (s *Store) materializeAt(ctx context.Context, view *layer.View, final string, pin oci.Digest, verify bool) (bool, error) {
	parent := filepath.Dir(final)
	uid, err := uuid.NewRandom()
	if err != nil {
		return false, err
	}
	tmp := filepath.Join(parent, ".export-"+uid.String())
	// The op row pins the source image (a collection root while
	// live) and owns the temporary — registered BEFORE the directory
	// exists, so CAS blobs stay pinned throughout materialization and
	// no window shows an unowned temporary to a concurrent debris sweep.
	opClaim, err := s.BeginOp(ctx, opKindExport, []oci.Digest{pin}, []string{tmp})
	if err != nil {
		return false, err
	}
	defer func() { _ = s.EndOpWithTemps(context.WithoutCancel(ctx), opClaim, tmp) }()
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return false, err
	}
	if err := os.Mkdir(tmp, 0o755); err != nil {
		return false, err
	}
	root, err := os.OpenRoot(tmp)
	if err != nil {
		return false, err
	}
	var matErr error
	if verify {
		matErr = export.MaterializeVerified(ctx, root, view, s.BlobPath)
	} else {
		matErr = export.Materialize(ctx, root, view, s.BlobPath)
	}
	if matErr != nil {
		root.Close()
		return false, matErr
	}
	if err := root.Close(); err != nil {
		return false, err
	}
	return s.publishDir(tmp, final)
}

func (s *Store) publishDir(src, dst string) (bool, error) {
	if s.publishDirFn != nil {
		return s.publishDirFn(src, dst)
	}
	return renameDir(src, dst)
}

const dirPermMask = fs.ModePerm | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky

// renameDir publishes src to dst, temporarily lifting src's owner rwx bits
// when a platform's rename(2) refuses moving a restrictive directory
// (macOS/APFS and BSD check write/search permission on a renamed directory
// to update ".."), then restoring the exact original mode on the moved
// directory inode via fchmod (or rolling back if restoration fails).
func renameDir(src, dst string) (bool, error) {
	return renameDirWith(src, dst, true, os.Rename)
}

// condemnDir moves a dirty or unreachable directory src to a temporary dst
// slated for immediate removal. When rename(2) refuses moving a restrictive
// directory, it grants owner write/search while clearing read bits (0o300)
// so concurrent read-only verifiers cannot list the condemned tree during
// the retry window, restores src's mode if the retry fails, and skips
// re-locking dst on success because dst is immediately removed.
func condemnDir(src, dst string) error {
	_, err := renameDirWith(src, dst, false, os.Rename)
	return err
}

func renameDirWith(src, dst string, restoreDst bool, renameFn func(oldpath, newpath string) error) (bool, error) {
	return renameDirHooks(src, dst, restoreDst, renameFn, func(f *os.File, m fs.FileMode) error {
		return f.Chmod(m)
	})
}

func renameDirHooks(
	src, dst string,
	restoreDst bool,
	renameFn func(oldpath, newpath string) error,
	fchmodFn func(*os.File, fs.FileMode) error,
) (bool, error) {
	err := renameFn(src, dst)
	if err == nil || runtime.GOOS == "windows" || !errors.Is(err, fs.ErrPermission) {
		return false, err
	}
	fi, serr := os.Lstat(src)
	if serr != nil || !fi.IsDir() {
		return false, err
	}
	origMode := fi.Mode() & dirPermMask
	if !restoreDst {
		if origMode&0o300 == 0o300 {
			return false, err
		}
		if cerr := os.Chmod(src, (origMode&^0o444)|0o300); cerr != nil {
			return false, err
		}
		if rerr := renameFn(src, dst); rerr != nil {
			_ = os.Chmod(src, origMode)
			return false, rerr
		}
		return false, nil
	}
	if origMode&0o700 == 0o700 {
		return false, err
	}
	if cerr := os.Chmod(src, origMode|0o700); cerr != nil {
		return false, err
	}
	f, oerr := os.Open(src)
	if oerr != nil {
		if cerr := os.Chmod(src, origMode); cerr != nil {
			return true, cerr
		}
		return false, err
	}
	defer f.Close()
	if rerr := renameFn(src, dst); rerr != nil {
		if cerr := fchmodFn(f, origMode); cerr != nil {
			return true, cerr
		}
		return false, rerr
	}
	if cerr := fchmodFn(f, origMode); cerr != nil {
		_ = renameFn(dst, src)
		return true, cerr
	}
	return false, nil
}
