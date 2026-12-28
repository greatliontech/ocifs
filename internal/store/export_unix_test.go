//go:build unix

package store

import (
	"archive/tar"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// snapshotModes maps every file under root to its full mode.
func snapshotModes(t *testing.T, root string) map[string]fs.FileMode {
	t.Helper()
	out := map[string]fs.FileMode{}
	err := filepath.Walk(root, func(p string, fi fs.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		out[rel] = fi.Mode()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func sameModeMap(a, b map[string]fs.FileMode) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

// TestExportImmutableStore pins REQ-export-immutable: CAS bytes,
// modes, and link counts are identical around an export whose
// headers carry setuid bits — the hostile-header chmod must land on
// the exported copy, never the shared blob.
func TestExportImmutableStore(t *testing.T) {
	reg := newTestRegistry()
	refStr := testHost + "/export/immutable:v1"
	exportFixture(t, reg, refStr)

	s, dir := newTestStore(t, PullIfNotPresent, reg)
	img, err := s.Image(context.Background(), refStr, nil)
	if err != nil {
		t.Fatal(err)
	}
	blobs := filepath.Join(dir, "blobs")
	before := snapshotModes(t, blobs)

	out, err := s.Export(t.Context(), img)
	if err != nil {
		t.Fatal(err)
	}
	if !sameModeMap(before, snapshotModes(t, blobs)) {
		t.Fatal("export changed CAS modes or population")
	}
	// The suid file's CAS blob keeps link count 1: the export copied,
	// never linked (REQ-export-copy).
	view, err := img.Unify()
	if err != nil {
		t.Fatal(err)
	}
	e, ok := view.Lookup("bin/su")
	if !ok {
		t.Fatal("fixture entry missing")
	}
	var st syscall.Stat_t
	if err := syscall.Stat(s.BlobPath(e.Digest), &st); err != nil {
		t.Fatal(err)
	}
	if st.Nlink != 1 {
		t.Fatalf("CAS blob link count = %d after export, want 1", st.Nlink)
	}
	exp, _ := os.Stat(filepath.Join(out, "bin", "su"))
	blob, _ := os.Stat(s.BlobPath(e.Digest))
	if os.SameFile(exp, blob) {
		t.Fatal("exported file shares the CAS blob's inode")
	}
	if exp.Mode()&fs.ModeSetuid == 0 {
		t.Fatal("exported file lost its setuid bit")
	}
	if blob.Mode()&fs.ModeSetuid != 0 {
		t.Fatal("CAS blob gained the header's setuid bit")
	}
}

// TestExportOwnershipUnprivileged pins REQ-export-ownership: without
// privilege, foreign uid/gid headers do not fail the export and the
// tree belongs to the invoking user.
func TestExportOwnershipUnprivileged(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("privileged run: the unprivileged arm is the one under test")
	}
	reg := newTestRegistry()
	refStr := testHost + "/export/owner:v1"
	exportFixture(t, reg, refStr)

	s, _ := newTestStore(t, PullIfNotPresent, reg)
	img, err := s.Image(context.Background(), refStr, nil)
	if err != nil {
		t.Fatal(err)
	}
	out, err := s.Export(t.Context(), img)
	if err != nil {
		t.Fatalf("unprivileged export failed: %v", err)
	}
	var st syscall.Stat_t
	if err := syscall.Stat(filepath.Join(out, "bin", "su"), &st); err != nil {
		t.Fatal(err)
	}
	if int(st.Uid) != os.Getuid() {
		t.Fatalf("exported file uid = %d, want the invoking user %d", st.Uid, os.Getuid())
	}
}

func TestExportVerifiedCachesRestrictiveModesInPlace(t *testing.T) {
	reg := newTestRegistry()
	l := newRawLayer(t, tarBytes(t,
		tarEntry{hdr: tar.Header{Name: ".", Typeflag: tar.TypeDir, Mode: 0o000}},
		tarEntry{hdr: tar.Header{Name: "!dir", Typeflag: tar.TypeDir, Mode: 0o750}},
		tarEntry{hdr: tar.Header{Name: "!dir/early", Typeflag: tar.TypeReg, Mode: 0o644, Size: 5}, content: []byte("early")},
		tarEntry{hdr: tar.Header{Name: "etc", Typeflag: tar.TypeDir, Mode: 0o755}},
		tarEntry{hdr: tar.Header{Name: "etc/shadow", Typeflag: tar.TypeReg, Mode: 0o000, Size: 6}, content: []byte("secret")},
		tarEntry{hdr: tar.Header{Name: "rodir", Typeflag: tar.TypeDir, Mode: 0o400}},
		tarEntry{hdr: tar.Header{Name: "rodir/inside", Typeflag: tar.TypeReg, Mode: 0o644, Size: 6}, content: []byte("inside")},
		tarEntry{hdr: tar.Header{Name: "vault", Typeflag: tar.TypeDir, Mode: 0o111}},
		tarEntry{hdr: tar.Header{Name: "vault/key", Typeflag: tar.TypeReg, Mode: 0o000, Size: 7}, content: []byte("keydata")},
	))
	ref := testHost + "/export/restrictive:v1"
	push(t, reg, ref, makeImage(t, l))
	s, _ := newTestStore(t, PullIfNotPresent, reg)
	img, err := s.Image(t.Context(), ref, nil)
	if err != nil {
		t.Fatal(err)
	}
	p1, err := s.ExportVerified(t.Context(), img)
	if err != nil {
		t.Fatalf("first ExportVerified: %v", err)
	}
	fi1, err := os.Stat(p1)
	if err != nil {
		t.Fatal(err)
	}
	if fi1.Mode().Perm() != 0o000 {
		t.Fatalf("root perm = %o, want 0000", fi1.Mode().Perm())
	}
	p2, err := s.ExportVerified(t.Context(), img)
	if err != nil {
		t.Fatalf("second ExportVerified: %v", err)
	}
	fi2, err := os.Stat(p2)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(fi1, fi2) {
		t.Fatal("second ExportVerified re-materialized a pristine 0000/0111/0400 cached export")
	}
	if fi2.Mode().Perm() != 0o000 {
		t.Fatalf("root perm after second ExportVerified = %o, want 0000", fi2.Mode().Perm())
	}
	// Restore root temporarily to inspect child modes, then put back 0000.
	if err := os.Chmod(p2, 0o500); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(p2, 0o700) }()
	if fi, err := os.Lstat(filepath.Join(p2, "etc", "shadow")); err != nil || fi.Mode().Perm() != 0o000 {
		t.Fatalf("etc/shadow perm = %v (%v), want 0000", fi, err)
	}
	if fi, err := os.Lstat(filepath.Join(p2, "rodir")); err != nil || fi.Mode().Perm() != 0o400 {
		t.Fatalf("rodir perm = %v (%v), want 0400", fi, err)
	}
	if fi, err := os.Lstat(filepath.Join(p2, "vault")); err != nil || fi.Mode().Perm() != 0o111 {
		t.Fatalf("vault perm = %v (%v), want 0111", fi, err)
	}

	// A readable-but-non-searchable root (0400) lets os.OpenRoot succeed while
	// failing root.Lstat(".") unless lifted before OpenRoot; ExportVerified
	// must cache and serve it in place too.
	lRO := newRawLayer(t, tarBytes(t,
		tarEntry{hdr: tar.Header{Name: ".", Typeflag: tar.TypeDir, Mode: 0o400}},
		tarEntry{hdr: tar.Header{Name: "f", Typeflag: tar.TypeReg, Mode: 0o644, Size: 2}, content: []byte("ok")},
	))
	refRO := testHost + "/export/root-0400:v1"
	push(t, reg, refRO, makeImage(t, lRO))
	imgRO, err := s.Image(t.Context(), refRO, nil)
	if err != nil {
		t.Fatal(err)
	}
	rp1, err := s.ExportVerified(t.Context(), imgRO)
	if err != nil {
		t.Fatalf("first ExportVerified(0400 root): %v", err)
	}
	defer func() { _ = os.Chmod(rp1, 0o700) }()
	rfi1, err := os.Stat(rp1)
	if err != nil || rfi1.Mode().Perm() != 0o400 {
		t.Fatalf("0400 root stat = %v (%v), want 0400", rfi1, err)
	}
	rp2, err := s.ExportVerified(t.Context(), imgRO)
	if err != nil {
		t.Fatalf("second ExportVerified(0400 root): %v", err)
	}
	rfi2, err := os.Stat(rp2)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(rfi1, rfi2) || rfi2.Mode().Perm() != 0o400 {
		t.Fatalf("second ExportVerified(0400 root) re-materialized or altered mode: same=%v mode=%o", os.SameFile(rfi1, rfi2), rfi2.Mode().Perm())
	}

	// An image without an explicit "." entry whose cached root was tampered to
	// 0000 must NOT be lifted and served as pristine; ExportVerified must heal
	// it (when unprivileged, where OpenRoot fails EACCES on 0000).
	if os.Geteuid() != 0 {
		l2 := newRawLayer(t, tarBytes(t, tfile("plain", "ok")))
		ref2 := testHost + "/export/tampered-root:v1"
		push(t, reg, ref2, makeImage(t, l2))
		img2, err := s.Image(t.Context(), ref2, nil)
		if err != nil {
			t.Fatal(err)
		}
		tp1, err := s.ExportVerified(t.Context(), img2)
		if err != nil {
			t.Fatal(err)
		}
		tfi1, err := os.Stat(tp1)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(tp1, 0o000); err != nil {
			t.Fatal(err)
		}
		tp2, err := s.ExportVerified(t.Context(), img2)
		if err != nil {
			t.Fatalf("ExportVerified on tampered 0000 root: %v", err)
		}
		tfi2, err := os.Stat(tp2)
		if err != nil {
			t.Fatal(err)
		}
		if os.SameFile(tfi1, tfi2) || tfi2.Mode().Perm()&0o500 != 0o500 {
			t.Fatalf("tampered 0000 root without '.' entry was not healed: same=%v mode=%o", os.SameFile(tfi1, tfi2), tfi2.Mode().Perm())
		}
	}
}

func TestRenameDirLiftsAndRestoresRestrictiveMode(t *testing.T) {
	for _, mode := range []fs.FileMode{0o000, 0o400, 0o555, 0o555 | fs.ModeSticky} {
		t.Run("publish/"+mode.String(), func(t *testing.T) {
			parent := scratchDir(t)
			src := filepath.Join(parent, "src")
			dst := filepath.Join(parent, "dst")
			if err := os.Mkdir(src, 0o755); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = os.Chmod(src, 0o700)
				_ = os.Chmod(dst, 0o700)
			})
			if err := os.Chmod(src, mode); err != nil {
				t.Fatal(err)
			}

			// Simulate BSD/macOS rename(2) refusing a directory whose owner
			// lacks rwx permission and succeeding once lifted.
			calls := 0
			_, err := renameDirWith(src, dst, true, func(oldpath, newpath string) error {
				calls++
				fi, serr := os.Lstat(oldpath)
				if serr != nil {
					return serr
				}
				if fi.Mode().Perm()&0o700 != 0o700 {
					return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: syscall.EACCES}
				}
				return os.Rename(oldpath, newpath)
			})
			if err != nil {
				t.Fatalf("renameDirWith(%o): %v", mode, err)
			}
			if calls != 2 {
				t.Fatalf("rename calls = %d, want 2", calls)
			}
			fi, err := os.Lstat(dst)
			if err != nil {
				t.Fatal(err)
			}
			if got := fi.Mode() & dirPermMask; got != mode {
				t.Fatalf("dst mode = %v (%o), want %v (%o)", got, got, mode, mode)
			}
		})
	}

	t.Run("publish restores src mode when lifted retry fails", func(t *testing.T) {
		parent := scratchDir(t)
		src := filepath.Join(parent, "src")
		dst := filepath.Join(parent, "dst")
		if err := os.Mkdir(src, 0o755); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(src, 0o700) })
		orig := fs.FileMode(0o000 | fs.ModeSticky)
		if err := os.Chmod(src, orig); err != nil {
			t.Fatal(err)
		}
		calls := 0
		var seenRetryMode fs.FileMode
		_, err := renameDirWith(src, dst, true, func(oldpath, newpath string) error {
			calls++
			if calls == 1 {
				return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: syscall.EACCES}
			}
			fi, serr := os.Lstat(oldpath)
			if serr != nil {
				return serr
			}
			seenRetryMode = fi.Mode().Perm()
			return fs.ErrExist
		})
		if !errors.Is(err, fs.ErrExist) {
			t.Fatalf("err = %v, want fs.ErrExist", err)
		}
		if seenRetryMode&0o700 != 0o700 {
			t.Fatalf("retry mode = %o, want owner rwx lifted", seenRetryMode)
		}
		fi, serr := os.Lstat(src)
		if serr != nil {
			t.Fatal(serr)
		}
		if got := fi.Mode() & dirPermMask; got != orig {
			t.Fatalf("src mode after failed retry = %v (%o), want %v (%o)", got, got, orig, orig)
		}
	})

	t.Run("publish reports restoreFailed when fchmod fails after failed retry", func(t *testing.T) {
		parent := scratchDir(t)
		src := filepath.Join(parent, "src")
		dst := filepath.Join(parent, "dst")
		if err := os.Mkdir(src, 0o755); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(src, 0o700) })
		if err := os.Chmod(src, 0o000); err != nil {
			t.Fatal(err)
		}
		calls := 0
		const errInjectedFchmodRetry Error = "injected fchmod failure on retry error"
		restoreFailed, err := renameDirHooks(src, dst, true, func(oldpath, newpath string) error {
			calls++
			if calls == 1 {
				return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: syscall.EACCES}
			}
			return fs.ErrExist
		}, func(*os.File, fs.FileMode) error {
			return errInjectedFchmodRetry
		})
		if !restoreFailed || !errors.Is(err, errInjectedFchmodRetry) {
			t.Fatalf("restoreFailed=%v err=%v, want true + injected error", restoreFailed, err)
		}
	})

	t.Run("publish rolls back dst and reports restoreFailed when fchmod fails", func(t *testing.T) {
		parent := scratchDir(t)
		src := filepath.Join(parent, "src")
		dst := filepath.Join(parent, "dst")
		if err := os.Mkdir(src, 0o755); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = os.Chmod(src, 0o700)
			_ = os.Chmod(dst, 0o700)
		})
		if err := os.Chmod(src, 0o000); err != nil {
			t.Fatal(err)
		}
		calls := 0
		const errInjectedFchmod Error = "injected fchmod failure"
		restoreFailed, err := renameDirHooks(src, dst, true, func(oldpath, newpath string) error {
			calls++
			if calls == 1 {
				return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: syscall.EACCES}
			}
			return os.Rename(oldpath, newpath)
		}, func(*os.File, fs.FileMode) error {
			return errInjectedFchmod
		})
		if !restoreFailed || !errors.Is(err, errInjectedFchmod) {
			t.Fatalf("restoreFailed=%v err=%v, want true + injected error", restoreFailed, err)
		}
		if _, serr := os.Lstat(dst); !errors.Is(serr, fs.ErrNotExist) {
			t.Fatalf("dst survived rollback after fchmod failure: %v", serr)
		}
		if _, serr := os.Lstat(src); serr != nil {
			t.Fatalf("src missing after rollback: %v", serr)
		}
	})

	t.Run("ExportVerified and Export do not swallow restoreFailed", func(t *testing.T) {
		for _, tc := range []struct {
			name          string
			verified      bool
			rollbackFails bool
		}{
			{name: "export-rollback-ok", verified: false, rollbackFails: false},
			{name: "export-rollback-fails", verified: false, rollbackFails: true},
			{name: "export-verified-rollback-ok", verified: true, rollbackFails: false},
			{name: "export-verified-rollback-fails", verified: true, rollbackFails: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				reg := newTestRegistry()
				l := newRawLayer(t, tarBytes(t,
					tarEntry{hdr: tar.Header{Name: ".", Typeflag: tar.TypeDir, Mode: 0o000}},
					tarEntry{hdr: tar.Header{Name: "f", Typeflag: tar.TypeReg, Mode: 0o644, Size: 2}, content: []byte("ok")},
				))
				ref := testHost + "/export/restore-err-" + tc.name + ":v1"
				push(t, reg, ref, makeImage(t, l))
				s, dir := newTestStore(t, PullIfNotPresent, reg)
				const errInjectedFchmod Error = "injected fchmod failure"
				s.publishDirFn = func(src, dst string) (bool, error) {
					calls := 0
					return renameDirHooks(src, dst, true, func(oldpath, newpath string) error {
						calls++
						if calls == 1 {
							return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: syscall.EACCES}
						}
						if calls >= 3 && tc.rollbackFails {
							return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: syscall.EIO}
						}
						return os.Rename(oldpath, newpath)
					}, func(*os.File, fs.FileMode) error {
						return errInjectedFchmod
					})
				}
				img, err := s.Image(t.Context(), ref, nil)
				if err != nil {
					t.Fatal(err)
				}
				var out string
				if tc.verified {
					out, err = s.ExportVerified(t.Context(), img)
				} else {
					out, err = s.Export(t.Context(), img)
				}
				if !errors.Is(err, errInjectedFchmod) {
					t.Fatalf("%s err = %v (out=%q), want injected fchmod error", tc.name, err, out)
				}
				final := filepath.Join(dir, "exports", img.Hash().Algorithm, img.Hash().Hex)
				fi, serr := os.Lstat(final)
				if tc.rollbackFails {
					if serr != nil || fi.Mode().Perm()&0o700 != 0o700 {
						t.Fatalf("%s expected lifted final on disk after failed rollback: fi=%v err=%v", tc.name, fi, serr)
					}
				} else if !errors.Is(serr, fs.ErrNotExist) {
					t.Fatalf("%s left final published after rollback: %v", tc.name, serr)
				}
			})
		}
	})

	t.Run("condemn strips read bits during retry and does not relock dst", func(t *testing.T) {
		parent := scratchDir(t)
		src := filepath.Join(parent, "src")
		dst := filepath.Join(parent, "dst")
		if err := os.Mkdir(src, 0o755); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = os.Chmod(src, 0o700)
			_ = os.Chmod(dst, 0o700)
		})
		if err := os.Chmod(src, 0o555); err != nil {
			t.Fatal(err)
		}
		calls := 0
		var seenRetryMode fs.FileMode
		_, err := renameDirWith(src, dst, false, func(oldpath, newpath string) error {
			calls++
			fi, serr := os.Lstat(oldpath)
			if serr != nil {
				return serr
			}
			if fi.Mode().Perm()&0o300 != 0o300 {
				return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: syscall.EACCES}
			}
			seenRetryMode = fi.Mode().Perm()
			return os.Rename(oldpath, newpath)
		})
		if err != nil {
			t.Fatalf("condemn renameDirWith: %v", err)
		}
		if calls != 2 {
			t.Fatalf("rename calls = %d, want 2", calls)
		}
		if seenRetryMode&0o444 != 0 || seenRetryMode&0o300 != 0o300 {
			t.Fatalf("retry mode = %o, want no read bits and owner wx", seenRetryMode)
		}
		fi, err := os.Lstat(dst)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm()&0o300 != 0o300 {
			t.Fatalf("condemned dst mode = %o, want owner wx retained for removal", fi.Mode().Perm())
		}
	})

	t.Run("condemn restores src mode when retry fails", func(t *testing.T) {
		parent := scratchDir(t)
		src := filepath.Join(parent, "src")
		dst := filepath.Join(parent, "dst")
		if err := os.Mkdir(src, 0o755); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(src, 0o700) })
		orig := fs.FileMode(0o555 | fs.ModeSticky)
		if err := os.Chmod(src, orig); err != nil {
			t.Fatal(err)
		}
		calls := 0
		var seenRetryMode fs.FileMode
		_, err := renameDirWith(src, dst, false, func(oldpath, newpath string) error {
			calls++
			if calls == 1 {
				return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: syscall.EACCES}
			}
			fi, serr := os.Lstat(oldpath)
			if serr != nil {
				return serr
			}
			seenRetryMode = fi.Mode().Perm()
			return fs.ErrExist
		})
		if !errors.Is(err, fs.ErrExist) {
			t.Fatalf("err = %v, want fs.ErrExist", err)
		}
		if seenRetryMode&0o444 != 0 || seenRetryMode&0o300 != 0o300 {
			t.Fatalf("retry mode = %o, want no read bits and owner wx", seenRetryMode)
		}
		fi, serr := os.Lstat(src)
		if serr != nil {
			t.Fatal(serr)
		}
		if got := fi.Mode() & dirPermMask; got != orig {
			t.Fatalf("src mode after failed condemn retry = %v (%o), want %v (%o)", got, got, orig, orig)
		}
	})

	t.Run("does not follow symlink to restrictive dir", func(t *testing.T) {
		parent := scratchDir(t)
		target := filepath.Join(parent, "target")
		link := filepath.Join(parent, "link")
		dst := filepath.Join(parent, "dst")
		if err := os.Mkdir(target, 0o755); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(target, 0o700) })
		if err := os.Chmod(target, 0o000); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		calls := 0
		_, err := renameDirWith(link, dst, true, func(oldpath, newpath string) error {
			calls++
			return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: syscall.EACCES}
		})
		if !errors.Is(err, fs.ErrPermission) {
			t.Fatalf("err = %v, want fs.ErrPermission", err)
		}
		if calls != 1 {
			t.Fatalf("rename calls = %d, want 1", calls)
		}
		fi, serr := os.Lstat(target)
		if serr != nil {
			t.Fatal(serr)
		}
		if fi.Mode().Perm() != 0o000 {
			t.Fatalf("symlink target mode mutated to %o, want 0000", fi.Mode().Perm())
		}
	})

	t.Run("does not retry when src already has required bits", func(t *testing.T) {
		for _, tc := range []struct {
			restoreDst bool
			mode       fs.FileMode
		}{
			{restoreDst: true, mode: 0o755},
			{restoreDst: false, mode: 0o755},
			{restoreDst: false, mode: 0o300},
		} {
			parent := scratchDir(t)
			src := filepath.Join(parent, "src")
			dst := filepath.Join(parent, "dst")
			if err := os.Mkdir(src, 0o755); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(src, 0o700) })
			if err := os.Chmod(src, tc.mode); err != nil {
				t.Fatal(err)
			}
			calls := 0
			_, err := renameDirWith(src, dst, tc.restoreDst, func(oldpath, newpath string) error {
				calls++
				return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: syscall.EACCES}
			})
			if !errors.Is(err, fs.ErrPermission) {
				t.Fatalf("restoreDst=%v mode=%o err = %v, want fs.ErrPermission", tc.restoreDst, tc.mode, err)
			}
			if calls != 1 {
				t.Fatalf("restoreDst=%v mode=%o rename calls = %d, want 1", tc.restoreDst, tc.mode, calls)
			}
		}
	})

	t.Run("GC collects a 0000-root cached export", func(t *testing.T) {
		reg := newTestRegistry()
		l := newRawLayer(t, tarBytes(t,
			tarEntry{hdr: tar.Header{Name: ".", Typeflag: tar.TypeDir, Mode: 0o000}},
			tarEntry{hdr: tar.Header{Name: "f", Typeflag: tar.TypeReg, Mode: 0o644, Size: 2}, content: []byte("ok")},
		))
		ref := testHost + "/export/gc-0000:v1"
		push(t, reg, ref, makeImage(t, l))
		s, _ := newTestStore(t, PullIfNotPresent, reg)
		img, err := s.Image(t.Context(), ref, nil)
		if err != nil {
			t.Fatal(err)
		}
		out, err := s.ExportVerified(t.Context(), img)
		if err != nil {
			t.Fatalf("ExportVerified: %v", err)
		}
		if _, err := s.RemoveAll(t.Context()); err != nil {
			t.Fatalf("RemoveAll: %v", err)
		}
		res, err := s.Collect(t.Context(), CollectOpts{Grace: -1})
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if len(res.Deferred) != 0 {
			t.Fatalf("Collect deferred items on 0000-root export: %v", res.Deferred)
		}
		if _, err := os.Lstat(out); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("exported 0000 root still exists after Collect: %v", err)
		}
	})
}
