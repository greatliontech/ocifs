//go:build unix

package store

import (
	"archive/tar"
	"context"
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
