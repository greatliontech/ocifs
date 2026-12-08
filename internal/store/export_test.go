//go:build linux

package store

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/greatliontech/ocifs/internal/export"
	"pgregory.net/rapid"
)

// exportFixture pushes an image whose layer exercises the fidelity
// surface the store path must not disturb: a setuid binary sharing
// CAS content with a plain file, and a subdirectory.
func exportFixture(t *testing.T, rt handlerTransport, refStr string) {
	t.Helper()
	l := newRawLayer(t, tarBytes(t,
		tdir("bin"),
		tarEntry{
			hdr:     tar.Header{Name: "bin/su", Typeflag: tar.TypeReg, Mode: 0o4755, Size: int64(len("shared bits"))},
			content: []byte("shared bits"),
		},
		tfile("copy", "shared bits"),
		tfile("plain", "other"),
	))
	push(t, rt, refStr, makeImage(t, l))
}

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

// TestExportCachedServedAsIs pins REQ-export-cache: the first export
// materializes under exports/<algo>/<hex> keyed by the served child
// digest, and a second export of the same digest returns the same
// tree without re-materialization — proven by a marker planted in
// the cached tree surviving the second call.
func TestExportCachedServedAsIs(t *testing.T) {
	reg := newTestRegistry()
	refStr := testHost + "/export/cache:v1"
	exportFixture(t, reg, refStr)

	s, dir := newTestStore(t, PullIfNotPresent, reg)
	img, err := s.Image(context.Background(), refStr, nil)
	if err != nil {
		t.Fatal(err)
	}
	path1, err := s.Export(t.Context(), img)
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(dir, "exports", img.Hash().Algorithm, img.Hash().Hex)
	if path1 != want {
		t.Fatalf("export path = %q, want digest-keyed %q", path1, want)
	}
	if b, err := os.ReadFile(filepath.Join(path1, "copy")); err != nil || string(b) != "shared bits" {
		t.Fatalf("exported content = %q, %v", b, err)
	}

	marker := filepath.Join(path1, "bin", ".cache-marker")
	if err := os.WriteFile(marker, []byte("m"), 0o644); err != nil {
		t.Fatal(err)
	}
	// A cached serve happens without re-materialization: with the
	// CAS damaged, only a serve that touches no blob can succeed.
	view, err := img.Unify()
	if err != nil {
		t.Fatal(err)
	}
	e, ok := view.Lookup("plain")
	if !ok {
		t.Fatal("fixture entry missing")
	}
	blob := s.BlobPath(e.Digest)
	if err := os.Rename(blob, blob+".away"); err != nil {
		t.Fatal(err)
	}
	defer os.Rename(blob+".away", blob)

	path2, err := s.Export(t.Context(), img)
	if err != nil {
		t.Fatalf("cached export touched the store: %v", err)
	}
	if path2 != path1 {
		t.Fatalf("second export path %q differs from first %q", path2, path1)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("second export re-materialized the cached tree: %v", err)
	}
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

// TestExportAtomicOnFailure pins REQ-export-atomic: an export
// interrupted by a damaged CAS leaves nothing at the final path —
// never a partial tree — and a later repaired attempt still succeeds.
func TestExportAtomicOnFailure(t *testing.T) {
	reg := newTestRegistry()
	refStr := testHost + "/export/atomic:v1"
	exportFixture(t, reg, refStr)

	s, dir := newTestStore(t, PullIfNotPresent, reg)
	img, err := s.Image(context.Background(), refStr, nil)
	if err != nil {
		t.Fatal(err)
	}
	view, err := img.Unify()
	if err != nil {
		t.Fatal(err)
	}
	e, ok := view.Lookup("plain")
	if !ok {
		t.Fatal("fixture entry missing")
	}
	blob := s.BlobPath(e.Digest)
	damaged := blob + ".away"
	if err := os.Rename(blob, damaged); err != nil {
		t.Fatal(err)
	}

	if _, err := s.Export(t.Context(), img); err == nil {
		t.Fatal("export succeeded with a damaged CAS")
	}
	final := filepath.Join(dir, "exports", img.Hash().Algorithm, img.Hash().Hex)
	if _, err := os.Stat(final); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("failed export left state at the final path: %v", err)
	}

	if err := os.Rename(damaged, blob); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Export(t.Context(), img); err != nil {
		t.Fatalf("repaired export failed: %v", err)
	}
	if b, err := os.ReadFile(filepath.Join(final, "plain")); err != nil || string(b) != "other" {
		t.Fatalf("repaired export content = %q, %v", b, err)
	}
}

// TestExportToCallerTarget pins the caller-supplied arm: an absent
// target is created atomically, and any existing target — empty or
// populated — refuses undisturbed (no-replace rename).
func TestExportToCallerTarget(t *testing.T) {
	reg := newTestRegistry()
	refStr := testHost + "/export/target:v1"
	exportFixture(t, reg, refStr)

	s, _ := newTestStore(t, PullIfNotPresent, reg)
	img, err := s.Image(context.Background(), refStr, nil)
	if err != nil {
		t.Fatal(err)
	}
	view, err := img.Unify()
	if err != nil {
		t.Fatal(err)
	}

	scratch := scratchDir(t)
	absent := filepath.Join(scratch, "fresh")
	if err := s.ExportTo(t.Context(), view, absent, img.Hash()); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(absent, "copy")); err != nil || string(b) != "shared bits" {
		t.Fatalf("caller-target content = %q, %v", b, err)
	}

	empty := filepath.Join(scratch, "empty")
	if err := os.Mkdir(empty, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := s.ExportTo(t.Context(), view, empty, img.Hash()); err == nil {
		t.Fatal("export replaced an existing (empty) target")
	}

	fileTarget := filepath.Join(scratch, "occupied")
	if err := os.WriteFile(fileTarget, []byte("caller data"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := s.ExportTo(t.Context(), view, fileTarget, img.Hash()); err == nil {
		t.Fatal("export replaced an existing file target")
	}
	if b, err := os.ReadFile(fileTarget); err != nil || string(b) != "caller data" {
		t.Fatalf("failed export disturbed the file target: %q, %v", b, err)
	}

	populated := filepath.Join(scratch, "populated")
	if err := os.MkdirAll(filepath.Join(populated, "keep"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := s.ExportTo(t.Context(), view, populated, img.Hash()); err == nil {
		t.Fatal("export replaced a populated target")
	}
	if _, err := os.Stat(filepath.Join(populated, "keep")); err != nil {
		t.Fatalf("failed export disturbed the populated target: %v", err)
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

// TestPropertyExportAtomicOnDamage pins REQ-export-atomic as a
// for-all over interruption points: whichever blob the damage
// removes, a failed export leaves nothing at the final path, and a
// repaired retry serves a complete tree.
func TestPropertyExportAtomicOnDamage(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		reg := newTestRegistry()
		refStr := testHost + "/export/atomicprop:v1"
		files := rapid.IntRange(1, 4).Draw(rt, "files")
		entries := []tarEntry{tdir("d")}
		names := make([]string, files)
		for i := 0; i < files; i++ {
			names[i] = fmt.Sprintf("d/f%d", i)
			entries = append(entries, tfile(names[i], fmt.Sprintf("content-%d", i)))
		}
		push(t, reg, refStr, makeImage(t, newRawLayer(t, tarBytes(t, entries...))))

		s, dir := newTestStore(t, PullIfNotPresent, reg)
		defer s.Close()
		img, err := s.Image(context.Background(), refStr, nil)
		if err != nil {
			rt.Fatal(err)
		}
		view, err := img.Unify()
		if err != nil {
			rt.Fatal(err)
		}
		victim := names[rapid.IntRange(0, files-1).Draw(rt, "victim")]
		e, ok := view.Lookup(victim)
		if !ok {
			rt.Fatalf("victim %q missing from view", victim)
		}
		blob := s.BlobPath(e.Digest)
		if err := os.Rename(blob, blob+".away"); err != nil {
			rt.Fatal(err)
		}

		if _, err := s.Export(t.Context(), img); err == nil {
			rt.Fatal("export succeeded with a damaged CAS")
		}
		final := filepath.Join(dir, "exports", img.Hash().Algorithm, img.Hash().Hex)
		if _, err := os.Stat(final); !errors.Is(err, fs.ErrNotExist) {
			rt.Fatalf("failed export observable at the final path: %v", err)
		}

		if err := os.Rename(blob+".away", blob); err != nil {
			rt.Fatal(err)
		}
		if _, err := s.Export(t.Context(), img); err != nil {
			rt.Fatalf("repaired export failed: %v", err)
		}
		for i, n := range names {
			b, err := os.ReadFile(filepath.Join(final, filepath.FromSlash(n)))
			if err != nil || string(b) != fmt.Sprintf("content-%d", i) {
				rt.Fatalf("entry %q = %q, %v", n, b, err)
			}
		}
	})
}

// TestExportCancelLeavesNoResidue pins REQ-export-cancel's cleanup
// clause at the store level: a context canceled during
// materialization aborts with the context's error, the final path
// never appears, and the temporary sibling is removed — for both
// the cached tier and a caller-supplied target.
func TestExportCancelLeavesNoResidue(t *testing.T) {
	reg := newTestRegistry()
	refStr := testHost + "/export/cancel:v1"
	exportFixture(t, reg, refStr)

	s, dir := newTestStore(t, PullIfNotPresent, reg)
	img, err := s.Image(context.Background(), refStr, nil)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Export(ctx, img); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled cached export: %v, want context.Canceled", err)
	}
	final := filepath.Join(dir, "exports", img.Hash().Algorithm, img.Hash().Hex)
	if _, err := os.Lstat(final); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("final path present after canceled export: %v", err)
	}
	tier := filepath.Join(dir, "exports", img.Hash().Algorithm)
	ents, err := os.ReadDir(tier)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	for _, e := range ents {
		t.Fatalf("residue in exports tier after canceled export: %s", e.Name())
	}

	view, err := img.Unify()
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "cancel-target")
	if err := s.ExportTo(ctx, view, target, img.Hash()); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled targeted export: %v, want context.Canceled", err)
	}
	if _, err := os.Lstat(target); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("target present after canceled export: %v", err)
	}
	parentEnts, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range parentEnts {
		if strings.HasPrefix(e.Name(), ".export-") {
			t.Fatalf("temporary residue after canceled export: %s", e.Name())
		}
	}
}

func TestExportVerifiedConcurrentDirtyRacePreservesWinner(t *testing.T) {
	reg := newTestRegistry()
	refStr := testHost + "/export/dirtyrace:v1"
	exportFixture(t, reg, refStr)

	s, dir := newTestStore(t, PullIfNotPresent, reg)
	img, err := s.Image(context.Background(), refStr, nil)
	if err != nil {
		t.Fatal(err)
	}
	view, err := img.Unify()
	if err != nil {
		t.Fatal(err)
	}

	final, err := s.ExportVerified(t.Context(), img)
	if err != nil {
		t.Fatal(err)
	}
	// Dirty the cached export, then race 8 concurrent ExportVerified callers.
	if err := os.WriteFile(filepath.Join(final, "plain"), []byte("tampered!"), 0o644); err != nil {
		t.Fatal(err)
	}

	const racers = 8
	start := make(chan struct{})
	errs := make(chan error, racers)
	var wg sync.WaitGroup
	for range racers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			out, err := s.ExportVerified(t.Context(), img)
			if err != nil {
				errs <- err
				return
			}
			// Verify the tree returned to this caller is actually present and readable.
			data, rerr := os.ReadFile(filepath.Join(out, "plain"))
			if rerr != nil {
				errs <- fmt.Errorf("read returned export: %w", rerr)
				return
			}
			if string(data) != "other" {
				errs <- fmt.Errorf("returned export plain = %q, want %q", data, "other")
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	root, err := os.OpenRoot(final)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := export.Verify(t.Context(), root, view); err != nil {
		t.Fatalf("final export failed Verify after concurrent dirty race: %v", err)
	}

	// Neither condemned temp directories nor per-digest export locks may linger.
	tierEnts, err := os.ReadDir(filepath.Dir(final))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range tierEnts {
		if strings.HasPrefix(e.Name(), ".export-") {
			t.Fatalf("leaked export temp %q", e.Name())
		}
	}
	lockEnts, err := os.ReadDir(filepath.Join(dir, "locks"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range lockEnts {
		if strings.HasPrefix(e.Name(), "export-") {
			t.Fatalf("leaked export lock file %q", e.Name())
		}
	}
}

func TestDecodeLayerCorruptStringMapCountRejectsWithoutAlloc(t *testing.T) {
	w := &binWriter{}
	w.byteVal(layerIdxVersion)
	w.u64(1) // 1 entry
	// Encode one minimal entry with an impossibly huge PAXRecords map count.
	w.byteVal(tar.TypeReg)
	w.str("a")
	w.str("")
	w.i64(0o644)
	w.i64(0)
	w.i64(0)
	w.str("")
	w.str("")
	w.i64(0)
	for range 6 {
		w.i64(0)
	}
	w.i64(0)
	w.i64(0)
	w.u64(1 << 60) // corrupt map count

	if _, err := decodeLayer(w.buf); !errors.Is(err, errBinTruncated) {
		t.Fatalf("decodeLayer(corrupt map count) = %v, want errBinTruncated", err)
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
