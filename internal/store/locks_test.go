package store

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/greatliontech/oslock"
	"github.com/greatliontech/pando"

	"github.com/greatliontech/ocifs/internal/oci"
)

// assertLocksTierEmpty fails on any locks-tier entry: claim files
// retire with their rows and the soundness probe retires itself,
// each unlinking its file while held, on every platform
// (REQ-store-layout; store.md, held-lock liveness). A leftover means
// a claim or probe that never retired — a held one a leaked lock the
// sweep would judge live forever.
func assertLocksTierEmpty(t *testing.T, dir string) {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("locks tier unreadable: %v", err)
	}
	for _, e := range ents {
		t.Fatalf("residue in locks tier: %q", e.Name())
	}
}

// TestLocksTierCreatedAtInit pins the locks tier (REQ-store-layout):
// store initialization creates locks/ and the soundness probe
// retires its own file — at most a deferred probe leftover remains.
func TestLocksTierCreatedAtInit(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	assertLocksTierEmpty(t, filepath.Join(dir, "locks"))
}

// TestClaimLockPaths pins the claim-file naming (held-lock
// liveness): one file per claim under locks/, names as specced,
// kind prefixes injective.
func TestClaimLockPaths(t *testing.T) {
	s := &Store{path: "/store"}
	for want, got := range map[string]string{
		"/store/locks/mount-m1":              s.mountLockPath("m1"),
		"/store/locks/upper-u1":              s.upperLockPath("u1"),
		"/store/locks/op-op-x":               s.opLockPath("op-x"),
		"/store/locks/export-sha256-deadbee": s.exportLockPath(oci.Digest{Algorithm: "sha256", Hex: "deadbee"}),
		"/store/locks/ingest":                s.ingestLockPath(),
		"/store/locks":                       s.locksDir(),
	} {
		if got != filepath.FromSlash(want) {
			t.Fatalf("path %q, want %q", got, want)
		}
	}
}

// TestProbeSoundFilesystem pins the probe's pass arm on a real
// filesystem: soundness verified, probe file retired (at most a
// deferred leftover).
func TestProbeSoundFilesystem(t *testing.T) {
	dir := scratchDir(t)
	if err := probeLockingSoundness(dir); err != nil {
		t.Fatal(err)
	}
	assertLocksTierEmpty(t, dir)
}

// TestProbeRefusesGrantedSecondHolder pins the refusal arm
// (REQ-store-adopt): a filesystem that grants two holders is
// refused with ErrLockingUnsound. The broken filesystem is
// simulated faithfully — every acquisition returns a genuinely
// held lock, each on a distinct file, so no two ever conflict.
func TestProbeRefusesGrantedSecondHolder(t *testing.T) {
	backing := scratchDir(t)
	grant := func(string) (*oslock.Lock, error) {
		return oslock.TryAcquire(filepath.Join(backing, "second-holder"))
	}
	if err := probeLockingSoundnessWith(scratchDir(t), grant); !errors.Is(err, ErrLockingUnsound) {
		t.Fatalf("two-holder filesystem: %v, want ErrLockingUnsound", err)
	}
}

// TestProbeUndecidedSurfaces pins the probe's third arm: a second
// try that can neither hold nor observe contention surfaces its
// error — never a soundness verdict in either direction.
func TestProbeUndecidedSurfaces(t *testing.T) {
	const errWeird Error = "filesystem hiccup"
	try := func(string) (*oslock.Lock, error) { return nil, errWeird }
	dir := scratchDir(t)
	err := probeLockingSoundnessWith(dir, try)
	if !errors.Is(err, errWeird) {
		t.Fatalf("undecided probe: %v, want the underlying error", err)
	}
	if errors.Is(err, ErrLockingUnsound) {
		t.Fatal("undecided probe judged unsound")
	}
	var se *StoreError
	if !errors.As(err, &se) || se.Kind != StoreLockProbeIO {
		t.Fatalf("undecided probe StoreError = %+v (%v), want StoreLockProbeIO", se, err)
	}
	// The undecided arm disposes its probe lock like every other
	// arm — an undecided refusal must not accumulate held files
	// across retries.
	assertLocksTierEmpty(t, dir)

	// The first arm's failure carries its own StoreLockProbeIO error:
	// an unopenable locks directory exhausts the bounded open budget and surfaces there.
	err = probeLockingSoundnessWith(filepath.Join(scratchDir(t), "absent"), try)
	var firstSE *StoreError
	if !errors.As(err, &firstSE) || firstSE.Kind != StoreLockProbeIO || firstSE.Unwrap() == nil {
		t.Fatalf("first-arm failure = %v (%+v), want StoreLockProbeIO wrapping acquisition cause", err, firstSE)
	}
}

// TestProbeAcquireWaits pins the first position's primitive: the
// probe's first acquisition WAITS on a briefly held lock rather
// than misreading it — a bare try in that position would return
// ErrHeld immediately, refusing a healthy store over a transient.
func TestProbeAcquireWaits(t *testing.T) {
	p := filepath.Join(scratchDir(t), "claim")
	held, err := oslock.TryAcquire(p)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	t.Cleanup(func() { <-done })
	go func() {
		defer close(done)
		time.Sleep(100 * time.Millisecond)
		held.Close()
	}()
	start := time.Now()
	l, err := probeAcquire(p)
	if err != nil {
		t.Fatalf("probe acquisition did not wait out a transient holder: %v", err)
	}
	l.Retire()
	// A non-vacuous run waited for the release (~100ms); an instant
	// success means the holder was already gone before the
	// acquisition started and the wait was never exercised.
	if time.Since(start) < 50*time.Millisecond {
		t.Fatal("vacuous run: the holder released before the acquisition began")
	}
}

// TestInitRefusesUnsoundLocking pins the probe's wiring
// (REQ-store-adopt): a failing probe refuses store initialization
// outright. The refusal arm itself is unreachable on a working
// filesystem, so the probe is swapped at its seam.
func TestInitRefusesUnsoundLocking(t *testing.T) {
	orig := newStoreProbe
	newStoreProbe = func(string) error { return ErrLockingUnsound }
	defer func() { newStoreProbe = orig }()
	_, err := NewStore(Config{Path: scratchDir(t), PullPolicy: PullNever})
	if !errors.Is(err, ErrLockingUnsound) {
		t.Fatalf("unsound filesystem adopted: %v", err)
	}
}

// TestProbePathsUnique pins the uniqueness invariant
// deterministically: two probe runs never share a probe path, so
// concurrent openers cannot read each other's live probe as their
// own filesystem's verdict.
func TestProbePathsUnique(t *testing.T) {
	paths := map[string]bool{}
	recordRefuse := func(p string) (*oslock.Lock, error) {
		paths[p] = true
		return nil, fmt.Errorf("%w: test", oslock.ErrHeld)
	}
	dir := scratchDir(t)
	for i := 0; i < 2; i++ {
		if err := probeLockingSoundnessWith(dir, recordRefuse); err != nil {
			t.Fatal(err)
		}
	}
	if len(paths) != 2 {
		t.Fatalf("probe paths not unique per run: %v", paths)
	}
	// The sound arm retired both probe files on the way out.
	assertLocksTierEmpty(t, dir)
	for p := range paths {
		if !strings.HasPrefix(filepath.Base(p), "probe-") {
			t.Fatalf("probe path %q lacks the probe- prefix", p)
		}
	}
}

// TestLockTierSweep pins the locks/ disposal rule
// (REQ-store-gc-roots): unheld files with no surviving residue — a
// crashed registration's claim, a crashed opener's probe, a
// retired serve's upper file — retire at the sweep; a held file is
// untouched; a mount file whose row survives keeps its file (the
// reclamation deferral shape).
func TestLockTierSweep(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	ctx := context.Background()

	// Stranded, residue-free files: acquire-then-close leaves the
	// unheld file a crash or refused registration would.
	strandedExport := s.exportLockPath(oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("aa", 32)})
	heldExportPath := s.exportLockPath(oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("bb", 32)})
	for _, p := range []string{s.mountLockPath("gone"), s.upperLockPath("gone"), strandedExport, filepath.Join(s.locksDir(), "probe-stranded")} {
		l, err := oslock.TryAcquire(p)
		if err != nil {
			t.Fatal(err)
		}
		l.Close()
	}
	// A mount file whose ROW survives: the deferral shape — kept.
	img := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("f0", 32)}
	if err := s.bk.MountPut(ctx, "deferred", newMountRecord(img, "", "/d")); err != nil {
		t.Fatal(err)
	}
	if l, err := oslock.TryAcquire(s.mountLockPath("deferred")); err != nil {
		t.Fatal(err)
	} else {
		l.Close()
	}
	// A FOREIGN-version row's deferred file: the row exists but is
	// undecodable to this binary — existence, not decodability,
	// keeps the file.
	foreign := append([]byte{mountRecVersion + 1}, encodeMountRecord(MountRecord{})[1:]...)
	if err := s.bk.db.Update(ctx, func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksMounts)
		if err != nil {
			return err
		}
		return ks.Put([]byte("foreigndefer"), foreign)
	}); err != nil {
		t.Fatal(err)
	}
	if l, err := oslock.TryAcquire(s.mountLockPath("foreigndefer")); err != nil {
		t.Fatal(err)
	} else {
		l.Close()
	}
	// Held files: live, untouched.
	held, err := oslock.TryAcquire(s.mountLockPath("livehold"))
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	heldExport, err := oslock.TryAcquire(heldExportPath)
	if err != nil {
		t.Fatal(err)
	}
	defer heldExport.Close()

	s.sweepLockTier(ctx)

	for _, gone := range []string{s.mountLockPath("gone"), s.upperLockPath("gone"), strandedExport, filepath.Join(s.locksDir(), "probe-stranded")} {
		requireRetired(t, gone)
	}
	if _, err := os.Stat(s.mountLockPath("deferred")); err != nil {
		t.Fatalf("deferred mount's lock file swept despite surviving row: %v", err)
	}
	if _, err := os.Stat(s.mountLockPath("foreigndefer")); err != nil {
		t.Fatalf("foreign row's lock file swept despite surviving row: %v", err)
	}
	if _, err := os.Stat(s.mountLockPath("livehold")); err != nil {
		t.Fatalf("held lock file swept: %v", err)
	}
	if _, err := os.Stat(heldExportPath); err != nil {
		t.Fatalf("held export lock file swept: %v", err)
	}
}

// TestProbesDoNotCrossTrip exercises the uniqueness property
// end-to-end: concurrent openers probing one locks directory all
// pass.
func TestProbesDoNotCrossTrip(t *testing.T) {
	dir := scratchDir(t)
	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := range errs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = probeLockingSoundness(dir)
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("prober %d: %v", i, err)
		}
	}
}

// TestDeregisterHoldsClaimUntilRowGone pins DeregisterMount's
// ORDERING (REQ-store-mount-registry: row removed, THEN the lock
// file unlinked while held, then released): inside the window after
// the row deletion and before retirement the claim lock is still
// held, so a concurrent registration of the same id is refused.
// Retire-before-row-delete would let a fresh registrant win the id
// in that window and then lose ITS live row to the deregistration's
// late delete — a served mount silently unrooted. (The final state
// — both claim files gone — is pinned by
// TestRemovalRefusedWhileServed; this test owns the ordering.)
func TestDeregisterHoldsClaimUntilRowGone(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("ee", 32)}
	claim, err := s.RegisterMountRecordArbitrated(context.Background(), "clean", h, "", "/m", nil)
	if err != nil {
		t.Fatal(err)
	}
	windowChecked := false
	deregisterRowDeletedHook = func() {
		windowChecked = true
		c, err := s.RegisterMountRecordArbitrated(context.Background(), "clean", h, "", "/m", nil)
		if err == nil {
			c.release()
			t.Error("registration succeeded inside the deregistration window (claim already released)")
			return
		}
		// The refusal must be the HELD CLAIM specifically — any other
		// failure (a condemned consult, an I/O error) would pass a
		// vacuous version of this test while the ordering arm it
		// names goes unverified.
		var iue *InUseError
		if !errors.Is(err, ErrInUse) || !errors.As(err, &iue) || iue.Kind != InUseMountID || iue.Resource != "clean" {
			t.Errorf("in-window registration refused for the wrong reason: %v (%+v)", err, iue)
		}
	}
	t.Cleanup(func() { deregisterRowDeletedHook = nil })
	if err := s.DeregisterMount(context.Background(), "clean", claim); err != nil {
		t.Fatal(err)
	}
	if !windowChecked {
		t.Fatal("deregistration window never observed")
	}
	requireRetired(t, s.mountLockPath("clean"))
}

// requireRetired asserts a claim's lock file is retired: unlinked on
// every platform, the holder's own handle sharing deletion on
// windows (store.md, held-lock liveness).
func requireRetired(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retired lock file %s still named: stat err=%v", path, err)
	}
}

func TestClaimUpperRejectsInvalidIDs(t *testing.T) {
	outer := scratchDir(t)
	dir := filepath.Join(outer, "store")
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })

	escaped := filepath.Join(outer, "escaped-lock")
	for _, bad := range []string{
		"",
		".",
		"..",
		"a/b",
		`a\b`,
		"bad\x00id",
		"bad\nid",
		"a/../ingest",
		"a/../mount-foo",
		"a/../../escaped-lock",
	} {
		l, err := s.ClaimUpper(bad)
		if err == nil {
			l.Close()
			t.Fatalf("ClaimUpper(%q) succeeded, want single-path-element rejection", bad)
		}
		if !errors.Is(err, ErrInvalidUpperName) {
			t.Fatalf("ClaimUpper(%q) = %v, want ErrInvalidUpperName", bad, err)
		}
	}
	assertLocksTierEmpty(t, filepath.Join(dir, "locks"))
	if _, err := os.Stat(escaped); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("traversal created file outside store at %s: err=%v", escaped, err)
	}
}

func TestImageConfigFileDeepCopy(t *testing.T) {
	img := &Image{conf: &oci.ConfigFile{
		OS:           "linux",
		Architecture: "amd64",
		Config:       oci.RuntimeConfig{Entrypoint: []string{"/bin/plugin"}},
	}}
	got := img.ConfigFile()
	got.OS = "windows"
	got.Config.Entrypoint[0] = "/tampered"

	again := img.ConfigFile()
	if again.OS != "linux" || again.Config.Entrypoint[0] != "/bin/plugin" {
		t.Fatalf("ConfigFile() aliased internal state: %+v", again)
	}
	if (*Image)(nil).safeNilConfig() != nil {
		t.Fatal("nil config should return nil")
	}
}

func (i *Image) safeNilConfig() *oci.ConfigFile {
	var empty Image
	return empty.ConfigFile()
}

func TestClaimMountAndNewMountStateLivenessOrder(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })

	// Invalid IDs are rejected without creating lock files.
	for _, bad := range []string{".", "..", "a/b", `a\b`, "a/../ingest"} {
		if _, _, err := s.ClaimMount(bad); !errors.Is(err, ErrInvalidMountID) {
			t.Fatalf("ClaimMount(%q) = %v, want ErrInvalidMountID", bad, err)
		}
	}
	assertLocksTierEmpty(t, filepath.Join(dir, "locks"))

	// Claiming an ID, preparing its state dir, then rejecting a second
	// ClaimMount and an unclaimed NewMountState while held.
	id, lock, err := s.ClaimMount("m-held")
	if err != nil || id != "m-held" {
		t.Fatalf("ClaimMount(m-held) = %q, %v", id, err)
	}
	stateDir, _, err := s.NewMountStateClaimed(id)
	if err != nil {
		lock.Retire()
		t.Fatal(err)
	}
	var heldErr *InUseError
	if _, _, err := s.ClaimMount("m-held"); !errors.Is(err, ErrInUse) || !errors.As(err, &heldErr) || heldErr.Kind != InUseMountID || heldErr.Resource != "m-held" {
		lock.Retire()
		t.Fatalf("second ClaimMount(m-held) = %v (%+v), want InUseMountID", err, heldErr)
	}
	if _, _, err := s.NewMountState("m-held"); !errors.Is(err, ErrInUse) || !errors.As(err, &heldErr) || heldErr.Kind != InUseMountID || heldErr.Resource != "m-held" {
		lock.Retire()
		t.Fatalf("unclaimed NewMountState(m-held) while held = %v (%+v), want InUseMountID", err, heldErr)
	}
	_ = os.RemoveAll(stateDir)
	s.AbortMountClaim(context.Background(), id, lock)
	assertLocksTierEmpty(t, filepath.Join(dir, "locks"))
}

func TestContendedLocksPreserveContextErrUnderCancelAndTimeoutCause(t *testing.T) {
	const errCustomLockCancel Error = "custom lock cancel cause"

	reg := newTestRegistry()
	refStr := testHost + "/locks/cancelcause:v1"
	push(t, reg, refStr, makeImage(t, newRawLayer(t, tarBytes(t, tfile("f.txt", "ok")))))
	s, _ := newTestStore(t, PullIfNotPresent, reg)
	img, err := s.Image(context.Background(), refStr, nil)
	if err != nil {
		t.Fatal(err)
	}

	heldIngest, err := oslock.TryAcquire(s.ingestLockPath())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = heldIngest.Retire() }()

	heldExport, err := oslock.TryAcquire(s.exportLockPath(img.Hash()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = heldExport.Retire() }()

	causes := []error{
		errCustomLockCancel,
		nonComparableSliceStoreErr{msg: "noncomp-lock", items: []string{"a", "b"}},
		ErrNotFound,
		oci.ErrAuth,
		fs.ErrPermission,
	}

	for _, cause := range causes {
		runCancelCase := func(op func(context.Context) error) {
			t.Helper()
			ctx, cancel := context.WithCancelCause(context.Background())
			errCh := make(chan error, 1)
			go func() {
				errCh <- op(ctx)
			}()
			time.Sleep(15 * time.Millisecond)
			cancel(cause)
			got := <-errCh
			var se *StoreError
			if !errors.Is(got, context.Canceled) || errors.As(got, &se) {
				t.Fatalf("cancel(%T) = %T (%v), StoreError=%+v; want context.Canceled without StoreError", cause, got, got, se)
			}
		}
		runCancelCase(func(ctx context.Context) error {
			_, err := s.Collect(ctx, CollectOpts{Grace: -1})
			return err
		})
		runCancelCase(func(ctx context.Context) error {
			_, err := s.ExportVerified(ctx, img)
			return err
		})

		runTimeoutCase := func(op func(context.Context) error) {
			t.Helper()
			ctx, cancel := context.WithTimeoutCause(context.Background(), 15*time.Millisecond, cause)
			defer cancel()
			got := op(ctx)
			var se *StoreError
			if !errors.Is(got, context.DeadlineExceeded) || errors.As(got, &se) {
				t.Fatalf("timeout(%T) = %T (%v), StoreError=%+v; want context.DeadlineExceeded without StoreError", cause, got, got, se)
			}
		}
		runTimeoutCase(func(ctx context.Context) error {
			_, err := s.Collect(ctx, CollectOpts{Grace: -1})
			return err
		})
		runTimeoutCase(func(ctx context.Context) error {
			_, err := s.ExportVerified(ctx, img)
			return err
		})
	}
}
