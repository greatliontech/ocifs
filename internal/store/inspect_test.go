package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/greatliontech/oslock"
	"github.com/greatliontech/pando"
	"pgregory.net/rapid"

	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/projection"
)

// cancelAfterPollsContext wraps a real context.WithCancel and triggers cancel()
// monotonically once Err() has been polled more than allowNil times, testing
// cancellation arriving right after a short DB read transaction and before
// out-of-transaction filesystem/lock probes without sleeps or races.
type cancelAfterPollsContext struct {
	context.Context
	cancel   context.CancelFunc
	allowNil int32
	polls    atomic.Int32
}

func newCancelAfterPollsContext(allowNil int32) (*cancelAfterPollsContext, context.CancelFunc) {
	base, cancel := context.WithCancel(context.Background())
	return &cancelAfterPollsContext{
		Context:  base,
		cancel:   cancel,
		allowNil: allowNil,
	}, cancel
}

func (c *cancelAfterPollsContext) Err() error {
	if c.polls.Add(1) > c.allowNil {
		c.cancel()
	}
	return c.Context.Err()
}

func putRawRow(t *testing.T, s *Store, keyspace string, k, v []byte) {
	t.Helper()
	err := s.bk.db.Update(context.Background(), func(tx *pando.Tx) error {
		ks, err := tx.Tree(keyspace)
		if err != nil {
			return err
		}
		return ks.Put(k, v)
	})
	if err != nil {
		t.Fatalf("putRawRow(%s, %q): %v", keyspace, k, err)
	}
}

func writeRawOCIBlob(t *testing.T, s *Store, raw []byte) oci.Digest {
	t.Helper()
	h := oci.SHA256Bytes(raw)
	err := s.writeOCIBlob(h, func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(raw)), nil
	})
	if err != nil {
		t.Fatalf("writeOCIBlob(%s): %v", h, err)
	}
	return h
}

func TestInspectErrorStrings(t *testing.T) {
	cases := []struct {
		err  Error
		want string
	}{
		{ErrNilStore, "ocifs: nil OCIFS store"},
		{ErrInvalidMountID, "ocifs: mount id is not a single path element"},
		{ErrInvalidUpperName, "ocifs: upper name is not a single path element"},
		{ErrMountNotFound, "ocifs: mount record not found"},
		{ErrCorruptBookkeeping, "ocifs: corrupt bookkeeping record"},
	}
	for _, tc := range cases {
		if got := tc.err.Error(); got != tc.want {
			t.Fatalf("%v.Error() = %q, want %q", tc.err, got, tc.want)
		}
	}

	h1 := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("aa", 32)}
	h2 := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("bb", 32)}
	ube := &UpperBaseError{Name: "work", Recorded: h1, Base: h2}
	wantUBE := `upper "work" is bound to base ` + h1.String() + `; refusing base ` + h2.String() + ` — a whiteout set produced over one base applied to another materializes a tree nobody wrote`
	if got := ube.Error(); got != wantUBE {
		t.Fatalf("UpperBaseError.Error() = %q, want %q", got, wantUBE)
	}
}

func TestClaimHeldReadOnlyProbeEdgeCases(t *testing.T) {
	s, dir := newTestStore(t, PullNever, nil)
	locksDir := filepath.Join(dir, "locks")

	// Empty path is conservatively treated as undecided (held).
	if !claimHeld("") {
		t.Fatal("claimHeld(\"\") = false, want conservative true")
	}

	// Absent paths (direct, mountClaimHeld, upperClaimHeld) return false and create zero files.
	absentPath := filepath.Join(locksDir, "absent-claim")
	if claimHeld(absentPath) || s.mountClaimHeld("absent-m") || s.upperClaimHeld("absent-u") {
		t.Fatal("claimHeld(absent) = true, want false")
	}
	assertLocksTierEmpty(t, locksDir)

	// ENOTDIR path (regular file as parent directory component) returns false.
	regParent := filepath.Join(scratchDir(t), "reg-parent")
	if err := os.WriteFile(regParent, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if claimHeld(filepath.Join(regParent, "child")) {
		t.Fatal("claimHeld(ENOTDIR) = true, want false")
	}

	// Exclusively held oslock claim returns true.
	heldPath := filepath.Join(locksDir, "held-claim")
	heldLock, err := oslock.TryAcquire(heldPath)
	if err != nil {
		t.Fatal(err)
	}
	if !claimHeld(heldPath) {
		heldLock.Retire()
		t.Fatal("claimHeld(held) = false, want true")
	}
	heldLock.Retire()
	assertLocksTierEmpty(t, locksDir)

	// Unheld existing regular file returns false and preserves the exact inode.
	probeDir := scratchDir(t)
	unheldPath := filepath.Join(probeDir, "unheld-claim")
	stranded, err := oslock.TryAcquire(unheldPath)
	if err != nil {
		t.Fatal(err)
	}
	stranded.Close()
	fiBefore, err := os.Stat(unheldPath)
	if err != nil {
		t.Fatal(err)
	}
	if claimHeld(unheldPath) {
		t.Fatal("claimHeld(unheld existing file) = true, want false")
	}
	fiAfter, err := os.Stat(unheldPath)
	if err != nil || !os.SameFile(fiBefore, fiAfter) {
		t.Fatalf("claimHeld altered or unlinked unheld file: err=%v", err)
	}

	// Directory occupying claim path returns conservative true.
	dirClaim := filepath.Join(probeDir, "dir-claim")
	if err := os.Mkdir(dirClaim, 0o755); err != nil {
		t.Fatal(err)
	}
	if !claimHeld(dirClaim) {
		t.Fatal("claimHeld(directory) = false, want conservative true")
	}

	// Symlinks (pointing to unheld file and dangling) return conservative true.
	symToUnheld := filepath.Join(probeDir, "sym-unheld")
	if err := os.Symlink(unheldPath, symToUnheld); err == nil {
		if !claimHeld(symToUnheld) {
			t.Fatal("claimHeld(symlink to unheld) = false, want conservative true")
		}
	}
	symDangling := filepath.Join(probeDir, "sym-dangling")
	if err := os.Symlink(filepath.Join(probeDir, "missing-target"), symDangling); err == nil {
		if !claimHeld(symDangling) {
			t.Fatal("claimHeld(dangling symlink) = false, want conservative true")
		}
	}

	// Unreadable regular file (Lstat succeeds, OpenFile fails EACCES) returns conservative true.
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		noReadPath := filepath.Join(probeDir, "noread-claim")
		if err := os.WriteFile(noReadPath, nil, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(noReadPath, 0o600) })
		if !claimHeld(noReadPath) {
			t.Fatal("claimHeld(0000 regular file) = false, want conservative true")
		}
	}

	// Concurrent TryAcquire+Retire churn vs concurrent claimHeld probers leaves
	// zero lock files behind once holders finish.
	churnPath := filepath.Join(locksDir, "churn-claim")
	var writersWG, probersWG sync.WaitGroup
	stopProbers := make(chan struct{})
	for range 4 {
		probersWG.Add(1)
		go func() {
			defer probersWG.Done()
			for {
				select {
				case <-stopProbers:
					return
				default:
					_ = claimHeldWith(churnPath, s.claimProbeMutex(churnPath))
				}
			}
		}()
	}
	for range 4 {
		writersWG.Add(1)
		go func() {
			defer writersWG.Done()
			for range 60 {
				l, err := s.tryAcquireClaim(churnPath)
				if err == nil {
					_ = l.Retire()
				}
			}
		}()
	}
	writersWG.Wait()
	close(stopProbers)
	probersWG.Wait()
	if claimHeld(churnPath) {
		t.Fatal("claimHeld(churnPath) after all Retire() = true, want false")
	}
	assertLocksTierEmpty(t, locksDir)

	// Gapless locked inode handoff: pre-lock nextTmp with LOCK_EX, atomically
	// rename nextTmp over handoffPath while prevLock still holds LOCK_EX, then
	// close prevLock. At every instant handoffPath names an exclusively locked
	// inode, so claimHeld(handoffPath) MUST always return true (proving post-lock
	// os.SameFile verification catches stale pre-rename fds).
	if runtime.GOOS != "windows" {
		handoffPath := filepath.Join(probeDir, "handoff-claim")
		prevLock, err := oslock.TryAcquire(handoffPath)
		if err != nil {
			t.Fatal(err)
		}
		stopHandoff := make(chan struct{})
		var handoffProbers sync.WaitGroup
		var falseDead atomic.Bool
		for range 4 {
			handoffProbers.Add(1)
			go func() {
				defer handoffProbers.Done()
				for {
					select {
					case <-stopHandoff:
						return
					default:
						if !claimHeld(handoffPath) {
							falseDead.Store(true)
							return
						}
					}
				}
			}()
		}
		tmpPath := filepath.Join(probeDir, "handoff-next")
		for range 400 {
			nextLock, nerr := oslock.TryAcquire(tmpPath)
			if nerr != nil {
				prevLock.Close()
				t.Fatal(nerr)
			}
			if rerr := os.Rename(tmpPath, handoffPath); rerr != nil {
				nextLock.Retire()
				prevLock.Close()
				t.Fatal(rerr)
			}
			prevLock.Close()
			prevLock = nextLock
			runtime.Gosched()
		}
		close(stopHandoff)
		handoffProbers.Wait()
		_ = os.Remove(handoffPath)
		prevLock.Close()
		if falseDead.Load() {
			t.Fatal("claimHeld returned false during gapless locked inode handoff")
		}
	}
}

func TestInspectConcurrentLockNonInterference(t *testing.T) {
	s, dir := newTestStore(t, PullNever, nil)
	ctx := context.Background()
	locksDir := filepath.Join(dir, "locks")
	base := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("77", 32)}

	for _, name := range []string{"idle-a", "idle-b", "claim-0", "claim-1"} {
		if _, err := s.NewUpper(ctx, name, base); err != nil {
			t.Fatalf("NewUpper(%s): %v", name, err)
		}
	}

	// 1. Concurrent Uppers() vs ClaimUpper/RemoveUpper and Uppers() vs Uppers()
	// on idle uppers: 0 spurious ErrHeld, 0 false Active: true, 0 lock debris.
	errCh := make(chan error, 16)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 60 {
				list, err := s.Uppers(ctx)
				if err != nil {
					errCh <- err
					return
				}
				var sawA, sawB bool
				for _, u := range list {
					if u.Name == "idle-a" {
						sawA = true
						if u.Active {
							t.Errorf("idle-a falsely reported Active=true during concurrent Uppers()")
							return
						}
					}
					if u.Name == "idle-b" {
						sawB = true
						if u.Active {
							t.Errorf("idle-b falsely reported Active=true during concurrent Uppers()")
							return
						}
					}
				}
				if !sawA || !sawB {
					t.Errorf("idle uppers missing from Uppers(): %+v", list)
					return
				}
			}
		}()
	}
	for _, claimName := range []string{"claim-0", "claim-1"} {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			for range 60 {
				l, err := s.ClaimUpper(name)
				if err != nil {
					errCh <- err
					return
				}
				_ = l.Retire()
			}
		}(claimName)
	}
	for _, churnName := range []string{"churn-0", "churn-1"} {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			for range 40 {
				if _, err := s.NewUpper(ctx, name, base); err != nil {
					errCh <- err
					return
				}
				if err := s.RemoveUpper(ctx, name); err != nil {
					errCh <- err
					return
				}
			}
		}(churnName)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Uppers / ClaimUpper / RemoveUpper failed: %v", err)
	}
	assertLocksTierEmpty(t, locksDir)

	// Shared-lock Uppers() vs Uppers() even when an unheld crash-stranded upper
	// lock file exists on disk: 0 false Active: true.
	strandedUpper, err := s.ClaimUpper("idle-a")
	if err != nil {
		t.Fatal(err)
	}
	strandedUpper.Close()
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				list, uerr := s.Uppers(ctx)
				if uerr != nil {
					t.Errorf("Uppers(): %v", uerr)
					return
				}
				for _, u := range list {
					if u.Name == "idle-a" && u.Active {
						t.Errorf("crash-stranded unheld upper reported Active=true under concurrent Uppers()")
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	reacquiredUpper, err := s.ClaimUpper("idle-a")
	if err != nil {
		t.Fatal(err)
	}
	_ = reacquiredUpper.Retire()
	assertLocksTierEmpty(t, locksDir)

	// 2. Concurrent Mounts()/MountStatus() vs Mounts()/MountStatus() on a dead
	// crash-stranded mount lock: 0 false Live: true and inode preserved.
	deadClaim, err := s.RegisterMountRecordArbitrated(ctx, "m-dead-shared", base, "", "/mnt/dead", nil)
	if err != nil {
		t.Fatal(err)
	}
	deadClaim.release()
	deadInodeBefore, err := os.Stat(s.mountLockPath("m-dead-shared"))
	if err != nil {
		t.Fatal(err)
	}
	for worker := range 8 {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for range 60 {
				if w%2 == 0 {
					ms, merr := s.Mounts(ctx)
					if merr != nil {
						t.Errorf("Mounts(): %v", merr)
						return
					}
					if len(ms) != 1 || ms[0].Live {
						t.Errorf("concurrent Mounts() on dead lock = %+v, want Live=false", ms)
						return
					}
				} else {
					st, serr := s.MountStatus(ctx, "m-dead-shared")
					if serr != nil {
						t.Errorf("MountStatus(): %v", serr)
						return
					}
					if st.Live {
						t.Errorf("concurrent MountStatus() on dead lock reported Live=true")
						return
					}
				}
			}
		}(worker)
	}
	wg.Wait()
	deadInodeAfter, err := os.Stat(s.mountLockPath("m-dead-shared"))
	if err != nil || !os.SameFile(deadInodeBefore, deadInodeAfter) {
		t.Fatalf("dead mount lock altered across concurrent readers: err=%v", err)
	}
	if err := s.DeleteMountRecord(ctx, "m-dead-shared"); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(s.mountLockPath("m-dead-shared")); err != nil {
		t.Fatal(err)
	}
	assertLocksTierEmpty(t, locksDir)

	// 3. Mounts() and MountStatus() when locks/mount-<id> is absent on disk:
	// reports Live=false and creates zero files in locks/.
	if err := s.bk.MountPut(ctx, "m-absent-lock", newMountRecord(base, "", "/mnt/absent")); err != nil {
		t.Fatal(err)
	}
	msAbsent, err := s.Mounts(ctx)
	if err != nil || len(msAbsent) != 1 || msAbsent[0].Live {
		t.Fatalf("Mounts() with absent lock = (%+v, %v), want 1 dead mount", msAbsent, err)
	}
	stAbsent, err := s.MountStatus(ctx, "m-absent-lock")
	if err != nil || stAbsent.Live {
		t.Fatalf("MountStatus() with absent lock = (%+v, %v), want Live=false", stAbsent, err)
	}
	if err := s.DeleteMountRecord(ctx, "m-absent-lock"); err != nil {
		t.Fatal(err)
	}
	assertLocksTierEmpty(t, locksDir)

	// 4. Concurrent Mounts() and Uppers() readers racing against Collect
	// (ReclaimDeadMounts + reclaimDeadOps + sweepLockTier): judgeClaimRetry
	// fences against shared-lock claimHeld probes so every dead mount, dead op,
	// and stranded upper lock reclaims deterministically on the pass.
	liveUpperClaim, err := s.ClaimUpper("claim-0")
	if err != nil {
		t.Fatal(err)
	}
	liveMountClaim, err := s.RegisterMountRecordArbitrated(ctx, "m-live-gc", base, "claim-0", "/mnt/live-gc", liveUpperClaim)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.DeregisterMount(ctx, "m-live-gc", liveMountClaim) }()

	for round := range 8 {
		var deadIDs []string
		for k := range 4 {
			id := filepath.Base(filepath.Join("x", "m-dead-"+string(rune('a'+k))+"-"+string(rune('0'+round))))
			dc, derr := s.RegisterMountRecordArbitrated(ctx, id, base, "", "/mnt/"+id, nil)
			if derr != nil {
				t.Fatal(derr)
			}
			dc.release()
			deadIDs = append(deadIDs, id)
		}
		strandedU, uerr := s.ClaimUpper("idle-b")
		if uerr != nil {
			t.Fatal(uerr)
		}
		strandedU.Close()

		deadOp, oerr := s.BeginOp(ctx, "test", nil, nil)
		if oerr != nil {
			t.Fatal(oerr)
		}
		deadOp.lock.Close()

		stopReaders := make(chan struct{})
		var readersWG sync.WaitGroup
		for r := range 6 {
			readersWG.Add(1)
			go func(worker int) {
				defer readersWG.Done()
				for {
					select {
					case <-stopReaders:
						return
					default:
						if worker%2 == 0 {
							if _, merr := s.Mounts(ctx); merr != nil {
								t.Errorf("concurrent Mounts() during Collect: %v", merr)
								return
							}
						} else {
							us, uerr := s.Uppers(ctx)
							if uerr != nil {
								t.Errorf("concurrent Uppers() during Collect: %v", uerr)
								return
							}
							for _, u := range us {
								if u.Name == "idle-b" && u.Active {
									t.Errorf("stranded idle-b reported Active=true during Collect")
									return
								}
							}
						}
					}
				}
			}(r)
		}

		gcRes, cerr := s.Collect(ctx, CollectOpts{Grace: -1})
		close(stopReaders)
		readersWG.Wait()
		if cerr != nil {
			t.Fatalf("Collect(round=%d): %v", round, cerr)
		}
		slices.Sort(deadIDs)
		gotReclaimed := slices.Clone(gcRes.ReclaimedMounts)
		slices.Sort(gotReclaimed)
		if !slices.Equal(gotReclaimed, deadIDs) {
			t.Fatalf("round %d ReclaimedMounts = %v, want %v", round, gotReclaimed, deadIDs)
		}
		if _, stErr := os.Stat(s.upperLockPath("idle-b")); !errors.Is(stErr, os.ErrNotExist) {
			t.Fatalf("round %d stranded upper lock not swept: err=%v", round, stErr)
		}
		if s.rowExists(ctx, ksOps, deadOp.ID) {
			t.Fatalf("round %d dead op %s not reclaimed", round, deadOp.ID)
		}
	}

	// Direct three-valued verdict checks on judgeClaim and judgeClaimRetry
	// (including nil *Store stripe guard and undecided directory blocker).
	var nilStore *Store
	if nilStore.claimProbeMutex("x") != nil {
		t.Fatal("(*Store)(nil).claimProbeMutex != nil")
	}
	nilJudgePath := filepath.Join(scratchDir(t), "nil-store-judge")
	if v, l := nilStore.judgeClaim(nilJudgePath); v != claimDead || l == nil {
		t.Fatalf("nilStore.judgeClaim = (%v, %v), want claimDead", v, l)
	} else {
		_ = l.Retire()
	}

	judgeHeldPath := filepath.Join(scratchDir(t), "judge-held")
	heldJ, err := oslock.TryAcquire(judgeHeldPath)
	if err != nil {
		t.Fatal(err)
	}
	if v, l := s.judgeClaim(judgeHeldPath); v != claimLive || l != nil {
		heldJ.Retire()
		t.Fatalf("judgeClaim(held) = (%v, %v), want (claimLive, nil)", v, l)
	}
	if v, l := s.judgeClaimRetry(judgeHeldPath); v != claimLive || l != nil {
		heldJ.Retire()
		t.Fatalf("judgeClaimRetry(held) = (%v, %v), want (claimLive, nil)", v, l)
	}
	heldJ.Retire()

	judgeDirBlocker := filepath.Join(scratchDir(t), "judge-dir")
	if err := os.Mkdir(judgeDirBlocker, 0o755); err != nil {
		t.Fatal(err)
	}
	if v, l := s.judgeClaim(judgeDirBlocker); v != claimUndecided || l != nil {
		t.Fatalf("judgeClaim(dir) = (%v, %v), want (claimUndecided, nil)", v, l)
	}
	if v, l := s.judgeClaimRetry(judgeDirBlocker); v != claimUndecided || l != nil {
		t.Fatalf("judgeClaimRetry(dir) = (%v, %v), want (claimUndecided, nil)", v, l)
	}
}

// Empty-store non-nil contracts, deterministic ordering, upper lock
// retirement (zero lock-file debris for idle uppers), undecided upper lock
// conservatism, and dead-mount lock deferral preservation.
func TestInspectEmptyStoreAndReadOnlyLockPurity(t *testing.T) {
	s, dir := newTestStore(t, PullNever, nil)
	ctx := context.Background()

	refs, err := s.Refs(ctx)
	if err != nil {
		t.Fatalf("Refs on empty store: %v", err)
	}
	if refs == nil || len(refs) != 0 {
		t.Fatalf("Refs = %#v, want non-nil empty slice", refs)
	}

	locals, err := s.LocalImages(ctx)
	if err != nil {
		t.Fatalf("LocalImages on empty store: %v", err)
	}
	if locals == nil || len(locals) != 0 {
		t.Fatalf("LocalImages = %#v, want non-nil empty slice", locals)
	}

	uppers, err := s.Uppers(ctx)
	if err != nil {
		t.Fatalf("Uppers on empty store: %v", err)
	}
	if uppers == nil || len(uppers) != 0 {
		t.Fatalf("Uppers = %#v, want non-nil empty slice", uppers)
	}

	mounts, err := s.Mounts(ctx)
	if err != nil {
		t.Fatalf("Mounts on empty store: %v", err)
	}
	if mounts == nil || len(mounts) != 0 {
		t.Fatalf("Mounts = %#v, want non-nil empty slice", mounts)
	}
	assertLocksTierEmpty(t, filepath.Join(dir, "locks"))

	// Seed both tag-form and digest-form refs and verify canonical ":" vs "@" rendering and sort order.
	baseA := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("a1", 32)}
	baseB := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("b2", 32)}
	putRawRow(t, s, ksRefs, []byte("reg.test\x00team/app\x00v1"), []byte(baseA.String()))
	putRawRow(t, s, ksRefs, []byte("reg.test\x00team/app\x00"+baseB.String()), []byte(baseB.String()))
	refs, err = s.Refs(ctx)
	if err != nil {
		t.Fatalf("Refs with tag+digest rows: %v", err)
	}
	wantSeededRefs := []RefRecord{
		{
			Reference:  "reg.test/team/app@" + baseB.String(),
			Registry:   "reg.test",
			Repository: "team/app",
			Identifier: baseB.String(),
			Digest:     baseB,
		},
		{
			Reference:  "reg.test/team/app:v1",
			Registry:   "reg.test",
			Repository: "team/app",
			Identifier: "v1",
			Digest:     baseA,
		},
	}
	if !slices.Equal(refs, wantSeededRefs) {
		t.Fatalf("Refs = %+v, want %+v", refs, wantSeededRefs)
	}

	// Seed idle and active uppers via portable bookkeeping + lock helpers.
	if _, err := s.bk.UpperBind(ctx, "z-idle", baseA); err != nil {
		t.Fatal(err)
	}
	if _, err := s.bk.UpperBind(ctx, "a-active", baseB); err != nil {
		t.Fatal(err)
	}

	// Probe while both uppers are idle: neither leaves a lock file behind.
	uppers, err = s.Uppers(ctx)
	if err != nil {
		t.Fatalf("Uppers with two idle bindings: %v", err)
	}
	wantIdle := []UpperRecord{
		{Name: "a-active", Base: baseB, Path: s.UpperDir("a-active"), Active: false},
		{Name: "z-idle", Base: baseA, Path: s.UpperDir("z-idle"), Active: false},
	}
	if !slices.Equal(uppers, wantIdle) {
		t.Fatalf("Uppers = %+v, want %+v", uppers, wantIdle)
	}
	assertLocksTierEmpty(t, filepath.Join(dir, "locks"))

	// Hold locks/upper-a-active and verify Active flips to true while z-idle
	// still leaves zero residue in locks/.
	activeLock, err := s.ClaimUpper("a-active")
	if err != nil {
		t.Fatal(err)
	}
	uppers, err = s.Uppers(ctx)
	if err != nil {
		t.Fatalf("Uppers with active lock: %v", err)
	}
	if len(uppers) != 2 || !uppers[0].Active || uppers[1].Active {
		t.Fatalf("Uppers active states = %+v, want [true, false]", uppers)
	}
	lockEnts, err := os.ReadDir(filepath.Join(dir, "locks"))
	if err != nil {
		t.Fatal(err)
	}
	if len(lockEnts) != 1 || lockEnts[0].Name() != "upper-a-active" {
		t.Fatalf("locks/ entries = %v, want only [upper-a-active]", lockEnts)
	}
	activeLock.Retire()
	assertLocksTierEmpty(t, filepath.Join(dir, "locks"))

	// claimUndecided on an upper lock (directory occupying locks/upper-u-dir)
	// conservatively reports Active = true rather than false-dead.
	if _, err := s.bk.UpperBind(ctx, "u-undecided", baseA); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(s.upperLockPath("u-undecided"), 0o755); err != nil {
		t.Fatal(err)
	}
	uppers, err = s.Uppers(ctx)
	if err != nil {
		t.Fatalf("Uppers with undecided lock: %v", err)
	}
	var sawUndecided bool
	for _, u := range uppers {
		if u.Name == "u-undecided" {
			sawUndecided = true
			if !u.Active {
				t.Fatalf("undecided upper claim reported Active=false, want true")
			}
		}
	}
	if !sawUndecided {
		t.Fatal("u-undecided missing from Uppers()")
	}
	if err := os.Remove(s.upperLockPath("u-undecided")); err != nil {
		t.Fatal(err)
	}

	// Live mount vs dead mount: inspecting a dead mount MUST NOT unlink
	// locks/mount-<id>, preserving dead-mount reclamation deferral for GC.
	upClaim, err := s.ClaimUpper("a-active")
	if err != nil {
		t.Fatal(err)
	}
	liveClaim, err := s.RegisterMountRecordArbitrated(ctx, "m-live", baseB, "a-active", "/mnt/live", upClaim)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.DeregisterMount(ctx, "m-live", liveClaim) }()

	rep := projection.Report{
		Entries: []projection.ReportEntry{{
			Path:        "dev/null",
			Disposition: projection.DispositionOmitted,
			Reason:      projection.ReasonDeviceUnsupported,
			Detail:      "char 1:3",
		}},
	}
	if err := s.PublishMountReport(ctx, "m-live", rep); err != nil {
		t.Fatal(err)
	}

	deadClaim, err := s.RegisterMountRecordArbitrated(ctx, "m-dead", baseA, "", "/mnt/dead", nil)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate holder crash: close claim fd without retiring/unlinking.
	deadClaim.release()
	deadLockBefore, err := os.Stat(s.mountLockPath("m-dead"))
	if err != nil {
		t.Fatalf("dead mount lock missing before inspection: %v", err)
	}

	gotMounts, err := s.Mounts(ctx)
	if err != nil {
		t.Fatalf("Mounts: %v", err)
	}
	deadLockAfterMounts, err := os.Stat(s.mountLockPath("m-dead"))
	if err != nil || !os.SameFile(deadLockBefore, deadLockAfterMounts) {
		t.Fatalf("dead mount lock unlinked or replaced by Mounts(): err=%v", err)
	}
	if len(gotMounts) != 2 {
		t.Fatalf("len(Mounts) = %d, want 2", len(gotMounts))
	}
	// Sorted by ID: "m-dead" then "m-live".
	deadSt, liveSt := gotMounts[0], gotMounts[1]
	if deadSt.ID != "m-dead" || deadSt.Live || deadSt.ForeignVersion || deadSt.Published ||
		deadSt.Image != baseA || deadSt.UpperName != "" || deadSt.MountPoint != "/mnt/dead" ||
		deadSt.PID != int64(os.Getpid()) || deadSt.Report.Entries == nil || len(deadSt.Report.Entries) != 0 {
		t.Fatalf("dead MountStatus = %+v", deadSt)
	}
	if liveSt.ID != "m-live" || !liveSt.Live || liveSt.ForeignVersion || !liveSt.Published ||
		liveSt.Image != baseB || liveSt.UpperName != "a-active" || liveSt.MountPoint != "/mnt/live" ||
		liveSt.PID != int64(os.Getpid()) || !slices.Equal(liveSt.Report.Entries, rep.Entries) {
		t.Fatalf("live MountStatus = %+v", liveSt)
	}

	// Verify dead mount's exact lock file inode is preserved after MountStatus too.
	deadSingle, err := s.MountStatus(ctx, "m-dead")
	if err != nil {
		t.Fatalf("MountStatus(m-dead): %v", err)
	}
	if deadSingle.Live || deadSingle.ID != "m-dead" {
		t.Fatalf("MountStatus(m-dead) = %+v", deadSingle)
	}
	deadLockAfterSingle, err := os.Stat(s.mountLockPath("m-dead"))
	if err != nil || !os.SameFile(deadLockBefore, deadLockAfterSingle) {
		t.Fatalf("dead mount lock unlinked or replaced by MountStatus(): err=%v", err)
	}

	// Verify Report.Entries slice is cloned on read.
	liveSingle, err := s.MountStatus(ctx, "m-live")
	if err != nil {
		t.Fatalf("MountStatus(m-live): %v", err)
	}
	liveSingle.Report.Entries[0].Path = "mutated-by-caller"
	liveAgain, err := s.MountStatus(ctx, "m-live")
	if err != nil {
		t.Fatal(err)
	}
	if liveAgain.Report.Entries[0].Path != "dev/null" {
		t.Fatalf("Report.Entries aliased internal state: got %q, want %q", liveAgain.Report.Entries[0].Path, "dev/null")
	}
}

// Closed 1-to-1 fault matrix across nil/uninitialized stores, nil &
// canceled contexts (at entry and mid-walk), closed DBs, missing pando trees,
// invalid/missing mount IDs, foreign-version rows, and every
// ErrCorruptBookkeeping emitter.
func TestInspectBookkeepingFaultAndForeignVersionMatrix(t *testing.T) {
	ctx := context.Background()

	// 1. Nil and partially initialized *Store handles -> ErrNilStore.
	for _, badStore := range []*Store{nil, {}, {bk: &bookkeeping{}}} {
		if _, err := badStore.Refs(ctx); !errors.Is(err, ErrNilStore) {
			t.Fatalf("Refs on nil store = %v, want ErrNilStore", err)
		}
		if _, err := badStore.LocalImages(ctx); !errors.Is(err, ErrNilStore) {
			t.Fatalf("LocalImages on nil store = %v, want ErrNilStore", err)
		}
		if _, err := badStore.Uppers(ctx); !errors.Is(err, ErrNilStore) {
			t.Fatalf("Uppers on nil store = %v, want ErrNilStore", err)
		}
		if _, err := badStore.Mounts(ctx); !errors.Is(err, ErrNilStore) {
			t.Fatalf("Mounts on nil store = %v, want ErrNilStore", err)
		}
		if _, err := badStore.MountStatus(ctx, "m1"); !errors.Is(err, ErrNilStore) {
			t.Fatalf("MountStatus on nil store = %v, want ErrNilStore", err)
		}
	}

	// 2. Nil context normalizes to context.Background(); canceled context fails at entry.
	s, _ := newTestStore(t, PullNever, nil)
	var nilCtx context.Context
	if _, err := s.Refs(nilCtx); err != nil {
		t.Fatalf("Refs(nil): %v", err)
	}
	if _, err := s.LocalImages(nilCtx); err != nil {
		t.Fatalf("LocalImages(nil): %v", err)
	}
	if _, err := s.Uppers(nilCtx); err != nil {
		t.Fatalf("Uppers(nil): %v", err)
	}
	if _, err := s.Mounts(nilCtx); err != nil {
		t.Fatalf("Mounts(nil): %v", err)
	}
	if _, err := s.MountStatus(nilCtx, "missing"); !errors.Is(err, ErrMountNotFound) {
		t.Fatalf("MountStatus(nil, missing) = %v, want ErrMountNotFound", err)
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.Refs(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Refs(canceled) = %v, want context.Canceled", err)
	}
	if _, err := s.LocalImages(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("LocalImages(canceled) = %v, want context.Canceled", err)
	}
	if _, err := s.Uppers(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Uppers(canceled) = %v, want context.Canceled", err)
	}
	if _, err := s.Mounts(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Mounts(canceled) = %v, want context.Canceled", err)
	}
	if _, err := s.MountStatus(canceledCtx, "m1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("MountStatus(canceled) = %v, want context.Canceled", err)
	}

	// 3. Invalid mount IDs on MountStatus -> ErrInvalidMountID.
	for _, badID := range []string{"", ".", "..", "a/b", `a\b`, "a\x00b", "a\x1fb", "\n"} {
		if _, err := s.MountStatus(ctx, badID); !errors.Is(err, ErrInvalidMountID) {
			t.Fatalf("MountStatus(%q) = %v, want ErrInvalidMountID", badID, err)
		}
	}

	// 3b. Portable NewUpper structured errors and lifecycle.
	baseU1 := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("a4", 32)}
	baseU2 := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("b5", 32)}
	if _, err := s.NewUpper(ctx, "bad/upper", baseU1); !errors.Is(err, ErrInvalidUpperName) {
		t.Fatalf("NewUpper(bad/upper) = %v, want ErrInvalidUpperName", err)
	}
	gotUpperDir, err := s.NewUpper(ctx, "port-up", baseU1)
	if err != nil || gotUpperDir != s.UpperDir("port-up") {
		t.Fatalf("NewUpper(port-up) = (%q, %v), want (%q, nil)", gotUpperDir, err, s.UpperDir("port-up"))
	}
	if againDir, err := s.NewUpper(ctx, "port-up", baseU1); err != nil || againDir != gotUpperDir {
		t.Fatalf("idempotent NewUpper(port-up) = (%q, %v)", againDir, err)
	}
	var ubErr *UpperBaseError
	if _, err := s.NewUpper(ctx, "port-up", baseU2); !errors.As(err, &ubErr) ||
		ubErr.Name != "port-up" || ubErr.Recorded != baseU1 || ubErr.Base != baseU2 {
		t.Fatalf("NewUpper(mismatched base) = %v (%+v), want UpperBaseError", err, ubErr)
	}
	blocker := upperDirOf(s.path, "blocked-up")
	if err := os.MkdirAll(filepath.Dir(blocker), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(blocker, []byte("file"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.NewUpper(ctx, "blocked-up", baseU1); err == nil {
		t.Fatal("NewUpper over file blocker succeeded, want error")
	}
	_ = os.Remove(blocker)
	if _, err := s.NewUpper(canceledCtx, "canceled-up", baseU1); !errors.Is(err, context.Canceled) {
		t.Fatalf("NewUpper(canceledCtx) = %v, want context.Canceled", err)
	}

	// 4. Mid-operation cancellation right before and during out-of-tx probes.
	validDigest := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("c3", 32)}
	if err := s.bk.LocalImagePut(ctx, validDigest, 1700000000); err != nil {
		t.Fatal(err)
	}
	if _, err := s.bk.UpperBind(ctx, "up-cancel", validDigest); err != nil {
		t.Fatal(err)
	}
	mClaim, err := s.RegisterMountRecordArbitrated(ctx, "m-cancel", validDigest, "", "/mnt/c", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.DeregisterMount(ctx, "m-cancel", mClaim) }()

	midCtx1, stop1 := newCancelAfterPollsContext(1)
	defer stop1()
	if _, err := s.LocalImages(midCtx1); !errors.Is(err, context.Canceled) {
		t.Fatalf("LocalImages mid-cancel = %v, want context.Canceled", err)
	}
	midCtx2, stop2 := newCancelAfterPollsContext(1)
	defer stop2()
	if _, err := s.Uppers(midCtx2); !errors.Is(err, context.Canceled) {
		t.Fatalf("Uppers mid-cancel = %v, want context.Canceled", err)
	}
	midCtx3, stop3 := newCancelAfterPollsContext(1)
	defer stop3()
	if _, err := s.Mounts(midCtx3); !errors.Is(err, context.Canceled) {
		t.Fatalf("Mounts mid-cancel = %v, want context.Canceled", err)
	}

	// Mid-inspectLocalImagePlatforms cancellation across topRaw, single-manifest
	// config read, index descriptor loop, and unannotated child manifest/config reads.
	sCancelBlobs, _ := newTestStore(t, PullNever, nil)
	cfgCancelRaw := []byte(`{"os":"linux","architecture":"amd64"}`)
	cfgCancelHash := writeRawOCIBlob(t, sCancelBlobs, cfgCancelRaw)
	manCancelObj := v1.Manifest{
		SchemaVersion: 2,
		MediaType:     types.OCIManifestSchema1,
		Config: v1.Descriptor{
			MediaType: types.OCIConfigJSON,
			Size:      int64(len(cfgCancelRaw)),
			Digest:    oci.ToV1Hash(cfgCancelHash),
		},
	}
	manCancelRaw, err := json.Marshal(manCancelObj)
	if err != nil {
		t.Fatal(err)
	}
	manCancelHash := writeRawOCIBlob(t, sCancelBlobs, manCancelRaw)
	if err := sCancelBlobs.bk.LocalImagePut(ctx, manCancelHash, 1700000001); err != nil {
		t.Fatal(err)
	}
	for allow := int32(1); allow <= 4; allow++ {
		pctx, pstop := newCancelAfterPollsContext(allow)
		_, perr := sCancelBlobs.LocalImages(pctx)
		pstop()
		if !errors.Is(perr, context.Canceled) {
			t.Fatalf("single-manifest LocalImages(allow=%d) = %v, want context.Canceled", allow, perr)
		}
	}

	sCancelIdx, _ := newTestStore(t, PullNever, nil)
	cfgIdxRaw := []byte(`{"os":"linux","architecture":"arm64"}`)
	cfgIdxHash := writeRawOCIBlob(t, sCancelIdx, cfgIdxRaw)
	childIdxMan, err := json.Marshal(v1.Manifest{
		SchemaVersion: 2,
		MediaType:     types.OCIManifestSchema1,
		Config: v1.Descriptor{
			MediaType: types.OCIConfigJSON,
			Size:      int64(len(cfgIdxRaw)),
			Digest:    oci.ToV1Hash(cfgIdxHash),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	childIdxHash := writeRawOCIBlob(t, sCancelIdx, childIdxMan)
	idxCancelRaw, err := json.Marshal(v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{
			{MediaType: types.OCIManifestSchema1, Digest: oci.ToV1Hash(childIdxHash)},
			{MediaType: types.OCIManifestSchema1, Digest: oci.ToV1Hash(childIdxHash), Platform: &v1.Platform{OS: "linux", Architecture: "arm64"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	idxCancelHash := writeRawOCIBlob(t, sCancelIdx, idxCancelRaw)
	if err := sCancelIdx.bk.LocalImagePut(ctx, idxCancelHash, 1700000002); err != nil {
		t.Fatal(err)
	}
	for allow := int32(1); allow <= 12; allow++ {
		pctx, pstop := newCancelAfterPollsContext(allow)
		_, perr := sCancelIdx.LocalImages(pctx)
		pstop()
		if !errors.Is(perr, context.Canceled) {
			t.Fatalf("index LocalImages(allow=%d) = %v, want context.Canceled", allow, perr)
		}
	}

	// 5. Foreign-version localimages (non-empty future/zero version skipped as absent)
	// and foreign-version mounts (ForeignVersion: true, Live judged by lock).
	sForeign, _ := newTestStore(t, PullNever, nil)
	dV1 := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("11", 32)}
	dZeroVer := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("22", 32)}
	dFuture := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("33", 32)}
	if err := sForeign.bk.LocalImagePut(ctx, dV1, 1700000123); err != nil {
		t.Fatal(err)
	}
	putRawRow(t, sForeign, ksLocalImages, layerKey(dZeroVer), []byte{0})
	putRawRow(t, sForeign, ksLocalImages, layerKey(dFuture), []byte{localImageVersion + 1, 0xaa, 0xbb})

	gotLocals, err := sForeign.LocalImages(ctx)
	if err != nil {
		t.Fatalf("LocalImages with foreign rows: %v", err)
	}
	if len(gotLocals) != 1 || gotLocals[0].Digest != dV1 ||
		gotLocals[0].Reference != oci.LocalRef(dV1) ||
		!gotLocals[0].Created.Equal(time.Unix(1700000123, 0).UTC()) ||
		gotLocals[0].Created.Location() != time.UTC ||
		gotLocals[0].Platforms == nil || len(gotLocals[0].Platforms) != 0 {
		t.Fatalf("LocalImages with foreign rows = %+v", gotLocals)
	}

	foreignMountPayload := []byte{mountRecVersion + 7, 0x01, 0x02, 0x03}
	putRawRow(t, sForeign, ksMounts, []byte("foreign-dead"), foreignMountPayload)
	putRawRow(t, sForeign, ksMounts, []byte("foreign-live"), foreignMountPayload)
	foreignHolder, err := oslock.TryAcquire(sForeign.mountLockPath("foreign-live"))
	if err != nil {
		t.Fatal(err)
	}
	defer foreignHolder.Retire()

	gotForeignMounts, err := sForeign.Mounts(ctx)
	if err != nil {
		t.Fatalf("Mounts with foreign rows: %v", err)
	}
	if len(gotForeignMounts) != 2 {
		t.Fatalf("len(gotForeignMounts) = %d, want 2", len(gotForeignMounts))
	}
	if gotForeignMounts[0].ID != "foreign-dead" || gotForeignMounts[0].Live || !gotForeignMounts[0].ForeignVersion ||
		gotForeignMounts[0].Report.Entries == nil || len(gotForeignMounts[0].Report.Entries) != 0 {
		t.Fatalf("foreign-dead = %+v", gotForeignMounts[0])
	}
	if gotForeignMounts[1].ID != "foreign-live" || !gotForeignMounts[1].Live || !gotForeignMounts[1].ForeignVersion ||
		gotForeignMounts[1].Report.Entries == nil || len(gotForeignMounts[1].Report.Entries) != 0 {
		t.Fatalf("foreign-live = %+v", gotForeignMounts[1])
	}
	singleForeign, err := sForeign.MountStatus(ctx, "foreign-live")
	if err != nil {
		t.Fatalf("MountStatus(foreign-live): %v", err)
	}
	if !singleForeign.Live || !singleForeign.ForeignVersion || singleForeign.Report.Entries == nil {
		t.Fatalf("MountStatus(foreign-live) = %+v", singleForeign)
	}

	// 6. Paired (validControl, singleFaultControl) ErrCorruptBookkeeping matrix.
	t.Run("corrupt_refs", func(t *testing.T) {
		goodHash := []byte("sha256:" + strings.Repeat("ab", 32))
		faults := []struct {
			name string
			key  []byte
			val  []byte
		}{
			{"no_sep", []byte("regonly"), goodHash},
			{"one_sep", []byte("ok.io\x00team/app"), goodHash},
			{"empty_reg", []byte("\x00team/app\x00v1"), goodHash},
			{"empty_repo", []byte("ok.io\x00\x00v1"), goodHash},
			{"empty_ident", []byte("ok.io\x00team/app\x00"), goodHash},
			{"extra_nul", []byte("ok.io\x00team/app\x00v1\x00extra"), goodHash},
			{"non_domain_reg", []byte("reg\x00team/app\x00v1"), goodHash},
			{"uppercase_reg", []byte("OK.IO\x00team/app\x00v1"), goodHash},
			{"unnormalized_docker_io", []byte("docker.io\x00library/app\x00v1"), goodHash},
			{"colon_non_digest_ident", []byte("ok.io\x00team/app\x00bad:tag"), goodHash},
			{"invalid_repo_chars", []byte("ok.io\x00Team/App\x00v1"), goodHash},
			{"invalid_tag_chars", []byte("ok.io\x00team/app\x00bad/tag"), goodHash},
			{"bad_hash", []byte("ok.io\x00team/app\x00v2"), []byte("not-a-hash")},
		}
		for _, tc := range faults {
			t.Run(tc.name, func(t *testing.T) {
				st, _ := newTestStore(t, PullNever, nil)
				putRawRow(t, st, ksRefs, []byte("ok.io\x00team/app\x00v1"), goodHash)
				if got, err := st.Refs(ctx); err != nil || len(got) != 1 {
					t.Fatalf("valid control failed: %+v, %v", got, err)
				}
				putRawRow(t, st, ksRefs, tc.key, tc.val)
				if _, err := st.Refs(ctx); !errors.Is(err, ErrCorruptBookkeeping) {
					t.Fatalf("Refs(%s) = %v, want ErrCorruptBookkeeping", tc.name, err)
				}
			})
		}
	})

	t.Run("corrupt_localimages", func(t *testing.T) {
		validKey := layerKey(oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("cd", 32)})
		w := &binWriter{}
		w.byteVal(localImageVersion)
		w.i64(1700000000)
		validVal := slices.Clone(w.buf)
		faultKey := layerKey(oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("ef", 32)})

		faults := []struct {
			name string
			key  []byte
			val  []byte
		}{
			{"key_missing_nul", []byte("sha256no-separator"), validVal},
			{"key_bad_hash", []byte("sha256\x00not-64-hex"), validVal},
			{"key_traversal", []byte("..\x00.."), validVal},
			{"empty_val", faultKey, []byte{}},
			{"v1_truncated_empty_i64", faultKey, []byte{localImageVersion}},
			{"v1_truncated_varint", faultKey, []byte{localImageVersion, 0x80}},
			{"v1_trailing_bytes", faultKey, append(slices.Clone(validVal), 0xff)},
		}
		for _, tc := range faults {
			t.Run(tc.name, func(t *testing.T) {
				st, _ := newTestStore(t, PullNever, nil)
				putRawRow(t, st, ksLocalImages, validKey, validVal)
				if got, err := st.LocalImages(ctx); err != nil || len(got) != 1 {
					t.Fatalf("valid control failed: %+v, %v", got, err)
				}
				putRawRow(t, st, ksLocalImages, tc.key, tc.val)
				if _, err := st.LocalImages(ctx); !errors.Is(err, ErrCorruptBookkeeping) {
					t.Fatalf("LocalImages(%s) = %v, want ErrCorruptBookkeeping", tc.name, err)
				}
			})
		}
	})

	t.Run("corrupt_uppers", func(t *testing.T) {
		goodHash := []byte("sha256:" + strings.Repeat("de", 32))
		faults := []struct {
			name string
			key  []byte
			val  []byte
		}{
			{"invalid_name_slash", []byte("bad/upper"), goodHash},
			{"invalid_name_dotdot", []byte(".."), goodHash},
			{"bad_hash", []byte("valid-upper"), []byte("corrupt-digest")},
		}
		for _, tc := range faults {
			t.Run(tc.name, func(t *testing.T) {
				st, _ := newTestStore(t, PullNever, nil)
				putRawRow(t, st, ksUppers, []byte("ok-upper"), goodHash)
				if got, err := st.Uppers(ctx); err != nil || len(got) != 1 {
					t.Fatalf("valid control failed: %+v, %v", got, err)
				}
				putRawRow(t, st, ksUppers, tc.key, tc.val)
				if _, err := st.Uppers(ctx); !errors.Is(err, ErrCorruptBookkeeping) {
					t.Fatalf("Uppers(%s) = %v, want ErrCorruptBookkeeping", tc.name, err)
				}
			})
		}
	})

	t.Run("corrupt_mounts", func(t *testing.T) {
		goodImg := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("44", 32)}
		rawRec := encodeMountRecord(MountRecord{
			Image:      goodImg,
			Mountpoint: "/mnt/ok",
		})

		// Corrupt key in ksMounts -> ErrCorruptBookkeeping on Mounts().
		stKey, _ := newTestStore(t, PullNever, nil)
		putRawRow(t, stKey, ksMounts, []byte("ok-mount"), rawRec)
		if got, err := stKey.Mounts(ctx); err != nil || len(got) != 1 {
			t.Fatalf("valid control failed: %+v, %v", got, err)
		}
		putRawRow(t, stKey, ksMounts, []byte("bad/mount"), rawRec)
		if _, err := stKey.Mounts(ctx); !errors.Is(err, ErrCorruptBookkeeping) {
			t.Fatalf("Mounts(bad/mount) = %v, want ErrCorruptBookkeeping", err)
		}

		// Corrupt values in ksMounts -> ErrCorruptBookkeeping across BOTH Mounts and MountStatus.
		valFaults := []struct {
			name string
			val  []byte
		}{
			{"empty_val", []byte{}},
			{"v1_truncated", []byte{mountRecVersion, 0x01}},
			{"v1_trailing_byte", append(slices.Clone(rawRec), 0xff)},
			{"v1_invalid_image_hash", encodeMountRecord(MountRecord{
				Image:      oci.Digest{Algorithm: "sha256", Hex: "not-hex"},
				Mountpoint: "/mnt/bad",
			})},
			{"v1_shifted_colon_image_hash", encodeMountRecord(MountRecord{
				Image:      oci.Digest{Algorithm: "sha256:extra", Hex: strings.Repeat("44", 32)},
				Mountpoint: "/mnt/bad",
			})},
			{"v1_invalid_upper_name", encodeMountRecord(MountRecord{
				Image:      goodImg,
				UpperName:  "bad/upper",
				Mountpoint: "/mnt/bad",
			})},
		}
		for _, tc := range valFaults {
			t.Run(tc.name, func(t *testing.T) {
				st, _ := newTestStore(t, PullNever, nil)
				putRawRow(t, st, ksMounts, []byte("ok-mount"), rawRec)
				if got, err := st.Mounts(ctx); err != nil || len(got) != 1 {
					t.Fatalf("Mounts valid control failed: %+v, %v", got, err)
				}
				if _, err := st.MountStatus(ctx, "ok-mount"); err != nil {
					t.Fatalf("MountStatus valid control failed: %v", err)
				}
				putRawRow(t, st, ksMounts, []byte("corrupt-m"), tc.val)
				if _, err := st.Mounts(ctx); !errors.Is(err, ErrCorruptBookkeeping) {
					t.Fatalf("Mounts(%s) = %v, want ErrCorruptBookkeeping", tc.name, err)
				}
				if _, err := st.MountStatus(ctx, "corrupt-m"); !errors.Is(err, ErrCorruptBookkeeping) {
					t.Fatalf("MountStatus(%s) = %v, want ErrCorruptBookkeeping", tc.name, err)
				}
			})
		}
	})

	// 7. Missing keyspace trees and closed database propagation.
	t.Run("missing_tree_and_closed_db", func(t *testing.T) {
		dropTree := func(st *Store, ks string) {
			t.Helper()
			err := st.bk.db.Update(ctx, func(tx *pando.Tx) error {
				return tx.DropTree(ks)
			})
			if err != nil {
				t.Fatal(err)
			}
		}

		assertDroppedTreeErr := func(op string, err error) {
			t.Helper()
			var se *StoreError
			if !errors.Is(err, ErrCorruptBookkeeping) || errors.Is(err, pando.ErrCorrupt) || errors.Is(err, pando.ErrTreeNotFound) || !errors.As(err, &se) || se.Kind != StoreCorruptBookkeeping {
				t.Fatalf("%s missing tree = %v, want StoreCorruptBookkeeping without pando sentinels", op, err)
			}
			for cur := err; cur != nil; cur = errors.Unwrap(cur) {
				if _, multi := cur.(interface{ Unwrap() []error }); multi {
					t.Fatalf("%s leaked multi-error Unwrap() []error node %T", op, cur)
				}
			}
		}

		stRefs, _ := newTestStore(t, PullNever, nil)
		dropTree(stRefs, ksRefs)
		_, err := stRefs.Refs(ctx)
		assertDroppedTreeErr("Refs", err)

		stLocals, _ := newTestStore(t, PullNever, nil)
		dropTree(stLocals, ksLocalImages)
		_, err = stLocals.LocalImages(ctx)
		assertDroppedTreeErr("LocalImages", err)

		stUppers, _ := newTestStore(t, PullNever, nil)
		dropTree(stUppers, ksUppers)
		_, err = stUppers.Uppers(ctx)
		assertDroppedTreeErr("Uppers", err)

		stMounts, _ := newTestStore(t, PullNever, nil)
		dropTree(stMounts, ksMounts)
		_, err = stMounts.Mounts(ctx)
		assertDroppedTreeErr("Mounts", err)
		_, err = stMounts.MountStatus(ctx, "m1")
		assertDroppedTreeErr("MountStatus", err)

		assertClosedErr := func(op string, err error) {
			t.Helper()
			if !errors.Is(err, fs.ErrClosed) || errors.Is(err, pando.ErrClosed) {
				t.Fatalf("%s closed = %v, want fs.ErrClosed without pando.ErrClosed", op, err)
			}
			for cur := err; cur != nil; cur = errors.Unwrap(cur) {
				if _, multi := cur.(interface{ Unwrap() []error }); multi {
					t.Fatalf("%s leaked multi-error Unwrap() []error node %T", op, cur)
				}
			}
		}

		stClosed, _ := newTestStore(t, PullNever, nil)
		if err := stClosed.Close(); err != nil {
			t.Fatal(err)
		}
		_, err = stClosed.Refs(ctx)
		assertClosedErr("Refs", err)
		_, err = stClosed.LocalImages(ctx)
		assertClosedErr("LocalImages", err)
		_, err = stClosed.Uppers(ctx)
		assertClosedErr("Uppers", err)
		_, err = stClosed.Mounts(ctx)
		assertClosedErr("Mounts", err)
		_, err = stClosed.MountStatus(ctx, "m1")
		assertClosedErr("MountStatus", err)
	})
}

// Best-effort retained OCI blob inspection edge cases in LocalImages,
// covering missing/unrecognized blobs, single manifests (with and without valid
// config), and indexes (attestations, missing descriptor platforms filled from
// child config, missing/non-manifest/attestation children, and canonical
// (Platform, Digest) tie-break sorting).
func TestInspectLocalImagesBlobEdgeCases(t *testing.T) {
	s, _ := newTestStore(t, PullNever, nil)
	ctx := context.Background()

	// Helper to write a valid manifest + config blob pair.
	writeManifestWithConfig := func(cfgRaw []byte, salt string) oci.Digest {
		cfgHash := writeRawOCIBlob(t, s, cfgRaw)
		m := v1.Manifest{
			SchemaVersion: 2,
			MediaType:     types.OCIManifestSchema1,
			Config: v1.Descriptor{
				MediaType: types.OCIConfigJSON,
				Size:      int64(len(cfgRaw)),
				Digest:    oci.ToV1Hash(cfgHash),
			},
			Annotations: map[string]string{"salt": salt},
		}
		mRaw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return writeRawOCIBlob(t, s, mRaw)
	}

	// 1. Missing top blob -> empty Platforms.
	dMissing := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("01", 32)}
	// 2. Unrecognized JSON top blob -> empty Platforms.
	dUnrecognized := writeRawOCIBlob(t, s, []byte(`{}`))
	// 3. Malformed kindManifest JSON (config is number, failing ParseManifest) -> empty Platforms.
	dBadManifest := writeRawOCIBlob(t, s, []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":123}`))
	// 4. kindManifest with missing config blob -> empty Platforms.
	dMissingCfg := writeRawOCIBlob(t, s, []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":2,"digest":"sha256:`+strings.Repeat("99", 32)+`"}}`))
	// 5. kindManifest with platformless config `{}` -> empty Platforms.
	dEmptyCfg := writeManifestWithConfig([]byte(`{"os":"linux"}`), "no-arch")
	// 5b. kindManifest with unknown/unknown attestation config -> empty Platforms.
	dUnknownCfg := writeManifestWithConfig([]byte(`{"os":"unknown","architecture":"unknown"}`), "single-att")
	// 6. kindManifest with malformed config JSON `[1]` -> empty Platforms.
	dMalformedCfg := writeManifestWithConfig([]byte(`[1]`), "bad-cfg")
	// 7. Valid single manifest (`linux/arm64/v8`) -> 1-element Platforms.
	dSingleArm := writeManifestWithConfig([]byte(`{"os":"linux","architecture":"arm64","variant":"v8"}`), "single-arm")
	// 7b. Valid single manifest carrying OSVersion (`windows/amd64`, `10.0.20348.1`) -> preserves OSVersion.
	dSingleWin := writeManifestWithConfig([]byte(`{"os":"windows","architecture":"amd64","os.version":"10.0.20348.1"}`), "single-win")
	// 8. Malformed kindIndex JSON (manifests is number, failing ParseIndexManifest) -> empty Platforms.
	dBadIndex := writeRawOCIBlob(t, s, []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":123}`))

	// 9. Rich kindIndex exercising every descriptor branch and tie-breaking sort:
	childArmV7 := writeManifestWithConfig([]byte(`{"os":"linux","architecture":"arm","variant":"v7"}`), "child-armv7")
	childUnknownCfg := writeManifestWithConfig([]byte(`{"os":"unknown","architecture":"unknown"}`), "child-att")
	childAmdA := writeManifestWithConfig([]byte(`{"os":"linux","architecture":"amd64"}`), "amd-a")
	childAmdB := writeManifestWithConfig([]byte(`{"os":"linux","architecture":"amd64"}`), "amd-b")
	nestedEmptyIndex := writeRawOCIBlob(t, s, []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[]}`))

	idxManifest := v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{
			// Explicit unknown/unknown attestation -> skipped.
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(childUnknownCfg),
				Platform:  &v1.Platform{OS: "unknown", Architecture: "unknown"},
			},
			// Duplicate linux/amd64 descriptors in reverse digest order -> sorted by (Platform, Digest).
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(maxHash(childAmdA, childAmdB)),
				Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
			},
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(minHash(childAmdA, childAmdB)),
				Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
			},
			// Omitted descriptor platform filled from child config (linux/arm/v7).
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(childArmV7),
			},
			// Omitted descriptor platform whose child config is unknown/unknown -> skipped.
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(childUnknownCfg),
			},
			// Omitted descriptor platform whose child blob is missing -> skipped.
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(dMissing),
			},
			// Omitted descriptor platform whose child blob is an index (not kindManifest) -> skipped.
			{
				MediaType: types.OCIImageIndex,
				Digest:    oci.ToV1Hash(nestedEmptyIndex),
			},
		},
	}
	idxRaw, err := json.Marshal(idxManifest)
	if err != nil {
		t.Fatal(err)
	}
	dRichIndex := writeRawOCIBlob(t, s, idxRaw)

	// 10. Multi-platform OSVersion index exercising:
	//     - two same-os/arch (`windows/amd64`) descriptors differing by OSVersion in reverse OSVersion order
	//       (exercising cmp.Compare(a.Platform.OSVersion, b.Platform.OSVersion) in comparePlatformImage),
	//     - best-effort Variant / OSVersion fill from retained child config without overwriting non-empty descriptor fields,
	//     - OS / Architecture mismatch refusal during best-effort child config fill,
	//     - missing child config blob preservation of descriptor Platform, and
	//     - omitted descriptor platform preserving child config OSVersion.
	childWin20348 := writeManifestWithConfig([]byte(`{"os":"windows","architecture":"amd64","os.version":"10.0.20348.1"}`), "win-20348")
	childWin17763 := writeManifestWithConfig([]byte(`{"os":"windows","architecture":"amd64","os.version":"10.0.17763.1"}`), "win-17763")
	childWin22621 := writeManifestWithConfig([]byte(`{"os":"windows","architecture":"amd64","os.version":"10.0.22621.1"}`), "win-22621")
	childWin26100 := writeManifestWithConfig([]byte(`{"os":"windows","architecture":"amd64","os.version":"10.0.26100.1"}`), "win-26100")
	childArmV7OSV := writeManifestWithConfig([]byte(`{"os":"linux","architecture":"arm","variant":"v7","os.version":"5.15"}`), "arm-v7-515")
	childArmV6OSV := writeManifestWithConfig([]byte(`{"os":"linux","architecture":"arm","variant":"v6","os.version":"6.1"}`), "arm-v6-61")
	childMismatchTarget := writeManifestWithConfig([]byte(`{"os":"linux","architecture":"arm64","variant":"v8","os.version":"9.9"}`), "mismatch-target")

	osvIdxManifest := v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{
			// Listed in reverse OSVersion order to exercise comparePlatformImage OSVersion tie-breaker.
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(childWin20348),
				Platform:  &v1.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"},
			},
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(childWin17763),
				Platform:  &v1.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.17763.1"},
			},
			// Runnable descriptor omitting OSVersion -> filled from retained matching child config.
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(childWin22621),
				Platform:  &v1.Platform{OS: "windows", Architecture: "amd64"},
			},
			// Omitted descriptor platform -> full Platform (including OSVersion) filled from child config.
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(childWin26100),
			},
			// Runnable descriptor with OSVersion="6.1" and empty Variant -> fills Variant="v7" without overwriting OSVersion="6.1".
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(childArmV7OSV),
				Platform:  &v1.Platform{OS: "linux", Architecture: "arm", OSVersion: "6.1"},
			},
			// Runnable descriptor with Variant="v7" and empty OSVersion -> fills OSVersion="6.1" without overwriting Variant="v7".
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(childArmV6OSV),
				Platform:  &v1.Platform{OS: "linux", Architecture: "arm", Variant: "v7"},
			},
			// Runnable descriptor with both Variant and OSVersion non-empty -> skips missing child read and preserves both.
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(dMissing),
				Platform:  &v1.Platform{OS: "linux", Architecture: "arm", Variant: "v8", OSVersion: "6.6"},
			},
			// Runnable descriptor with missing child blob and empty Variant -> keeps descriptor OSVersion untouched.
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(dMissing),
				Platform:  &v1.Platform{OS: "windows", Architecture: "arm64", OSVersion: "10.0.19041.1"},
			},
			// OS mismatch against retained child config -> does not copy child Variant or OSVersion.
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(childMismatchTarget),
				Platform:  &v1.Platform{OS: "freebsd", Architecture: "arm64"},
			},
			// Same OS, Architecture mismatch against retained child config -> does not copy child Variant or OSVersion.
			{
				MediaType: types.OCIManifestSchema1,
				Digest:    oci.ToV1Hash(childMismatchTarget),
				Platform:  &v1.Platform{OS: "linux", Architecture: "riscv64"},
			},
		},
	}
	osvIdxRaw, err := json.Marshal(osvIdxManifest)
	if err != nil {
		t.Fatal(err)
	}
	dOSVIndex := writeRawOCIBlob(t, s, osvIdxRaw)

	// Pure two-Windows-OSVersion index also verified against s.ResolveWithOptions(LocalRef(d)).
	twoWinRaw, err := json.Marshal(v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{
			{
				MediaType: types.OCIManifestSchema1,
				Size:      1,
				Digest:    oci.ToV1Hash(childWin20348),
				Platform:  &v1.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"},
			},
			{
				MediaType: types.OCIManifestSchema1,
				Size:      1,
				Digest:    oci.ToV1Hash(childWin17763),
				Platform:  &v1.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.17763.1"},
			},
			{
				MediaType: types.OCIManifestSchema1,
				Size:      1,
				Digest:    oci.ToV1Hash(childAmdA),
				Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	dTwoWinIndex := writeRawOCIBlob(t, s, twoWinRaw)
	if err := s.appendDescriptor(v1.Descriptor{
		MediaType: types.OCIImageIndex,
		Size:      int64(len(twoWinRaw)),
		Digest:    oci.ToV1Hash(dTwoWinIndex),
	}); err != nil {
		t.Fatal(err)
	}

	allDigests := []oci.Digest{
		dMissing,
		dUnrecognized,
		dBadManifest,
		dMissingCfg,
		dEmptyCfg,
		dUnknownCfg,
		dMalformedCfg,
		dSingleArm,
		dSingleWin,
		dBadIndex,
		dRichIndex,
		dOSVIndex,
		dTwoWinIndex,
	}
	for idx, h := range allDigests {
		if err := s.bk.LocalImagePut(ctx, h, int64(1700001000+idx)); err != nil {
			t.Fatal(err)
		}
	}

	records, err := s.LocalImages(ctx)
	if err != nil {
		t.Fatalf("LocalImages: %v", err)
	}
	if len(records) != len(allDigests) {
		t.Fatalf("len(records) = %d, want %d", len(records), len(allDigests))
	}

	byDigest := make(map[oci.Digest]LocalImageRecord, len(records))
	for i, rec := range records {
		if i > 0 && records[i-1].Digest.String() >= rec.Digest.String() {
			t.Fatalf("LocalImages not sorted by Digest: %s >= %s", records[i-1].Digest, rec.Digest)
		}
		if rec.Platforms == nil {
			t.Fatalf("LocalImages[%s].Platforms is nil, want non-nil slice", rec.Digest)
		}
		byDigest[rec.Digest] = rec
	}

	for _, emptyDigest := range []oci.Digest{dMissing, dUnrecognized, dBadManifest, dMissingCfg, dEmptyCfg, dUnknownCfg, dMalformedCfg, dBadIndex} {
		if got := byDigest[emptyDigest].Platforms; len(got) != 0 {
			t.Fatalf("Platforms for %s = %+v, want empty", emptyDigest, got)
		}
	}

	wantSingle := []PlatformImage{{
		Platform: oci.Platform{OS: "linux", Architecture: "arm64", Variant: "v8"},
		Digest:   dSingleArm,
	}}
	if !slices.Equal(byDigest[dSingleArm].Platforms, wantSingle) {
		t.Fatalf("single manifest Platforms = %+v, want %+v", byDigest[dSingleArm].Platforms, wantSingle)
	}

	wantSingleWin := []PlatformImage{{
		Platform: oci.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"},
		Digest:   dSingleWin,
	}}
	if !slices.Equal(byDigest[dSingleWin].Platforms, wantSingleWin) {
		t.Fatalf("single windows manifest Platforms = %+v, want %+v", byDigest[dSingleWin].Platforms, wantSingleWin)
	}

	loAmd, hiAmd := minHash(childAmdA, childAmdB), maxHash(childAmdA, childAmdB)
	wantRich := []PlatformImage{
		{Platform: oci.Platform{OS: "linux", Architecture: "amd64"}, Digest: loAmd},
		{Platform: oci.Platform{OS: "linux", Architecture: "amd64"}, Digest: hiAmd},
		{Platform: oci.Platform{OS: "linux", Architecture: "arm", Variant: "v7"}, Digest: childArmV7},
	}
	if !slices.Equal(byDigest[dRichIndex].Platforms, wantRich) {
		t.Fatalf("rich index Platforms = %+v, want %+v", byDigest[dRichIndex].Platforms, wantRich)
	}

	loArmV7, hiArmV7 := minHash(childArmV7OSV, childArmV6OSV), maxHash(childArmV7OSV, childArmV6OSV)
	wantOSVIndex := []PlatformImage{
		{Platform: oci.Platform{OS: "freebsd", Architecture: "arm64"}, Digest: childMismatchTarget},
		{Platform: oci.Platform{OS: "linux", Architecture: "arm", Variant: "v7", OSVersion: "6.1"}, Digest: loArmV7},
		{Platform: oci.Platform{OS: "linux", Architecture: "arm", Variant: "v7", OSVersion: "6.1"}, Digest: hiArmV7},
		{Platform: oci.Platform{OS: "linux", Architecture: "arm", Variant: "v8", OSVersion: "6.6"}, Digest: dMissing},
		{Platform: oci.Platform{OS: "linux", Architecture: "riscv64"}, Digest: childMismatchTarget},
		{Platform: oci.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.17763.1"}, Digest: childWin17763},
		{Platform: oci.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"}, Digest: childWin20348},
		{Platform: oci.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.22621.1"}, Digest: childWin22621},
		{Platform: oci.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.26100.1"}, Digest: childWin26100},
		{Platform: oci.Platform{OS: "windows", Architecture: "arm64", OSVersion: "10.0.19041.1"}, Digest: dMissing},
	}
	if !slices.Equal(byDigest[dOSVIndex].Platforms, wantOSVIndex) {
		t.Fatalf("OSVersion index Platforms = %+v, want %+v", byDigest[dOSVIndex].Platforms, wantOSVIndex)
	}

	wantTwoWin := []PlatformImage{
		{Platform: oci.Platform{OS: "linux", Architecture: "amd64"}, Digest: childAmdA},
		{Platform: oci.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.17763.1"}, Digest: childWin17763},
		{Platform: oci.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"}, Digest: childWin20348},
	}
	if !slices.Equal(byDigest[dTwoWinIndex].Platforms, wantTwoWin) {
		t.Fatalf("two-Windows index Platforms = %+v, want %+v", byDigest[dTwoWinIndex].Platforms, wantTwoWin)
	}
	resolvedTwoWin, err := s.ResolveWithOptions(ctx, oci.LocalRef(dTwoWinIndex), RequestOptions{})
	if err != nil {
		t.Fatalf("ResolveWithOptions(LocalRef(dTwoWinIndex)): %v", err)
	}
	if !slices.Equal(resolvedTwoWin.Platforms, wantTwoWin) {
		t.Fatalf("ResolveWithOptions Platforms = %+v, want %+v", resolvedTwoWin.Platforms, wantTwoWin)
	}

	// Direct unit check on compareRefRecord tie-breaking across all 3 tuple positions.
	unsortedRefs := []RefRecord{
		{Registry: "b.io", Repository: "r", Identifier: "v1"},
		{Registry: "a.io", Repository: "z", Identifier: "v1"},
		{Registry: "a.io", Repository: "a", Identifier: "v2"},
		{Registry: "a.io", Repository: "a", Identifier: "v1"},
	}
	slices.SortFunc(unsortedRefs, compareRefRecord)
	if unsortedRefs[0].Identifier != "v1" || unsortedRefs[1].Identifier != "v2" ||
		unsortedRefs[2].Repository != "z" || unsortedRefs[3].Registry != "b.io" {
		t.Fatalf("compareRefRecord order = %+v", unsortedRefs)
	}
}

func minHash(a, b oci.Digest) oci.Digest {
	if a.String() < b.String() {
		return a
	}
	return b
}

func maxHash(a, b oci.Digest) oci.Digest {
	if a.String() > b.String() {
		return a
	}
	return b
}

func TestWinClaimVerifyHandleIdentityAndPairClassification(t *testing.T) {
	idA := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	idB := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 99}

	identityCases := []struct {
		name string
		a, b winHandleMeta
		want bool
	}{
		{
			name: "id128_exact_match",
			a:    winHandleMeta{hasID128: true, vol128: 42, id128: idA},
			b:    winHandleMeta{hasID128: true, vol128: 42, id128: idA},
			want: true,
		},
		{
			name: "id128_zero_vol_nonzero_id_match",
			a:    winHandleMeta{hasID128: true, vol128: 0, id128: idA},
			b:    winHandleMeta{hasID128: true, vol128: 0, id128: idA},
			want: true,
		},
		{
			name: "id128_nonzero_vol_zero_id_match",
			a:    winHandleMeta{hasID128: true, vol128: 42, id128: [16]byte{}},
			b:    winHandleMeta{hasID128: true, vol128: 42, id128: [16]byte{}},
			want: true,
		},
		{
			name: "id128_all_zero_rejected",
			a:    winHandleMeta{hasID128: true, vol128: 0, id128: [16]byte{}},
			b:    winHandleMeta{hasID128: true, vol128: 0, id128: [16]byte{}},
			want: false,
		},
		{
			name: "id128_vol_mismatch",
			a:    winHandleMeta{hasID128: true, vol128: 42, id128: idA},
			b:    winHandleMeta{hasID128: true, vol128: 43, id128: idA},
			want: false,
		},
		{
			name: "id128_fileid_mismatch",
			a:    winHandleMeta{hasID128: true, vol128: 42, id128: idA},
			b:    winHandleMeta{hasID128: true, vol128: 42, id128: idB},
			want: false,
		},
		{
			name: "id128_distinguishes_refs_saturated_basic_indices",
			a:    winHandleMeta{hasID128: true, vol128: 9, id128: idA, hasBasic: true, volBasic: 9, idxHigh: 0xFFFFFFFF, idxLow: 0xFFFFFFFF},
			b:    winHandleMeta{hasID128: true, vol128: 9, id128: idA, hasBasic: true, volBasic: 9, idxHigh: 0xFFFFFFFF, idxLow: 0xFFFFFFFF},
			want: true,
		},
		{
			name: "id128_rejects_distinct_refs_files_with_saturated_basic_indices",
			a:    winHandleMeta{hasID128: true, vol128: 9, id128: idA, hasBasic: true, volBasic: 9, idxHigh: 0xFFFFFFFF, idxLow: 0xFFFFFFFF},
			b:    winHandleMeta{hasID128: true, vol128: 9, id128: idB, hasBasic: true, volBasic: 9, idxHigh: 0xFFFFFFFF, idxLow: 0xFFFFFFFF},
			want: false,
		},
		{
			name: "asymmetric_id128_a_only_falls_back_to_basic",
			a:    winHandleMeta{hasID128: true, vol128: 9, id128: idA, hasBasic: true, volBasic: 9, idxHigh: 1, idxLow: 2},
			b:    winHandleMeta{hasBasic: true, volBasic: 9, idxHigh: 1, idxLow: 2},
			want: true,
		},
		{
			name: "asymmetric_id128_b_only_falls_back_to_basic",
			a:    winHandleMeta{hasBasic: true, volBasic: 9, idxHigh: 1, idxLow: 2},
			b:    winHandleMeta{hasID128: true, vol128: 9, id128: idA, hasBasic: true, volBasic: 9, idxHigh: 1, idxLow: 2},
			want: true,
		},
		{
			name: "basic_refs_invalid_file_id_sentinel_rejected",
			a:    winHandleMeta{hasBasic: true, volBasic: 77, idxHigh: 0xFFFFFFFF, idxLow: 0xFFFFFFFF},
			b:    winHandleMeta{hasBasic: true, volBasic: 77, idxHigh: 0xFFFFFFFF, idxLow: 0xFFFFFFFF},
			want: false,
		},
		{
			name: "basic_high_ffff_low_valid_accepted",
			a:    winHandleMeta{hasBasic: true, volBasic: 77, idxHigh: 0xFFFFFFFF, idxLow: 1},
			b:    winHandleMeta{hasBasic: true, volBasic: 77, idxHigh: 0xFFFFFFFF, idxLow: 1},
			want: true,
		},
		{
			name: "basic_low_ffff_high_valid_accepted",
			a:    winHandleMeta{hasBasic: true, volBasic: 77, idxHigh: 1, idxLow: 0xFFFFFFFF},
			b:    winHandleMeta{hasBasic: true, volBasic: 77, idxHigh: 1, idxLow: 0xFFFFFFFF},
			want: true,
		},
		{
			name: "basic_all_zero_rejected",
			a:    winHandleMeta{hasBasic: true, volBasic: 0, idxHigh: 0, idxLow: 0},
			b:    winHandleMeta{hasBasic: true, volBasic: 0, idxHigh: 0, idxLow: 0},
			want: false,
		},
		{
			name: "basic_only_vol_nonzero_accepted",
			a:    winHandleMeta{hasBasic: true, volBasic: 1, idxHigh: 0, idxLow: 0},
			b:    winHandleMeta{hasBasic: true, volBasic: 1, idxHigh: 0, idxLow: 0},
			want: true,
		},
		{
			name: "basic_only_idxhigh_nonzero_accepted",
			a:    winHandleMeta{hasBasic: true, volBasic: 0, idxHigh: 1, idxLow: 0},
			b:    winHandleMeta{hasBasic: true, volBasic: 0, idxHigh: 1, idxLow: 0},
			want: true,
		},
		{
			name: "basic_only_idxlow_nonzero_accepted",
			a:    winHandleMeta{hasBasic: true, volBasic: 0, idxHigh: 0, idxLow: 1},
			b:    winHandleMeta{hasBasic: true, volBasic: 0, idxHigh: 0, idxLow: 1},
			want: true,
		},
		{
			name: "basic_vol_mismatch",
			a:    winHandleMeta{hasBasic: true, volBasic: 1, idxHigh: 2, idxLow: 3},
			b:    winHandleMeta{hasBasic: true, volBasic: 9, idxHigh: 2, idxLow: 3},
			want: false,
		},
		{
			name: "basic_idxhigh_mismatch",
			a:    winHandleMeta{hasBasic: true, volBasic: 1, idxHigh: 2, idxLow: 3},
			b:    winHandleMeta{hasBasic: true, volBasic: 1, idxHigh: 9, idxLow: 3},
			want: false,
		},
		{
			name: "basic_idxlow_mismatch",
			a:    winHandleMeta{hasBasic: true, volBasic: 1, idxHigh: 2, idxLow: 3},
			b:    winHandleMeta{hasBasic: true, volBasic: 1, idxHigh: 2, idxLow: 9},
			want: false,
		},
		{
			name: "missing_basic_on_a",
			a:    winHandleMeta{},
			b:    winHandleMeta{hasBasic: true, volBasic: 1, idxHigh: 2, idxLow: 3},
			want: false,
		},
		{
			name: "missing_basic_on_b",
			a:    winHandleMeta{hasBasic: true, volBasic: 1, idxHigh: 2, idxLow: 3},
			b:    winHandleMeta{},
			want: false,
		},
	}
	for _, tc := range identityCases {
		if got := sameWinHandleIdentity(tc.a, tc.b); got != tc.want {
			t.Fatalf("sameWinHandleIdentity(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}

	live128A := winHandleMeta{hasStd: true, nlinks: 1, hasID128: true, vol128: 7, id128: idA}
	live128B := winHandleMeta{hasStd: true, nlinks: 1, hasID128: true, vol128: 7, id128: idB}
	liveBasic := winHandleMeta{hasBasic: true, nlinks: 1, volBasic: 7, idxHigh: 10, idxLow: 20}

	pairCases := []struct {
		name       string
		locked     winHandleMeta
		pathAbsent bool
		pathErr    bool
		path       winHandleMeta
		want       winClaimVerifyOutcome
	}{
		{
			name:   "verified_unheld_id128",
			locked: live128A,
			path:   live128A,
			want:   winClaimUnheld,
		},
		{
			name:   "verified_unheld_basic_only_ignores_unset_std_delete_pending",
			locked: winHandleMeta{hasBasic: true, deletePending: true, nlinks: 1, volBasic: 7, idxHigh: 10, idxLow: 20},
			path:   liveBasic,
			want:   winClaimUnheld,
		},
		{
			name:   "locked_missing_std_and_basic_undecided",
			locked: winHandleMeta{hasID128: true, vol128: 7, id128: idA},
			path:   live128A,
			want:   winClaimUndecided,
		},
		{
			name:   "locked_reparse_undecided",
			locked: winHandleMeta{hasStd: true, nlinks: 1, isReparse: true, hasID128: true, vol128: 7, id128: idA},
			path:   live128A,
			want:   winClaimUndecided,
		},
		{
			name:   "locked_dir_undecided",
			locked: winHandleMeta{hasStd: true, nlinks: 1, isDir: true, hasID128: true, vol128: 7, id128: idA},
			path:   live128A,
			want:   winClaimUndecided,
		},
		{
			name:   "locked_posix_unlinked_nlinks_zero_retries_never_unheld",
			locked: winHandleMeta{hasStd: true, nlinks: 0, hasID128: true, vol128: 7, id128: idA},
			path:   live128B,
			want:   winClaimRetry,
		},
		{
			name:   "locked_classic_delete_pending_nlinks_one_retries_never_unheld",
			locked: winHandleMeta{hasStd: true, deletePending: true, nlinks: 1, hasID128: true, vol128: 7, id128: idA},
			path:   live128A,
			want:   winClaimRetry,
		},
		{
			name:   "locked_basic_only_nlinks_zero_retries",
			locked: winHandleMeta{hasBasic: true, nlinks: 0, volBasic: 7, idxHigh: 10, idxLow: 20},
			path:   liveBasic,
			want:   winClaimRetry,
		},
		{
			name:       "path_absent_retries_for_top_of_loop_confirmation",
			locked:     live128A,
			pathAbsent: true,
			want:       winClaimRetry,
		},
		{
			name:    "path_open_error_undecided",
			locked:  live128A,
			pathErr: true,
			want:    winClaimUndecided,
		},
		{
			name:   "path_missing_std_and_basic_undecided",
			locked: live128A,
			path:   winHandleMeta{hasID128: true, vol128: 7, id128: idA},
			want:   winClaimUndecided,
		},
		{
			name:   "path_reparse_undecided",
			locked: live128A,
			path:   winHandleMeta{hasStd: true, nlinks: 1, isReparse: true, hasID128: true, vol128: 7, id128: idA},
			want:   winClaimUndecided,
		},
		{
			name:   "path_dir_undecided",
			locked: live128A,
			path:   winHandleMeta{hasStd: true, nlinks: 1, isDir: true, hasID128: true, vol128: 7, id128: idA},
			want:   winClaimUndecided,
		},
		{
			name:   "path_posix_unlinked_nlinks_zero_retries",
			locked: live128A,
			path:   winHandleMeta{hasStd: true, nlinks: 0, hasID128: true, vol128: 7, id128: idA},
			want:   winClaimRetry,
		},
		{
			name:   "path_classic_delete_pending_retries",
			locked: live128A,
			path:   winHandleMeta{hasStd: true, deletePending: true, nlinks: 1, hasID128: true, vol128: 7, id128: idA},
			want:   winClaimRetry,
		},
		{
			name:   "identity_mismatch_replaced_by_successor_lock_retries",
			locked: live128A,
			path:   live128B,
			want:   winClaimRetry,
		},
		{
			name:   "refs_saturated_basic_without_id128_retries_then_undecided",
			locked: winHandleMeta{hasStd: true, nlinks: 1, hasBasic: true, volBasic: 7, idxHigh: 0xFFFFFFFF, idxLow: 0xFFFFFFFF},
			path:   winHandleMeta{hasStd: true, nlinks: 1, hasBasic: true, volBasic: 7, idxHigh: 0xFFFFFFFF, idxLow: 0xFFFFFFFF},
			want:   winClaimRetry,
		},
	}
	for _, tc := range pairCases {
		if got := classifyWinLockedPair(tc.locked, tc.pathAbsent, tc.pathErr, tc.path); got != tc.want {
			t.Fatalf("classifyWinLockedPair(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}

	// Universal shrink-monotonic property law: classifyWinLockedPair returns
	// winClaimUnheld if and only if both handles are valid live regular files,
	// path opened cleanly, and sameWinHandleIdentity holds.
	metaGen := rapid.Custom(func(rt *rapid.T) winHandleMeta {
		return winHandleMeta{
			hasStd:        rapid.Bool().Draw(rt, "hasStd"),
			deletePending: rapid.Bool().Draw(rt, "deletePending"),
			nlinks:        rapid.SampledFrom([]uint32{0, 1, 2}).Draw(rt, "nlinks"),
			isReparse:     rapid.Bool().Draw(rt, "isReparse"),
			isDir:         rapid.Bool().Draw(rt, "isDir"),
			hasID128:      rapid.Bool().Draw(rt, "hasID128"),
			vol128:        rapid.SampledFrom([]uint64{0, 1, 7}).Draw(rt, "vol128"),
			id128:         rapid.SampledFrom([][16]byte{{}, idA, idB}).Draw(rt, "id128"),
			hasBasic:      rapid.Bool().Draw(rt, "hasBasic"),
			volBasic:      rapid.SampledFrom([]uint32{0, 1, 7}).Draw(rt, "volBasic"),
			idxHigh:       rapid.SampledFrom([]uint32{0, 1, 0xFFFFFFFF}).Draw(rt, "idxHigh"),
			idxLow:        rapid.SampledFrom([]uint32{0, 2, 0xFFFFFFFF}).Draw(rt, "idxLow"),
		}
	})
	rapid.Check(t, func(rt *rapid.T) {
		locked := metaGen.Draw(rt, "locked")
		path := metaGen.Draw(rt, "path")
		pathAbsent := rapid.Bool().Draw(rt, "pathAbsent")
		pathErr := rapid.Bool().Draw(rt, "pathErr")

		got := classifyWinLockedPair(locked, pathAbsent, pathErr, path)
		validLocked := (locked.hasStd || locked.hasBasic) && !locked.isReparse && !locked.isDir &&
			!(locked.hasStd && locked.deletePending) && locked.nlinks > 0
		validPath := !pathAbsent && !pathErr &&
			(path.hasStd || path.hasBasic) && !path.isReparse && !path.isDir &&
			!(path.hasStd && path.deletePending) && path.nlinks > 0
		wantUnheld := validLocked && validPath && sameWinHandleIdentity(locked, path)
		if (got == winClaimUnheld) != wantUnheld {
			rt.Fatalf("classifyWinLockedPair unheld=%v, want %v (locked=%+v absent=%v err=%v path=%+v)",
				got == winClaimUnheld, wantUnheld, locked, pathAbsent, pathErr, path)
		}
	})
}

func TestInspectCanonicalDockerHubAndSentinelUnification(t *testing.T) {
	ctx := context.Background()

	parseStoreGGCRRef := func(raw string) (name.Reference, error) {
		r, err := oci.ParseStoreReference(raw)
		if err != nil {
			return nil, err
		}
		return oci.ToGGCRReference(r)
	}

	// 1. Invalid ParseStoreReference input under mixed-case Docker.IO preserves
	// error rejection.
	if _, err := parseStoreGGCRRef("Docker.IO/BadUpperRepo:v1"); err == nil {
		t.Fatal("ParseStoreReference(Docker.IO/BadUpperRepo:v1) succeeded, want error")
	}

	// 2. Direct RefPut/RefGet with unnormalized name.ParseReference("Docker.IO/...")
	// and name.ParseReference("INDEX.DOCKER.IO/...") canonicalize in refKey and
	// round-trip through Refs() and RemoveRef() with zero ErrCorruptBookkeeping.
	sDirect, _ := newTestStore(t, PullNever, nil)
	dApp := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("1a", 32)}
	dAlp := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("2b", 32)}
	dBusy := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("3c", 32)}
	dLocal := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("4d", 32)}

	for _, seed := range []struct {
		raw       string
		digest    oci.Digest
		lookupAlt string
	}{
		{"Docker.IO/team/app:v1", dApp, "index.docker.io/team/app:v1"},
		{"INDEX.DOCKER.IO/alpine:3.19", dAlp, "alpine:3.19"},
		{"Docker.IO/busybox", dBusy, "docker.io/busybox"},
		{"OCIFS.LOCAL/commits@" + dLocal.String(), dLocal, "ocifs.local/commits@" + dLocal.String()},
	} {
		rawParsed, err := name.ParseReference(seed.raw)
		if err != nil {
			t.Fatalf("name.ParseReference(%q): %v", seed.raw, err)
		}
		if err := sDirect.bk.RefPut(ctx, rawParsed, seed.digest); err != nil {
			t.Fatalf("RefPut(%q): %v", seed.raw, err)
		}
		altParsed, err := parseStoreGGCRRef(seed.lookupAlt)
		if err != nil {
			t.Fatalf("ParseStoreReference(%q): %v", seed.lookupAlt, err)
		}
		gotHash, ok, err := sDirect.bk.RefGet(ctx, altParsed)
		if err != nil || !ok || gotHash != seed.digest {
			t.Fatalf("RefGet(%q) after RefPut(%q) = (%s, %v, %v), want %s", seed.lookupAlt, seed.raw, gotHash, ok, err, seed.digest)
		}
	}

	gotRefs, err := sDirect.Refs(ctx)
	if err != nil {
		t.Fatalf("Refs() after mixed-case Docker Hub puts: %v", err)
	}
	wantRefs := []RefRecord{
		{
			Reference:  "index.docker.io/library/alpine:3.19",
			Registry:   "index.docker.io",
			Repository: "library/alpine",
			Identifier: "3.19",
			Digest:     dAlp,
		},
		{
			Reference:  "index.docker.io/library/busybox:latest",
			Registry:   "index.docker.io",
			Repository: "library/busybox",
			Identifier: "latest",
			Digest:     dBusy,
		},
		{
			Reference:  "index.docker.io/team/app:v1",
			Registry:   "index.docker.io",
			Repository: "team/app",
			Identifier: "v1",
			Digest:     dApp,
		},
		{
			Reference:  "ocifs.local/commits@" + dLocal.String(),
			Registry:   "ocifs.local",
			Repository: "commits",
			Identifier: dLocal.String(),
			Digest:     dLocal,
		},
	}
	if !slices.Equal(gotRefs, wantRefs) {
		t.Fatalf("Refs() = %+v, want %+v", gotRefs, wantRefs)
	}

	// RemoveRef with mixed-case spellings severs every canonical row.
	for _, rmRef := range []string{
		"Docker.IO/team/app:v1",
		"INDEX.DOCKER.IO/alpine:3.19",
		"docker.io/busybox",
		"ocifs.local/commits@" + dLocal.String(),
	} {
		if err := sDirect.RemoveRef(ctx, rmRef); err != nil {
			t.Fatalf("RemoveRef(%q): %v", rmRef, err)
		}
	}
	afterRm, err := sDirect.Refs(ctx)
	if err != nil || len(afterRm) != 0 {
		t.Fatalf("Refs() after RemoveRef = (%+v, %v), want empty", afterRm, err)
	}

	// 3. End-to-end Store.Image + Verifier over mixed-case Docker.IO / INDEX.DOCKER.IO:
	// Verifier receives caller's exact raw spelling while cache + Refs() + RemoveRef()
	// share one canonical key.
	reg := newTestRegistry()
	imgApp := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("app", "v1"))))
	imgAlp := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("alp", "3.19"))))
	imgBusy := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("busy", "latest"))))
	push(t, reg, "index.docker.io/team/app:v1", imgApp)
	push(t, reg, "index.docker.io/library/alpine:3.19", imgAlp)
	push(t, reg, "index.docker.io/library/busybox:latest", imgBusy)

	dir := scratchDir(t)
	sPull := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, reg)
	var seenVerifierRefs []string
	sPull.verifier = func(_ context.Context, id ResolvedIdentity) error {
		seenVerifierRefs = append(seenVerifierRefs, id.Reference)
		return nil
	}
	for _, reqRef := range []string{
		"Docker.IO/team/app:v1",
		"INDEX.DOCKER.IO/alpine:3.19",
		"docker.io/busybox",
	} {
		if _, err := sPull.Image(ctx, reqRef, nil); err != nil {
			t.Fatalf("sPull.Image(%q): %v", reqRef, err)
		}
	}
	wantSeen := []string{"Docker.IO/team/app:v1", "INDEX.DOCKER.IO/alpine:3.19", "docker.io/busybox"}
	if !slices.Equal(seenVerifierRefs, wantSeen) {
		t.Fatalf("Verifier saw references %v, want exact caller spellings %v", seenVerifierRefs, wantSeen)
	}

	// Rejecting Verifier also preserves exact raw spelling in VerificationError.Reference.
	rejectErr := errors.New("denied")
	sPull.verifier = func(_ context.Context, _ ResolvedIdentity) error { return rejectErr }
	var vErr *VerificationError
	if _, err := sPull.Resolve(ctx, "Docker.IO/team/app:v1"); !errors.As(err, &vErr) || vErr.Reference != "Docker.IO/team/app:v1" {
		t.Fatalf("Resolve rejection = (%v, %+v), want Reference=Docker.IO/team/app:v1", err, vErr)
	}
	if err := sPull.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen offline under PullNever: differently-cased spellings hit the cache.
	sOffline := newStoreAt(t, dir, PullNever, linuxAMD64, nil)
	for _, cachedRef := range []string{
		"docker.io/team/app:v1",
		"index.docker.io/team/app:v1",
		"alpine:3.19",
		"Docker.IO/alpine:3.19",
		"Docker.IO/busybox:latest",
		"busybox",
	} {
		if _, err := sOffline.Image(ctx, cachedRef, nil); err != nil {
			t.Fatalf("offline cache hit failed for %q: %v", cachedRef, err)
		}
	}
	pulledRefs, err := sOffline.Refs(ctx)
	if err != nil || len(pulledRefs) != 3 {
		t.Fatalf("sOffline.Refs() = (%+v, %v), want 3 canonical rows", pulledRefs, err)
	}

	// 4. Unified invalid-ID sentinels across ClaimUpper, RemoveUpper, ClaimMount, and NewMountState.
	for _, bad := range []string{"", ".", "..", "a/b", `a\b`, "bad\x00", "bad\x1f"} {
		if _, err := sOffline.ClaimUpper(bad); !errors.Is(err, ErrInvalidUpperName) {
			t.Fatalf("ClaimUpper(%q) = %v, want ErrInvalidUpperName", bad, err)
		}
		if err := sOffline.RemoveUpper(ctx, bad); !errors.Is(err, ErrInvalidUpperName) {
			t.Fatalf("RemoveUpper(%q) = %v, want ErrInvalidUpperName", bad, err)
		}
		if bad != "" {
			// Empty string on ClaimMount / NewMountState draws a random UUID by contract.
			if _, _, err := sOffline.ClaimMount(bad); !errors.Is(err, ErrInvalidMountID) {
				t.Fatalf("ClaimMount(%q) = %v, want ErrInvalidMountID", bad, err)
			}
			if _, _, err := sOffline.NewMountState(bad); !errors.Is(err, ErrInvalidMountID) {
				t.Fatalf("NewMountState(%q) = %v, want ErrInvalidMountID", bad, err)
			}
		}
	}
}

func TestComparePlatformImageTotalOrderAndImageNilGuards(t *testing.T) {
	var nilImg *Image
	if !nilImg.Hash().IsZero() || nilImg.ConfigFile() != nil {
		t.Fatalf("nil Image accessors = (%v, %+v), want (zero, nil)", nilImg.Hash(), nilImg.ConfigFile())
	}
	var zeroImg Image
	if !zeroImg.Hash().IsZero() || zeroImg.ConfigFile() != nil {
		t.Fatalf("zero Image accessors = (%v, %+v), want (zero, nil)", zeroImg.Hash(), zeroImg.ConfigFile())
	}

	dA := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("a", 64)}
	dB := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("b", 64)}
	ordered := []PlatformImage{
		{Platform: oci.Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}, Digest: dA},
		{Platform: oci.Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}, Digest: dB},
		{Platform: oci.Platform{OS: "linux", Architecture: "arm64", Variant: "v8", OSVersion: "1"}, Digest: dA},
		{Platform: oci.Platform{OS: "linux", Architecture: "arm64/v8"}, Digest: dA},
		{Platform: oci.Platform{OS: "linux/arm64", Architecture: "v8"}, Digest: dA},
	}
	for i := range ordered {
		if comparePlatformImage(ordered[i], ordered[i]) != 0 {
			t.Fatalf("comparePlatformImage(%+v, self) != 0", ordered[i])
		}
		for j := i + 1; j < len(ordered); j++ {
			if comparePlatformImage(ordered[i], ordered[j]) >= 0 || comparePlatformImage(ordered[j], ordered[i]) <= 0 {
				t.Fatalf("comparePlatformImage strict order violated for [%d]=%+v vs [%d]=%+v", i, ordered[i], j, ordered[j])
			}
		}
	}
}
