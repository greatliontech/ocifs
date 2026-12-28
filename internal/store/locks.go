package store

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/greatliontech/oslock"
	"github.com/greatliontech/pando"

	"github.com/greatliontech/ocifs/internal/oci"
)

// The locks tier (docs/specs/store.md REQ-store-layout, held-lock
// liveness): one empty lock file per claim under locks/, whose
// advisory lock is the store's only liveness authority, plus the
// transient soundness-probe file of a store open. Claim names are
// single path elements by construction — mount ids and upper names
// pass the mount-id rule (REQ-api-mount-id) before reaching a path
// helper, and op ids are generated — and the kind set is
// prefix-free (no kind equals another kind followed by "-", the
// property injectivity rests on), so no id can forge another
// kind's claim file.

// locksDirOf is the tier's one name site.
func locksDirOf(path string) string { return filepath.Join(path, "locks") }

func (s *Store) locksDir() string { return locksDirOf(s.path) }

// claimLockPath is the single constructor of claim-file names: the
// kind prefix carries the injectivity, the name its identity.
func (s *Store) claimLockPath(kind, name string) string {
	return filepath.Join(s.locksDir(), kind+"-"+name)
}

// mountLockPath is the claim lock file for mount id (held for the
// serve, acquirable = the mount is dead).
func (s *Store) mountLockPath(id string) string {
	return s.claimLockPath("mount", id)
}

// upperLockPath is the claim lock file for a store-managed upper's
// writable serve (writable.md REQ-writable-base-binding).
func (s *Store) upperLockPath(name string) string {
	return s.claimLockPath("upper", name)
}

// opLockPath is the claim lock file for an in-flight operation's
// row and owned temporaries (REQ-store-bookkeeping ops clause).
func (s *Store) opLockPath(id string) string {
	return s.claimLockPath("op", id)
}

// exportLockPath serializes ExportVerified verification, condemnation, and
// atomic replacement for a single manifest digest so concurrent racers cannot
// condemn a freshly published pristine cached export.
func (s *Store) exportLockPath(h oci.Digest) string {
	return s.claimLockPath("export", h.Algorithm+"-"+h.Hex)
}

// ingestLockPath is the ingest lease itself — not a row at all
// (REQ-store-single-writer).
func (s *Store) ingestLockPath() string {
	return filepath.Join(s.locksDir(), "ingest")
}

// upperDirOf is the uppers tier's one name site for a named upper's
// dialect-tree root.
func upperDirOf(path, name string) string {
	return filepath.Join(path, "uppers", name)
}

// UpperDir returns the named upper's dialect root without creating
// or validating anything.
func (s *Store) UpperDir(name string) string {
	if s == nil {
		return ""
	}
	return filepath.Join(upperDirOf(s.path, name), "upper")
}

// UpperBaseError reports that a store-managed named upper is already bound to
// a different base image digest (writable.md REQ-writable-base-binding).
type UpperBaseError struct {
	Name     string
	Recorded oci.Digest
	Base     oci.Digest
}

func (e *UpperBaseError) Error() string {
	if e == nil {
		return "ocifs: upper base mismatch"
	}
	return "upper " + strconv.Quote(e.Name) + " is bound to base " + e.Recorded.String() + "; refusing base " + e.Base.String() + " — a whiteout set produced over one base applied to another materializes a tree nobody wrote"
}

// NewUpper creates (or reopens) the store-managed upper named name,
// binding it to base on first use: the binding record is created
// atomically without replacement, and the loser of a creation race
// reads the winner's binding and validates against it
// (REQ-writable-base-binding). The returned directory is the dialect
// tree root.
func (s *Store) NewUpper(ctx context.Context, name string, base oci.Digest) (string, error) {
	if s == nil || s.bk == nil {
		return "", ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !validMountID(name) {
		return "", ErrInvalidUpperName
	}
	dir := s.UpperDir(name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	recorded, err := s.bk.UpperBind(ctx, name, base)
	if err != nil {
		return "", err
	}
	if recorded != base {
		return "", &UpperBaseError{Name: name, Recorded: recorded, Base: base}
	}
	return dir, nil
}

// claimVerdict is the three-valued judgment of a claim's lock file
// (held-lock liveness, store.md). judgeClaim is the ONLY derivation
// site: call sites branch on these named values, never on raw error
// shapes — parallel derivations are how one arm drifts when the
// verdict rules change.
type claimVerdict int

const (
	// claimLive: the try-lock blocked — a live holder, frozen
	// processes included. Nothing is held by the judge.
	claimLive claimVerdict = iota
	// claimDead: the try-lock acquired — the previous holder is
	// gone and the acquisition IS the claim: the caller is now the
	// claim's holder and must end it with exactly one of
	// Lock.Retire (final-holder disposal — unlink while held, then
	// release) or Lock.Close (deferral — release without unlink,
	// row and file persist for retry).
	claimDead
	// claimUndecided: any other outcome (open failure, permission
	// problem) — never death. The caller treats the claim as live
	// and retries later.
	claimUndecided
)

func (s *Store) claimProbeMutex(path string) *sync.RWMutex {
	if s == nil {
		return nil
	}
	base := filepath.Base(path)
	h := uint64(14695981039346656037)
	for i := 0; i < len(base); i++ {
		h ^= uint64(base[i])
		h *= 1099511628211
	}
	return &s.claimProbeStripes[h%uint64(len(s.claimProbeStripes))]
}

func (s *Store) tryAcquireClaimWith(path string, onAcquire func(*oslock.Lock)) (*oslock.Lock, error) {
	mu := s.claimProbeMutex(path)
	delay := 50 * time.Microsecond
	for attempt := 0; ; attempt++ {
		if mu != nil {
			mu.Lock()
		}
		l, err := oslock.TryAcquire(path)
		if err == nil && onAcquire != nil {
			onAcquire(l)
			l = nil
		}
		if mu != nil {
			mu.Unlock()
		}
		if !errors.Is(err, oslock.ErrHeld) || attempt >= 4 {
			return l, err
		}
		time.Sleep(delay)
		delay *= 2
	}
}

// tryAcquireClaim acquires an exclusive claim lock without blocking on live
// holders, fencing against in-process shared-lock claimHeld probes across
// oslock.TryAcquire's open-to-flock window and retrying brief sub-millisecond
// cross-process shared-lock probe overlaps. Must only be called outside
// bookkeeping transactions.
func (s *Store) tryAcquireClaim(path string) (*oslock.Lock, error) {
	return s.tryAcquireClaimWith(path, nil)
}

func classifyClaimAcquire(l *oslock.Lock, err error) (claimVerdict, *oslock.Lock) {
	switch {
	case err == nil:
		return claimDead, l
	case errors.Is(err, oslock.ErrHeld):
		return claimLive, nil
	default:
		return claimUndecided, nil
	}
}

// judgeClaim renders the single-shot verdict on a claim lock file without
// sleeping (safe inside bookkeeping write transactions), fenced against
// in-process shared-lock claimHeld probes on the same stripe. For claimDead
// the returned Lock is non-nil and owned by the caller (see claimDead's
// disposal contract). For every other verdict it is nil.
func (s *Store) judgeClaim(path string) (claimVerdict, *oslock.Lock) {
	mu := s.claimProbeMutex(path)
	if mu != nil {
		mu.Lock()
	}
	l, err := oslock.TryAcquire(path)
	if mu != nil {
		mu.Unlock()
	}
	return classifyClaimAcquire(l, err)
}

// judgeClaimRetry renders the verdict on a claim lock file outside database
// transactions, fencing against in-process shared-lock claimHeld probes and
// retrying brief sub-millisecond cross-process shared-lock probe overlaps.
func (s *Store) judgeClaimRetry(path string) (claimVerdict, *oslock.Lock) {
	l, err := s.tryAcquireClaim(path)
	return classifyClaimAcquire(l, err)
}

// maxClaimProbeRetries bounds claimHeld retries under concurrent lock-file
// retire/recreate inode churn before conservatively reporting held.
const maxClaimProbeRetries = 16

// mountClaimHeld probes whether a mount id's claim lock is held without
// creating or unlinking files in locks/.
func (s *Store) mountClaimHeld(id string) bool {
	p := s.mountLockPath(id)
	return claimHeldWith(p, s.claimProbeMutex(p))
}

// upperClaimHeld probes whether a named upper's serve claim lock is held
// without creating or unlinking files in locks/.
func (s *Store) upperClaimHeld(name string) bool {
	p := s.upperLockPath(name)
	return claimHeldWith(p, s.claimProbeMutex(p))
}

// rowExists reports whether ANY row occupies the id in the named
// keyspace — decodable or foreign — with an undecided read counting
// as existing (never a destruction verdict). Deliberately RAW
// presence, not decodeMountRow/decodeOpRow classification: its one
// consumer (sweepLockTier) asks "does residue exist", and a foreign
// row is residue exactly like a native one.
func (s *Store) rowExists(ctx context.Context, keyspace, id string) bool {
	exists := true
	err := dbView(ctx, s.bk, func(rtx *pando.Tx) error {
		ks, err := rtx.Tree(keyspace)
		if err != nil {
			return err
		}
		_, ok, err := ks.Get([]byte(id))
		if err != nil {
			return err
		}
		exists = ok
		return nil
	})
	return exists || err != nil
}

func lockEntryResidueRow(name string) (keyspace, id string, hasRow bool) {
	if id, ok := strings.CutPrefix(name, "mount-"); ok {
		return ksMounts, id, true
	}
	if id, ok := strings.CutPrefix(name, "op-"); ok {
		return ksOps, id, true
	}
	return "", "", false
}

// sweepLockTier disposes of dead claims' lock files
// (REQ-store-gc-roots): for each locks/ file, try-lock — blocked
// means live, untouched. Acquired means the claim is dead, and the
// sweep unlinks as its final holder once no residue survives. A
// mount claim whose row still exists keeps its file with the row
// (the reclamation deferral shape — the row-driven sweep owns that
// disposal). Every other unheld file (a crashed registration's
// claim, a crashed opener's probe, a retired serve's upper file)
// has no residue and retires here.
func (s *Store) sweepLockTier(ctx context.Context) {
	ents, err := os.ReadDir(s.locksDir())
	if err != nil {
		return
	}
	for _, e := range ents {
		name := e.Name()
		p := filepath.Join(s.locksDir(), name)
		ks, id, hasRow := lockEntryResidueRow(name)
		if !hasRow {
			// Retire residue-free locks (such as stranded upper, probe,
			// or export locks) under the path's claimProbeStripes write
			// lock so concurrent Uppers() readers never observe the
			// sweeper's own transient disposal lock as Active=true.
			_, _ = s.tryAcquireClaimWith(p, func(l *oslock.Lock) {
				_ = l.Retire()
			})
			continue
		}
		v, l := s.judgeClaimRetry(p)
		if v != claimDead {
			continue // live or undecided: untouched
		}
		// RAW row existence, never decodability: a foreign-version
		// row deliberately reads as absent through the decoding
		// getters (heal-as-absent), but its FILE must stay with the
		// row (the deferral shape). Only a proven-absent row makes
		// the file residue-free. An undecided read keeps it too.
		if s.rowExists(ctx, ks, id) {
			l.Close()
			continue
		}
		_ = l.Retire()
	}
}

// probeAcquireTimeout bounds the probe's first acquisition: on a
// fresh unique path nothing can legitimately hold the lock, so the
// budget only covers transient open failures — and turns a
// filesystem reporting phantom contention into a loud, bounded
// refusal instead of a hung store open.
const probeAcquireTimeout = 5 * time.Second

// newStoreProbe is NewStore's soundness probe — a variable only so
// the refusal wiring is testable on a filesystem whose locks work.
// Never reassigned outside tests.
var newStoreProbe = probeLockingSoundness

// probeLockingSoundness refuses a filesystem whose advisory locks
// are broken (REQ-store-adopt): while a probe lock is held, a
// second open file description's try-lock on the same file must
// observe contention. The probe file's name is unique per opener,
// so concurrent store opens never read each other's live probe as
// their own filesystem's verdict. The file is retired
// (unlink-while-held) on the way out, and a crash-orphaned probe
// file is an ordinary unheld locks/ entry for the sweep.
func probeLockingSoundness(locksDir string) error {
	return probeLockingSoundnessWith(locksDir, oslock.TryAcquire)
}

// probeAcquire takes the probe lock: blocking with the bounded
// budget, never a bare try — a transient open failure must not
// refuse a healthy store, and a filesystem reporting phantom
// contention must surface as a bounded timeout, not a misdirecting
// held-by-a-live-process error.
func probeAcquire(p string) (*oslock.Lock, error) {
	ctx, cancel := context.WithTimeout(context.Background(), probeAcquireTimeout)
	defer cancel()
	return oslock.Acquire(ctx, p)
}

func splitOSLockProbeCause(ctx context.Context, err error) (error, string) {
	if err == nil {
		return nil, ""
	}
	if ctxErr := ContextErr(ctx, err); ctxErr != nil {
		return ctxErr, ""
	}
	var oe oci.Error
	if errors.As(err, &oe) {
		return oe, ""
	}
	var pe *os.PathError
	if errors.As(err, &pe) {
		return pe, ""
	}
	var le *os.LinkError
	if errors.As(err, &le) {
		return le, ""
	}
	var se *os.SyscallError
	if errors.As(err, &se) {
		return se, ""
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno, ""
	}
	for _, target := range [...]error{fs.ErrNotExist, fs.ErrPermission, fs.ErrExist, fs.ErrClosed, fs.ErrInvalid} {
		if errors.Is(err, target) {
			return target, ""
		}
	}
	return nil, err.Error()
}

func unwrapOSLockErr(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	cause, detail := splitOSLockProbeCause(ctx, err)
	if cause != nil {
		return cause
	}
	return &StoreError{Kind: StoreLockProbeIO, detail: detail}
}

// probeLockingSoundnessWith is the probe with the second
// description's try injectable — the only seam through which the
// refusal and undecided arms are reachable on a filesystem whose
// locks actually work. The first acquisition is probeAcquire by
// construction (no parameter to miswire). Only the verdict-
// rendering try varies.
func probeLockingSoundnessWith(locksDir string, try func(string) (*oslock.Lock, error)) error {
	p := filepath.Join(locksDir, "probe-"+uuid.NewString())
	held, err := probeAcquire(p)
	if err != nil {
		cause, _ := splitOSLockProbeCause(nil, err)
		return &StoreError{Kind: StoreLockProbeIO, detail: "acquiring the probe lock", Err: cause}
	}
	second, err := try(p)
	if errors.Is(err, oslock.ErrHeld) {
		// Sound: the held lock excluded the second description. The
		// verdict is already rendered. Retirement is best-effort
		// disposal (an unlink deferral or close error leaves an
		// unheld probe file — an ordinary acquirable dead entry,
		// never grounds to refuse a proven-sound store).
		_ = held.Retire()
		return nil
	}
	if err == nil {
		second.Close()
	}
	_ = held.Retire()
	if err != nil {
		// Neither held nor granted: the probe could not judge —
		// surfaced as undecided, never a soundness verdict.
		cause, detail := splitOSLockProbeCause(nil, err)
		return &StoreError{Kind: StoreLockProbeIO, detail: detail, Err: cause}
	}
	return &StoreError{Kind: StoreLockingUnsound}
}
