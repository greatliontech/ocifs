package store

import (
	"context"
	"errors"
	"os"

	"github.com/google/uuid"
	"github.com/greatliontech/oslock"
	"github.com/greatliontech/pando"

	"github.com/greatliontech/ocifs/internal/oci"
)

// The ops keyspace (docs/specs/store.md REQ-store-bookkeeping)
// holds one row per in-flight extra-transactional operation: exports,
// archives, index exports, archive loads, sweeps, and consumer holds.
// A row's claim lock (held-lock
// liveness) is its life: while held, its pinned digests are
// collection roots and its recorded temporaries are sweep-exempt.
// Unheld, the row is debris. The ingest lease is not a row at all —
// it is the locks/ingest lock itself (REQ-store-single-writer).

const opRecVersion = 1

// Operation kinds.
const (
	opKindExport = "export"
	// opKindArchive pins an image for an archive's span, as an export
	// row pins its source.
	opKindArchive = "archive"
	opKindIndex   = "index"
	opKindLoad    = "load"
	opKindSweep   = "sweep"
	opKindHold    = "hold"
)

// Hold takes a consumer's hold over an image (api.md REQ-api-hold):
// an op of its own kind pinning the manifest, a collection root while
// the holder lives, crash-released with it. The manifest is checked
// after the pin, when no sweep can take it any more: a hold is never
// granted over a manifest collected before it. The manifest is the
// witness, not the whole subgraph — a sweep that died between a
// layer's deletion and the manifest's leaves debris this check does
// not see, an export under the pin then failing on the missing layer
// as the snapshot rule has it.
func (s *Store) Hold(ctx context.Context, manifest oci.Digest) (*OpClaim, error) {
	if s == nil || s.bk == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	claim, err := s.BeginOp(ctx, opKindHold, []oci.Digest{manifest}, nil)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(s.ociBlobPath(manifest)); err != nil {
		_ = s.EndOp(ctx, claim)
		return nil, &GoneError{Kind: GoneCollected, Digest: manifest}
	}
	return claim, nil
}

// OpRecord is the ops-row value. Owner is diagnostic identity only
// (held-lock liveness): it never decides the op's liveness — the
// claim lock does.
type OpRecord struct {
	Kind  string
	Owner LivenessIdentity
	Pins  []oci.Digest
	Temps []string
}

func encodeOpRecord(rec OpRecord) []byte {
	w := &binWriter{}
	w.byteVal(opRecVersion)
	w.str(rec.Kind)
	w.i64(rec.Owner.Pid)
	w.u64(rec.Owner.StartTime)
	w.str(rec.Owner.PidNS)
	w.str(rec.Owner.BootID)
	w.u64(uint64(len(rec.Pins)))
	for _, p := range rec.Pins {
		w.str(p.Algorithm)
		w.str(p.Hex)
	}
	w.u64(uint64(len(rec.Temps)))
	for _, t := range rec.Temps {
		w.str(t)
	}
	return w.buf
}

// errForeignOpVersion marks an ops row written by a different ocifs
// version: handled as the absent-row case for the record's CONTENT
// (pins and temps unreadable), while the row's liveness stays
// judgeable through its claim lock (REQ-store-bookkeeping).
const errForeignOpVersion Error = "foreign op record version"

// decodeOpRow is decodeMountRow's ops-row sibling: decode failure =
// FOREIGN (present, lock-judgeable, unreadable), never error/absence.
func decodeOpRow(v []byte) (OpRecord, bool) {
	rec, err := decodeOpRecord(v)
	return rec, err != nil
}

func decodeOpRecord(data []byte) (OpRecord, error) {
	var rec OpRecord
	r := &binReader{buf: data}
	ver, err := r.byteVal()
	if err != nil {
		return rec, err
	}
	if ver != opRecVersion {
		return rec, errForeignOpVersion
	}
	if rec.Kind, err = r.str(); err != nil {
		return rec, err
	}
	if rec.Owner.Pid, err = r.i64(); err != nil {
		return rec, err
	}
	if rec.Owner.StartTime, err = r.u64(); err != nil {
		return rec, err
	}
	if rec.Owner.PidNS, err = r.str(); err != nil {
		return rec, err
	}
	if rec.Owner.BootID, err = r.str(); err != nil {
		return rec, err
	}
	n, err := r.u64()
	if err != nil {
		return rec, err
	}
	// Each pin costs at least 2 bytes (two length prefixes).
	if n > uint64(len(r.buf))/2 {
		return rec, errBinTruncated
	}
	for i := uint64(0); i < n; i++ {
		var h oci.Digest
		if h.Algorithm, err = r.str(); err != nil {
			return rec, err
		}
		if h.Hex, err = r.str(); err != nil {
			return rec, err
		}
		rec.Pins = append(rec.Pins, h)
	}
	n, err = r.u64()
	if err != nil {
		return rec, err
	}
	if n > uint64(len(r.buf)) {
		return rec, errBinTruncated
	}
	for i := uint64(0); i < n; i++ {
		t, err := r.str()
		if err != nil {
			return rec, err
		}
		rec.Temps = append(rec.Temps, t)
	}
	if err := r.done(); err != nil {
		return rec, err
	}
	return rec, nil
}

// AcquireIngestLease takes the cross-process ingest lease
// (REQ-store-single-writer): the held locks/ingest claim lock
// itself — no row, no nonce, no in-process slot. Distinct open file
// descriptions exclude each other in-process exactly as across
// processes, a crashed holder's lease releases with its process,
// and a waiter proceeds promptly once the kernel frees the lock,
// cancellably and without leaving abandoned waiters. The lease
// spans content writes through the root-row commit. The caller
// releases with ReleaseIngestLease.
func (s *Store) AcquireIngestLease(ctx context.Context) (*oslock.Lock, error) {
	if s == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	l, err := oslock.Acquire(ctx, s.ingestLockPath())
	if err != nil {
		return nil, unwrapOSLockErr(ctx, err)
	}
	return l, nil
}

// ReleaseIngestLease drops the lease after the root row committed:
// release without unlink — the lease's claim name is the permanent
// singleton the next acquirer reuses (the lock-tier sweep retires
// an unheld leftover, and acquisition recreates the file).
func (s *Store) ReleaseIngestLease(ctx context.Context, l *oslock.Lock) error {
	if l == nil {
		return nil
	}
	return unwrapOSLockErr(ctx, l.Close())
}

// OpClaim is an in-flight operation's held claim: its id names the
// row and the lock file, and the held lock is the op's liveness
// (held-lock liveness).
type OpClaim struct {
	ID   string
	lock *oslock.Lock
}

// BeginOp registers an in-flight operation: claim lock first
// (lock-before-row — the id is freshly generated, so the
// acquisition cannot meet a live holder), then the row, whose pins
// become collection roots and whose temporaries are sweep-exempt
// while the lock is held (REQ-store-gc-roots). The write
// transaction consults the condemned set — op registration runs
// unleased (REQ-store-gc-safe).
func (s *Store) BeginOp(ctx context.Context, kind string, pins []oci.Digest, temps []string) (*OpClaim, error) {
	if s == nil || s.bk == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	id := kind + "-" + uuid.NewString()
	l, err := s.tryAcquireClaim(s.opLockPath(id))
	if err != nil {
		return nil, unwrapOSLockErr(ctx, err)
	}
	err = s.bk.update(ctx, func(tx *pando.Tx) error {
		for _, p := range pins {
			if cond, cerr := s.condemnedByLiveSweep(ctx, tx, p); cerr != nil {
				return cerr
			} else if cond {
				return ErrCondemned
			}
		}
		ks, err := tx.Tree(ksOps)
		if err != nil {
			return err
		}
		return ks.Put([]byte(id), encodeOpRecord(OpRecord{
			Kind:  kind,
			Owner: selfIdentity(),
			Pins:  pins,
			Temps: temps,
		}))
	})
	if err != nil {
		// The claim never vouched for a row: release without
		// unlink — the leftover is an acquirable dead entry for the
		// lock-tier sweep.
		l.Close()
		return nil, err
	}
	return &OpClaim{ID: id, lock: l}, nil
}

// EndOp removes a completed operation's row and retires its claim,
// in that order (row removed, lock file unlinked while held, then
// released).
func (s *Store) EndOp(ctx context.Context, claim *OpClaim) error {
	if claim == nil {
		return nil
	}
	if s == nil || s.bk == nil {
		return ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	err := s.bk.update(ctx, func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksOps)
		if err != nil {
			return err
		}
		_, err = ks.Delete([]byte(claim.ID))
		return err
	})
	if err != nil {
		// The row survives: the claim must stay its witness —
		// release without unlink, exactly the deferral shape.
		claim.lock.Close()
		return err
	}
	return unwrapOSLockErr(ctx, retired(claim.lock.Retire()))
}

// EndOpWithTemps removes an operation's temporary paths before
// deleting its ops row and retiring its claim, in that order
// (fallible filesystem cleanup first, matching reclaimDeadOps). If
// removing any temporary fails, the claim lock is released without
// deleting the row or unlinking the lock file so a later sweep
// retries reclamation.
func (s *Store) EndOpWithTemps(ctx context.Context, c *OpClaim, temps ...string) error {
	if c == nil {
		return nil
	}
	if s == nil || s.bk == nil {
		return ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	acted := true
	var firstErr error
	for _, tmp := range temps {
		if err := removeOpTemp(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
			acted = false
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if !acted {
		c.lock.Close()
		return firstErr
	}
	return s.EndOp(ctx, c)
}

// retired reads a retirement's error: an unlink refused (on windows,
// a foreign opener holding the file without delete sharing) is
// deferred, not failed — the claim has ended, the file left is an
// acquirable dead entry (store.md, held-lock liveness) — while any
// other error the retirement joins with it, a close failing, stands.
func retired(err error) error {
	if err == nil {
		return nil
	}
	multi, ok := err.(interface{ Unwrap() []error })
	if !ok {
		if errors.Is(err, oslock.ErrUnlinkDeferred) {
			return nil
		}
		return err
	}
	parts := multi.Unwrap()
	// The deferral's own wrapping: the sentinel first, the refusal's
	// cause beside it — the deferral whole, nothing else carried. The
	// shape is Retire's (a fmt error of two %w, joined with the close
	// error after it): a join opening with the bare sentinel would
	// read as a deferral too, which Retire never produces.
	if len(parts) > 0 && parts[0] == oslock.ErrUnlinkDeferred {
		return nil
	}
	var rest []error
	for _, e := range parts {
		if e != nil && !errors.Is(e, oslock.ErrUnlinkDeferred) {
			rest = append(rest, e)
		}
	}
	if len(rest) == 0 {
		return nil
	}
	return rest[0]
}

// opClaimHeld is the judge-only three-valued verdict on an op id's
// claim (see claimHeld).
func (s *Store) opClaimHeld(id string) bool {
	p := s.opLockPath(id)
	return claimHeldWith(p, s.claimProbeMutex(p))
}
