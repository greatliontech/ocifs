package store

import (
	"context"
	"errors"
	"os"

	"github.com/google/uuid"
	"github.com/greatliontech/oslock"
	"github.com/greatliontech/pando"

	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/projection"
)

// The mounts keyspace (docs/specs/store.md REQ-store-bookkeeping)
// holds one record per mount, keyed by the mount id: the serving
// process's diagnostic identity, the image digest served, the
// upper name for a writable mount over a store-managed upper, the
// mountpoint path, the projection report (`projection.md`
// REQ-proj-report) — paths as exact bytes — and the report's
// publication flag. Liveness is never read from the record:
// a mount is alive exactly while its claim lock is held
// (held-lock liveness), judged by try-acquisition.

const mountRecVersion = 1

// LivenessIdentity is a recorded process's DIAGNOSTIC identity
// (REQ-store-bookkeeping): it rides rows for inspection and never
// decides liveness — every claim's claim lock does.
type LivenessIdentity struct {
	Pid       int64
	StartTime uint64 // kernel start-time ticks, zero where unavailable
	PidNS     string // PID-namespace identity, empty where unavailable
	BootID    string // boot identity, empty where unavailable
}

// MountRecord is the mounts-row value.
type MountRecord struct {
	Owner      LivenessIdentity
	Image      oci.Digest
	UpperName  string // empty for read-only and caller-upper mounts
	Mountpoint string
	Report     projection.Report
	// Published distinguishes a registered-but-not-yet-published
	// report from a published clean one (docs/specs/store.md
	// REQ-store-bookkeeping):
	// without it a reader mid-mount takes "no omissions" from a
	// report that does not exist yet. Fresh registrations start
	// unpublished. Publication sets it atomically with the report.
	Published bool
}

func encodeMountRecord(rec MountRecord) []byte {
	w := &binWriter{}
	w.byteVal(mountRecVersion)
	w.i64(rec.Owner.Pid)
	w.u64(rec.Owner.StartTime)
	w.str(rec.Owner.PidNS)
	w.str(rec.Owner.BootID)
	w.str(rec.Image.Algorithm)
	w.str(rec.Image.Hex)
	w.str(rec.UpperName)
	w.str(rec.Mountpoint)
	pub := byte(0)
	if rec.Published {
		pub = 1
	}
	w.byteVal(pub)
	w.u64(uint64(len(rec.Report.Entries)))
	for _, e := range rec.Report.Entries {
		w.str(e.Path)
		w.str(string(e.Disposition))
		w.str(string(e.Reason))
		w.str(e.Detail)
	}
	return w.buf
}

// decodeMountRow classifies a mounts-row value for the walkers that
// must not fail on rows they cannot read: a decode failure is a
// FOREIGN row — a future format version, present and judgeable by
// its lock but unreadable — never an error and never absence.
// Walkers classify through this (or its ops sibling), never by
// branching on decodeMountRecord's error directly, so the foreign
// rule cannot diverge between walkers.
func decodeMountRow(v []byte) (MountRecord, bool) {
	rec, err := decodeMountRecord(v)
	return rec, err != nil
}

func decodeMountRecord(data []byte) (MountRecord, error) {
	var rec MountRecord
	r := &binReader{buf: data}
	ver, err := r.byteVal()
	if err != nil {
		return rec, err
	}
	if ver != mountRecVersion {
		return rec, os.ErrNotExist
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
	if rec.Image.Algorithm, err = r.str(); err != nil {
		return rec, err
	}
	if rec.Image.Hex, err = r.str(); err != nil {
		return rec, err
	}
	if rec.UpperName, err = r.str(); err != nil {
		return rec, err
	}
	if rec.Mountpoint, err = r.str(); err != nil {
		return rec, err
	}
	pub, err := r.byteVal()
	if err != nil {
		return rec, err
	}
	rec.Published = pub != 0
	n, err := r.u64()
	if err != nil {
		return rec, err
	}
	// A corrupt count must error, never allocate: each encoded
	// report entry costs at least 4 bytes (four length prefixes).
	if n > uint64(len(r.buf))/4 {
		return rec, errBinTruncated
	}
	// A present record always carries a present entries list — the
	// empty report stays distinguishable from an absent row
	// (REQ-proj-report).
	rec.Report.Entries = make([]projection.ReportEntry, 0, n)
	for i := uint64(0); i < n; i++ {
		var e projection.ReportEntry
		if e.Path, err = r.str(); err != nil {
			return rec, err
		}
		d, err := r.str()
		if err != nil {
			return rec, err
		}
		e.Disposition = projection.Disposition(d)
		reason, err := r.str()
		if err != nil {
			return rec, err
		}
		e.Reason = projection.Reason(reason)
		if e.Detail, err = r.str(); err != nil {
			return rec, err
		}
		rec.Report.Entries = append(rec.Report.Entries, e)
	}
	if err := r.done(); err != nil {
		return rec, err
	}
	return rec, nil
}

func decodeValidatedMountRecord(v []byte) (MountRecord, error) {
	if len(v) == 0 {
		return MountRecord{}, ErrCorruptBookkeeping
	}
	if v[0] != mountRecVersion {
		return MountRecord{}, os.ErrNotExist
	}
	rec, err := decodeMountRecord(v)
	if err != nil || !rec.Image.Valid() || (rec.UpperName != "" && !validMountID(rec.UpperName)) {
		return MountRecord{}, ErrCorruptBookkeeping
	}
	return rec, nil
}

// MountPut writes the mount's record.
func (b *bookkeeping) MountPut(ctx context.Context, id string, rec MountRecord) error {
	return b.update(ctx, func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksMounts)
		if err != nil {
			return err
		}
		return ks.Put([]byte(id), encodeMountRecord(rec))
	})
}

// MountGet loads the mount's record. A missing row is
// os.ErrNotExist.
func (b *bookkeeping) MountGet(ctx context.Context, id string) (MountRecord, error) {
	var rec MountRecord
	err := b.view(ctx, func(rtx *pando.Tx) error {
		ks, err := rtx.Tree(ksMounts)
		if err != nil {
			return err
		}
		v, ok, err := ks.Get([]byte(id))
		if err != nil {
			return err
		}
		if !ok {
			return os.ErrNotExist
		}
		rec, err = decodeValidatedMountRecord(v)
		if err != nil {
			return err
		}
		return nil
	})
	return rec, err
}

// MountRowPresent reports whether a row for id exists in ksMounts
// regardless of record version, so foreign-version rows whose decode
// returns os.ErrNotExist are never mistaken for absent rows.
func (b *bookkeeping) MountRowPresent(ctx context.Context, id string) (bool, error) {
	present := false
	err := b.view(ctx, func(rtx *pando.Tx) error {
		ks, err := rtx.Tree(ksMounts)
		if err != nil {
			return err
		}
		_, ok, err := ks.Get([]byte(id))
		if err != nil {
			return err
		}
		present = ok
		return nil
	})
	return present, err
}

// MountUpdateReport replaces the report inside the mount's record
// and marks it published — read-modify-write in one write
// transaction, so the flag is atomic with the report it marks
// (REQ-store-bookkeeping) and a backend republishing accumulated
// residuals never races another field. Republication is an
// idempotent set.
func (b *bookkeeping) MountUpdateReport(ctx context.Context, id string, rep projection.Report) error {
	return b.update(ctx, func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksMounts)
		if err != nil {
			return err
		}
		v, ok, err := ks.Get([]byte(id))
		if err != nil {
			return err
		}
		if !ok {
			return os.ErrNotExist
		}
		rec, err := decodeValidatedMountRecord(v)
		if err != nil {
			return err
		}
		rec.Report = rep
		rec.Published = true
		return ks.Put([]byte(id), encodeMountRecord(rec))
	})
}

// newMountRecord is the single source of every fresh registration's
// row: this process's liveness identity, an empty report, and —
// structurally, by zero value — unpublished (store.md
// REQ-store-bookkeeping: every fresh registration starts
// unpublished, a remount over a dead row must never inherit the
// dead mount's published report as its own).
func newMountRecord(image oci.Digest, upperName, mountpoint string) MountRecord {
	return MountRecord{
		Owner:      selfIdentity(),
		Image:      image,
		UpperName:  upperName,
		Mountpoint: mountpoint,
	}
}

// DeleteMountRecord removes the mount's record — a failed mount
// attempt leaves no row (REQ-store-mount-registry).
func (s *Store) DeleteMountRecord(ctx context.Context, id string) error {
	if s == nil || s.bk == nil {
		return ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return s.bk.update(ctx, func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksMounts)
		if err != nil {
			return err
		}
		_, err = ks.Delete([]byte(id))
		return err
	})
}

// MountRecord loads a mount's record — the read surface for
// consumers, orchestrators, and inspection (projection.md
// REQ-proj-report reads through the store).
func (s *Store) MountRecord(ctx context.Context, id string) (MountRecord, error) {
	if s == nil || s.bk == nil {
		return MountRecord{}, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !validMountID(id) {
		return MountRecord{}, ErrInvalidMountID
	}
	return s.bk.MountGet(ctx, id)
}

// PublishMountReport replaces the report in the mount's record.
func (s *Store) PublishMountReport(ctx context.Context, id string, rep projection.Report) error {
	if s == nil || s.bk == nil {
		return ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return s.bk.MountUpdateReport(ctx, id, rep)
}

// MountClaim is a live mount's held claim: the mount-id lock and,
// for a writable mount over a store-managed upper, the upper lock —
// acquired before the row they vouch for (held-lock liveness), held
// for the serve, retired at deregistration.
type MountClaim struct {
	mount *oslock.Lock
	upper *oslock.Lock // nil unless writable over a store-managed upper
}

// release closes both locks without unlinking — the deferral shape:
// the claim files persist as acquirable entries.
func (c *MountClaim) release() {
	if c.upper != nil {
		c.upper.Close()
	}
	c.mount.Close()
}

// retire ends both claims: unlink-while-held, then release, per the
// lock-file discipline.
func (c *MountClaim) retire() {
	if c.upper != nil {
		c.upper.Retire()
	}
	c.mount.Retire()
}

// ClaimUpper acquires the named upper's serve claim
// (writable.md REQ-writable-base-binding): the lock is taken
// BEFORE any bookkeeping write for the upper — tree creation and
// the base binding happen under the held claim, so a concurrent
// RemoveUpper (which holds the same lock across its row delete and
// tree removal) can never interleave with an upper being brought
// up. ErrHeld refuses as already-serving. Ownership passes to the
// registration, which folds it into the mount's claim.
func (s *Store) ClaimUpper(name string) (*oslock.Lock, error) {
	if s == nil {
		return nil, ErrNilStore
	}
	if !validMountID(name) {
		return nil, ErrInvalidUpperName
	}
	l, err := s.tryAcquireClaim(s.upperLockPath(name))
	if errors.Is(err, oslock.ErrHeld) {
		return nil, &InUseError{Kind: InUseUpper, Resource: name}
	}
	if err != nil {
		return nil, unwrapOSLockErr(nil, err)
	}
	return l, nil
}

// ClaimMount resolves id (drawing a random UUID when empty),
// validates it against REQ-api-mount-id, and acquires locks/mount-<id>
// before any mounts/<id> directory operation runs so duplicate or
// racing same-id mounts cannot detach or delete a live mount's state.
func (s *Store) ClaimMount(id string) (string, *oslock.Lock, error) {
	if s == nil {
		return "", nil, ErrNilStore
	}
	if id == "" {
		uid, err := uuid.NewRandom()
		if err != nil {
			return "", nil, err
		}
		id = uid.String()
	}
	if !validMountID(id) {
		return "", nil, ErrInvalidMountID
	}
	mountLock, err := s.tryAcquireClaim(s.mountLockPath(id))
	if errors.Is(err, oslock.ErrHeld) {
		return "", nil, &InUseError{Kind: InUseMountID, Resource: id}
	}
	if err != nil {
		return "", nil, unwrapOSLockErr(nil, err)
	}
	return id, mountLock, nil
}

// AbortMountClaim disposes a ClaimMount lock when mount setup aborts
// before RegisterMountRecordClaimed: retiring (unlink-while-held) when
// no dead mounts row exists for id, and closing without unlink when a
// dead row still awaits sweep reclamation.
func (s *Store) AbortMountClaim(ctx context.Context, id string, mountLock *oslock.Lock) {
	if mountLock == nil {
		return
	}
	if s == nil || s.bk == nil {
		mountLock.Close()
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if s.rowExists(ctx, ksMounts, id) {
		mountLock.Close()
		return
	}
	mountLock.Retire()
}

// RegisterMountRecordArbitrated acquires the mount's claim and
// registers its row (REQ-store-mount-registry: lock before row).
// The mount-id lock arbitrates id reuse — a held lock is a live
// mount or a mid-reclamation sweep, refused as in-use either way.
// The named upper's serve claim arrives pre-acquired (ClaimUpper,
// taken before the upper's own bookkeeping writes) and its
// ownership transfers here unconditionally: it folds into the
// returned claim on success and is released on failure. The write
// transaction consults the condemned set (registration runs
// unleased — REQ-store-gc-safe) and overwrites any dead leftover
// row. On failure nothing is held and no row is written.
func (s *Store) RegisterMountRecordArbitrated(ctx context.Context, id string, image oci.Digest, upperName, mountpoint string, upper *oslock.Lock) (*MountClaim, error) {
	if s == nil || s.bk == nil {
		if upper != nil {
			upper.Close()
		}
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	resolvedID, mountLock, err := s.ClaimMount(id)
	if err != nil {
		if upper != nil {
			upper.Close()
		}
		return nil, err
	}
	return s.RegisterMountRecordClaimed(ctx, resolvedID, image, upperName, mountpoint, "", mountLock, upper)
}

// RegisterMountRecordClaimed registers the mount row using a pre-held
// mountLock from ClaimMount (plus optional pre-held upper lock).
// Ownership of both locks transfers unconditionally. If registration
// fails and cleanupStateDir is non-empty, cleanupStateDir is removed
// BEFORE releasing mountLock so no unfenced stateDir deletion races a
// concurrent remount.
func (s *Store) RegisterMountRecordClaimed(ctx context.Context, id string, image oci.Digest, upperName, mountpoint, cleanupStateDir string, mountLock, upper *oslock.Lock) (*MountClaim, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil || s.bk == nil {
		if cleanupStateDir != "" {
			_ = os.RemoveAll(cleanupStateDir)
		}
		if upper != nil {
			upper.Close()
		}
		if mountLock != nil {
			mountLock.Close()
		}
		return nil, ErrNilStore
	}
	claim := &MountClaim{mount: mountLock, upper: upper}
	err := s.bk.update(ctx, func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksMounts)
		if err != nil {
			return err
		}
		// The image digest becomes a root: consult the condemned
		// set — registration runs unleased (REQ-store-gc-safe).
		if cond, cerr := s.condemnedByLiveSweep(ctx, tx, image); cerr != nil {
			return cerr
		} else if cond {
			return ErrCondemned
		}
		return ks.Put([]byte(id), encodeMountRecord(newMountRecord(image, upperName, mountpoint)))
	})
	if err != nil {
		if cleanupStateDir != "" {
			_ = os.RemoveAll(cleanupStateDir)
		}
		if claim.upper != nil {
			claim.upper.Close()
		}
		s.AbortMountClaim(context.WithoutCancel(ctx), id, claim.mount)
		return nil, err
	}
	return claim, nil
}

// DeregisterMount removes the mount's row and retires its claim, in
// that order (REQ-store-mount-registry: row removed, lock file
// unlinked while held, then released) — on clean unmount and on a
// failed mount attempt alike. The store-managed mountpoint
// directory remains for the consumer (api.md REQ-api-mountpoint)
// as collectible scaffolding. A nil claim removes the row only.
func (s *Store) DeregisterMount(ctx context.Context, id string, claim *MountClaim) error {
	if s == nil || s.bk == nil {
		return ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.DeleteMountRecord(ctx, id); err != nil {
		return err
	}
	if deregisterRowDeletedHook != nil {
		deregisterRowDeletedHook()
	}
	if claim != nil {
		claim.retire()
	}
	return nil
}

// deregisterRowDeletedHook fires between DeregisterMount's row
// deletion and its claim retirement — the seam the ordering test
// uses to observe the in-between window (the claim must still be
// held there). Never set outside tests.
var deregisterRowDeletedHook func()
