package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/uuid"
	"github.com/greatliontech/pando"

	"github.com/greatliontech/ocifs/internal/atomicfile"
	"github.com/greatliontech/ocifs/internal/oci"
)

// Collection (docs/specs/store.md REQ-store-gc-roots/safe/collect):
// mark from the transactional root snapshot, walk the OCI graph,
// condemn what is unreachable and past the retention grace inside
// the sweeper's write transaction, then delete files and rows. The
// whole sweep runs under the ingest lease, so every leased writer
// (ingest, commit) is excluded structurally. Unleased root
// publishes consult the condemned set (REQ-store-gc-safe).

// gc keyspace rows. First-seen rows ground the retention grace:
// losing them re-derives conservatively later. Condemned rows carry
// the sweeping op's id. A dead sweeper's condemned rows bind
// nobody.
const (
	gcFirstSeenPrefix = "seen\x00"
	gcCondemnedPrefix = "cond\x00"
)

// GCResult reports a collection pass (api.md REQ-api-gc).
type GCResult struct {
	// CollectedBlobs lists removed digests (oci and content-CAS
	// keys), CollectedPaths removed files and directories outside
	// the digest keyspaces (cached exports, export temporaries,
	// mount state).
	CollectedBlobs []oci.Digest
	CollectedPaths []string
	// ReclaimedMounts lists dead mount ids reclaimed.
	ReclaimedMounts []string
	// ForeignVersionRows lists LIVE mounts or ops rows written by
	// a different ocifs version: their liveness is judged by lock
	// like any row, but a live one's image or pins cannot be read
	// by this binary, so image-tier collection halts visibly — the
	// one irreducible foreign-version conservatism
	// (REQ-store-bookkeeping). Dead foreign rows halt nothing and
	// are never listed.
	ForeignVersionRows []string
	// Deferred lists items whose deletion failed this pass, each in
	// its keyed form — `<tier>\x00<algorithm>\x00<hex>` for a digest
	// tier (oci, cas, layeridx), `path\x00<path>` for a temporary or
	// mount state, `export\x00<path>` for a cached export. They stay
	// condemnation-eligible and retry next pass.
	Deferred []string
}

// CollectOpts configures one pass.
type CollectOpts struct {
	// Grace overrides the store's configured retention grace.
	// Negative means ignore the grace entirely (the wipe-now
	// operator intent).
	Grace time.Duration
}

// Collect runs one full collection pass.
func (s *Store) Collect(ctx context.Context, opts CollectOpts) (*GCResult, error) {
	if s == nil || s.bk == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	res := &GCResult{}

	// The sweep is itself an operation, and it runs under the
	// ingest lease: leased writers and the sweep exclude each other
	// structurally (REQ-store-gc-safe).
	lease, err := s.AcquireIngestLease(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = s.ReleaseIngestLease(context.WithoutCancel(ctx), lease) }()
	sweepOp, err := s.BeginOp(ctx, opKindSweep, nil, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = s.EndOp(context.WithoutCancel(ctx), sweepOp) }()

	// Debris first: dead mounts (rows + state), dead ops rows and
	// their recorded temporaries wherever they live
	// (REQ-store-gc-collect).
	reclaimed, err := s.ReclaimDeadMounts(ctx)
	if err != nil {
		return nil, err
	}
	res.ReclaimedMounts = reclaimed
	if err := s.reclaimDeadOps(ctx, res); err != nil {
		return nil, err
	}
	s.sweepLockTier(ctx)

	// Mark: the transactional root snapshot and the reachable set.
	roots, foreignRows, err := s.rootSet(ctx)
	if err != nil {
		return nil, err
	}
	if len(foreignRows) > 0 {
		// A live foreign-version mounts or ops row makes the mark
		// unjudgeable: its image or pins are unreadable to this
		// binary. Debris was reclaimed above. Image-tier collection
		// stops here, visibly (REQ-store-gc-safe: false-dead — and
		// false-unrooted — never destroys served content).
		res.ForeignVersionRows = foreignRows
		return res, nil
	}
	reachable, err := s.reachableFrom(ctx, roots)
	if err != nil {
		return nil, err
	}

	// Candidates: everything on disk or in rows the reachable set
	// does not name.
	candidates, err := s.unreachableItems(ctx, reachable)
	if err != nil {
		return nil, err
	}

	// gc-keyspace hygiene: first-seen rows for items that became
	// reachable again are dropped — a later re-orphaning starts its
	// grace fresh, and the keyspace stays bounded — and condemned
	// rows of dead sweepers are debris (REQ-store-gc-roots).
	if err := s.gcRowHygiene(ctx, candidates); err != nil {
		return nil, err
	}

	// Grace: an unreachable item younger than the grace is retained
	// (its first-seen row recorded). Older items proceed to
	// condemnation. Grace is pure retention policy —
	// REQ-store-gc-collect.
	due, err := s.applyGrace(ctx, candidates, opts.Grace)
	if err != nil {
		return nil, err
	}
	if len(due) == 0 {
		return res, nil
	}
	if condemnHook != nil {
		condemnHook()
	}

	// Condemn inside one write transaction, re-verifying roots
	// (REQ-store-gc-safe), then delete files, then clear rows in one
	// batched write transaction and compact freed tail units.
	condemned, deferredPaths, condemnForeign, err := s.condemn(ctx, sweepOp.ID, due)
	if err != nil {
		return nil, err
	}
	if len(condemnForeign) > 0 {
		res.ForeignVersionRows = condemnForeign
		return res, nil
	}
	res.Deferred = append(res.Deferred, deferredPaths...)
	var (
		succeededKeys []string
		failedKeys    []string
		layerIdxItems []gcItem
		droppedOCI    []gcItem
	)
	for _, item := range condemned {
		if item.tier == "layeridx" {
			layerIdxItems = append(layerIdxItems, item)
			continue
		}
		if item.tier == "oci" {
			if err := os.Remove(s.ociBlobPath(item.digest)); err != nil && !errors.Is(err, os.ErrNotExist) {
				res.Deferred = append(res.Deferred, item.key())
				failedKeys = append(failedKeys, item.key())
				continue
			}
			droppedOCI = append(droppedOCI, item)
			continue
		}
		if err := s.deleteDiskItem(item, sweepOp.ID, res); err != nil {
			// Deferral, visibly: clear the condemned row, keep the
			// first-seen row — retried next pass.
			res.Deferred = append(res.Deferred, item.key())
			failedKeys = append(failedKeys, item.key())
			continue
		}
		succeededKeys = append(succeededKeys, item.key())
	}
	if len(droppedOCI) > 0 {
		dropSet := make(map[oci.Digest]struct{}, len(droppedOCI))
		for _, it := range droppedOCI {
			dropSet[it.digest] = struct{}{}
		}
		if err := s.dropDescriptors(dropSet); err != nil {
			for _, it := range droppedOCI {
				res.Deferred = append(res.Deferred, it.key())
				failedKeys = append(failedKeys, it.key())
			}
		} else {
			for _, it := range droppedOCI {
				res.CollectedBlobs = append(res.CollectedBlobs, it.digest)
				succeededKeys = append(succeededKeys, it.key())
			}
		}
	}
	if len(succeededKeys)+len(failedKeys)+len(layerIdxItems) > 0 {
		cleanCtx := context.WithoutCancel(ctx)
		if uerr := s.bk.update(cleanCtx, func(tx *pando.Tx) error {
			gcks, err := tx.Tree(ksGC)
			if err != nil {
				return err
			}
			if len(layerIdxItems) > 0 {
				lks, err := tx.Tree(ksLayerIdx)
				if err != nil {
					return err
				}
				for _, it := range layerIdxItems {
					if _, err := lks.Delete(layerKey(it.digest)); err != nil {
						return err
					}
					k := it.key()
					if _, err := gcks.Delete([]byte(gcCondemnedPrefix + k)); err != nil {
						return err
					}
					if _, err := gcks.Delete([]byte(gcFirstSeenPrefix + k)); err != nil {
						return err
					}
				}
			}
			for _, k := range succeededKeys {
				if _, err := gcks.Delete([]byte(gcCondemnedPrefix + k)); err != nil {
					return err
				}
				if _, err := gcks.Delete([]byte(gcFirstSeenPrefix + k)); err != nil {
					return err
				}
			}
			for _, k := range failedKeys {
				if _, err := gcks.Delete([]byte(gcCondemnedPrefix + k)); err != nil {
					return err
				}
			}
			return nil
		}); uerr != nil {
			for _, it := range layerIdxItems {
				res.Deferred = append(res.Deferred, it.key())
			}
		} else {
			for _, it := range layerIdxItems {
				res.CollectedBlobs = append(res.CollectedBlobs, it.digest)
			}
			if len(succeededKeys)+len(layerIdxItems) > 0 {
				_, _ = s.bk.db.CompactStep(cleanCtx, 64)
			}
		}
	}
	return res, nil
}

// gcItem is one collectible: a digest in a tier, or a path.
type gcItem struct {
	// digest items: tier is "oci" or "cas" or "layeridx" or
	// "export". Path items: tier is "path", path set.
	tier   string
	digest oci.Digest
	path   string
}

func (it gcItem) key() string {
	if it.tier == "path" || it.tier == "export" {
		return it.tier + "\x00" + it.path
	}
	return it.tier + "\x00" + it.digest.Algorithm + "\x00" + it.digest.Hex
}

// rootSet snapshots every root transactionally
// (REQ-store-gc-roots).
// markedMount is one mounts row awaiting its liveness verdict —
// snapshotted transactionally, judged by lock OUTSIDE the read
// transaction (a reader slot is a finite coordination resource,
// and a read transaction should not create lock files).
type markedMount struct {
	id      string
	image   oci.Digest
	foreign bool
}

// markedOp is an ops row awaiting the same treatment.
type markedOp struct {
	id      string
	pins    []oci.Digest
	foreign bool
}

func snapshotRootRows(rtx *pando.Tx) (roots []oci.Digest, mountRows []markedMount, opRows []markedOp, err error) {
	refs, err := rtx.Tree(ksRefs)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := walkTree(refs, func(_, v []byte) error {
		if h, herr := oci.ParseDigest(string(v)); herr == nil {
			roots = append(roots, h)
		}
		return nil
	}); err != nil {
		return nil, nil, nil, err
	}
	local, err := rtx.Tree(ksLocalImages)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := walkTree(local, func(k, _ []byte) error {
		if h, ok := digestFromKey(k); ok {
			roots = append(roots, h)
		}
		return nil
	}); err != nil {
		return nil, nil, nil, err
	}
	mounts, err := rtx.Tree(ksMounts)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := walkTree(mounts, func(k, v []byte) error {
		rec, foreign := decodeMountRow(v)
		mountRows = append(mountRows, markedMount{
			id: string(k), image: rec.Image, foreign: foreign,
		})
		return nil
	}); err != nil {
		return nil, nil, nil, err
	}
	uppers, err := rtx.Tree(ksUppers)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := walkTree(uppers, func(_, v []byte) error {
		if h, herr := oci.ParseDigest(string(v)); herr == nil {
			roots = append(roots, h)
		}
		return nil
	}); err != nil {
		return nil, nil, nil, err
	}
	ops, err := rtx.Tree(ksOps)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := walkTree(ops, func(k, v []byte) error {
		rec, foreign := decodeOpRow(v)
		opRows = append(opRows, markedOp{
			id: string(k), pins: rec.Pins, foreign: foreign,
		})
		return nil
	}); err != nil {
		return nil, nil, nil, err
	}
	return roots, mountRows, opRows, nil
}

func (s *Store) finishRootSet(roots []oci.Digest, mountRows []markedMount, opRows []markedOp) ([]oci.Digest, []string) {
	var foreignRows []string
	// Liveness by held lock, judgeable for every row —
	// foreign-version rows included (the lock has no format). A
	// dead row is no root (the judge releases without unlink,
	// leaving disposal to the sweep). Held and UNDECIDED both read
	// live — for a readable row its image roots, for a foreign row
	// it halts image-tier collection visibly
	// (REQ-store-bookkeeping's one irreducible foreign-version
	// conservatism).
	for _, m := range mountRows {
		if !s.mountClaimHeld(m.id) {
			continue
		}
		if m.foreign {
			foreignRows = append(foreignRows, m.id)
			continue
		}
		roots = append(roots, m.image)
	}
	// Ops rows: identical treatment — a LIVE foreign-version op row
	// pins digests this binary cannot read, so it halts image-tier
	// collection exactly like a live foreign mounts row
	// (REQ-store-bookkeeping). Dead rows pin nothing.
	for _, o := range opRows {
		if !s.opClaimHeld(o.id) {
			continue
		}
		if o.foreign {
			foreignRows = append(foreignRows, o.id)
			continue
		}
		roots = append(roots, o.pins...)
	}
	return roots, foreignRows
}

func (s *Store) rootSet(ctx context.Context) ([]oci.Digest, []string, error) {
	if markHook != nil {
		markHook()
	}
	var (
		roots     []oci.Digest
		mountRows []markedMount
		opRows    []markedOp
	)
	err := s.bk.view(ctx, func(rtx *pando.Tx) error {
		var err error
		roots, mountRows, opRows, err = snapshotRootRows(rtx)
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	roots, foreignRows := s.finishRootSet(roots, mountRows, opRows)
	return roots, foreignRows, nil
}

func (s *Store) rootSetTx(tx *pando.Tx) ([]oci.Digest, []string, error) {
	if markHook != nil {
		markHook()
	}
	roots, mountRows, opRows, err := snapshotRootRows(tx)
	if err != nil {
		return nil, nil, err
	}
	roots, foreignRows := s.finishRootSet(roots, mountRows, opRows)
	return roots, foreignRows, nil
}

func digestFromKey(k []byte) (oci.Digest, bool) {
	parts := strings.SplitN(string(k), "\x00", 2)
	if len(parts) != 2 {
		return oci.Digest{}, false
	}
	return oci.Digest{Algorithm: parts[0], Hex: parts[1]}, true
}

// reachableFrom walks the OCI graph: index → child manifests →
// config and layers → layer indexes → content-CAS entries
// (REQ-store-gc-roots). Unreadable pieces terminate their branch —
// what cannot be enumerated cannot mark, and self-heal territory
// stays collectable only when unrooted.
func (s *Store) reachableFrom(ctx context.Context, roots []oci.Digest) (map[string]bool, error) {
	var out map[string]bool
	err := s.bk.view(ctx, func(rtx *pando.Tx) error {
		out = s.reachableFromTx(rtx, roots)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) reachableFromTx(tx *pando.Tx, roots []oci.Digest) map[string]bool {
	reachable := map[string]bool{}
	var walk func(h oci.Digest)
	walk = func(h oci.Digest) {
		key := h.Algorithm + "\x00" + h.Hex
		if reachable["oci\x00"+key] {
			return
		}
		reachable["oci\x00"+key] = true
		raw, err := os.ReadFile(s.ociBlobPath(h))
		if err != nil {
			return
		}
		// Index detection must not depend on the OPTIONAL mediaType
		// field (OCI 1.0 indexes may omit it in the body): a
		// document with a manifests array and no config is an
		// index. Misreading one as a manifest would strand a live
		// root's children unmarked and collect them.
		var probe struct {
			MediaType string          `json:"mediaType"`
			Config    json.RawMessage `json:"config"`
			Manifests json.RawMessage `json:"manifests"`
		}
		if err := json.Unmarshal(raw, &probe); err != nil {
			return
		}
		if len(probe.Manifests) > 0 && len(probe.Config) == 0 {
			var idx v1.IndexManifest
			if err := json.Unmarshal(raw, &idx); err == nil {
				for _, d := range idx.Manifests {
					walk(oci.FromV1Hash(d.Digest))
				}
			}
			return
		}
		var m v1.Manifest
		if err := json.Unmarshal(raw, &m); err != nil {
			return
		}
		if m.Config.Digest.Hex != "" {
			reachable["oci\x00"+m.Config.Digest.Algorithm+"\x00"+m.Config.Digest.Hex] = true
		}
		for _, ld := range m.Layers {
			lkey := ld.Digest.Algorithm + "\x00" + ld.Digest.Hex
			reachable["oci\x00"+lkey] = true
			reachable["layeridx\x00"+lkey] = true
			l, err := layerIdxGetTx(tx, oci.FromV1Hash(ld.Digest))
			if err != nil {
				continue
			}
			for i := range l {
				if !l[i].Digest.IsZero() {
					reachable["cas\x00"+l[i].Digest.Algorithm+"\x00"+l[i].Digest.Hex] = true
				}
			}
		}
		// The manifest digest also keys the exports tier.
		reachable["export\x00"+key] = true
	}
	for _, r := range roots {
		walk(r)
	}
	return reachable
}

// unreachableItems enumerates disk and row state the reachable set
// does not name (REQ-store-gc-roots).
func (s *Store) unreachableItems(ctx context.Context, reachable map[string]bool) ([]gcItem, error) {
	var items []gcItem
	addTempPath := func(p string) {
		items = append(items, gcItem{tier: "path", path: p})
	}
	// Write temporaries in the content tiers are swept in the same
	// single pass as digest blobs: the sweep holds the ingest lease,
	// so no live writer exists — every dot-prefixed temporary here is
	// a crashed write's orphan (including tier-root orphans created in
	// blobs/ by cas.Put before rename into blobs/<algo>/).
	if err := walkContentTier(filepath.Join(s.path, "oci", "blobs"), func(h oci.Digest) {
		if !reachable["oci\x00"+h.Algorithm+"\x00"+h.Hex] {
			items = append(items, gcItem{tier: "oci", digest: h})
		}
	}, addTempPath); err != nil {
		return nil, err
	}
	if err := walkContentTier(filepath.Join(s.path, "blobs"), func(h oci.Digest) {
		if !reachable["cas\x00"+h.Algorithm+"\x00"+h.Hex] {
			items = append(items, gcItem{tier: "cas", digest: h})
		}
	}, addTempPath); err != nil {
		return nil, err
	}
	// exports tier and unowned export op temporaries in a single pass.
	if err := walkExportsTier(filepath.Join(s.path, "exports"), func(h oci.Digest, p string) {
		if !reachable["export\x00"+h.Algorithm+"\x00"+h.Hex] {
			// Keyed by path, judged by digest: the re-mark under the
			// write grant reads the digest, so an export rooted again
			// since — a hold taken meanwhile (api.md REQ-api-hold) —
			// stays.
			items = append(items, gcItem{tier: "export", path: p, digest: h})
		}
	}, func(p string) {
		if !s.tempOwnedByLiveOp(ctx, p) {
			items = append(items, gcItem{tier: "path", path: p})
		}
	}); err != nil {
		return nil, err
	}
	// In-store oci/.load-* archive-staging temporaries owned by no live ops row.
	ociTemps, err := s.unownedOCILoadTempPaths(ctx)
	if err != nil {
		return nil, err
	}
	for _, p := range ociTemps {
		items = append(items, gcItem{tier: "path", path: p})
	}
	// layeridx rows.
	err = s.bk.view(ctx, func(rtx *pando.Tx) error {
		ks, err := rtx.Tree(ksLayerIdx)
		if err != nil {
			return err
		}
		return walkTree(ks, func(k, _ []byte) error {
			if h, ok := digestFromKey(k); ok {
				if !reachable["layeridx\x00"+h.Algorithm+"\x00"+h.Hex] {
					items = append(items, gcItem{tier: "layeridx", digest: h})
				}
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	// Rowless mount scaffolding — skipping any id whose claim is
	// held: registration acquires the lock BEFORE its row exists
	// (lock-before-row), so a mid-registration state directory is
	// rowless yet claimed, and a grace-ignoring sweep must not eat
	// it from under the registrant.
	entries, err := readOptionalDir(filepath.Join(s.path, "mounts"))
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if s.mountClaimHeld(e.Name()) {
			continue
		}
		present, err := s.bk.MountRowPresent(ctx, e.Name())
		if err != nil {
			return nil, err
		}
		if !present {
			items = append(items, gcItem{tier: "path", path: filepath.Join(s.path, "mounts", e.Name())})
		}
	}
	return items, nil
}

// readOptionalDir reads dir, returning (nil, nil) strictly when dir is
// genuinely absent under an existing directory ancestor. On Windows,
// os.ReadDir and os.Lstat both return ERROR_PATH_NOT_FOUND (matching
// os.ErrNotExist) when dir or an ancestor of dir is a regular file; on
// Unix, os.ReadDir also returns os.ErrNotExist when dir or an ancestor
// is a dangling symlink.
func readOptionalDir(dir string) ([]os.DirEntry, error) {
	entries, err := os.ReadDir(dir)
	if err == nil {
		return entries, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if _, lerr := os.Lstat(dir); !errors.Is(lerr, os.ErrNotExist) {
		return nil, err
	}
	for cur := filepath.Clean(dir); ; {
		parent := filepath.Dir(cur)
		fi, statErr := os.Stat(parent)
		if statErr == nil {
			if fi.IsDir() {
				return nil, nil
			}
			return nil, err
		}
		if !errors.Is(statErr, os.ErrNotExist) {
			return nil, err
		}
		if _, lerr := os.Lstat(parent); !errors.Is(lerr, os.ErrNotExist) {
			return nil, err
		}
		if parent == cur {
			return nil, err
		}
		cur = parent
	}
}

func walkContentTier(root string, onDigest func(oci.Digest), onTempPath func(string)) error {
	algos, err := readOptionalDir(root)
	if err != nil {
		return err
	}
	for _, a := range algos {
		p := filepath.Join(root, a.Name())
		if strings.HasPrefix(a.Name(), ".") {
			if !a.IsDir() {
				onTempPath(p)
			}
			continue
		}
		entries, err := readOptionalDir(p)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".") {
				onTempPath(filepath.Join(p, e.Name()))
			} else if !e.IsDir() {
				onDigest(oci.Digest{Algorithm: a.Name(), Hex: e.Name()})
			}
		}
	}
	return nil
}

func walkExportsTier(exportsRoot string, onExport func(oci.Digest, string), onTemp func(string)) error {
	algos, err := readOptionalDir(exportsRoot)
	if err != nil {
		return err
	}
	for _, a := range algos {
		algoDir := filepath.Join(exportsRoot, a.Name())
		entries, err := readOptionalDir(algoDir)
		if err != nil {
			return err
		}
		for _, e := range entries {
			p := filepath.Join(algoDir, e.Name())
			if strings.HasPrefix(e.Name(), ".") {
				if onTemp != nil {
					onTemp(p)
				}
			} else if onExport != nil {
				onExport(oci.Digest{Algorithm: a.Name(), Hex: e.Name()}, p)
			}
		}
	}
	return nil
}

// unownedOpTempPaths enumerates in-store op-temporary paths not owned
// by any live ops row: dot-prefixed entries under exports/<algo>/ and
// .load-* archive-staging directories under oci/ (leaving oci/.tmp-*
// atomicfile write temporaries untouched).
func (s *Store) unownedOpTempPaths(ctx context.Context) ([]string, error) {
	var paths []string
	if err := walkExportsTier(filepath.Join(s.path, "exports"), nil, func(p string) {
		if !s.tempOwnedByLiveOp(ctx, p) {
			paths = append(paths, p)
		}
	}); err != nil {
		return nil, err
	}
	ociTemps, err := s.unownedOCILoadTempPaths(ctx)
	if err != nil {
		return nil, err
	}
	return append(paths, ociTemps...), nil
}

func (s *Store) unownedOCILoadTempPaths(ctx context.Context) ([]string, error) {
	ociRoot := filepath.Join(s.path, "oci")
	ociEntries, err := readOptionalDir(ociRoot)
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, e := range ociEntries {
		if !strings.HasPrefix(e.Name(), ".load-") {
			continue
		}
		p := filepath.Join(ociRoot, e.Name())
		if !s.tempOwnedByLiveOp(ctx, p) {
			paths = append(paths, p)
		}
	}
	return paths, nil
}

// tempOwnedByLiveOp reports whether any live ops row records p, or
// conservatively treats p as owned while a live foreign-version ops
// row holds its claim lock (REQ-store-bookkeeping).
func (s *Store) tempOwnedByLiveOp(ctx context.Context, p string) bool {
	if rest, ok := strings.CutPrefix(filepath.Base(p), ".export-gc-"); ok {
		if opID, _, ok := strings.Cut(rest, "."); ok && strings.HasPrefix(opID, opKindSweep+"-") && validMountID(opID) {
			// Check existence before probing so an already-retired sweep op
			// never has its lock file recreated via O_CREAT after sweepLockTier.
			if _, statErr := os.Lstat(s.opLockPath(opID)); statErr == nil {
				if s.opClaimHeld(opID) {
					return true
				}
			} else if !errors.Is(statErr, fs.ErrNotExist) {
				return true
			}
		}
	}
	type opTemps struct {
		id      string
		temps   []string
		foreign bool
	}
	var rows []opTemps
	verr := dbView(ctx, s.bk, func(rtx *pando.Tx) error {
		ks, err := rtx.Tree(ksOps)
		if err != nil {
			return err
		}
		return walkTree(ks, func(k, v []byte) error {
			rec, foreign := decodeOpRow(v)
			if foreign {
				rows = append(rows, opTemps{id: string(k), foreign: true})
				return nil
			}
			rows = append(rows, opTemps{id: string(k), temps: rec.Temps})
			return nil
		})
	})
	if verr != nil {
		// An undecided read is never a destruction verdict
		// (held-lock liveness): an unreadable ops keyspace reads as
		// "owned" and the path survives this pass.
		return true
	}
	for _, r := range rows {
		if r.foreign {
			if s.opClaimHeld(r.id) {
				return true
			}
			continue
		}
		for _, t := range r.temps {
			if t == p && s.opClaimHeld(r.id) {
				return true
			}
		}
	}
	return false
}

// pathReclaimed reports whether a path candidate has been re-owned
// since enumeration: a mounts state directory whose id's claim is
// now held or whose ksMounts row now exists (leaving any dead row's
// directory to ReclaimDeadMounts under its held claim lock and
// detachStaleMount), or a temporary an op row records (ownedTemps,
// one snapshot per condemnation — the caller defers everything when
// the snapshot is undecided). Condemnation re-checks path items with
// this exactly as it re-marks digests (REQ-store-gc-safe).
func (s *Store) pathReclaimed(p string, mounts *pando.Tree, ownedTemps map[string]string) (bool, error) {
	mountsRoot := filepath.Join(s.path, "mounts") + string(filepath.Separator)
	if rest, ok := strings.CutPrefix(p, mountsRoot); ok {
		id := rest
		if i := strings.IndexByte(rest, filepath.Separator); i >= 0 {
			id = rest[:i]
		}
		if s.mountClaimHeld(id) {
			return true, nil
		}
		_, present, err := mounts.Get([]byte(id))
		if err != nil {
			return false, err
		}
		if present {
			return true, nil
		}
	}
	if op, ok := ownedTemps[p]; ok && s.opClaimHeld(op) {
		return true, nil
	}
	return false, nil
}

// opsTempsTx maps every recorded temporary in tx's ksOps tree to its
// op id — reading tx directly so earlier closures in the same pando
// group-commit batch are visible, no cross-process reader slot is
// consumed under the write grant, and post-admission ctx cancellation
// cannot split digest and path condemnation. Routed through dbView
// (with nil db) only so the undecided-read test seam can inject a
// failure. A nil return means the read was undecided.
func (s *Store) opsTempsTx(ctx context.Context, tx *pando.Tx) map[string]string {
	owned := map[string]string{}
	err := dbView(ctx, nil, func(*pando.Tx) error {
		ks, err := tx.Tree(ksOps)
		if err != nil {
			return err
		}
		return walkTree(ks, func(k, v []byte) error {
			rec, foreign := decodeOpRow(v)
			if foreign {
				return nil // foreign temps unreadable: not matchable
			}
			for _, t := range rec.Temps {
				owned[t] = string(k)
			}
			return nil
		})
	})
	if err != nil {
		return nil
	}
	return owned
}

// applyGrace records first-seen times for new candidates and
// returns those past the grace (REQ-store-gc-collect). A negative
// grace collects everything now.
func (s *Store) applyGrace(ctx context.Context, candidates []gcItem, grace time.Duration) ([]gcItem, error) {
	if len(candidates) == 0 {
		return nil, nil
	}
	now := time.Now().Unix()
	var due []gcItem
	err := s.bk.update(ctx, func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksGC)
		if err != nil {
			return err
		}
		for _, c := range candidates {
			// Any non-positive grace collects on first sight — the
			// zero-configured store and the ignore-grace override
			// behave identically by design.
			if grace <= 0 {
				due = append(due, c)
				continue
			}
			key := []byte(gcFirstSeenPrefix + c.key())
			v, ok, err := ks.Get(key)
			if err != nil {
				return err
			}
			if !ok {
				w := &binWriter{}
				w.i64(now)
				if err := ks.Put(key, w.buf); err != nil {
					return err
				}
				continue
			}
			r := &binReader{buf: v}
			seen, derr := r.i64()
			if derr != nil {
				// Unreadable first-seen: re-derive conservatively
				// later (REQ-store-bookkeeping's gc note).
				w := &binWriter{}
				w.i64(now)
				if err := ks.Put(key, w.buf); err != nil {
					return err
				}
				continue
			}
			if time.Duration(now-seen)*time.Second >= grace {
				due = append(due, c)
			}
		}
		return nil
	})
	return due, err
}

// markHook fires at the top of every mark (rootSet / rootSetTx) — the
// seam that lets a test assert condemn's re-mark runs UNDER the write
// grant: hoisting the mark out of the transaction moves this hook
// with it, and the test's probe write then succeeds where it must
// fail. Never set outside tests.
var markHook func()

// condemnHook fires between the mark and the condemnation — the
// window in which a root may appear after the mark found its content
// unreachable — the seam that lets a test root content there and
// assert the re-mark keeps it. Never set outside tests.
var condemnHook func()

// condemn re-marks and writes the condemned set INSIDE one write
// transaction (REQ-store-gc-safe): the re-mark runs while this
// transaction holds the database's write grant, so every root
// publish is serialized either before it — the write transaction
// under the grant sees all committed roots, and nothing new can
// commit while it is held — or after the condemned rows exist,
// where the publisher's consult refuses. No fence reasoning about
// the acquisition-to-row span is needed: the ordering is the
// writer's own serialization. Items reachable under the re-mark
// are dropped.
func (s *Store) condemn(ctx context.Context, sweepOp string, due []gcItem) ([]gcItem, []string, []string, error) {
	var out []gcItem
	var deferredPaths []string
	var foreign []string
	err := s.bk.update(ctx, func(tx *pando.Tx) error {
		out = nil
		deferredPaths = nil
		foreign = nil
		roots, foreignRows, err := s.rootSetTx(tx)
		if err != nil {
			return err
		}
		if len(foreignRows) > 0 {
			foreign = foreignRows
			return nil // unjudgeable: condemn nothing
		}
		reachable := s.reachableFromTx(tx, roots)
		ownedTemps := s.opsTempsTx(ctx, tx)
		mounts, err := tx.Tree(ksMounts)
		if err != nil {
			return err
		}
		ks, err := tx.Tree(ksGC)
		if err != nil {
			return err
		}
		for _, c := range due {
			if c.tier != "path" && reachable[c.tier+"\x00"+c.digest.Algorithm+"\x00"+c.digest.Hex] {
				continue
			}
			// Path items get the same fresh re-check as digests:
			// ownership may have appeared since enumeration (a
			// registrant claiming the id, an op adopting the temp).
			// An UNDECIDED snapshot defers them VISIBLY: a re-owned
			// path is not garbage and stays silent, but a skip the
			// operator did not cause must never be one they cannot
			// see (Deferred is the vocabulary for exactly this).
			if c.tier == "path" || c.tier == "export" {
				if ownedTemps == nil {
					// The keyed form, matching every other Deferred
					// element (one parse rule for the whole list).
					deferredPaths = append(deferredPaths, c.key())
					continue
				}
				reclaimed, rerr := s.pathReclaimed(c.path, mounts, ownedTemps)
				if rerr != nil {
					return rerr
				}
				if reclaimed {
					continue
				}
			}
			if err := ks.Put([]byte(gcCondemnedPrefix+c.key()), []byte(sweepOp)); err != nil {
				return err
			}
			out = append(out, c)
		}
		return nil
	})
	return out, deferredPaths, foreign, err
}

// condemnedByLiveSweep reports whether the digest is condemned by a
// LIVE sweeper — the consult every unleased root-publishing write
// runs (REQ-store-gc-safe).
func (s *Store) condemnedByLiveSweep(_ context.Context, tx *pando.Tx, h oci.Digest) (bool, error) {
	gcks, err := tx.Tree(ksGC)
	if err != nil {
		return false, err
	}
	ops, err := tx.Tree(ksOps)
	if err != nil {
		return false, err
	}
	// A condemned export is keyed by path, never consulted here: the
	// manifest's own condemnation is what an acquisition must see.
	for _, tier := range []string{"oci", "cas", "layeridx"} {
		v, ok, err := gcks.Get([]byte(gcCondemnedPrefix + tier + "\x00" + h.Algorithm + "\x00" + h.Hex))
		if err != nil {
			return false, err
		}
		if !ok {
			continue
		}
		sweeper := string(v)
		_, opOK, err := ops.Get([]byte(sweeper))
		if err != nil {
			return false, err
		}
		if !opOK {
			// Row gone: a finished sweeper binds nobody, and its
			// stale condemned rows are provably clearable without
			// any lock — the same clearing rule as the dead arm.
			if err := clearCondemnedOf(gcks, sweeper); err != nil {
				return false, err
			}
			continue
		}
		// The sweeper's liveness is its claim lock — one probe,
		// held through the clearing: a dead sweeper binds nobody,
		// and the judge clears its debris rows before releasing
		// (REQ-store-gc-safe) so later consults meet nothing. The
		// release is WITHOUT unlink: the sweeper's row still exists
		// and its file follows the row's own reclamation path
		// (deferral shape — foreign rows defer indefinitely).
		verdict, l := s.judgeClaim(s.opLockPath(sweeper))
		if verdict != claimDead {
			return true, nil // live or undecided: a live sweeper binds
		}
		if err := clearCondemnedOf(gcks, sweeper); err != nil {
			l.Close()
			return false, err
		}
		l.Close()
	}
	return false, nil
}

// sweeperVerdict is a condemned-row judge's three-valued reading.
// The zero value is sweeperLive DELIBERATELY: an error path that
// discards the verdict falls on the safe, binding side.
type sweeperVerdict int

const (
	sweeperLive sweeperVerdict = iota // row present, claim held or undecided
	sweeperDead                       // row present, claim acquirable
	sweeperGone                       // row absent: the sweeper finished
)

// sweeperLiveness is the judge-only reading of a condemned row's
// sweeper (gcRowHygiene): a finished sweeper (row gone) binds
// nobody without any lock probe. Otherwise the claim lock decides,
// non-blocking (this runs inside write transactions). The consult
// probes-and-HOLDS instead, so it does not share this.
func (s *Store) sweeperLiveness(ops *pando.Tree, sweeper string) (sweeperVerdict, error) {
	_, ok, err := ops.Get([]byte(sweeper))
	if err != nil {
		return sweeperLive, err
	}
	if !ok {
		return sweeperGone, nil
	}
	verdict, l := s.judgeClaim(s.opLockPath(sweeper))
	if verdict == claimDead {
		l.Close() // judge-only consult: the deferral shape
		return sweeperDead, nil
	}
	return sweeperLive, nil // live or undecided both bind
}

// clearCondemnedOf deletes every condemned row a sweeper wrote —
// the debris a dead sweeper leaves (its final holder disposes it).
func clearCondemnedOf(gcks *pando.Tree, sweeper string) error {
	var drop [][]byte
	c := gcks.Cursor()
	for ok := c.SeekGE([]byte(gcCondemnedPrefix)); ok; ok = c.Next() {
		k := c.Key()
		if !bytes.HasPrefix(k, []byte(gcCondemnedPrefix)) {
			break
		}
		v, err := c.Value()
		if err != nil {
			return err
		}
		if string(v) == sweeper {
			drop = append(drop, append([]byte(nil), k...))
		}
	}
	if err := c.Err(); err != nil {
		return err
	}
	for _, k := range drop {
		if _, err := gcks.Delete(k); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) deleteDiskItem(it gcItem, sweepOpID string, res *GCResult) error {
	switch it.tier {
	case "cas":
		if err := os.Remove(s.cas.Path(it.digest)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		res.CollectedBlobs = append(res.CollectedBlobs, it.digest)
	case "path":
		if err := forceRemoveTree(it.path); err != nil {
			return err
		}
		res.CollectedPaths = append(res.CollectedPaths, it.path)
	case "export":
		removed, err := removeExportTree(it.path, sweepOpID)
		if err != nil {
			return err
		}
		if removed {
			res.CollectedPaths = append(res.CollectedPaths, it.path)
		}
	}
	return nil
}

// removeExportTree removes a cached export at its final path so that
// no crash leaves a partial tree there for Export's fast path to
// serve whole (REQ-store-gc-collect, REQ-export-cache): the tree is
// renamed to a `.export-gc-<sweepOpID>.<uuid>` temporary beside it —
// one rename, atomic — and removed under that name. Naming the
// active sweep's op ID keeps a concurrent DebrisSweep off the live
// deletion while a crash mid-removal leaves debris the next sweep
// collects immediately once the op lock drops.
func removeExportTree(final, sweepOpID string) (bool, error) {
	tmp := filepath.Join(filepath.Dir(final), ".export-gc-"+sweepOpID+"."+uuid.NewString())
	if err := condemnDir(final, tmp); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return true, removeTree(tmp)
}

// removeTree is the removal a condemned export's temporary goes
// through. A test stands a failing one in for a sweeper that died
// mid-removal.
var removeTree = forceRemoveTree

// forceRemoveTree removes a tree whose recorded modes may make
// directories untraversable (an exported image's read-only dirs): a
// best-effort top-down chmod makes each directory deletable, then
// RemoveAll finishes.
func forceRemoveTree(p string) error {
	if _, err := os.Lstat(p); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	_ = filepath.WalkDir(p, func(q string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			_ = os.Chmod(q, 0o700)
		} else if runtime.GOOS == "windows" && d.Type().IsRegular() {
			// On Windows, DeleteFileW refuses FILE_ATTRIBUTE_READONLY files.
			_ = os.Chmod(q, 0o600)
		}
		return nil
	})
	return os.RemoveAll(p)
}

// removeMountState removes a dead mount's state directory — a
// variable only so the reclamation deferral branch (removal
// failure ⇒ row and lock file both survive) is testable on a
// filesystem where removal works. Never reassigned outside tests.
var removeMountState = os.RemoveAll

// removeOpTemp is removeMountState's sibling for a dead op's
// recorded temporaries (using forceRemoveTree so read-only 0555/0500
// directories inside crashed export temporaries are deletable). Never
// reassigned outside tests.
var removeOpTemp = forceRemoveTree

// dbView is the read-transaction entry every liveness-adjacent
// verdict read goes through — a variable only so the
// undecided-read arms (a failed read must never become a
// destruction verdict) are testable on a healthy database. When bk is
// nil, fn runs directly over an outer write transaction already in
// hand. Never reassigned outside tests.
var dbView = func(ctx context.Context, bk *bookkeeping, fn func(*pando.Tx) error) error {
	if bk == nil {
		return fn(nil)
	}
	return bk.view(ctx, fn)
}

// ReclaimDeadMounts reclaims dead mounts' rows, state directories,
// and claim files (REQ-store-mount-registry): a row whose claim
// lock a try-acquisition takes is a dead mount — the verdict for
// every row, foreign-version rows included (the lock has no
// format) — and holding that acquisition the sweep runs the
// fallible steps first (detach, state-directory removal). Only on
// full success the row goes and the lock file is retired as the
// claim's final holder. Failure releases without unlink — row and
// file persist for retry, never a half-reclaimed id. A racing
// remount of the id meets the held lock and refuses as in-use.
// Returns the reclaimed ids.
func (s *Store) ReclaimDeadMounts(ctx context.Context) ([]string, error) {
	if s == nil || s.bk == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var candidates []string
	err := s.bk.view(ctx, func(rtx *pando.Tx) error {
		ks, err := rtx.Tree(ksMounts)
		if err != nil {
			return err
		}
		return walkTree(ks, func(k, _ []byte) error {
			candidates = append(candidates, string(k))
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	var reclaimed []string
	for _, id := range candidates {
		verdict, l := s.judgeClaimRetry(s.mountLockPath(id))
		if verdict != claimDead {
			// Live or undecided: nothing to reclaim now.
			continue
		}
		stateDir := filepath.Join(s.path, "mounts", id)
		acted := true
		if _, err := os.Stat(stateDir); err == nil {
			detachStaleMount(filepath.Join(stateDir, "mnt"))
			if err := removeMountState(stateDir); err != nil {
				acted = false
			}
		}
		if !acted {
			// Deferral: release without unlink — row and lock file
			// stay for a later sweep (REQ-store-mount-registry).
			l.Close()
			continue
		}
		if err := s.DeleteMountRecord(ctx, id); err != nil {
			l.Close()
			continue
		}
		l.Retire()
		reclaimed = append(reclaimed, id)
	}
	return reclaimed, nil
}

// reclaimDeadOps removes dead ops rows and the temporaries they
// own, wherever they live (REQ-store-gc-collect).
func (s *Store) reclaimDeadOps(ctx context.Context, res *GCResult) error {
	type opRow struct {
		id      string
		temps   []string
		foreign bool
	}
	var rows []opRow
	err := s.bk.view(ctx, func(rtx *pando.Tx) error {
		ks, err := rtx.Tree(ksOps)
		if err != nil {
			return err
		}
		return walkTree(ks, func(k, v []byte) error {
			rec, foreign := decodeOpRow(v)
			rows = append(rows, opRow{id: string(k), temps: rec.Temps, foreign: foreign})
			return nil
		})
	})
	if err != nil {
		return err
	}
	for _, d := range rows {
		// The verdict IS the claim (held-lock liveness): held or
		// undecided rows are live and untouched. An acquired row is
		// dead — temporaries first (fallible), then the row, then
		// the lock file as its final holder. Failure releases
		// without unlink: row and file persist for retry. A dead
		// FOREIGN row defers wholesale: its recorded temporaries
		// are unreadable to this binary and a caller-target
		// temporary is reachable through nothing else, so the row
		// and file stay for a binary that can read them — reclaim
		// what the key alone names, defer what needs the value
		// (in-store dot-temporaries still fall to the orphan sweep
		// as unowned debris).
		if d.foreign {
			continue
		}
		verdict, l := s.judgeClaimRetry(s.opLockPath(d.id))
		if verdict != claimDead {
			continue
		}
		acted := true
		for _, tmp := range d.temps {
			if err := removeOpTemp(tmp); err != nil {
				acted = false
				continue
			}
			res.CollectedPaths = append(res.CollectedPaths, tmp)
		}
		if !acted {
			l.Close()
			continue
		}
		err := s.bk.update(ctx, func(tx *pando.Tx) error {
			ks, err := tx.Tree(ksOps)
			if err != nil {
				return err
			}
			_, err = ks.Delete([]byte(d.id))
			return err
		})
		if err != nil {
			l.Close()
			continue
		}
		l.Retire()
	}
	return nil
}

// DebrisSweep is the initialization sweep (REQ-store-gc-collect):
// dead mount and ops rows, stranded lock files, unowned in-store op
// temporaries — no reachability mark, no grace.
func (s *Store) DebrisSweep(ctx context.Context) (*GCResult, error) {
	if s == nil || s.bk == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	res := &GCResult{}
	reclaimed, err := s.ReclaimDeadMounts(ctx)
	if err != nil {
		return nil, err
	}
	res.ReclaimedMounts = reclaimed
	if err := s.reclaimDeadOps(ctx, res); err != nil {
		return nil, err
	}
	s.sweepLockTier(ctx)
	orphanTemps, err := s.unownedOpTempPaths(ctx)
	if err != nil {
		return nil, err
	}
	for _, p := range orphanTemps {
		if err := removeOpTemp(p); err == nil {
			res.CollectedPaths = append(res.CollectedPaths, p)
		}
	}
	return res, nil
}

// AutoCollect runs a collection pass at a garbage-creating
// transition when automatic collection is enabled
// (REQ-store-gc-collect). Failures are deliberately swallowed: the
// transition's own outcome must not depend on collection, and the
// garbage stays for the next pass.
func (s *Store) AutoCollect(ctx context.Context) {
	if s == nil || !s.autoGC {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	_, _ = s.Collect(context.WithoutCancel(ctx), CollectOpts{Grace: s.gcGrace})
}

// ErrCondemned reports a root publication refused because a live
// sweep is deleting the digest (REQ-store-gc-safe): the caller
// backs out to its acquisition and retries — presence re-verifies
// and re-ingest happens under the lease.
const ErrCondemned Error = "digest condemned by a live sweep; retry from acquisition"

// dropDescriptors removes every digest in drop from oci/index.json in a single
// pass, skipping the rewrite and fsync when none of the deleted OCI blobs were
// top-level descriptors listed in index.json.
func (s *Store) dropDescriptors(drop map[oci.Digest]struct{}) error {
	if len(drop) == 0 {
		return nil
	}
	idxPath := filepath.Join(s.path, "oci", "index.json")
	raw, err := os.ReadFile(idxPath)
	if err != nil {
		return err
	}
	var idx v1.IndexManifest
	if err := json.Unmarshal(raw, &idx); err != nil {
		return err
	}
	origLen := len(idx.Manifests)
	kept := idx.Manifests[:0]
	for _, d := range idx.Manifests {
		if _, rm := drop[oci.FromV1Hash(d.Digest)]; !rm {
			kept = append(kept, d)
		}
	}
	if len(kept) == origLen {
		return nil
	}
	idx.Manifests = kept
	out, err := json.MarshalIndent(idx, "", "   ")
	if err != nil {
		return err
	}
	return atomicfile.Write(idxPath, bytes.NewReader(out), 0o644)
}

// gcRowHygiene drops first-seen rows whose item is no longer a
// candidate (it re-rooted) and condemned rows whose sweeper is dead
// or gone.
func (s *Store) gcRowHygiene(ctx context.Context, candidates []gcItem) error {
	cand := make(map[string]bool, len(candidates))
	for _, c := range candidates {
		cand[c.key()] = true
	}
	return s.bk.update(ctx, func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksGC)
		if err != nil {
			return err
		}
		ops, err := tx.Tree(ksOps)
		if err != nil {
			return err
		}
		var drop [][]byte
		if err := walkTree(ks, func(k, v []byte) error {
			key := string(k)
			switch {
			case strings.HasPrefix(key, gcFirstSeenPrefix):
				if !cand[strings.TrimPrefix(key, gcFirstSeenPrefix)] {
					drop = append(drop, append([]byte(nil), k...))
				}
			case strings.HasPrefix(key, gcCondemnedPrefix):
				verdict, err := s.sweeperLiveness(ops, string(v))
				if err != nil {
					return err
				}
				if verdict != sweeperLive {
					drop = append(drop, append([]byte(nil), k...))
				}
			}
			return nil
		}); err != nil {
			return err
		}
		for _, k := range drop {
			if _, err := ks.Delete(k); err != nil {
				return err
			}
		}
		return nil
	})
}
