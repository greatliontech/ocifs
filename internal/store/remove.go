package store

import (
	"bytes"
	"context"
	"errors"
	"os"
	"slices"
	"strings"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/greatliontech/oslock"
	"github.com/greatliontech/pando"

	"github.com/greatliontech/ocifs/internal/oci"
)

// Removal severs roots (api.md REQ-api-remove): content becomes
// garbage for collection rather than being deleted inline.

// RemoveRef deletes the cached resolution for ref — the cached
// row, not the remote. A missing row is not an error: the root is
// equally severed.
func (s *Store) RemoveRef(ctx context.Context, refStr string) error {
	if s == nil || s.bk == nil {
		return ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	parsed, err := oci.ParseStoreReference(refStr)
	if err != nil {
		return err
	}
	ref, err := oci.ToGGCRReference(parsed)
	if err != nil {
		return err
	}
	err = s.bk.update(ctx, func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksRefs)
		if err != nil {
			return err
		}
		_, err = ks.Delete(refKey(ref))
		return err
	})
	if err != nil {
		return err
	}
	s.AutoCollect(ctx)
	return nil
}

// liveMounts is what the mounts keyspace serves right now: the image
// each live mount serves, by the mount's id, and the ids of live rows
// this version cannot read, whose image is unknown. Liveness is the
// claim's, by try-lock, non-blocking inside the write transaction
// (held-lock liveness ordering). Undecided is never read as dead.
type liveMounts struct {
	served  map[oci.Digest][]string
	foreign []string
}

// liveOpPins is what live in-flight operations pin right now: every
// pinned digest of every readable ops row whose claim is held (a
// hold among them, api.md REQ-api-hold). A live row this version
// cannot read pins what it cannot report. Collection halts visibly
// under it (REQ-store-bookkeeping), which is where it is reported.
// Liveness is the claim's, judged as for mounts.
func (s *Store) liveOpPins(tx *pando.Tx) (map[oci.Digest]bool, error) {
	pinned := map[oci.Digest]bool{}
	ops, err := tx.Tree(ksOps)
	if err != nil {
		return nil, err
	}
	if err := walkTree(ops, func(k, v []byte) error {
		rec, foreign := decodeOpRow(v)
		if foreign || !s.opClaimHeld(string(k)) {
			return nil
		}
		for _, p := range rec.Pins {
			pinned[p] = true
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return pinned, nil
}

func (s *Store) liveMounts(tx *pando.Tx) (liveMounts, error) {
	live := liveMounts{served: map[oci.Digest][]string{}}
	mounts, err := tx.Tree(ksMounts)
	if err != nil {
		return live, err
	}
	if err := walkTree(mounts, func(k, v []byte) error {
		id := string(k)
		rec, foreign := decodeMountRow(v)
		if !s.mountClaimHeld(id) {
			return nil
		}
		if foreign {
			live.foreign = append(live.foreign, id)
			return nil
		}
		live.served[rec.Image] = append(live.served[rec.Image], id)
		return nil
	}); err != nil {
		return live, err
	}
	return live, nil
}

// localImageChildren returns h together with any child manifest digests
// named by h when h is a retained OCI Image Index.
func (s *Store) localImageChildren(h oci.Digest) []oci.Digest {
	out := []oci.Digest{h}
	raw, err := os.ReadFile(s.ociBlobPath(h))
	if err != nil {
		return out
	}
	kind, _, err := manifestKind(raw)
	if err != nil || kind != kindIndex {
		return out
	}
	im, err := v1.ParseIndexManifest(bytes.NewReader(raw))
	if err != nil {
		return out
	}
	for _, d := range im.Manifests {
		cd := oci.FromV1Hash(d.Digest)
		if !cd.IsZero() && !slices.Contains(out, cd) {
			out = append(out, cd)
		}
	}
	return out
}

// RemoveImage deletes a committed or locally loaded image's root row. A
// digest a live mount serves (directly or through a platform-selected
// child of a local index) is refused, as is one a live mount row this
// version cannot read may serve.
func (s *Store) RemoveImage(ctx context.Context, manifest oci.Digest) error {
	if s == nil || s.bk == nil {
		return ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	err := s.bk.update(ctx, func(tx *pando.Tx) error {
		live, err := s.liveMounts(tx)
		if err != nil {
			return err
		}
		related := s.localImageChildren(manifest)
		for _, candidate := range related {
			if ids := live.served[candidate]; len(ids) > 0 {
				return &InUseError{Kind: InUseImage, Resource: manifest.String(), Holder: ids[0]}
			}
		}
		if len(live.foreign) > 0 {
			return &InUseError{Kind: InUseImageForeignMount, Resource: manifest.String(), Holder: live.foreign[0]}
		}
		ks, err := tx.Tree(ksLocalImages)
		if err != nil {
			return err
		}
		if _, err := ks.Delete(layerKey(manifest)); err != nil {
			return err
		}
		// Acquisition of a committed or locally loaded image records a
		// local-namespace refs row (REQ-store-gc-roots digest-form
		// rooting). Removal severs those resolution rows too, or the
		// image would stay rooted by its own past mounts
		// (api.md REQ-api-remove).
		refs, err := tx.Tree(ksRefs)
		if err != nil {
			return err
		}
		relatedStrs := make(map[string]bool, len(related))
		for _, candidate := range related {
			relatedStrs[candidate.String()] = true
		}
		var stale [][]byte
		if err := walkTree(refs, func(k, v []byte) error {
			reg, _, ok := strings.Cut(string(k), "\x00")
			if ok && oci.IsLocalRegistry(reg) && relatedStrs[string(v)] {
				stale = append(stale, append([]byte(nil), k...))
			}
			return nil
		}); err != nil {
			return err
		}
		for _, k := range stale {
			if _, err := refs.Delete(k); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	s.AutoCollect(ctx)
	return nil
}

// RemoveUpper deletes a named upper — its base-binding row and its
// dialect tree — the explicit act REQ-api-mount-writable names. An
// upper a live writable mount serves is refused by its claim lock
// (writable.md REQ-writable-base-binding): the removal holds
// locks/upper-<name> from before the row transaction through the
// tree removal — the kernel's own arbitration, cross-process and
// crash-released, so no fresh writable mount can race in and serve
// a tree the removal is destroying. Acquisition precedes the write
// transaction per the claim-lock ordering (held-lock liveness).
// removeUpperTree removes a named upper's dialect tree — a variable only so
// tree-removal failure preservation is testable on a healthy filesystem.
// Never reassigned outside tests.
var removeUpperTree = forceRemoveTree

func (s *Store) RemoveUpper(ctx context.Context, upperName string) error {
	if s == nil || s.bk == nil {
		return ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !validMountID(upperName) {
		return ErrInvalidUpperName
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	l, err := s.tryAcquireClaim(s.upperLockPath(upperName))
	if errors.Is(err, oslock.ErrHeld) {
		return &InUseError{Kind: InUseUpper, Resource: upperName}
	}
	if err != nil {
		return unwrapOSLockErr(ctx, err)
	}
	// Fallible filesystem removal runs BEFORE deleting the base-binding row:
	// if tree deletion fails or crashes mid-way, the row and lock file survive
	// so a future mount cannot adopt leftover whiteouts under a different base.
	if err := removeUpperTree(upperDirOf(s.path, upperName)); err != nil {
		l.Close()
		return err
	}
	// Once the tree is deleted from disk, complete row deletion under
	// WithoutCancel so a deadline expiring mid-removal does not strand the
	// binding row of an already-deleted upper.
	err = s.bk.update(context.WithoutCancel(ctx), func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksUppers)
		if err != nil {
			return err
		}
		_, err = ks.Delete([]byte(upperName))
		return err
	})
	if err != nil {
		l.Close()
		return err
	}
	// Both the tree and the binding row are gone: retire the claim as final holder.
	l.Retire()
	s.AutoCollect(ctx)
	return nil
}

// RemoveAll severs every root at once — every refs row and every
// localimages row no live mount serves — in one write transaction,
// returning what stays kept, deduplicated and sorted by digest: the
// local images live mounts serve, and the images live in-flight
// operations pin — a hold among them, an export in flight likewise
// (api.md REQ-api-remove: the operator's emptying of the store,
// REQ-api-hold). A live mount row this version cannot read may serve
// any local image, so under one every local image is kept. A live
// ops row this version cannot read pins what it cannot report, and
// collection halts under it. A kept image stays rooted by its mounts
// row or its operation regardless, so severing its reference changes
// no reachability while the root lives. Named uppers keep their base
// bindings: they are the explicit act's to remove.
func (s *Store) RemoveAll(ctx context.Context) ([]oci.Digest, error) {
	if s == nil || s.bk == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	kept := []oci.Digest{}
	err := s.bk.update(ctx, func(tx *pando.Tx) error {
		kept = []oci.Digest{}
		live, err := s.liveMounts(tx)
		if err != nil {
			return err
		}
		held, err := s.liveOpPins(tx)
		if err != nil {
			return err
		}
		refs, err := tx.Tree(ksRefs)
		if err != nil {
			return err
		}
		if err := refs.DeleteRange(nil, nil); err != nil {
			return err
		}
		images, err := tx.Tree(ksLocalImages)
		if err != nil {
			return err
		}
		var keys [][]byte
		if err := walkTree(images, func(k, _ []byte) error {
			h, ok := digestFromKey(k)
			if !ok {
				keys = append(keys, append([]byte(nil), k...))
				return nil
			}
			if len(live.foreign) > 0 || len(live.served[h]) > 0 {
				kept = append(kept, h)
				return nil
			}
			var servedChildren []oci.Digest
			for _, c := range s.localImageChildren(h) {
				if c != h && len(live.served[c]) > 0 {
					servedChildren = append(servedChildren, c)
				}
			}
			if len(servedChildren) > 0 {
				for _, c := range servedChildren {
					if !slices.Contains(kept, c) {
						kept = append(kept, c)
					}
				}
				return nil
			}
			keys = append(keys, append([]byte(nil), k...))
			return nil
		}); err != nil {
			return err
		}
		for _, k := range keys {
			if _, err := images.Delete(k); err != nil {
				return err
			}
		}
		for h := range held {
			if !slices.Contains(kept, h) {
				kept = append(kept, h)
			}
		}
		slices.SortFunc(kept, func(a, b oci.Digest) int { return strings.Compare(a.String(), b.String()) })
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.AutoCollect(ctx)
	return kept, nil
}
