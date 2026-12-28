//go:build linux || darwin

package ocifs

import (
	"context"

	"github.com/greatliontech/ocifs/internal/store"
)

// Commit serializes an upper's canonical diff over its base image
// into a new image in the store (docs/specs/writable.md
// REQ-writable-commit-image): the base resolves per the store's or
// per-call pull policy with the store-configured and optional per-call
// verification seam governing base acquisition, the upper is read from
// disk — no live mount is involved — and the result is returned
// materialized, acquirable at LocalRef(result.Digest()). The returned
// image is re-acquired through the standard local acquisition path, so
// a store-configured verifier runs a second time against the committed
// image's ocifs.local identity (CommitWithVerifier applies only to base
// acquisition) — a store verifier that only accepts registry-anchored
// identities will reject every commit result. Committing an upper under
// concurrent writes yields a point-in-time result. Quiescence is the
// caller's to arrange.
func (o *OCIFS) Commit(ctx context.Context, baseRef string, opts ...CommitOption) (*Image, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var r commitReq
	for _, opt := range opts {
		if opt != nil {
			opt(&r)
		}
	}
	if r.upperDir == "" && r.upperName == "" {
		return nil, ErrMissingUpper
	}
	if r.upperDir != "" && r.upperName != "" {
		return nil, ErrMultipleUppers
	}
	base, err := o.store.ImageWithOptions(ctx, baseRef, store.RequestOptions{
		Platform: r.platform,
		Policy:   r.policy,
		Verifier: r.verifier,
	})
	if err != nil {
		return nil, err
	}
	var digest Digest
	if r.upperName != "" {
		digest, err = o.store.CommitNamedUpper(ctx, base, r.upperName)
	} else {
		digest, err = o.store.CommitUpper(ctx, base, r.upperDir)
	}
	if err != nil {
		return nil, err
	}
	img, err := o.store.Image(ctx, LocalRef(digest), nil)
	if err != nil {
		return nil, err
	}
	return o.newImage(img), nil
}
