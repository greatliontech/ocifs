package ocifs

import (
	"context"
	"io"

	"github.com/greatliontech/ocifs/internal/store"
)

type ExportOption func(*exportReq)

type exportReq struct {
	target   string
	platform *Platform
	policy   *PullPolicy
	verifier Verifier
	verify   bool
}

// ExportWithTargetPath exports into the caller's own directory,
// which must not exist yet, instead of the store-managed export
// cache.
func ExportWithTargetPath(dir string) ExportOption {
	return func(r *exportReq) {
		r.target = dir
	}
}

// ExportWithPlatform exports an explicit platform. Selection
// semantics match PullWithPlatform.
func ExportWithPlatform(p Platform) ExportOption {
	return func(r *exportReq) {
		r.platform = &p
	}
}

// ExportWithPolicy overrides the store's pull policy when acquiring
// imageRef for this export call alone (api.md REQ-api-export,
// store.md REQ-store-pull-policy). A store configured with PullNever
// refuses any stronger per-call policy with
// *PolicyError{Kind: PolicyHeldAtNever}.
func ExportWithPolicy(p PullPolicy) ExportOption {
	return func(r *exportReq) {
		r.policy = &p
	}
}

// ExportWithVerifier supplies an additional per-call Verifier executed
// monotonically after any store-configured Verifier when acquiring
// imageRef for this export call alone (verification-seam.md
// REQ-seam-optional). A nil Verifier leaves any store-configured
// Verifier in effect.
func ExportWithVerifier(v Verifier) ExportOption {
	return func(r *exportReq) {
		r.verifier = v
	}
}

// ExportWithVerify verifies the cached export tree (or CAS blobs for
// a caller-supplied target) against the image's unified view and
// SHA-256 content digests for this export call, healing a dirtied
// cached export atomically or failing closed with ErrIntegrity.
func ExportWithVerify() ExportOption {
	return func(r *exportReq) {
		r.verify = true
	}
}

// Export materializes imageRef's unified view into a real directory
// tree per docs/specs/export.md — acquisition follows the pull
// policy and runs the verification seam like any acquisition — and
// returns the export root: the caller's target when one was given,
// otherwise the store-managed cache entry for the materialized
// manifest digest, served as-is when it already exists (or verified
// when WithVerifyCachedExports or ExportWithVerify is enabled).
// Cached exports are shared: treat them as read-only.
func (o *OCIFS) Export(ctx context.Context, imageRef string, opts ...ExportOption) (string, error) {
	if o == nil || o.store == nil {
		return "", ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var r exportReq
	for _, opt := range opts {
		if opt != nil {
			opt(&r)
		}
	}
	img, err := o.store.ImageWithOptions(ctx, imageRef, store.RequestOptions{
		Platform: r.platform,
		Policy:   r.policy,
		Verifier: r.verifier,
	})
	if err != nil {
		return "", err
	}
	wrapped := o.newImage(img)
	if r.target == "" {
		if r.verify {
			return wrapped.ExportVerified(ctx)
		}
		return wrapped.Export(ctx)
	}
	if r.verify {
		return wrapped.ExportVerifiedTo(ctx, r.target)
	}
	return wrapped.ExportTo(ctx, r.target)
}

// Export materializes this image's unified view into the
// store-managed export cache and returns the export root (served
// as-is when the entry already exists unless WithVerifyCachedExports
// was configured at construction, REQ-export-cache). The image
// was resolved and verified when it was acquired. Nothing is
// resolved or verified again (REQ-api-export). The handle is a
// snapshot of that acquisition: content collected from under it
// since fails the export rather than being fetched again.
func (i *Image) Export(ctx context.Context) (string, error) {
	if !i.valid() {
		return "", ErrNilImage
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return i.ofs.store.Export(ctx, i.img)
}

// ExportVerified verifies an existing store-managed cached export
// against this image's unified view and SHA-256 digests — serving it
// in place when pristine, atomically re-materializing it from
// verified CAS blobs when dirtied, and failing closed with
// ErrIntegrity when CAS blobs are corrupt (REQ-export-verify).
func (i *Image) ExportVerified(ctx context.Context) (string, error) {
	if !i.valid() {
		return "", ErrNilImage
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return i.ofs.store.ExportVerified(ctx, i.img)
}

// ArchiveForm is the form of an archive a daemon's image store
// loads: DockerArchive for the classic store, OCILayout for the
// containerd store.
type ArchiveForm = store.ArchiveForm

const (
	DockerArchive = store.DockerArchive
	OCILayout     = store.OCILayout
)

// Archive writes this image as a daemon's image store loads it, in
// the form: its configuration and layers as the store retained them,
// its identity to the daemon for that form returned — the
// configuration's digest under DockerArchive, the manifest's under
// OCILayout — which the daemon reports as the loaded image's ID
// (REQ-api-archive). As for Export, the acquisition that produced
// the image is the only one. The image is pinned for the archive's
// span, and one a collection took before fails as ErrGone, nothing
// written.
func (i *Image) Archive(ctx context.Context, w io.Writer, form ArchiveForm) (Digest, error) {
	if !i.valid() {
		return Digest{}, ErrNilImage
	}
	if w == nil {
		return Digest{}, ErrNilWriter
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return i.ofs.store.Archive(ctx, i.img, w, form)
}

// ExportTo materializes this image's unified view into the caller's
// own directory, which must not exist yet (REQ-export-atomic), and
// returns that directory. As for Export, the acquisition that
// produced the image — a pull or a commit — is the only one.
func (i *Image) ExportTo(ctx context.Context, dir string) (string, error) {
	if !i.valid() {
		return "", ErrNilImage
	}
	if ctx == nil {
		ctx = context.Background()
	}
	view, err := i.img.Unify()
	if err != nil {
		return "", err
	}
	if err := i.ofs.store.ExportTo(ctx, view, dir, i.img.Hash()); err != nil {
		return "", err
	}
	return dir, nil
}

// ExportVerifiedTo materializes this image's unified view into dir
// (which must not exist yet) after verifying all referenced CAS blobs
// hash to their SHA-256 digests.
func (i *Image) ExportVerifiedTo(ctx context.Context, dir string) (string, error) {
	if !i.valid() {
		return "", ErrNilImage
	}
	if ctx == nil {
		ctx = context.Background()
	}
	view, err := i.img.Unify()
	if err != nil {
		return "", err
	}
	if err := i.ofs.store.ExportVerifiedTo(ctx, view, dir, i.img.Hash()); err != nil {
		return "", err
	}
	return dir, nil
}
