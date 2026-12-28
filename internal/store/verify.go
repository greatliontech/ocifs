package store

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"

	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/greatliontech/ocifs/internal/oci"
)

// RequestOptions configures per-call platform selection, pull-policy
// override, and monotonic per-call verification for ImageWithOptions
// and ResolveWithOptions.
type RequestOptions struct {
	Platform *oci.Platform
	Policy   *PullPolicy
	Verifier Verifier
}

// ResolvedTop holds the verified top-level metadata produced by
// resolving and structurally validating a manifest or image index.
type ResolvedTop struct {
	Reference string
	Digest    oci.Digest
	MediaType string
	IsIndex   bool
	Platforms []PlatformImage
}

// ResolvedIdentity is the verification seam's input
// (docs/specs/verification-seam.md REQ-seam-input): the reference as
// the consumer requested it, the top-level digest it resolved to,
// its canonical media type, index vs standalone manifest classification,
// sorted platform child descriptors, and the top-level artifact's bytes.
// For a multi-platform image the bytes are the image index — the
// artifact signatures are made over. Platform selection happens only
// after the seam passes.
type ResolvedIdentity struct {
	// Reference is the reference string as requested — tag or digest
	// form, unresolved and unnormalized.
	Reference string
	// Digest is the resolved top-level digest.
	Digest oci.Digest
	// MediaType is the canonical media type of the top-level artifact.
	MediaType string
	// IsIndex reports whether the top-level artifact is an image index
	// rather than a standalone image manifest.
	IsIndex bool
	// Platforms lists the deterministically sorted platform child
	// descriptors declared on an image index (omitting unknown/unknown
	// attestations and platformless entries), or an empty non-nil slice
	// for a standalone image manifest.
	Platforms []PlatformImage
	// Artifact is the top-level artifact's bytes as retained: an
	// image index for a multi-platform image, otherwise the image
	// manifest. Network-fetched bytes were digest-verified on
	// arrival, but the store's integrity boundary is the local
	// filesystem (store.md REQ-store-ingest-verified) — a verifier
	// whose policy requires digest–byte correspondence hashes
	// Artifact itself.
	Artifact []byte
}

// Verifier is the consumer-supplied verification hook
// (docs/specs/verification-seam.md): it judges a resolved identity
// against the consumer's trust policy. ocifs never ships an
// implementation and never interprets the policy — a nil Verifier
// means every resolvable image is served (REQ-seam-optional). It
// runs on every acquisition and resolution request, cached or not.
// Caching verdicts is the verifier's own concern. A non-nil error
// aborts the request (REQ-seam-abort).
type Verifier func(ctx context.Context, id ResolvedIdentity) error

// VerificationError reports a Verifier rejection, distinguishing
// verification failure from resolution failure (REQ-seam-abort):
// errors.As against *VerificationError matches exactly the requests
// a verifier rejected. Err is the verifier's own error, reachable
// through Unwrap.
type VerificationError struct {
	// Reference is the rejected request's reference as requested.
	Reference string
	// Digest is the resolved top-level digest the verifier rejected.
	Digest oci.Digest
	// Err is the verifier's error.
	Err error
}

func (e *VerificationError) Error() string {
	if e == nil {
		return "ocifs: image failed verification"
	}
	var b strings.Builder
	b.WriteString("image ")
	b.WriteString(e.Reference)
	b.WriteString(" (resolved to ")
	b.WriteString(e.Digest.String())
	b.WriteString(") failed verification")
	if e.Err != nil {
		b.WriteString(": ")
		b.WriteString(e.Err.Error())
	}
	return b.String()
}

func (e *VerificationError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func parseVerifiedManifestStructure(raw []byte, manDigest oci.Digest) (*v1.Manifest, error) {
	m, err := v1.ParseManifest(bytes.NewReader(raw))
	if err != nil {
		return nil, &ArtifactError{Kind: ArtifactInvalidManifest, Digest: manDigest, detail: err.Error()}
	}
	if !oci.FromV1Hash(m.Config.Digest).Valid() {
		return nil, &ArtifactError{Kind: ArtifactMissingDigest, Digest: manDigest, detail: "config descriptor has invalid or missing digest"}
	}
	for _, ld := range m.Layers {
		ldDigest := oci.FromV1Hash(ld.Digest)
		if !ldDigest.Valid() {
			return nil, &ArtifactError{Kind: ArtifactMissingDigest, Digest: manDigest, detail: "layer descriptor has invalid or missing digest"}
		}
		if ld.MediaType.IsIndex() {
			return nil, &ArtifactError{Kind: ArtifactNestedIndex, Digest: ldDigest}
		}
	}
	return m, nil
}

// verify ensures the resolved top-level artifact is retained and
// structurally valid in oci/ before any materialization or refs-row
// publication, extracts its canonical metadata, and runs any
// store-configured verifier followed monotonically by any per-call
// verifier (REQ-seam-optional, REQ-seam-position, REQ-seam-input).
func (s *Store) verify(ctx context.Context, req request, top oci.Digest, lg *leaseGuard) (ResolvedTop, error) {
	raw, err := s.ensureManifest(ctx, nil, top)
	if errors.Is(err, errIncomplete) {
		f := s.newFetcher(req, top)
		// A heal writes the content tiers: lease before mutex
		// (REQ-store-single-writer, the reverse order deadlocks
		// against the commit path).
		if lerr := lg.ensure(ctx); lerr != nil {
			return ResolvedTop{}, lerr
		}
		s.ingestMu.Lock()
		raw, err = s.ensureManifest(ctx, f, top)
		s.ingestMu.Unlock()
	}
	if err != nil {
		return ResolvedTop{}, err
	}

	kind, probeMT, err := manifestKind(raw)
	if err != nil {
		return ResolvedTop{}, withArtifactDigest(err, top)
	}
	var platforms []PlatformImage
	if kind == kindIndex {
		im, perr := v1.ParseIndexManifest(bytes.NewReader(raw))
		if perr != nil {
			return ResolvedTop{}, &ArtifactError{Kind: ArtifactInvalidIndex, Digest: top, detail: perr.Error()}
		}
		platforms = make([]PlatformImage, 0, len(im.Manifests))
		for _, d := range im.Manifests {
			childDigest := oci.FromV1Hash(d.Digest)
			if !childDigest.Valid() {
				return ResolvedTop{}, &ArtifactError{Kind: ArtifactMissingDigest, Digest: top, detail: "index manifest descriptor has invalid or missing digest"}
			}
			if d.MediaType.IsIndex() {
				return ResolvedTop{}, &ArtifactError{Kind: ArtifactNestedIndex, Digest: childDigest}
			}
			if hasRunnablePlatform(d.Platform) {
				platforms = append(platforms, PlatformImage{
					Platform: oci.FromV1Platform(*d.Platform),
					Digest:   childDigest,
				})
			}
		}
		slices.SortFunc(platforms, comparePlatformImage)
	} else {
		if _, err := parseVerifiedManifestStructure(raw, top); err != nil {
			return ResolvedTop{}, err
		}
		platforms = []PlatformImage{}
	}

	mediaType := string(probeMT)
	isIndex := kind == kindIndex
	makeIdentity := func() ResolvedIdentity {
		return ResolvedIdentity{
			Reference: req.rawRef,
			Digest:    top,
			MediaType: mediaType,
			IsIndex:   isIndex,
			Platforms: slices.Clone(platforms),
			Artifact:  slices.Clone(raw),
		}
	}
	if s.verifier != nil {
		if verr := s.verifier(ctx, makeIdentity()); verr != nil {
			return ResolvedTop{}, &VerificationError{Reference: req.rawRef, Digest: top, Err: verr}
		}
	}
	if req.verifier != nil {
		if verr := req.verifier(ctx, makeIdentity()); verr != nil {
			return ResolvedTop{}, &VerificationError{Reference: req.rawRef, Digest: top, Err: verr}
		}
	}
	return ResolvedTop{
		Reference: req.rawRef,
		Digest:    top,
		MediaType: mediaType,
		IsIndex:   isIndex,
		Platforms: platforms,
	}, nil
}
