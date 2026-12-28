package ocifs

import (
	"context"
	"errors"
	"io"
	"iter"
	"slices"
	"strconv"
	"strings"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"

	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/store"
)

const (
	sigstoreBundleMediaType = "application/vnd.dev.sigstore.bundle.v0.3+json"
	sigstorePredicateKey    = "dev.sigstore.bundle.predicateType"
	cosignSignPredicate     = "https://sigstore.dev/cosign/sign/v1"
	legacySigConfigType     = "application/vnd.dev.cosign.artifact.sig.v1+json"
	simpleSigningMediaType  = "application/vnd.dev.cosign.simplesigning.v1+json"
	annotationSignature     = "dev.cosignproject.cosign/signature"
	annotationCertificate   = "dev.sigstore.cosign/certificate"
	annotationChain         = "dev.sigstore.cosign/chain"
	annotationRekorBundle   = "dev.sigstore.cosign/bundle"
	annotationTimestamp     = "dev.sigstore.cosign/rfc3161timestamp"
	signatureTagSuffix      = ".sig"
)

// MaxCarrierBytes bounds the byte size of any single discovered
// signature carrier layer (4 MiB).
const MaxCarrierBytes = 4 << 20

// CarrierKind identifies the wire format of a discovered OCI signature
// carrier.
type CarrierKind uint8

const (
	// CarrierSigstoreBundle is an OCI referrer carrying a Sigstore
	// bundle JSON document (application/vnd.dev.sigstore.bundle.v0.3+json).
	CarrierSigstoreBundle CarrierKind = iota + 1
	// CarrierSimpleSigning is a cosign simple-signing layer with its
	// signature, certificate, chain, Rekor bundle, and RFC 3161
	// timestamp annotations.
	CarrierSimpleSigning
)

// SimpleSigning holds the payload bytes and envelope annotations of a
// cosign simple-signing layer.
type SimpleSigning struct {
	Payload          []byte
	Signature        string
	Certificate      string
	Chain            string
	RekorBundle      string
	RFC3161Timestamp string
}

// Carrier is one signature carrier discovered for an OCI artifact
// digest.
type Carrier struct {
	Where         string
	Kind          CarrierKind
	BundleJSON    []byte
	SimpleSigning *SimpleSigning
}

// DiscoverCarriers yields signature carriers for digest from the
// repository named by imageRefOrRepo (either a full tag/digest
// reference or a repository path), using the store's configured
// transport and keychain (api.md REQ-api-carriers).
func (o *OCIFS) DiscoverCarriers(ctx context.Context, imageRefOrRepo string, digest Digest) iter.Seq2[Carrier, error] {
	if o == nil || o.store == nil {
		return singleCarrierError(ErrNilStore)
	}
	return o.Registry().DiscoverCarriers(ctx, imageRefOrRepo, digest)
}

// DiscoverCarriers yields signature carriers for digest from the
// repository named by imageRefOrRepo in deterministic order — Sigstore
// bundle referrers (sorted by referrer digest), legacy cosign signature
// referrers (sorted by referrer digest, layers in manifest order), and
// finally the legacy `<algorithm>-<hex>.sig` signature tag's layers —
// fetching each lazily so an existential verifier stops at the first
// accepted carrier without downloading later ones (api.md
// REQ-api-carriers, REQ-api-registry).
func (r *Registry) DiscoverCarriers(ctx context.Context, imageRefOrRepo string, digest Digest) iter.Seq2[Carrier, error] {
	if r == nil {
		return singleCarrierError(ErrNilRegistry)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	repo, err := oci.ParseCarrierGGCRRepository(imageRefOrRepo)
	if err != nil {
		return singleCarrierError(err)
	}
	subjectRef, err := oci.CarrierSubjectDigest(repo, digest)
	if err != nil {
		return singleCarrierError(err)
	}
	opts := r.remoteOpts(ctx)

	return func(yield func(Carrier, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(Carrier{}, err)
			return
		}
		idx, err := remote.Referrers(subjectRef, opts...)
		if err != nil {
			yield(Carrier{}, store.WrapRegistryErrorContext(ctx, err))
			return
		}
		im, err := idx.IndexManifest()
		if err != nil {
			yield(Carrier{}, store.WrapRegistryErrorContext(ctx, err))
			return
		}
		referrers := slices.Clone(im.Manifests)
		slices.SortFunc(referrers, func(a, b v1.Descriptor) int {
			return strings.Compare(a.Digest.String(), b.Digest.String())
		})

		for _, d := range referrers {
			if err := ctx.Err(); err != nil {
				yield(Carrier{}, err)
				return
			}
			if d.ArtifactType != sigstoreBundleMediaType {
				continue
			}
			if pred, ok := d.Annotations[sigstorePredicateKey]; ok && pred != cosignSignPredicate {
				continue
			}
			c, evidence, err := fetchBundleReferrer(ctx, repo, d, opts)
			if !evidence {
				continue
			}
			if !yield(c, err) {
				return
			}
			if err != nil && !errors.Is(err, ErrRejectedCarrier) {
				return
			}
		}

		for _, d := range referrers {
			if err := ctx.Err(); err != nil {
				yield(Carrier{}, err)
				return
			}
			if d.ArtifactType != legacySigConfigType {
				continue
			}
			where := "referrer " + d.Digest.String()
			refDigest, err := parseReferrerDigest(repo, where, d.Digest)
			if err != nil {
				if !yield(Carrier{}, err) {
					return
				}
				continue
			}
			img, m, present, err := fetchCarrierImage(ctx, refDigest, where, opts)
			if err != nil {
				if !yield(Carrier{}, err) {
					return
				}
				if !errors.Is(err, ErrRejectedCarrier) {
					return
				}
				continue
			}
			if !present {
				continue
			}
			if !yieldSimpleSigningLayers(ctx, img, m, where, yield) {
				return
			}
		}

		if err := ctx.Err(); err != nil {
			yield(Carrier{}, err)
			return
		}
		tagStr := digest.Algorithm + "-" + digest.Hex + signatureTagSuffix
		sigTag := repo.Tag(tagStr)
		where := "tag " + sigTag.TagStr()
		img, m, present, err := fetchCarrierImage(ctx, sigTag, where, opts)
		if err != nil {
			yield(Carrier{}, err)
			return
		}
		if !present {
			return
		}
		yieldSimpleSigningLayers(ctx, img, m, where, yield)
	}
}

func singleCarrierError(err error) iter.Seq2[Carrier, error] {
	return func(yield func(Carrier, error) bool) {
		yield(Carrier{}, err)
	}
}

func parseReferrerDigest(repo name.Repository, where string, d v1.Hash) (name.Digest, error) {
	if !oci.FromV1Hash(d).Valid() {
		return name.Digest{}, &CarrierError{
			Kind:   CarrierInvalidReferrerDigest,
			Where:  where,
			detail: d.String(),
		}
	}
	return repo.Digest(d.String()), nil
}

func validateCarrierLayerDigest(where string, d v1.Hash) error {
	if !oci.FromV1Hash(d).Valid() {
		return &CarrierError{
			Kind:   CarrierInvalidLayerDigest,
			Where:  where,
			detail: d.String(),
		}
	}
	return nil
}

func sanitizedCarrierDetail(werr error) string {
	return strings.TrimPrefix(werr.Error(), "ocifs: ")
}

// fetchCarrierImage fetches an optional carrier image manifest,
// treating ErrNotFound as absent (present == false, err == nil) and
// classifying structural or digest verification violations (mismatched
// manifest digest, index media types, corrupt manifest JSON, missing
// config descriptor) as *CarrierError (ErrRejectedCarrier) so malformed
// carriers never poison subsequent valid carriers or misclassify as
// ErrRegistry.
func fetchCarrierImage(ctx context.Context, ref name.Reference, where string, opts []remote.Option) (v1.Image, *v1.Manifest, bool, error) {
	desc, err := remote.Get(ref, opts...)
	if err != nil {
		werr := store.WrapRegistryErrorContext(ctx, err)
		if errors.Is(werr, ErrNotFound) && store.ContextErr(ctx, werr) == nil {
			return nil, nil, false, nil
		}
		if store.IsRegistryVerificationErrorContext(ctx, err) {
			return nil, nil, true, &CarrierError{
				Kind:   CarrierCorruptManifest,
				Where:  where,
				detail: sanitizedCarrierDetail(werr),
			}
		}
		return nil, nil, false, werr
	}
	if desc.MediaType.IsIndex() {
		return nil, nil, true, &CarrierError{
			Kind:   CarrierUnexpectedIndex,
			Where:  where,
			detail: string(desc.MediaType),
		}
	}
	img, err := desc.Image()
	if err != nil {
		return nil, nil, true, &CarrierError{
			Kind:   CarrierCorruptManifest,
			Where:  where,
			detail: err.Error(),
		}
	}
	m, err := img.Manifest()
	if err != nil {
		return nil, nil, true, &CarrierError{
			Kind:   CarrierCorruptManifest,
			Where:  where,
			detail: err.Error(),
		}
	}
	if m.Config.Digest == (v1.Hash{}) {
		return nil, nil, true, &CarrierError{
			Kind:  CarrierMissingConfig,
			Where: where,
		}
	}
	return img, m, true, nil
}

func fetchBundleReferrer(ctx context.Context, repo name.Repository, d v1.Descriptor, opts []remote.Option) (Carrier, bool, error) {
	where := "referrer " + d.Digest.String()
	refDigest, err := parseReferrerDigest(repo, where, d.Digest)
	if err != nil {
		return Carrier{}, true, err
	}
	img, m, present, err := fetchCarrierImage(ctx, refDigest, where, opts)
	if err != nil {
		return Carrier{}, true, err
	}
	if !present {
		return Carrier{}, false, nil
	}
	if m.Annotations[sigstorePredicateKey] != cosignSignPredicate {
		return Carrier{}, false, nil
	}
	if len(m.Layers) != 1 {
		return Carrier{}, true, &CarrierError{
			Kind:   CarrierLayerCount,
			Where:  where,
			detail: strconv.Itoa(len(m.Layers)) + " layers, want 1",
		}
	}
	if m.Layers[0].Size < 0 || m.Layers[0].Size > MaxCarrierBytes {
		return Carrier{}, true, &CarrierError{
			Kind:  CarrierSizeOutOfBounds,
			Where: where,
			Size:  m.Layers[0].Size,
		}
	}
	if err := validateCarrierLayerDigest(where, m.Layers[0].Digest); err != nil {
		return Carrier{}, true, err
	}
	layers, err := img.Layers()
	if err != nil {
		return Carrier{}, true, &CarrierError{
			Kind:   CarrierCorruptManifest,
			Where:  where,
			detail: err.Error(),
		}
	}
	raw, err := readBoundedCarrierLayer(ctx, layers[0], where)
	if err != nil {
		return Carrier{}, true, err
	}
	return Carrier{
		Where:      where,
		Kind:       CarrierSigstoreBundle,
		BundleJSON: raw,
	}, true, nil
}

func yieldSimpleSigningLayers(ctx context.Context, img v1.Image, m *v1.Manifest, where string, yield func(Carrier, error) bool) bool {
	if len(m.Layers) == 0 {
		return yield(Carrier{}, &CarrierError{
			Kind:   CarrierLayerCount,
			Where:  where,
			detail: "0 layers, want at least 1",
		})
	}
	layers, err := img.Layers()
	if err != nil {
		return yield(Carrier{}, &CarrierError{
			Kind:   CarrierCorruptManifest,
			Where:  where,
			detail: err.Error(),
		})
	}
	for i, d := range m.Layers {
		if err := ctx.Err(); err != nil {
			yield(Carrier{}, err)
			return false
		}
		if string(d.MediaType) != simpleSigningMediaType {
			continue
		}
		at := where + " layer " + strconv.Itoa(i)
		if d.Size < 0 || d.Size > MaxCarrierBytes {
			if !yield(Carrier{}, &CarrierError{
				Kind:  CarrierSizeOutOfBounds,
				Where: at,
				Size:  d.Size,
			}) {
				return false
			}
			continue
		}
		if err := validateCarrierLayerDigest(at, d.Digest); err != nil {
			if !yield(Carrier{}, err) {
				return false
			}
			continue
		}
		payload, err := readBoundedCarrierLayer(ctx, layers[i], at)
		if err != nil {
			if !yield(Carrier{}, err) {
				return false
			}
			if !errors.Is(err, ErrRejectedCarrier) {
				return false
			}
			continue
		}
		c := Carrier{
			Where: at,
			Kind:  CarrierSimpleSigning,
			SimpleSigning: &SimpleSigning{
				Payload:          payload,
				Signature:        d.Annotations[annotationSignature],
				Certificate:      d.Annotations[annotationCertificate],
				Chain:            d.Annotations[annotationChain],
				RekorBundle:      d.Annotations[annotationRekorBundle],
				RFC3161Timestamp: d.Annotations[annotationTimestamp],
			},
		}
		if !yield(c, nil) {
			return false
		}
	}
	return true
}

func readBoundedCarrierLayer(ctx context.Context, l v1.Layer, where string) ([]byte, error) {
	rc, err := l.Compressed()
	if err != nil {
		werr := store.WrapRegistryErrorContext(ctx, err)
		if errors.Is(werr, ErrNotFound) && store.ContextErr(ctx, werr) == nil {
			return nil, &CarrierError{
				Kind:   CarrierMissingLayerBlob,
				Where:  where,
				detail: sanitizedCarrierDetail(werr),
			}
		}
		if store.IsRegistryVerificationErrorContext(ctx, err) {
			return nil, &CarrierError{
				Kind:   CarrierCorruptLayerBlob,
				Where:  where,
				detail: sanitizedCarrierDetail(werr),
			}
		}
		return nil, werr
	}
	defer rc.Close()
	raw, err := io.ReadAll(io.LimitReader(rc, MaxCarrierBytes+1))
	if err != nil {
		werr := store.WrapRegistryErrorContext(ctx, err)
		if store.IsRegistryVerificationErrorContext(ctx, err) {
			return nil, &CarrierError{
				Kind:   CarrierCorruptLayerBlob,
				Where:  where,
				detail: sanitizedCarrierDetail(werr),
			}
		}
		return nil, werr
	}
	if len(raw) > MaxCarrierBytes {
		return nil, &CarrierError{
			Kind:  CarrierSizeOutOfBounds,
			Where: where,
			Size:  int64(len(raw)),
		}
	}
	return raw, nil
}
