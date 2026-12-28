package ocifs

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/remote"

	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/store"
)

// ErrTagTaken refuses pushing to a tag that already names a different
// artifact unless PushWithForce is supplied.
const ErrTagTaken Error = "ocifs: tag already names another artifact"

// Registry is a stateless OCI registry client usable standalone without
// opening a store on disk or retrieved from a constructed store via
// OCIFS.Registry (api.md REQ-api-registry).
type Registry struct {
	authn     Keychain
	transport http.RoundTripper
}

// NewRegistry constructs a standalone stateless OCI registry client
// honoring WithAuthSource, WithEnableDefaultKeychain, WithGetenv, and
// WithTransport without opening a store on disk (api.md
// REQ-api-registry).
func NewRegistry(opts ...Option) *Registry {
	cfg := settings{
		creds: make(map[string]AuthConfig),
	}
	cfg.apply(opts)
	return &Registry{
		authn:     cfg.keychain(),
		transport: cfg.transport,
	}
}

// Keychain returns the registry client's configured credential resolver.
func (r *Registry) Keychain() Keychain {
	if r == nil {
		return nil
	}
	return r.authn
}

// Transport returns the custom HTTP RoundTripper configured on the
// registry client, or nil when using the default registry transport.
func (r *Registry) Transport() http.RoundTripper {
	if r == nil {
		return nil
	}
	return r.transport
}

func (r *Registry) remoteOpts(ctx context.Context) []remote.Option {
	opts := []remote.Option{
		remote.WithContext(ctx),
		remote.WithAuthFromKeychain(oci.GGCRKeychain(r.authn)),
	}
	if r.transport != nil {
		opts = append(opts, remote.WithTransport(r.transport))
	}
	return opts
}

// Resolve resolves an explicit OCI tag or digest reference to its
// top-level digest via an HTTP HEAD request, refusing implicit
// registries, implicit tags, and the reserved ocifs.local namespace
// (api.md REQ-api-registry).
func (r *Registry) Resolve(ctx context.Context, reference string) (Digest, error) {
	if r == nil {
		return Digest{}, errors.New("ocifs: nil Registry")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Digest{}, err
	}
	parsed, err := oci.ParseRemoteReference(reference)
	if err != nil {
		return Digest{}, fmt.Errorf("resolve: reference %q: %w", reference, err)
	}
	ref, err := oci.ToGGCRReference(parsed)
	if err != nil {
		return Digest{}, fmt.Errorf("resolve: reference %q: %w", reference, err)
	}
	desc, err := remote.Head(ref, r.remoteOpts(ctx)...)
	if err != nil {
		return Digest{}, fmt.Errorf("resolve %s: %w", reference, store.WrapRegistryError(err))
	}
	return oci.FromV1Hash(desc.Digest), nil
}

// ListTags enumerates tags for an explicit `<registry>/<repository>`
// path across paginated responses, refusing tag or digest suffixes,
// implicit registries, and the reserved ocifs.local namespace (api.md
// REQ-api-registry).
func (r *Registry) ListTags(ctx context.Context, repository string) ([]string, error) {
	if r == nil {
		return nil, errors.New("ocifs: nil Registry")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	parsed, err := oci.ParseRepository(repository)
	if err != nil {
		return nil, fmt.Errorf("list tags: repository %q: %w", repository, err)
	}
	repo, err := name.NewRepository(parsed.RepositoryName(), name.StrictValidation)
	if err != nil {
		return nil, fmt.Errorf("list tags: repository %q: %w", repository, err)
	}
	tags, err := remote.List(repo, r.remoteOpts(ctx)...)
	if err != nil {
		return nil, fmt.Errorf("list tags %s: %w", repository, store.WrapRegistryError(err))
	}
	if tags == nil {
		return []string{}, nil
	}
	return slices.Clone(tags), nil
}

// PushOption configures a single Registry.Push call.
type PushOption func(*pushCfg)

type pushCfg struct {
	force bool
}

// PushWithForce permits overwriting an existing tag that points to a
// different digest. When omitted, tag collisions fail with ErrTagTaken.
func PushWithForce() PushOption {
	return func(c *pushCfg) {
		c.force = true
	}
}

// Pushed reports the outcome of pushing an image index to an explicit
// tag reference.
type Pushed struct {
	Reference string
	Digest    Digest
	Platforms []PlatformImage
	// Unchanged is true when Reference already resolved to Digest, in
	// which case no upload was performed.
	Unchanged bool
}

// Push publishes idx to an explicit tag reference, returning
// Unchanged=true without re-uploading when reference already points to
// idx.Digest() and refusing tag collisions with ErrTagTaken unless
// PushWithForce is supplied (api.md REQ-api-publish).
func (r *Registry) Push(ctx context.Context, reference string, idx *Index, opts ...PushOption) (*Pushed, error) {
	if r == nil {
		return nil, errors.New("ocifs: nil Registry")
	}
	if idx == nil || idx.idx == nil {
		return nil, errors.New("push: nil Index")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var cfg pushCfg
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	parsedTag, err := oci.ParseTag(reference)
	if err != nil {
		return nil, fmt.Errorf("push: reference %q: %w", reference, err)
	}
	tag, err := name.NewTag(parsedTag.String(), name.StrictValidation)
	if err != nil {
		return nil, fmt.Errorf("push: reference %q: %w", reference, err)
	}

	remoteOpts := r.remoteOpts(ctx)
	digest := idx.Digest()
	out := &Pushed{
		Reference: reference,
		Digest:    digest,
		Platforms: idx.Platforms(),
	}

	held, err := remote.Head(tag, remoteOpts...)
	if err == nil {
		if oci.FromV1Hash(held.Digest) == digest {
			out.Unchanged = true
			return out, nil
		}
		if !cfg.force {
			return nil, fmt.Errorf("push: %s holds %s, index is %s: %w", reference, held.Digest, digest, ErrTagTaken)
		}
	} else {
		werr := store.WrapRegistryError(err)
		if !errors.Is(werr, ErrNotFound) {
			return nil, fmt.Errorf("push: checking %s: %w", reference, werr)
		}
	}

	if err := remote.WriteIndex(tag, idx.imageIndex(), remoteOpts...); err != nil {
		return nil, fmt.Errorf("push: pushing %s: %w", reference, store.WrapRegistryError(err))
	}
	return out, nil
}
