package ocifs

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"

	"github.com/greatliontech/ocifs/internal/store"
)

// ErrTagTaken refuses pushing to a tag that already names a different
// artifact unless PushWithForce is supplied.
const ErrTagTaken Error = "ocifs: tag already names another artifact"

// Registry is a stateless OCI registry client usable standalone without
// opening a store on disk or retrieved from a constructed store via
// OCIFS.Registry (api.md REQ-api-registry).
type Registry struct {
	authn     authn.Keychain
	transport http.RoundTripper
}

// NewRegistry constructs a standalone stateless OCI registry client
// honoring WithAuthSource, WithEnableDefaultKeychain, WithGetenv, and
// WithTransport without opening a store on disk (api.md
// REQ-api-registry).
func NewRegistry(opts ...Option) *Registry {
	cfg := settings{
		creds: make(map[string]authn.AuthConfig),
	}
	cfg.apply(opts)
	return &Registry{
		authn:     cfg.keychain(),
		transport: cfg.transport,
	}
}

// Keychain returns the registry client's configured credential resolver.
func (r *Registry) Keychain() authn.Keychain {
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
	kc := r.authn
	if kc == nil {
		kc = &ocifsKeychain{}
	}
	opts := []remote.Option{
		remote.WithContext(ctx),
		remote.WithAuthFromKeychain(kc),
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
func (r *Registry) Resolve(ctx context.Context, reference string) (v1.Hash, error) {
	if r == nil {
		return v1.Hash{}, errors.New("ocifs: nil Registry")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return v1.Hash{}, err
	}
	ref, err := name.ParseReference(reference, name.StrictValidation)
	if err != nil {
		return v1.Hash{}, fmt.Errorf("resolve: reference %q: %w", reference, err)
	}
	if store.IsLocalRegistry(ref.Context().RegistryStr()) {
		return v1.Hash{}, fmt.Errorf("resolve: reference %q uses reserved local namespace %s", reference, store.LocalRegistry)
	}
	desc, err := remote.Head(ref, r.remoteOpts(ctx)...)
	if err != nil {
		return v1.Hash{}, fmt.Errorf("resolve %s: %w", reference, store.WrapRegistryError(err))
	}
	return desc.Digest, nil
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
	repo, err := name.NewRepository(repository, name.StrictValidation)
	if err != nil {
		return nil, fmt.Errorf("list tags: repository %q: %w", repository, err)
	}
	if store.IsLocalRegistry(repo.RegistryStr()) {
		return nil, fmt.Errorf("list tags: repository %q uses reserved local namespace %s", repository, store.LocalRegistry)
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
	Digest    v1.Hash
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
	tag, err := name.NewTag(reference, name.StrictValidation)
	if err != nil {
		return nil, fmt.Errorf("push: reference %q: %w", reference, err)
	}
	if store.IsLocalRegistry(tag.Context().RegistryStr()) {
		return nil, fmt.Errorf("push: reference %q uses reserved local namespace %s", reference, store.LocalRegistry)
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
		if held.Digest == digest {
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

	if err := remote.WriteIndex(tag, idx.ImageIndex(), remoteOpts...); err != nil {
		return nil, fmt.Errorf("push: pushing %s: %w", reference, store.WrapRegistryError(err))
	}
	return out, nil
}
