package ocifs

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/greatliontech/ocifs/internal/store"
)

// PullPolicy controls when acquisition consults the registry.
// Semantics are pinned by docs/specs/store.md (REQ-store-pull-policy).
type PullPolicy = store.PullPolicy

const (
	PullIfNotPresent = store.PullIfNotPresent
	PullAlways       = store.PullAlways
	PullNever        = store.PullNever
)

// settings holds construction-only configuration populated by Option
// values inside New, making post-construction option mutation
// unrepresentable (REQ-api-construction).
type settings struct {
	workDir                string
	extraDirs              []string
	creds                  map[string]authn.AuthConfig
	includeDefaultKeychain bool
	getenv                 func(string) string
	transport              http.RoundTripper
	pullPolicy             PullPolicy
	defaultPlatform        v1.Platform
	verifier               Verifier
	autoGC                 bool
	gcGrace                time.Duration
	verifyCachedExports    bool
}

// Option configures an OCIFS instance at construction time.
type Option func(*settings)

func WithWorkDir(workDir string) Option {
	return func(s *settings) {
		if strings.TrimSpace(workDir) == "" {
			s.workDir = ""
			return
		}
		s.workDir = filepath.Clean(workDir)
	}
}

func WithExtraDirs(extraDirs []string) Option {
	cloned := slices.Clone(extraDirs)
	return func(s *settings) {
		s.extraDirs = slices.Clone(cloned)
	}
}

func WithAuthSource(prefix string, auth authn.AuthConfig) Option {
	return func(s *settings) {
		s.creds[prefix] = auth
	}
}

// WithTransport routes every registry round trip through rt in place
// of the registry client's own transport, which wraps a given one
// for its retries as well: a consumer that serves a registry
// in-process, or pins its client, hands it here (api.md
// REQ-api-construction).
func WithTransport(rt http.RoundTripper) Option {
	return func(s *settings) {
		s.transport = rt
	}
}

func WithEnableDefaultKeychain() Option {
	return func(s *settings) {
		s.includeDefaultKeychain = true
	}
}

// WithGetenv supplies an environment lookup function for ambient
// credential resolution (`DOCKER_AUTH_CONFIG`, `DOCKER_CONFIG`,
// `REGISTRY_AUTH_FILE`, `XDG_RUNTIME_DIR`, `XDG_CONFIG_HOME`,
// `HOME`/`USERPROFILE`, and `PATH`/helper environment for
// `docker-credential-*` subprocesses). `getenv` must be safe for
// concurrent calls across goroutines. When unset or nil, os.Getenv and
// os.UserHomeDir are used.
func WithGetenv(getenv func(string) string) Option {
	return func(s *settings) {
		s.getenv = getenv
	}
}

// WithPullPolicy sets the pull policy (default PullIfNotPresent).
func WithPullPolicy(p PullPolicy) Option {
	return func(s *settings) {
		s.pullPolicy = p
	}
}

// WithDefaultPlatform sets the platform used when an acquisition
// names none. Unset, the default derives from the host: its os/arch,
// except on darwin, where it is linux with the host's architecture
// (docs/specs/store.md REQ-store-platform-default).
func WithDefaultPlatform(p v1.Platform) Option {
	return func(s *settings) {
		s.defaultPlatform = p
	}
}

// Verifier is the verification seam's consumer-supplied hook
// (docs/specs/verification-seam.md): it judges every acquisition's
// resolved identity against the consumer's trust policy, after
// top-level resolution and before any content is materialized for
// the request — cached content included. ocifs ships no
// implementation and depends on no signature tooling. Without a
// configured Verifier, no verification occurs.
type Verifier = store.Verifier

// ResolvedIdentity is what a Verifier receives: the reference as
// requested, the resolved top-level digest, and the top-level
// artifact's bytes (the image index for a multi-platform image —
// platform selection happens only after the seam passes).
type ResolvedIdentity = store.ResolvedIdentity

// VerificationError is the error an acquisition or a resolution
// returns when the configured Verifier rejects it. Match with
// errors.As to distinguish verification failure from resolution
// failure. Nothing is served and the reference cache records nothing
// for the failed resolution.
type VerificationError = store.VerificationError

// WithVerifier configures the verification seam's hook
// (docs/specs/verification-seam.md).
func WithVerifier(v Verifier) Option {
	return func(s *settings) {
		s.verifier = v
	}
}

// WithAutoGC turns automatic collection at garbage-creating
// transitions on or off (default on — store.md
// REQ-store-gc-collect).
func WithAutoGC(on bool) Option {
	return func(s *settings) {
		s.autoGC = on
	}
}

// WithGCGrace sets the retention grace for unreachable content
// (default 24h): blobs are content-addressed and shared, so
// unreachable content still deduplicates a future pull. Pure
// retention policy, never load-bearing for safety.
func WithGCGrace(d time.Duration) Option {
	return func(s *settings) {
		s.gcGrace = d
	}
}

// WithVerifyCachedExports enables full tree and SHA-256 content
// verification on cached exports and content-CAS blobs before
// serving: pristine cached exports are served in place, dirtied
// exports are atomically re-materialized from verified CAS blobs,
// and corrupted CAS blobs fail closed with ErrIntegrity /
// *IntegrityError (export.md REQ-export-verify).
func WithVerifyCachedExports() Option {
	return func(s *settings) {
		s.verifyCachedExports = true
	}
}

type OCIFS struct {
	workDir    string
	extraDirs  []string
	authn      *ocifsKeychain
	pullPolicy PullPolicy
	store      *store.Store
	gcGrace    time.Duration
}

func (s *settings) apply(opts []Option) {
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
}

func (s *settings) keychain() *ocifsKeychain {
	return &ocifsKeychain{
		creds:                  s.creds,
		includeDefaultKeychain: s.includeDefaultKeychain,
		getenv:                 s.getenv,
	}
}

// NewKeychain constructs a standalone authn.Keychain (also implementing
// authn.ContextKeychain) applying the same prefix-scoped credentials,
// optional ambient keychain, and optional WithGetenv lookup as New
// without opening a store database on disk (REQ-api-keychain).
func NewKeychain(opts ...Option) authn.Keychain {
	cfg := settings{
		creds: make(map[string]authn.AuthConfig),
	}
	cfg.apply(opts)
	return cfg.keychain()
}

func New(opts ...Option) (*OCIFS, error) {
	cfg := settings{
		workDir:    filepath.Join(os.TempDir(), "ocifs"),
		creds:      make(map[string]authn.AuthConfig),
		pullPolicy: PullIfNotPresent,
		autoGC:     true,
		gcGrace:    24 * time.Hour,
	}
	cfg.apply(opts)
	if cfg.workDir == "" {
		return nil, errors.New("ocifs: empty work directory")
	}

	kc := cfg.keychain()
	s, err := store.NewStore(store.Config{
		Path:                cfg.workDir,
		Auth:                kc,
		PullPolicy:          cfg.pullPolicy,
		DefaultPlatform:     cfg.defaultPlatform,
		Verifier:            cfg.verifier,
		AutoGC:              cfg.autoGC,
		GCGrace:             cfg.gcGrace,
		Transport:           cfg.transport,
		VerifyCachedExports: cfg.verifyCachedExports,
	})
	if err != nil {
		return nil, err
	}

	return &OCIFS{
		workDir:    cfg.workDir,
		extraDirs:  slices.Clone(cfg.extraDirs),
		authn:      kc,
		pullPolicy: cfg.pullPolicy,
		store:      s,
		gcGrace:    cfg.gcGrace,
	}, nil
}

// MountState exposes the underlying store handle, workDir, and
// extraDirs to github.com/greatliontech/ocifs/mount without leaking
// internal types to external consumers.
func (o *OCIFS) MountState(store.Internal) (st *store.Store, workDir string, extraDirs []string) {
	if o == nil {
		return nil, "", nil
	}
	return o.store, o.workDir, slices.Clone(o.extraDirs)
}

// Image is a materialized image: the platform-selected manifest and
// its config, ready to export or archive. It remembers the store that
// materialized it, so an export of it is the same acquisition
// continued — no second resolution, no second seam run. Every Image
// is made by newImage, so none exists without its store.
type Image struct {
	ofs *OCIFS
	img *store.Image
}

func (o *OCIFS) newImage(img *store.Image) *Image {
	return &Image{ofs: o, img: img}
}

// Digest returns the digest of the platform-selected manifest — the
// identity of the materialized image (REQ-store-platform-serves-child).
func (i *Image) Digest() v1.Hash {
	return i.img.Hash()
}

func (i *Image) ConfigFile() *v1.ConfigFile {
	return i.img.ConfigFile()
}

type PullOption func(*pullReq)

type pullReq struct {
	platform *v1.Platform
}

// PullWithPlatform requests an explicit platform: index selection is
// strict, and a direct manifest must match (REQ-store-platform-strict).
func PullWithPlatform(p v1.Platform) PullOption {
	return func(r *pullReq) {
		r.platform = &p
	}
}

// Pull materializes imageRef — tag or digest form, resolved per the
// pull policy — and returns the image. Digest-form references are
// materialized without any tag re-resolution
// (REQ-store-digest-entry).
func (o *OCIFS) Pull(ctx context.Context, imageRef string, opts ...PullOption) (*Image, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	var r pullReq
	for _, opt := range opts {
		if opt != nil {
			opt(&r)
		}
	}
	img, err := o.store.Image(ctx, imageRef, r.platform)
	if err != nil {
		return nil, err
	}
	return o.newImage(img), nil
}

// Resolved is what a resolution yields: the reference as requested
// and the top-level digest it resolved to, admitted by the
// verification seam where one is configured.
type Resolved struct {
	// Reference is the reference exactly as requested.
	Reference string
	// Digest is the top-level digest the reference resolved to: the
	// index of a multi-platform image, the manifest otherwise.
	Digest v1.Hash
}

// ResolveOption shapes one resolution.
type ResolveOption func(*resolveReq)

type resolveReq struct {
	policy PullPolicy
}

// ResolveUnder resolves under the given pull policy in place of the
// store's, for this call alone (api.md REQ-api-resolve): a consumer
// re-resolving a reference it holds cached asks Always of the one
// call. A store held at Never grants no call a policy past it.
func ResolveUnder(p PullPolicy) ResolveOption {
	return func(r *resolveReq) {
		r.policy = p
	}
}

// Resolve resolves imageRef — tag or digest form, per the store's
// pull policy or the one an option states for this call alone
// (ResolveUnder) — to its top-level digest and runs the verification
// seam on it exactly as an acquisition would, materializing nothing
// (api.md REQ-api-resolve): for a consumer whose substrate fetches
// the content itself by that digest, this is the whole of the
// acquisition. A digest-form reference resolves to itself and still
// runs the seam.
func (o *OCIFS) Resolve(ctx context.Context, imageRef string, opts ...ResolveOption) (*Resolved, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	r := resolveReq{policy: o.pullPolicy}
	for _, opt := range opts {
		if opt != nil {
			opt(&r)
		}
	}
	h, err := o.store.ResolveUnder(ctx, imageRef, r.policy)
	if err != nil {
		return nil, err
	}
	return &Resolved{Reference: imageRef, Digest: h}, nil
}

// Keychain is the store's credential resolution (api.md
// REQ-api-keychain), for round trips the consumer makes itself: what
// the store sends for a registry, the consumer sends.
func (o *OCIFS) Keychain() authn.Keychain {
	if o == nil || o.authn == nil {
		return nil
	}
	return o.authn
}

// Registry returns a stateless OCI registry client sharing this
// store's configured keychain and custom transport (api.md
// REQ-api-registry).
func (o *OCIFS) Registry() *Registry {
	if o == nil || o.store == nil {
		return nil
	}
	return &Registry{
		authn:     o.authn,
		transport: o.store.Transport(),
	}
}

// LoadIndex ingests a verified image index into the store's local
// image namespace under the ingest lease and returns its top-level
// digest, immediately acquirable offline via LocalRef (api.md
// REQ-api-load).
func (o *OCIFS) LoadIndex(ctx context.Context, idx *Index) (v1.Hash, error) {
	if o == nil || o.store == nil {
		return v1.Hash{}, ErrNilStore
	}
	if idx == nil || idx.idx == nil {
		return v1.Hash{}, errors.New("ocifs: nil Index")
	}
	for _, p := range idx.platforms {
		if !store.ValidPlatformToken(p.OS) || !store.ValidPlatformToken(p.Architecture) || (p.Variant != "" && !store.ValidPlatformToken(p.Variant)) {
			return v1.Hash{}, fmt.Errorf("ocifs: index carries invalid platform %q/%q/%q", p.OS, p.Architecture, p.Variant)
		}
		if want := store.FormatPlatform(p.OS, p.Architecture, p.Variant); p.Platform != "" && p.Platform != want {
			return v1.Hash{}, fmt.Errorf("ocifs: index platform %q mismatches %q", p.Platform, want)
		}
	}
	return o.store.LoadIndex(ctx, idx.ImageIndex())
}

// Load ingests an on-disk OCI Image Layout directory, an OCI Image
// Layout tar, tar.gz, or tar.zst archive, or a docker save archive into
// the store's local image namespace under the ingest lease, verifying
// all digests, normalizing missing descriptor platforms from child
// configurations while skipping unknown/unknown attestation
// descriptors, and returning the local digest and available platforms
// for offline acquisition via LocalRef (api.md REQ-api-load).
func (o *OCIFS) Load(ctx context.Context, path string) (v1.Hash, []v1.Platform, error) {
	if o == nil || o.store == nil {
		return v1.Hash{}, nil, ErrNilStore
	}
	return o.store.Load(ctx, path)
}

// Index pins digest for the call's span (failing with ErrGone if
// collected) and exports the store-resident image or index back as a
// verified in-memory *Index, wrapping a single manifest in a
// single-entry OCI Image Index carrying its configuration platform
// (api.md REQ-api-load).
func (o *OCIFS) Index(ctx context.Context, digest v1.Hash) (*Index, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	vIdx, err := o.store.ReadIndex(ctx, digest)
	if err != nil {
		return nil, err
	}
	return indexFromVerified(vIdx), nil
}

// Index pins this image's manifest for the call's span (failing with
// ErrGone if collected since acquisition) and exports it as a verified
// single-platform *Index usable with Registry.Push, Index.WriteLayout,
// or BaseSource (api.md REQ-api-load).
func (i *Image) Index(ctx context.Context) (*Index, error) {
	if i == nil || i.ofs == nil || i.ofs.store == nil || i.img == nil {
		return nil, errors.New("ocifs: nil Image")
	}
	return i.ofs.Index(ctx, i.Digest())
}

// Close releases the store's coordination resources — the
// bookkeeping database's reader slots and writer coordination
// (docs/specs/store.md REQ-store-bookkeeping). Live mounts are
// unaffected by construction-state release. A consumer done with the
// handle closes it, and a process-lifetime handle may equally leave
// it to exit — the database is crash-safe either way.
func (o *OCIFS) Close() error {
	if o == nil || o.store == nil {
		return nil
	}
	return o.store.Close()
}

// GCOption configures an explicit collection.
type GCOption func(*store.CollectOpts)

// GCIgnoreGrace collects unreachable content regardless of age —
// the wipe-now operator intent automatic collection deliberately
// does not serve (api.md REQ-api-gc).
func GCIgnoreGrace() GCOption {
	return func(o *store.CollectOpts) {
		o.Grace = -1
	}
}

// GCResult is what a collection pass reports: the blobs and paths
// collected, the dead mounts reclaimed, the live rows of another
// version that halted image-tier collection, and the items whose
// deletion is deferred to the next pass (api.md REQ-api-gc). A
// consumer holding a collection to its word reads it by this name.
type GCResult = store.GCResult

// GC runs one explicit collection pass, honoring the configured
// retention grace unless overridden, and reports what was
// collected, what was deferred, and the live rows of another version
// that halted image-tier collection (api.md REQ-api-gc).
func (o *OCIFS) GC(ctx context.Context, opts ...GCOption) (*GCResult, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	co := store.CollectOpts{Grace: o.gcGrace}
	for _, opt := range opts {
		if opt != nil {
			opt(&co)
		}
	}
	return o.store.Collect(ctx, co)
}

// RemoveRef deletes the cached resolution for a reference — the
// root, not the content. Collection reclaims what nothing else
// roots (api.md REQ-api-remove).
func (o *OCIFS) RemoveRef(ctx context.Context, ref string) error {
	if o == nil || o.store == nil {
		return ErrNilStore
	}
	return o.store.RemoveRef(ctx, ref)
}

// RemoveImage deletes a committed image's root. An image a live
// mount serves is refused.
func (o *OCIFS) RemoveImage(ctx context.Context, digest string) error {
	if o == nil || o.store == nil {
		return ErrNilStore
	}
	h, err := v1.NewHash(digest)
	if err != nil {
		return err
	}
	return o.store.RemoveImage(ctx, h)
}

// RemoveUpper deletes a named upper — dialect tree and base
// binding. An upper a live mount serves is refused.
func (o *OCIFS) RemoveUpper(ctx context.Context, name string) error {
	if o == nil || o.store == nil {
		return ErrNilStore
	}
	return o.store.RemoveUpper(ctx, name)
}

// RemoveAll severs every root the store holds at once — every cached
// reference and every local image no live mount serves — and returns
// what stays kept, sorted: the local images live mounts serve and the
// images live in-flight operations pin (a hold among them), each by
// the digest the store materialized — the platform child of an
// index-resolved reference, not the index. Collection reclaims what
// nothing roots any more (api.md REQ-api-remove).
func (o *OCIFS) RemoveAll(ctx context.Context) ([]string, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	kept, err := o.store.RemoveAll(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(kept))
	for _, h := range kept {
		out = append(out, h.String())
	}
	return out, nil
}

// Hold is a consumer's claim over an acquired image: the image and
// its export stay until Release, whatever removes the reference
// meanwhile, and a crashed holder releases with its process (api.md
// REQ-api-hold).
type Hold struct {
	ofs   *OCIFS
	claim *store.OpClaim
}

// Error is an immutable sentinel error returned by package ocifs.
type Error = store.Error

// ErrGone refuses a hold or index export over an image a collection
// took before it, and ErrCondemned refuses a hold over an image a live
// sweep has condemned: the consumer re-acquires and tries again
// (api.md REQ-api-hold, REQ-api-load). ErrRegistry classifies remote
// registry HTTP and transport failures, and ErrNotFound matches HTTP
// 404 or unknown-artifact OCI diagnostic codes (api.md
// REQ-api-registry-errors).
const (
	ErrGone      Error = store.ErrGone
	ErrCondemned Error = store.ErrCondemned
	ErrRegistry  Error = store.ErrRegistry
	ErrNotFound  Error = store.ErrNotFound
)

// RegistryError reports a sanitized remote OCI registry HTTP or
// transport failure (api.md REQ-api-registry-errors).
type RegistryError = store.RegistryError

// Hold takes a hold over the image (api.md REQ-api-hold): an
// in-flight operation pinning its manifest, a collection root while
// the holder lives. The hold comes before the export it vouches for:
// an export materialized earlier is the snapshot rule's, collectible
// meanwhile, so a consumer holds, then exports. A refused hold wraps
// ErrGone or ErrCondemned.
func (o *OCIFS) Hold(ctx context.Context, img *Image) (*Hold, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	if img == nil {
		return nil, errors.New("ocifs: hold over no image")
	}
	claim, err := o.store.Hold(ctx, img.Digest())
	if err != nil {
		return nil, err
	}
	return &Hold{ofs: o, claim: claim}, nil
}

// Release ends the hold. The image is garbage unless something else
// roots it. A second Release is nothing. A hold outliving the store's
// Close releases with an error, its row left as a dead claim the next
// sweep reclaims.
func (h *Hold) Release(ctx context.Context) error {
	if h == nil || h.claim == nil {
		return nil
	}
	claim := h.claim
	h.claim = nil
	return h.ofs.store.EndOp(ctx, claim)
}
