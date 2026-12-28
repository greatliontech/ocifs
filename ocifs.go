package ocifs

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/greatliontech/ocifs/internal/oci"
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
	creds                  map[string]AuthConfig
	includeDefaultKeychain bool
	getenv                 func(string) string
	transport              http.RoundTripper
	pullPolicy             PullPolicy
	defaultPlatform        Platform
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

func WithAuthSource(prefix string, auth AuthConfig) Option {
	norm := normalizeAuthKey(prefix)
	if norm == "" {
		return func(*settings) {}
	}
	return func(s *settings) {
		s.creds[norm] = auth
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
func WithDefaultPlatform(p Platform) Option {
	return func(s *settings) {
		s.defaultPlatform = p
	}
}

// Verifier is the verification seam's consumer-supplied hook
// (docs/specs/verification-seam.md): it judges every acquisition's or
// resolution's resolved identity against the consumer's trust policy,
// after top-level resolution and before any content is materialized for
// the request — cached content included. A verifier may be configured
// store-wide at construction ([WithVerifier]) and monotonically per
// call ([ResolveWithVerifier], [PullWithVerifier],
// [ExportWithVerifier], [CommitWithVerifier]). ocifs ships no
// implementation and depends on no signature tooling.
type Verifier = store.Verifier

// ResolvedIdentity is what a Verifier receives: an isolated copy of the
// reference as requested, the resolved top-level digest, its canonical
// media type, whether the top-level artifact is an image index, its
// sorted platform child descriptors, and the top-level artifact's bytes
// (the image index for a multi-platform image — platform selection
// happens only after the seam passes).
type ResolvedIdentity = store.ResolvedIdentity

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

// NewKeychain constructs a standalone Keychain applying the same
// prefix-scoped credentials, optional ambient keychain, and optional
// WithGetenv lookup as New without opening a store database on disk
// (REQ-api-keychain).
func NewKeychain(opts ...Option) Keychain {
	cfg := settings{
		creds: make(map[string]AuthConfig),
	}
	cfg.apply(opts)
	return cfg.keychain()
}

func New(opts ...Option) (*OCIFS, error) {
	cfg := settings{
		workDir:    filepath.Join(os.TempDir(), "ocifs"),
		creds:      make(map[string]AuthConfig),
		pullPolicy: PullIfNotPresent,
		autoGC:     true,
		gcGrace:    24 * time.Hour,
	}
	cfg.apply(opts)
	if cfg.workDir == "" {
		return nil, ErrEmptyWorkDir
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

func (i *Image) valid() bool {
	return i != nil && i.ofs != nil && i.ofs.store != nil && i.img != nil
}

// Digest returns the digest of the platform-selected manifest — the
// identity of the materialized image (REQ-store-platform-serves-child).
func (i *Image) Digest() Digest {
	if i == nil || i.img == nil {
		return Digest{}
	}
	return i.img.Hash()
}

func (i *Image) ConfigFile() *ConfigFile {
	if i == nil || i.img == nil {
		return nil
	}
	return i.img.ConfigFile()
}

type PullOption func(*pullReq)

type pullReq struct {
	platform *Platform
	policy   *PullPolicy
	verifier Verifier
}

// PullWithPlatform requests an explicit platform: index selection is
// strict, and a direct manifest must match (REQ-store-platform-strict).
func PullWithPlatform(p Platform) PullOption {
	return func(r *pullReq) {
		r.platform = &p
	}
}

// PullWithPolicy overrides the store's pull policy for this pull call
// alone (api.md REQ-api-acquire, store.md REQ-store-pull-policy). A
// store configured with PullNever refuses any stronger per-call policy
// with *PolicyError{Kind: PolicyHeldAtNever}.
func PullWithPolicy(p PullPolicy) PullOption {
	return func(r *pullReq) {
		r.policy = &p
	}
}

// PullWithVerifier supplies an additional per-call Verifier executed
// monotonically after any store-configured Verifier for this pull call
// alone (verification-seam.md REQ-seam-optional). A nil Verifier leaves
// any store-configured Verifier in effect.
func PullWithVerifier(v Verifier) PullOption {
	return func(r *pullReq) {
		r.verifier = v
	}
}

// Pull materializes imageRef — tag or digest form, resolved per the
// store's or per-call pull policy — and returns the image. Digest-form
// references are materialized without any tag re-resolution
// (REQ-store-digest-entry).
func (o *OCIFS) Pull(ctx context.Context, imageRef string, opts ...PullOption) (*Image, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var r pullReq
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
		return nil, err
	}
	return o.newImage(img), nil
}

// Resolved is what a resolution yields: the reference as requested,
// the top-level digest it resolved to, its canonical media type,
// whether the top-level artifact is an image index, and its sorted
// per-platform child manifest descriptors, admitted by the
// verification seam where one is configured (api.md REQ-api-resolve).
type Resolved struct {
	// Reference is the reference exactly as requested.
	Reference string
	// Digest is the top-level digest the reference resolved to: the
	// index of a multi-platform image, the manifest otherwise.
	Digest Digest
	// MediaType is the canonical media type of the top-level artifact.
	MediaType string
	// IsIndex reports whether the top-level artifact is an image index
	// rather than a standalone image manifest.
	IsIndex bool
	// Platforms lists the deterministically sorted platform child
	// descriptors declared on an image index (omitting unknown/unknown
	// attestations and platformless descriptors), or an empty non-nil
	// slice for a standalone image manifest.
	Platforms []PlatformImage
}

// ResolveOption shapes one resolution.
type ResolveOption func(*resolveReq)

type resolveReq struct {
	policy   *PullPolicy
	verifier Verifier
}

// ResolveWithPolicy resolves under the given pull policy in place of
// the store's, for this call alone (api.md REQ-api-resolve): a consumer
// re-resolving a reference it holds cached asks PullAlways of the one
// call. A store configured with PullNever refuses any stronger per-call
// policy with *PolicyError{Kind: PolicyHeldAtNever}.
func ResolveWithPolicy(p PullPolicy) ResolveOption {
	return func(r *resolveReq) {
		r.policy = &p
	}
}

// ResolveWithVerifier supplies an additional per-call Verifier executed
// monotonically after any store-configured Verifier for this resolution
// call alone (verification-seam.md REQ-seam-optional). A nil Verifier
// leaves any store-configured Verifier in effect.
func ResolveWithVerifier(v Verifier) ResolveOption {
	return func(r *resolveReq) {
		r.verifier = v
	}
}

// Resolve resolves imageRef — tag or digest form, per the store's pull
// policy or ResolveWithPolicy — to its top-level artifact metadata,
// runs the store-configured and optional per-call verification seam,
// and records the reference-cache entry on admission while
// materializing no child manifests, configs, or layers (api.md
// REQ-api-resolve).
func (o *OCIFS) Resolve(ctx context.Context, imageRef string, opts ...ResolveOption) (*Resolved, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var r resolveReq
	for _, opt := range opts {
		if opt != nil {
			opt(&r)
		}
	}
	top, err := o.store.ResolveWithOptions(ctx, imageRef, store.RequestOptions{
		Policy:   r.policy,
		Verifier: r.verifier,
	})
	if err != nil {
		return nil, err
	}
	return &Resolved{
		Reference: top.Reference,
		Digest:    top.Digest,
		MediaType: top.MediaType,
		IsIndex:   top.IsIndex,
		Platforms: top.Platforms,
	}, nil
}

// Keychain is the store's credential resolution (api.md
// REQ-api-keychain), for round trips the consumer makes itself: what
// the store sends for a registry, the consumer sends.
func (o *OCIFS) Keychain() Keychain {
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
func (o *OCIFS) LoadIndex(ctx context.Context, idx *Index) (Digest, error) {
	if o == nil || o.store == nil {
		return Digest{}, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if idx == nil || idx.idx == nil {
		return Digest{}, ErrNilIndex
	}
	for _, p := range idx.platforms {
		if !oci.ValidPlatformToken(p.Platform.OS) || !oci.ValidPlatformToken(p.Platform.Architecture) || (p.Platform.Variant != "" && !oci.ValidPlatformToken(p.Platform.Variant)) {
			return Digest{}, &PlatformError{Kind: PlatformInvalid, Requested: p.Platform.String()}
		}
	}
	return o.store.LoadIndex(ctx, idx.imageIndex())
}

// Load ingests an on-disk OCI Image Layout directory, an OCI Image
// Layout tar, tar.gz, or tar.zst archive, or a docker save archive into
// the store's local image namespace under the ingest lease, verifying
// all digests, normalizing missing descriptor platforms from child
// configurations while skipping unknown/unknown attestation
// descriptors, and returning the local digest and available platforms
// for offline acquisition via LocalRef (api.md REQ-api-load).
func (o *OCIFS) Load(ctx context.Context, path string) (Digest, []Platform, error) {
	if o == nil || o.store == nil {
		return Digest{}, nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return o.store.Load(ctx, path)
}

// IndexOption configures a single OCIFS.Index export call.
type IndexOption func(*indexReq)

type indexReq struct {
	platform *Platform
}

// IndexWithPlatform selects and wraps only the single child manifest
// matching p (or verifies that a standalone manifest's configuration
// matches p) under strict platform selection without requiring
// unmaterialized sibling platform blobs or mutating reference-cache
// state (api.md REQ-api-load).
func IndexWithPlatform(p Platform) IndexOption {
	return func(r *indexReq) {
		r.platform = &p
	}
}

// Index pins digest for the call's span (failing with ErrGone if
// collected) and exports the store-resident image or index back as a
// verified in-memory *Index, wrapping a single manifest (or the single
// platform child selected by IndexWithPlatform) in a single-entry OCI
// Image Index carrying its configuration platform without mutating
// reference-cache state (api.md REQ-api-load).
func (o *OCIFS) Index(ctx context.Context, digest Digest, opts ...IndexOption) (*Index, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var r indexReq
	for _, opt := range opts {
		if opt != nil {
			opt(&r)
		}
	}
	vIdx, err := o.store.ReadIndexForPlatform(ctx, digest, r.platform)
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
	if !i.valid() {
		return nil, ErrNilImage
	}
	if ctx == nil {
		ctx = context.Background()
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
	if ctx == nil {
		ctx = context.Background()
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
	if ctx == nil {
		ctx = context.Background()
	}
	return o.store.RemoveRef(ctx, ref)
}

// RemoveImage deletes a committed or locally loaded image's root. An
// image a live mount serves is refused.
func (o *OCIFS) RemoveImage(ctx context.Context, digest Digest) error {
	if o == nil || o.store == nil {
		return ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !digest.Valid() {
		return oci.NewReferenceError(RefInvalidDigest, digest.String(), "")
	}
	return o.store.RemoveImage(ctx, digest)
}

// RemoveUpper deletes a named upper — dialect tree and base
// binding. An upper a live mount serves is refused.
func (o *OCIFS) RemoveUpper(ctx context.Context, name string) error {
	if o == nil || o.store == nil {
		return ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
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
func (o *OCIFS) RemoveAll(ctx context.Context) ([]Digest, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return o.store.RemoveAll(ctx)
}

// Hold is a consumer's claim over an acquired image: the image and
// its export stay until Release, whatever removes the reference
// meanwhile, and a crashed holder releases with its process (api.md
// REQ-api-hold).
type Hold struct {
	ofs   *OCIFS
	claim *store.OpClaim
}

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
	if img == nil || img.img == nil {
		return nil, ErrNilImage
	}
	if ctx == nil {
		ctx = context.Background()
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
	if h.ofs == nil || h.ofs.store == nil {
		return ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	claim := h.claim
	h.claim = nil
	return h.ofs.store.EndOp(ctx, claim)
}
