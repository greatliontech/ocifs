// Package store is ocifs's on-disk home for pulled OCI images
// (docs/specs/store.md): the retained OCI content under oci/, the
// content CAS under blobs/, mount scaffolding under mounts/, and
// every ocifs-interpreted record — references, layer indexes — in
// the bookkeeping database under bookkeeping/. Content tiers are a
// cache — re-derivable from a registry, or from the retained OCI
// content for the extraction tiers.
//
// The OCI append is written here rather than through
// layout.AppendImage: the library call appends a duplicate index
// descriptor on every ingest and rewrites index.json in place
// (non-atomic, never fsynced), which would break both ingest
// idempotence and the crash story — the refs row is only a valid
// completion barrier if everything written before it lands as a
// whole file or not at all (durability ORDER is self-heal's job,
// not the barrier's). Blobs and index.json go through
// internal/atomicfile instead, and the descriptor append deduplicates
// by digest.
//
// Materialization runs one code path for fresh pulls, cached serves,
// and self-heal: a read-only assembly pass first (no lock, no
// mutation), and on incomplete local state a mutating pass under the
// per-root ingest lock that fetches exactly what is missing — always
// by digest, never by tag re-resolution. The platform-selecting
// child walk is the same function in both passes, so a cached
// reference can never select a different child than the pull that
// recorded it.
package store

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/google/uuid"
	"github.com/greatliontech/oslock"

	"github.com/greatliontech/ocifs/internal/atomicfile"
	"github.com/greatliontech/ocifs/internal/cas"
	"github.com/greatliontech/ocifs/internal/layer"
	"github.com/greatliontech/ocifs/internal/oci"
)

// errIncomplete classifies the read-only assembly pass finding local
// state missing or unreadable. The caller retries with a mutating
// pass that may fetch and unpack. Never returned by a mutating pass.
const errIncomplete Error = "store state incomplete"

type Store struct {
	path            string
	auth            oci.Keychain
	pullPolicy      PullPolicy
	defaultPlatform oci.Platform
	bk              *bookkeeping
	cas             *cas.CAS
	ociDir          string
	// transport overrides the registry transport when non-nil, serving
	// as the injection seam that lets the test harness serve a registry
	// in-process with no sockets.
	transport http.RoundTripper
	// verifier is the consumer's verification hook. When nil, no
	// verification runs and every resolvable image is served
	// (verification-seam.md REQ-seam-optional).
	verifier Verifier

	// ingestMu serializes writers to the content tiers within this
	// process (REQ-store-single-writer): index.json is a
	// read-modify-write document, and idempotence checks assume no
	// concurrent mutation between check and write. Shared per store
	// root, not per Store instance — two instances over one root are
	// still one ingesting process.
	ingestMu      *sync.Mutex
	ingestLockKey string
	ingestClosed  sync.Once
	// autoGC and gcGrace are construction-time knobs
	// (api.md REQ-api-construction) configuring automatic collection
	// (REQ-store-gc-collect).
	autoGC              bool
	gcGrace             time.Duration
	verifyCachedExports bool
	// claimProbeStripes serializes in-process shared-lock claimHeld probes
	// against exclusive claim acquisitions on this Store handle without
	// introducing package-global mutable state across processes or runs.
	claimProbeStripes [16]sync.RWMutex
	// publishDirFn overrides renameDir for export publication in tests.
	publishDirFn func(src, dst string) (bool, error)
}

type ingestLockEntry struct {
	mu   sync.Mutex
	refs int
}

// ingestLocks maps a cleaned store root to its refcounted in-process
// ingest mutex so closing a Store reclaims its entry once no open
// Store shares that root.
var (
	ingestLocksMu sync.Mutex
	ingestLocks   = map[string]*ingestLockEntry{}
)

// leaseGuard is one request's lazily-acquired hold on the ingest
// lease: the first content-tier write acquires
// (REQ-store-single-writer's span starts at the first write), and
// the request's exit releases — after the root row on success.
// Acquisition happens only OUTSIDE ingestMu (eagerly, before the
// mutex, on paths known to write), so the lock order is always
// lease then mutex — the commit path's order.
type leaseGuard struct {
	s    *Store
	held *oslock.Lock
}

func (lg *leaseGuard) ensure(ctx context.Context) error {
	if lg.held != nil {
		return nil
	}
	l, err := lg.s.AcquireIngestLease(ctx)
	if err != nil {
		return err
	}
	lg.held = l
	return nil
}

func (lg *leaseGuard) release(ctx context.Context) {
	if lg.held != nil {
		_ = lg.s.ReleaseIngestLease(ctx, lg.held)
		lg.held = nil
	}
}

func ingestLockFor(root string) (string, *sync.Mutex) {
	key := filepath.Clean(root)
	ingestLocksMu.Lock()
	defer ingestLocksMu.Unlock()
	e := ingestLocks[key]
	if e == nil {
		e = &ingestLockEntry{}
		ingestLocks[key] = e
	}
	e.refs++
	return key, &e.mu
}

func releaseIngestLock(key string) {
	if key == "" {
		return
	}
	ingestLocksMu.Lock()
	defer ingestLocksMu.Unlock()
	if e := ingestLocks[key]; e != nil {
		e.refs--
		if e.refs <= 0 {
			delete(ingestLocks, key)
		}
	}
}

// Internal is a token type permitting sibling packages under the
// github.com/greatliontech/ocifs/... import subtree (such as the
// separate ocifs/mount module) to retrieve a *Store handle without
// exposing internal types to external consumers.
type Internal struct{}

// Config is a store's construction, whole: everything a consumer
// configures, taken once — a consumer sets nothing after the store
// is shared.
type Config struct {
	Path string
	Auth oci.Keychain
	// PullPolicy is named, never defaulted: a Config that leaves it
	// unset is refused, so an omission cannot pick a policy that
	// dials.
	PullPolicy PullPolicy
	// A zero DefaultPlatform falls back to the host-derived
	// platform — host os/arch, linux on darwin
	// (REQ-store-platform-default).
	DefaultPlatform oci.Platform
	// A nil Verifier disables the verification seam
	// (verification-seam.md REQ-seam-optional).
	Verifier Verifier
	// AutoGC turns automatic collection on. GCGrace is the grace it
	// collects under, consulted by nothing else. Unset, the store
	// collects nothing on its own.
	AutoGC  bool
	GCGrace time.Duration
	// Transport carries every registry round trip. A nil value uses the
	// registry client's own transport, which wraps a given one for
	// its retries as well.
	Transport http.RoundTripper
	// VerifyCachedExports requires cached exports and CAS blobs to be
	// digest- and tree-verified before serving, atomically healing
	// dirtied exports or failing closed with ErrIntegrity on corrupt
	// store blobs.
	VerifyCachedExports bool
}

// NewStore opens or creates the store at cfg.Path. A Config naming
// no pull policy is refused.
func NewStore(cfg Config) (*Store, error) {
	if err := checkPolicy(cfg.PullPolicy); err != nil {
		return nil, err
	}
	path := cfg.Path
	ociDir := filepath.Join(path, "oci")
	idxPath := filepath.Join(ociDir, "index.json")
	markerPath := filepath.Join(ociDir, "oci-layout")

	if _, err := os.Stat(idxPath); err == nil {
		if _, err := os.Stat(markerPath); errors.Is(err, os.ErrNotExist) {
			return nil, &StoreError{Kind: StorePreLayout, Path: path}
		} else if err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	// A refs/ or layers/ directory is the pre-database layout's
	// signature: bookkeeping lived in file tiers there, and this
	// layout does not adopt it (REQ-store-adopt).
	for _, oldTier := range []string{"refs", "layers"} {
		if _, err := os.Stat(filepath.Join(path, oldTier)); err == nil {
			return nil, &StoreError{Kind: StorePreDatabase, Path: path}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	if err := checkPrePandoBookkeeping(path, filepath.Join(path, "bookkeeping")); err != nil {
		return nil, err
	}
	// Locking soundness is a stated precondition, not an assumption
	// (REQ-store-adopt): the locks tier goes first and the probe
	// runs before any other tier is minted or any coordination
	// state opens — a refused filesystem gets no store skeleton,
	// and the bookkeeping database's own cross-process safety rests
	// on the same filesystem's locks.
	if err := os.MkdirAll(locksDirOf(path), 0o755); err != nil {
		return nil, err
	}
	if err := newStoreProbe(locksDirOf(path)); err != nil {
		var se *StoreError
		if errors.As(err, &se) {
			cp := *se
			cp.Path = path
			return nil, &cp
		}
		return nil, &StoreError{Kind: StoreLockProbeIO, Path: path, Err: err}
	}
	for _, dir := range []string{"blobs", "oci", "mounts", "exports", "uppers"} {
		if err := os.MkdirAll(filepath.Join(path, dir), 0o755); err != nil {
			return nil, err
		}
	}

	// The layout's two files are written individually, atomically,
	// and without replacement, marker first: index.json-without-marker
	// stays the unambiguous pre-layout signature above, a crash after
	// the marker leaves marker-without-index — uniquely a crashed
	// first creation, completed by the index write on the next open —
	// and no-replace publication means a concurrent opener that
	// already populated index.json can never be clobbered.
	if err := atomicfile.WriteNew(markerPath, strings.NewReader(`{"imageLayoutVersion": "1.0.0"}`), 0o644); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	emptyIdx, err := json.MarshalIndent(v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests:     []v1.Descriptor{},
	}, "", "   ")
	if err != nil {
		return nil, err
	}
	if err := atomicfile.WriteNew(idxPath, bytes.NewReader(emptyIdx), 0o644); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}

	platform := cfg.DefaultPlatform
	if platform.IsZero() {
		platform = hostPlatform()
	}

	contentCAS, err := cas.New(filepath.Join(path, "blobs"))
	if err != nil {
		return nil, err
	}
	bk, err := openBookkeeping(path)
	if err != nil {
		return nil, err
	}

	ingestKey, ingestMu := ingestLockFor(path)
	st := &Store{
		path:                path,
		auth:                cfg.Auth,
		pullPolicy:          cfg.PullPolicy,
		transport:           cfg.Transport,
		defaultPlatform:     platform,
		bk:                  bk,
		cas:                 contentCAS,
		autoGC:              cfg.AutoGC,
		gcGrace:             cfg.GCGrace,
		ociDir:              ociDir,
		verifier:            cfg.Verifier,
		ingestMu:            ingestMu,
		ingestLockKey:       ingestKey,
		verifyCachedExports: cfg.VerifyCachedExports,
	}
	bk.s = st
	// Store initialization is a debris transition: dead mount and
	// ops rows, dead leases, unowned export temporaries
	// (REQ-store-gc-collect). Failure never blocks construction.
	if cfg.AutoGC {
		_, _ = st.DebrisSweep(context.Background())
	}
	return st, nil
}

// NewMountState creates the per-mount state directory mounts/<id> —
// the mount's bookkeeping beside its mnt/ mountpoint subdirectory
// (REQ-store-layout), a sibling layout so a live mount cannot shadow
// its own state. An empty id draws a random one. A supplied id must
// be a single path element — no separators, not "." or ".." — so no
// id can place the state outside the mounts/ tier
// (api.md REQ-api-mount-id).
func (s *Store) NewMountState(id string) (stateDir, mountDir string, err error) {
	return s.prepareMountState(id, false)
}

// NewMountStateClaimed prepares mounts/<id> when the caller already
// holds locks/mount-<id> via ClaimMount(id), so detachStaleMount and
// directory setup execute strictly under the held mount claim.
func (s *Store) NewMountStateClaimed(id string) (stateDir, mountDir string, err error) {
	return s.prepareMountState(id, true)
}

func (s *Store) prepareMountState(id string, alreadyClaimed bool) (stateDir, mountDir string, err error) {
	if s == nil {
		return "", "", ErrNilStore
	}
	if id == "" {
		uid, err := uuid.NewRandom()
		if err != nil {
			return "", "", err
		}
		id = uid.String()
	}
	if !validMountID(id) {
		return "", "", ErrInvalidMountID
	}
	stateDir = filepath.Join(s.path, "mounts", id)
	mountDir = filepath.Join(stateDir, "mnt")
	createdState := true
	if err := os.Mkdir(stateDir, 0o755); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return "", "", err
		}
		createdState = false
		// Check liveness FIRST — before detachStaleMount — because
		// mountClaimHeld only inspects locks/mount-<id> (never a
		// potentially wedged mountDir), whereas detaching first would
		// lazy-unmount a live serving mount of the same id.
		if !alreadyClaimed && s.mountClaimHeld(id) {
			return "", "", &InUseError{Kind: InUseMountID, Resource: id}
		}
		// Now proven dead: detach any leftover kernel mount from a
		// killed predecessor before ReadDir so a dead FUSE endpoint
		// cannot wedge directory inspection.
		detachStaleMount(mountDir)
		entries, err := readOptionalDir(mountDir)
		if err != nil {
			return "", "", err
		}
		if len(entries) != 0 {
			return "", "", &InUseError{Kind: InUseMountpointNotEmpty, Resource: id}
		}
	}
	if err := os.Mkdir(mountDir, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		if createdState {
			os.Remove(stateDir)
		}
		return "", "", err
	}
	return stateDir, mountDir, nil
}

func validMountID(id string) bool {
	if id == "" || id == "." || id == ".." || strings.ContainsAny(id, `/\`) {
		return false
	}
	// Control bytes are rejected as id hygiene: ids name registry
	// rows, state directories, and claim lock files, none of which
	// should carry unprintable path elements
	// (api.md REQ-api-mount-id).
	for i := 0; i < len(id); i++ {
		if id[i] < 0x20 {
			return false
		}
	}
	return true
}

// BlobPath returns the on-disk path of the content-CAS blob a
// unified-view entry names by digest. The blob may not exist if the
// store was damaged. Consumers surface read errors.
func (s *Store) BlobPath(h oci.Digest) string {
	if s == nil || s.cas == nil {
		return ""
	}
	return s.cas.Path(h)
}

// request carries one materialization request: the reference as
// given, its digest identity when the reference is digest-form (the
// digest is then the resolution — no policy, no network), and the
// platform with its explicitness (nil platform at the API boundary
// means the configured default, only explicit requests constrain a
// direct manifest).
type request struct {
	// rawRef preserves the reference string exactly as the consumer
	// requested it — the seam's Reference input (verification-seam.md
	// REQ-seam-input) — while name resolution uses the parsed form.
	rawRef   string
	ref      name.Reference
	digest   *oci.Digest
	platform oci.Platform
	explicit bool
	// policy is the pull policy this request resolves and fetches
	// under: the store's, or one the request states for itself.
	policy PullPolicy
	// verifier is an optional per-call verification hook executed
	// monotonically after s.verifier.
	verifier Verifier
}

// newRequest parses imageRef — tag or digest form, a digest-form
// reference carrying its digest so it never re-resolves a tag
// (REQ-store-digest-entry) — for the requested platform (nil: the
// store's default).
func (s *Store) newRequest(imageRef string, platform *oci.Platform) (request, error) {
	parsed, err := oci.ParseStoreReference(imageRef)
	if err != nil {
		return request{}, err
	}
	ref, err := oci.ToGGCRReference(parsed)
	if err != nil {
		return request{}, err
	}
	req := request{rawRef: imageRef, ref: ref, platform: s.defaultPlatform, explicit: platform != nil, policy: s.pullPolicy}
	if platform != nil {
		req.platform = *platform
	}
	if parsed.IsDigest() {
		d := parsed.Digest()
		req.digest = &d
	}
	return req, nil
}

// newFetcher is the one fetcher a request may heal or materialize
// through: fetching is allowed by the pull policy, and never for the
// reserved local namespace, where a missing piece is store damage
// failing as under Never whatever the surrounding DNS makes of the
// name (REQ-store-local-images).
func (s *Store) newFetcher(req request, top oci.Digest) *fetcher {
	return &fetcher{
		store:   s,
		repo:    req.ref.Context(),
		top:     top,
		policy:  req.policy,
		allowed: req.policy != PullNever && !oci.IsLocalRegistry(req.ref.Context().RegistryStr()),
	}
}

func (s *Store) resolveEffectivePolicy(imageRef string, override *PullPolicy) (PullPolicy, error) {
	policy := s.pullPolicy
	if override != nil {
		policy = *override
	}
	if err := checkPolicy(policy); err != nil {
		return 0, err
	}
	if s.pullPolicy == PullNever && policy != PullNever {
		return 0, &PolicyError{Kind: PolicyHeldAtNever, Policy: policy, Reference: imageRef}
	}
	return policy, nil
}

func (s *Store) prepareRequest(imageRef string, opts RequestOptions) (request, error) {
	policy, err := s.resolveEffectivePolicy(imageRef, opts.Policy)
	if err != nil {
		return request{}, err
	}
	req, err := s.newRequest(imageRef, opts.Platform)
	if err != nil {
		return request{}, err
	}
	req.policy = policy
	req.verifier = opts.Verifier
	return req, nil
}

func runLeasedAttempt[T any](
	ctx context.Context,
	s *Store,
	attempt func(ctx context.Context, lg *leaseGuard) (T, bool, error),
) (T, error) {
	var zero T
	// The lease guard spans this request: acquired at the first
	// content-tier write or before verifying an uncached/updated refs
	// root, and released — after the root row — at exit
	// (REQ-store-single-writer, REQ-store-gc-safe).
	lg := &leaseGuard{s: s}
	defer lg.release(context.WithoutCancel(ctx))
	res, moved, err := attempt(ctx, lg)
	if errors.Is(err, ErrCondemned) {
		// A live sweep condemned what this request would root: hold
		// the ingest lease and re-run from acquisition so presence
		// re-verifies and re-ingest completes under the lease
		// (REQ-store-gc-safe).
		if lerr := lg.ensure(ctx); lerr != nil {
			return zero, lerr
		}
		res, moved, err = attempt(ctx, lg)
	}
	if err == nil && moved {
		// A re-resolution overwrote the refs row: release the lease
		// first so automatic collection can acquire it without
		// deadlocking on the in-process slot (REQ-store-gc-collect).
		lg.release(context.WithoutCancel(ctx))
		s.AutoCollect(ctx)
	}
	return res, err
}

// Image materializes imageRef for the requested platform (nil: the
// store's default) under the store's pull policy and verifier, and
// returns the platform-selected image.
func (s *Store) Image(ctx context.Context, imageRef string, platform *oci.Platform) (*Image, error) {
	return s.ImageWithOptions(ctx, imageRef, RequestOptions{Platform: platform})
}

// ImageWithOptions materializes imageRef with optional per-call
// platform, pull-policy override (bounded by a store held at
// PullNever), and monotonic per-call Verifier.
func (s *Store) ImageWithOptions(ctx context.Context, imageRef string, opts RequestOptions) (*Image, error) {
	if s == nil || s.bk == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	req, err := s.prepareRequest(imageRef, opts)
	if err != nil {
		return nil, err
	}
	return runLeasedAttempt(ctx, s, func(ctx context.Context, lg *leaseGuard) (*Image, bool, error) {
		return s.imageAttempt(ctx, req, lg)
	})
}

// Resolve resolves imageRef to its verified top-level digest under the
// store's pull policy and verifier, recording the refs cache row on
// admission without materializing child manifests, configs, or layers.
func (s *Store) Resolve(ctx context.Context, imageRef string) (oci.Digest, error) {
	res, err := s.ResolveWithOptions(ctx, imageRef, RequestOptions{})
	if err != nil {
		return oci.Digest{}, err
	}
	return res.Digest, nil
}

// ResolveWithOptions resolves imageRef to its verified top-level
// metadata with optional per-call pull-policy override (bounded by a
// store held at PullNever) and monotonic per-call Verifier, recording
// the refs cache row on admission under the ingest lease while
// materializing no child manifests, configs, or layers and appending
// nothing to oci/index.json (REQ-api-resolve, REQ-store-ingest-order).
func (s *Store) ResolveWithOptions(ctx context.Context, imageRef string, opts RequestOptions) (ResolvedTop, error) {
	if s == nil || s.bk == nil {
		return ResolvedTop{}, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	opts.Platform = nil
	req, err := s.prepareRequest(imageRef, opts)
	if err != nil {
		return ResolvedTop{}, err
	}
	return runLeasedAttempt(ctx, s, func(ctx context.Context, lg *leaseGuard) (ResolvedTop, bool, error) {
		return s.resolveAttempt(ctx, req, lg)
	})
}

func (s *Store) resolveAndVerifyTop(ctx context.Context, req request, lg *leaseGuard) (ResolvedTop, bool, bool, error) {
	top, needRecord, prevMoved, err := s.resolveTop(ctx, req, lg)
	if err != nil {
		return ResolvedTop{}, false, false, err
	}
	// Acquire the ingest lease outside ingestMu BEFORE verifying local
	// retention whenever this request will record or update a refs
	// root: otherwise a concurrent GC sweep could unlink an
	// already-present unrooted top-level blob in oci/blobs/ between
	// verify and RefPut. Cached hits (needRecord == false) remain
	// lock-free.
	if needRecord {
		if lerr := lg.ensure(ctx); lerr != nil {
			return ResolvedTop{}, false, false, lerr
		}
	}
	// The verification seam sits between top-level resolution and any
	// materialization or refs-row publication (REQ-seam-position,
	// REQ-seam-abort).
	meta, err := s.verify(ctx, req, top, lg)
	if err != nil {
		return ResolvedTop{}, false, false, err
	}
	return meta, needRecord, prevMoved, nil
}

func (s *Store) resolveAttempt(ctx context.Context, req request, lg *leaseGuard) (ResolvedTop, bool, error) {
	meta, needRecord, prevMoved, err := s.resolveAndVerifyTop(ctx, req, lg)
	if err != nil {
		return ResolvedTop{}, false, err
	}
	if needRecord {
		if err := s.bk.RefPut(ctx, req.ref, meta.Digest); err != nil {
			return ResolvedTop{}, false, err
		}
	}
	return meta, needRecord && prevMoved, nil
}

func (s *Store) imageAttempt(ctx context.Context, req request, lg *leaseGuard) (*Image, bool, error) {
	meta, needRecord, prevMoved, err := s.resolveAndVerifyTop(ctx, req, lg)
	if err != nil {
		return nil, false, err
	}
	top := meta.Digest

	img, err := s.assemble(ctx, req, top, nil)
	if errors.Is(err, errIncomplete) {
		f := s.newFetcher(req, top)
		// Acquire BEFORE the mutex (lease → mutex, the commit
		// path's order — the reverse deadlocks): this path is about
		// to materialize, so the eager acquisition is the first
		// write's.
		if lerr := lg.ensure(ctx); lerr != nil {
			return nil, false, lerr
		}
		s.ingestMu.Lock()
		img, err = s.assemble(ctx, req, top, f)
		s.ingestMu.Unlock()
	}
	if err != nil {
		return nil, false, err
	}

	// The reference-cache entry is ingest's completion barrier: it is
	// recorded only after the artifact and the requested platform are
	// fully materialized (REQ-store-ingest-order).
	if needRecord {
		if err := s.bk.RefPut(ctx, req.ref, top); err != nil {
			return nil, false, err
		}
	}
	return img, needRecord && prevMoved, nil
}

// resolveTop resolves the request to its top-level digest per pull
// policy, retaining a remotely fetched top-level artifact in oci/
// before returning. The second result reports whether the
// reference-cache entry must still be recorded after materialization.
func (s *Store) resolveTop(ctx context.Context, req request, lg *leaseGuard) (oci.Digest, bool, bool, error) {
	cached, found, err := s.bk.RefGet(ctx, req.ref)
	if err != nil {
		return oci.Digest{}, false, false, err
	}

	// Digest-form: the digest is the identity — no resolution, no
	// revalidation (an immutable binding cannot move), no network.
	if req.digest != nil {
		return *req.digest, !found || cached != *req.digest, found && cached != *req.digest, nil
	}

	// The local namespace is digest-addressed and never dialed: a
	// tag under it resolves to nothing, under every policy
	// (REQ-store-local-images overrides the pull policy wholesale).
	if oci.IsLocalRegistry(req.ref.Context().RegistryStr()) {
		return oci.Digest{}, false, false, oci.NewReferenceError(oci.RefLocalTagUnsupported, req.rawRef, "")
	}

	switch req.policy {
	case PullNever:
		if !found {
			return oci.Digest{}, false, false, &PolicyError{Kind: PolicyUncached, Policy: req.policy, Reference: req.ref.String()}
		}
		return cached, false, false, nil
	case PullIfNotPresent:
		if found {
			return cached, false, false, nil
		}
	case PullAlways:
		if found {
			desc, err := remote.Head(req.ref, s.remoteOpts(ctx)...)
			if err != nil {
				return oci.Digest{}, false, false, WrapRegistryErrorContext(ctx, err)
			}
			// Top-level to top-level: a HEAD on a multi-platform
			// reference returns the index digest, and the ref cache
			// records exactly that (REQ-store-pull-policy).
			if oci.FromV1Hash(desc.Digest) == cached {
				return cached, false, false, nil
			}
		}
	}

	desc, err := remote.Get(req.ref, s.remoteOpts(ctx)...)
	if err != nil {
		return oci.Digest{}, false, false, WrapRegistryErrorContext(ctx, err)
	}
	// Retention is this request's first content-tier write: the
	// lease span starts here (REQ-store-single-writer).
	if err := lg.ensure(ctx); err != nil {
		return oci.Digest{}, false, false, err
	}
	top := oci.FromV1Hash(desc.Digest)
	if err := s.writeOCIBlob(top, func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(desc.Manifest)), nil
	}); err != nil {
		return oci.Digest{}, false, false, err
	}
	return top, true, found && cached != top, nil
}

func (s *Store) remoteOpts(ctx context.Context) []remote.Option {
	opts := []remote.Option{remote.WithAuthFromKeychain(oci.GGCRKeychain(s.auth)), remote.WithContext(ctx)}
	if s.transport != nil {
		opts = append(opts, remote.WithTransport(s.transport))
	}
	return opts
}

// Transport returns the custom registry RoundTripper configured on the
// store, or nil when using the registry client's default transport.
func (s *Store) Transport() http.RoundTripper {
	if s == nil {
		return nil
	}
	return s.transport
}

// fetcher fetches store content by digest from the request's
// repository — the only network access materialization performs, so
// no code path can re-resolve a tag. allowed is false under
// PullNever: local state is still consulted (and locally re-derived)
// but a missing oci/ blob fails identifying itself
// (REQ-store-self-heal).
type fetcher struct {
	store   *Store
	repo    name.Repository
	top     oci.Digest
	policy  PullPolicy // the request's, named where it forbids
	allowed bool
}

// checkPolicy refuses a value that is none of the three policies: an
// unvalidated policy would fall through resolveTop's switch into an
// unconditional pull (REQ-store-pull-policy).
func checkPolicy(p PullPolicy) error {
	switch p {
	case PullIfNotPresent, PullAlways, PullNever:
		return nil
	}
	return &PolicyError{Kind: PolicyInvalid, Policy: p}
}

func (f *fetcher) manifest(ctx context.Context, h oci.Digest) ([]byte, error) {
	desc, err := remote.Get(f.repo.Digest(h.String()), f.store.remoteOpts(ctx)...)
	if err != nil {
		return nil, WrapRegistryErrorContext(ctx, err)
	}
	return desc.Manifest, nil
}

func (f *fetcher) blob(ctx context.Context, h oci.Digest) (io.ReadCloser, error) {
	l, err := remote.Layer(f.repo.Digest(h.String()), f.store.remoteOpts(ctx)...)
	if err != nil {
		return nil, WrapRegistryErrorContext(ctx, err)
	}
	rc, err := l.Compressed()
	if err != nil {
		return nil, WrapRegistryErrorContext(ctx, err)
	}
	return WrapRegistryReadCloserContext(ctx, rc), nil
}

// assemble materializes the top-level artifact for req's platform
// and returns the platform-selected image. With f == nil it is a
// read-only pass: missing or unreadable local state returns
// errIncomplete and nothing is written. With f it is the mutating
// pass (caller holds the ingest lock): exactly the missing pieces
// are fetched by digest, retention is re-completed, and layers are
// unpacked — in the spec's ingest order (REQ-store-ingest-order).
func (s *Store) assemble(ctx context.Context, req request, top oci.Digest, f *fetcher) (*Image, error) {
	topRaw, err := s.ensureManifest(ctx, f, top)
	if err != nil {
		return nil, err
	}
	topKind, topMediaType, err := manifestKind(topRaw)
	if err != nil {
		return nil, withArtifactDigest(err, top)
	}

	child := top
	childRaw := topRaw
	if topKind == kindIndex {
		idx, err := v1.ParseIndexManifest(bytes.NewReader(topRaw))
		if err != nil {
			return nil, &ArtifactError{Kind: ArtifactInvalidIndex, Digest: top, detail: err.Error()}
		}
		desc, err := selectChild(top, idx, req.platform)
		if err != nil {
			return nil, err
		}
		// Same hazard as the config/layer check below: an invalid or
		// missing digest must never address the blob tier.
		child = oci.FromV1Hash(desc.Digest)
		if !child.Valid() {
			return nil, &ArtifactError{Kind: ArtifactMissingDigest, Digest: top, detail: "selected child descriptor has invalid or missing digest"}
		}
		childRaw, err = s.ensureManifest(ctx, f, child)
		if err != nil {
			return nil, err
		}
		childKind, _, err := manifestKind(childRaw)
		if err != nil {
			return nil, withArtifactDigest(err, child)
		}
		if childKind == kindIndex {
			return nil, &ArtifactError{Kind: ArtifactNestedIndex, Digest: child}
		}
	}

	m, err := parseVerifiedManifestStructure(childRaw, child)
	if err != nil {
		return nil, err
	}

	cfgDigest := oci.FromV1Hash(m.Config.Digest)
	cfgRaw, err := s.readBlob(ctx, f, cfgDigest)
	if err != nil {
		return nil, err
	}
	conf, err := v1.ParseConfigFile(bytes.NewReader(cfgRaw))
	if err != nil {
		return nil, &ArtifactError{Kind: ArtifactInvalidConfig, Digest: cfgDigest, detail: err.Error()}
	}

	// Only an explicit platform constrains a direct manifest
	// (REQ-store-platform-strict). An index child was already
	// selected by its index descriptor.
	if topKind == kindManifest && req.explicit {
		if !configMatchesPlatform(req.platform, conf) {
			have := (oci.Platform{
				OS:           conf.OS,
				Architecture: conf.Architecture,
				Variant:      conf.Variant,
				OSVersion:    conf.OSVersion,
			}).String()
			var avail []string
			if have != "" {
				avail = []string{have}
			}
			return nil, &oci.PlatformError{
				Kind:      oci.PlatformMismatch,
				Digest:    child,
				Requested: req.platform.String(),
				Available: avail,
			}
		}
	}

	// Retain every compressed layer before unpacking any, and append
	// the top-level descriptor only after every blob it transitively
	// names is durable, so a descriptor never dangles
	// (REQ-store-ingest-order). The read-only pass conversely demands
	// the descriptor already be listed: content can pre-exist through
	// a shared route (a digest pull of the child, an overlapping
	// image), and completing without the append would record a ref
	// whose top-level artifact oci/index.json never enumerates.
	layerDigests := make([]oci.Digest, len(m.Layers))
	for i, ld := range m.Layers {
		d := oci.FromV1Hash(ld.Digest)
		layerDigests[i] = d
		if err := s.ensureBlob(ctx, f, d); err != nil {
			return nil, err
		}
	}
	if f == nil {
		listed, err := s.descriptorListed(top)
		if err != nil {
			return nil, err
		}
		if !listed {
			return nil, errIncomplete
		}
	} else {
		if err := s.appendDescriptor(v1.Descriptor{
			MediaType: topMediaType,
			Size:      int64(len(topRaw)),
			Digest:    oci.ToV1Hash(top),
		}); err != nil {
			return nil, err
		}
	}

	var layers []layer.Layer
	if f == nil {
		batch, err := s.bk.LayerIdxGetBatch(ctx, layerDigests)
		if err != nil {
			if isHealableLayerIdxErr(err) {
				return nil, errIncomplete
			}
			return nil, err
		}
		for _, l := range batch {
			if !s.blobsPresent(l) {
				return nil, errIncomplete
			}
		}
		layers = batch
	} else {
		layers = make([]layer.Layer, len(layerDigests))
		for i, ld := range layerDigests {
			l, err := s.bk.LayerIdxGet(ctx, ld)
			if err != nil && !isHealableLayerIdxErr(err) {
				return nil, err
			}
			if err != nil || !s.blobsPresent(l) {
				// Missing or unreadable index, or an index naming a
				// content blob that is gone: re-derive both from the
				// retained compressed layer (REQ-store-self-heal).
				l, err = s.unpackLayer(ctx, ld)
				if err != nil {
					return nil, err
				}
			}
			layers[i] = l
		}
	}

	return &Image{h: child, conf: oci.FromV1ConfigFile(conf), layers: layers}, nil
}

// isHealableLayerIdxErr reports whether a LayerIdx lookup error indicates a
// missing, foreign-version, or corrupt cached index record that self-heal can
// regenerate from the retained compressed layer (REQ-store-self-heal), as
// opposed to caller cancellation or database lifecycle errors.
func isHealableLayerIdxErr(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, errBinTruncated) || errors.Is(err, errBinTrailing)
}

func (s *Store) ociBlobPath(h oci.Digest) string {
	return filepath.Join(s.ociDir, "blobs", h.Algorithm, h.Hex)
}

// ensureManifest returns the manifest-or-index bytes at h from oci/,
// fetching and retaining them by digest when absent and the pass may
// mutate. The registry's manifest endpoint serves them. The fetch is
// digest-verified before anything is written
// (REQ-store-ingest-verified).
func (s *Store) ensureManifest(ctx context.Context, f *fetcher, h oci.Digest) ([]byte, error) {
	raw, err := os.ReadFile(s.ociBlobPath(h))
	if err == nil {
		return raw, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if f == nil {
		return nil, errIncomplete
	}
	if !f.allowed {
		if oci.IsLocalRegistry(f.repo.RegistryStr()) {
			return nil, &GoneError{Kind: GoneDamagedLocal, Digest: f.top, Blob: h}
		}
		return nil, &PolicyError{Kind: PolicyMissingArtifact, Policy: f.policy, Digest: h}
	}
	raw, err = f.manifest(ctx, h)
	if err != nil {
		return nil, err
	}
	if err := s.writeOCIBlob(h, func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(raw)), nil
	}); err != nil {
		return nil, err
	}
	return raw, nil
}

// ensureBlob guarantees the config or compressed-layer blob h exists
// in oci/, fetching it by digest from the blob endpoint when absent
// and the pass may mutate.
func (s *Store) ensureBlob(ctx context.Context, f *fetcher, h oci.Digest) error {
	if _, err := os.Stat(s.ociBlobPath(h)); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return s.fetchMissingBlob(ctx, f, h)
}

// readBlob returns the blob bytes at h, fetching a missing blob under
// ensureBlob's rules first — one classification for a missing blob,
// whether the caller wants bytes or existence.
func (s *Store) readBlob(ctx context.Context, f *fetcher, h oci.Digest) ([]byte, error) {
	raw, err := os.ReadFile(s.ociBlobPath(h))
	if err == nil {
		return raw, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err := s.fetchMissingBlob(ctx, f, h); err != nil {
		return nil, err
	}
	return os.ReadFile(s.ociBlobPath(h))
}

// fetchMissingBlob classifies a blob found absent: the read-only pass
// reports incomplete state, PullNever fails naming the blob
// (REQ-store-self-heal), and otherwise the blob is fetched by digest
// and published.
func (s *Store) fetchMissingBlob(ctx context.Context, f *fetcher, h oci.Digest) error {
	if f == nil {
		return errIncomplete
	}
	if !f.allowed {
		if oci.IsLocalRegistry(f.repo.RegistryStr()) {
			return &GoneError{Kind: GoneDamagedLocal, Digest: f.top, Blob: h}
		}
		return &PolicyError{Kind: PolicyMissingBlob, Policy: f.policy, Digest: h}
	}
	return s.writeOCIBlob(h, func() (io.ReadCloser, error) { return f.blob(ctx, h) })
}

type artifactKind int

const (
	kindManifest artifactKind = iota
	kindIndex
)

func withArtifactDigest(err error, h oci.Digest) error {
	var ae *ArtifactError
	if errors.As(err, &ae) && ae.Digest.IsZero() {
		cp := *ae
		cp.Digest = h
		return &cp
	}
	return err
}

// manifestKind classifies raw manifest bytes as an image index or an
// image manifest, tolerating an absent mediaType field (legal in OCI)
// by structure. Anything else — including docker schema 1 — is
// rejected explicitly rather than half-parsed.
func manifestKind(raw []byte) (artifactKind, types.MediaType, error) {
	var probe struct {
		MediaType types.MediaType `json:"mediaType"`
		Manifests json.RawMessage `json:"manifests"`
		Config    json.RawMessage `json:"config"`
		FSLayers  json.RawMessage `json:"fsLayers"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return 0, "", &ArtifactError{Kind: ArtifactInvalidManifest, detail: err.Error()}
	}
	switch {
	case probe.MediaType.IsIndex():
		return kindIndex, probe.MediaType, nil
	case probe.MediaType.IsImage():
		return kindManifest, probe.MediaType, nil
	case probe.MediaType != "":
		return 0, "", &ArtifactError{Kind: ArtifactUnsupportedMediaType, detail: string(probe.MediaType)}
	case probe.FSLayers != nil:
		return 0, "", &ArtifactError{Kind: ArtifactUnsupportedMediaType, detail: "docker schema 1 manifests are not supported"}
	case probe.Manifests != nil:
		return kindIndex, types.OCIImageIndex, nil
	case probe.Config != nil:
		return kindManifest, types.OCIManifestSchema1, nil
	default:
		return 0, "", &ArtifactError{Kind: ArtifactInvalidManifest, detail: "neither an index nor an image manifest"}
	}
}

// IsImageManifestBytes verifies that raw JSON encodes a single OCI or
// Docker v2 schema 2 image manifest rather than an image index or
// unsupported schema.
func IsImageManifestBytes(raw []byte) error {
	kind, _, err := manifestKind(raw)
	if err != nil {
		return err
	}
	if kind != kindManifest {
		return &ArtifactError{Kind: ArtifactNestedIndex, detail: "artifact is an image index, not an image manifest"}
	}
	return nil
}

// writeOCIBlob publishes one oci/blobs entry atomically, skipping
// blobs already present (their content is fixed by their digest):
// one present before the write is skipped unread, one published
// meanwhile by a concurrent pull is the same bytes, the write never
// replacing it.
func (s *Store) writeOCIBlob(h oci.Digest, open func() (io.ReadCloser, error)) error {
	path := s.ociBlobPath(h)
	if _, err := os.Stat(path); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	rc, err := open()
	if err != nil {
		return err
	}
	defer rc.Close()
	if err := atomicfile.WriteNew(path, rc, 0o644); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return nil
}

// descriptorListed reports whether oci/index.json lists a descriptor
// with digest h. Reads race appendDescriptor's atomic replacement
// safely: a reader sees a complete old or new document, never a torn
// one.
func (s *Store) descriptorListed(h oci.Digest) (bool, error) {
	data, err := os.ReadFile(filepath.Join(s.ociDir, "index.json"))
	if err != nil {
		return false, err
	}
	var idx v1.IndexManifest
	if err := json.Unmarshal(data, &idx); err != nil {
		return false, &ArtifactError{Kind: ArtifactInvalidIndex, Path: "oci/index.json", detail: err.Error()}
	}
	for _, d := range idx.Manifests {
		if oci.FromV1Hash(d.Digest) == h {
			return true, nil
		}
	}
	return false, nil
}

// appendDescriptor adds desc to oci/index.json unless a descriptor
// with the same digest is already listed, and publishes the new
// index atomically.
func (s *Store) appendDescriptor(desc v1.Descriptor) error {
	idxPath := filepath.Join(s.ociDir, "index.json")
	data, err := os.ReadFile(idxPath)
	if err != nil {
		return err
	}
	var idx v1.IndexManifest
	if err := json.Unmarshal(data, &idx); err != nil {
		return &ArtifactError{Kind: ArtifactInvalidIndex, Path: "oci/index.json", detail: err.Error()}
	}
	for _, d := range idx.Manifests {
		if d.Digest == desc.Digest {
			return nil
		}
	}
	idx.Manifests = append(idx.Manifests, desc)
	out, err := json.MarshalIndent(idx, "", "   ")
	if err != nil {
		return err
	}
	return atomicfile.Write(idxPath, bytes.NewReader(out), 0o644)
}

// blobsPresent reports whether every content blob a layer index
// names exists in the CAS. A false answer is a self-heal trigger.
func (s *Store) blobsPresent(l layer.Layer) bool {
	for _, e := range l {
		if e.Digest.IsZero() {
			continue
		}
		if _, err := os.Stat(s.cas.Path(e.Digest)); err != nil {
			return false
		}
	}
	return true
}

// unpackLayer extracts the retained compressed layer at ld into the
// content CAS and publishes its layer index, returning the recorded
// entries. Serves both ingest and self-heal. The caller has ensured
// the oci/ blob exists. Compression is detected from the bytes
// (gzip, zstd, or none), not the manifest's media type — the digest
// already fixed the bytes, and the bytes carry their own framing.
func (s *Store) unpackLayer(ctx context.Context, ld oci.Digest) (layer.Layer, error) {
	blobPath := s.ociBlobPath(ld)
	vl, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return os.Open(blobPath)
	})
	if err != nil {
		if isOSCause(err) {
			return nil, err
		}
		return nil, &ArtifactError{Kind: ArtifactInvalidLayer, Digest: ld, detail: err.Error()}
	}
	rc, err := vl.Uncompressed()
	if err != nil {
		if isOSCause(err) {
			return nil, err
		}
		return nil, &ArtifactError{Kind: ArtifactInvalidLayer, Digest: ld, detail: err.Error()}
	}
	defer rc.Close()

	l, err := s.extractTar(ctx, ld, rc)
	if err != nil {
		return nil, err
	}
	if err := s.bk.LayerIdxPut(ctx, ld, l); err != nil {
		return nil, err
	}
	return l, nil
}

// extractTar records every tar entry in order and streams
// regular-file bytes into the content CAS. Each entry's temporary
// lives only for that entry (cas.Put closes and removes it before
// returning), so archives of any size hold one temporary at a time.
func (s *Store) extractTar(ctx context.Context, ld oci.Digest, r io.Reader) (layer.Layer, error) {
	tr := tar.NewReader(r)
	var l layer.Layer

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}

		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			if isOSCause(err) {
				return nil, err
			}
			return nil, &ArtifactError{Kind: ArtifactInvalidLayer, Digest: ld, detail: err.Error()}
		}

		e := layer.Entry{Header: *hdr}

		if hdr.Typeflag == tar.TypeReg {
			key, _, err := s.cas.Put(tr)
			if err != nil {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return nil, ctxErr
				}
				if isOSCause(err) {
					return nil, err
				}
				return nil, &ArtifactError{Kind: ArtifactInvalidLayer, Digest: ld, detail: err.Error()}
			}
			e.Digest = key
		}

		l = append(l, e)
	}

	return l, nil
}

// Close releases the store's coordination resources — the
// bookkeeping database's reader slots and writer coordination.
// Content tiers need no closing. A store left open until process
// exit is crash-safe by the database's own contract.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.ingestClosed.Do(func() {
		releaseIngestLock(s.ingestLockKey)
	})
	if s.bk == nil {
		return nil
	}
	return s.bk.Close()
}
