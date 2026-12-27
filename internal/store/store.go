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
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/google/uuid"
	"github.com/greatliontech/oslock"

	"github.com/greatliontech/ocifs/internal/atomicfile"
	"github.com/greatliontech/ocifs/internal/cas"
	"github.com/greatliontech/ocifs/internal/export"
	"github.com/greatliontech/ocifs/internal/layer"
)

// Error is an immutable sentinel error returned by package store.
// It aliases export.Error so store and export sentinels share one type.
type Error = export.Error

// ErrPreLayoutStore reports a work directory written by an ocifs
// version predating the tiered store layout. Its blobs/ tier mixed
// layer indexes into the content keyspace, so it cannot be adopted.
// The store is a cache: delete the directory (safe with no live
// mounts) and re-pull.
const ErrPreLayoutStore Error = "work directory holds a pre-layout ocifs store; delete it and re-pull"

// ErrPreDatabaseStore reports a work directory written by an ocifs
// version whose bookkeeping lived in file tiers (refs/, layers/)
// rather than the bookkeeping database (REQ-store-adopt refuses,
// never migrates: every record in those tiers is regenerable).
const ErrPreDatabaseStore Error = "work directory holds a pre-database ocifs store; delete it and re-pull"

// ErrPrePandoStore reports a work directory whose bookkeeping/ tier
// holds a pre-pando database (REQ-store-adopt refuses without
// modifying or deleting unrecognized state: delete the directory when
// no mounts are live and re-pull).
const ErrPrePandoStore Error = "work directory holds a pre-pando bookkeeping database; delete it and re-pull"

// ErrIncompatibleBookkeepingStore reports a work directory whose
// bookkeeping/ tier holds a pando database written with an unsupported
// format version (REQ-store-adopt refuses without modifying or deleting
// unrecognized state: delete the directory when no mounts are live and
// re-pull).
const ErrIncompatibleBookkeepingStore Error = "work directory holds an incompatible bookkeeping database format version; delete it and re-pull"

// errIncomplete classifies the read-only assembly pass finding local
// state missing or unreadable. The caller retries with a mutating
// pass that may fetch and unpack. Never returned by a mutating pass.
const errIncomplete Error = "store state incomplete"

type Store struct {
	path            string
	auth            authn.Keychain
	pullPolicy      PullPolicy
	defaultPlatform v1.Platform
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
	publishDirFn func(src, dst string) error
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
	Auth authn.Keychain
	// PullPolicy is named, never defaulted: a Config that leaves it
	// unset is refused, so an omission cannot pick a policy that
	// dials.
	PullPolicy PullPolicy
	// A zero DefaultPlatform falls back to the host-derived
	// platform — host os/arch, linux on darwin
	// (REQ-store-platform-default).
	DefaultPlatform v1.Platform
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
			return nil, fmt.Errorf("%s: %w", path, ErrPreLayoutStore)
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
			return nil, fmt.Errorf("%s: %w", path, ErrPreDatabaseStore)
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
		return nil, fmt.Errorf("%s: %w", path, err)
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
	if platform.Equals(v1.Platform{}) {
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
	if err := os.Mkdir(stateDir, 0o755); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return "", "", err
		}
		// Check liveness FIRST — before detachStaleMount — because
		// mountClaimHeld only inspects locks/mount-<id> (never a
		// potentially wedged mountDir), whereas detaching first would
		// lazy-unmount a live serving mount of the same id.
		if !alreadyClaimed && s.mountClaimHeld(id) {
			return "", "", fmt.Errorf("mount id %q is in use by a live mount", id)
		}
		// Now proven dead: detach any leftover kernel mount from a
		// killed predecessor before ReadDir so a dead FUSE endpoint
		// cannot wedge directory inspection.
		detachStaleMount(mountDir)
		entries, err := os.ReadDir(mountDir)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", "", err
		}
		if len(entries) != 0 {
			return "", "", fmt.Errorf("mount id %q: leftover mountpoint is not empty", id)
		}
	}
	if err := os.Mkdir(mountDir, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		os.Remove(stateDir)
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
func (s *Store) BlobPath(h v1.Hash) string {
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
	digest   *v1.Hash
	platform v1.Platform
	explicit bool
	// policy is the pull policy this request resolves and fetches
	// under: the store's, or one the request states for itself.
	policy PullPolicy
}

// newRequest parses imageRef — tag or digest form, a digest-form
// reference carrying its digest so it never re-resolves a tag
// (REQ-store-digest-entry) — for the requested platform (nil: the
// store's default).
func (s *Store) newRequest(imageRef string, platform *v1.Platform) (request, error) {
	ref, err := parseStoreReference(imageRef)
	if err != nil {
		return request{}, err
	}
	reg := ref.Context().RegistryStr()
	if IsLocalRegistry(reg) && !strings.EqualFold(reg, LocalRegistry) {
		return request{}, fmt.Errorf("reference %s: reserved %s namespace does not accept a port or trailing dot", ref, LocalRegistry)
	}
	req := request{rawRef: imageRef, ref: ref, platform: s.defaultPlatform, explicit: platform != nil, policy: s.pullPolicy}
	if platform != nil {
		req.platform = *platform
	}
	if d, ok := ref.(name.Digest); ok {
		h, err := v1.NewHash(d.DigestStr())
		if err != nil {
			return request{}, err
		}
		req.digest = &h
	}
	return req, nil
}

// newFetcher is the one fetcher a request may heal or materialize
// through: fetching is allowed by the pull policy, and never for the
// reserved local namespace, where a missing piece is store damage
// failing as under Never whatever the surrounding DNS makes of the
// name (REQ-store-local-images).
func (s *Store) newFetcher(req request) *fetcher {
	return &fetcher{store: s, repo: req.ref.Context(), policy: req.policy, allowed: req.policy != PullNever && !IsLocalRegistry(req.ref.Context().RegistryStr())}
}

// Image materializes imageRef for the requested platform (nil: the
// store's default) and returns the platform-selected image.
func (s *Store) Image(ctx context.Context, imageRef string, platform *v1.Platform) (*Image, error) {
	req, err := s.newRequest(imageRef, platform)
	if err != nil {
		return nil, err
	}

	// The lease guard spans this request: acquired at the first
	// content-tier write (a remote retention in resolveTop, a heal
	// in verify, materialization in assemble), released — after the
	// root row — at exit (REQ-store-single-writer).
	lg := &leaseGuard{s: s}
	defer lg.release(context.WithoutCancel(ctx))
	img, moved, err := s.imageAttempt(ctx, req, lg)
	if errors.Is(err, ErrCondemned) {
		// The condemned set said a live sweep is deleting what this
		// request would root: back out to acquisition and re-run —
		// presence re-verifies and re-ingest happens under the
		// lease (REQ-store-gc-safe).
		img, moved, err = s.imageAttempt(ctx, req, lg)
	}
	if err == nil && moved {
		// A re-resolution overwrote the row: the old digest just
		// became garbage — a collection transition
		// (REQ-store-gc-collect). The lease releases FIRST: the
		// sweep acquires it itself, and collecting while holding it
		// deadlocks on the in-process slot.
		lg.release(context.WithoutCancel(ctx))
		s.AutoCollect(ctx)
	}
	return img, err
}

// Resolve resolves imageRef to its top-level digest per the store's
// pull policy — ResolveUnder per one the call states — and runs the
// verification seam on it, materializing nothing
// and recording no reference-cache entry: the entry is ingest's
// completion barrier (REQ-store-ingest-order), and nothing was
// ingested. A resolution retains the top-level artifact it fetched —
// a tag's, or the seam's heal of an absent digest-form artifact — as
// any resolution does, but roots nothing: with no refs row the
// artifact is unrooted (REQ-store-gc-roots) and stands only until a
// sweep past the retention grace collects it. The platform
// is irrelevant to resolution — the seam judges the top-level
// artifact, before any platform selection — so none is requested.
func (s *Store) Resolve(ctx context.Context, imageRef string) (v1.Hash, error) {
	return s.ResolveUnder(ctx, imageRef, s.pullPolicy)
}

// ResolveUnder is Resolve under the pull policy the call states for
// itself alone (REQ-api-resolve): a consumer re-resolving a reference
// it holds cached asks Always of the one call. A store held at Never
// is its consumer's word that it dials for nothing, so a call asks
// nothing past it. A value that is none of the three is refused.
func (s *Store) ResolveUnder(ctx context.Context, imageRef string, policy PullPolicy) (v1.Hash, error) {
	if err := checkPolicy(policy); err != nil {
		return emptyHash, err
	}
	if s.pullPolicy == PullNever && policy != PullNever {
		return emptyHash, fmt.Errorf("pull policy %s asked of a store held at Never", policy)
	}
	req, err := s.newRequest(imageRef, nil)
	if err != nil {
		return emptyHash, err
	}
	req.policy = policy
	lg := &leaseGuard{s: s}
	defer lg.release(context.WithoutCancel(ctx))
	top, _, _, err := s.resolveTop(ctx, req, lg)
	if err != nil {
		return emptyHash, err
	}
	if err := s.verify(ctx, req, top, lg); err != nil {
		return emptyHash, err
	}
	return top, nil
}

func (s *Store) imageAttempt(ctx context.Context, req request, lg *leaseGuard) (*Image, bool, error) {
	top, needRecord, prevMoved, err := s.resolveTop(ctx, req, lg)
	if err != nil {
		return nil, false, err
	}

	// The verification seam sits between top-level resolution and any
	// materialization for this request (REQ-seam-position). A
	// rejection returns before assemble touches layer content and
	// before the reference-cache record below (REQ-seam-abort).
	if err := s.verify(ctx, req, top, lg); err != nil {
		return nil, false, err
	}

	img, err := s.assemble(ctx, req, top, nil)
	if errors.Is(err, errIncomplete) {
		f := s.newFetcher(req)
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
func (s *Store) resolveTop(ctx context.Context, req request, lg *leaseGuard) (v1.Hash, bool, bool, error) {
	cached, found, err := s.bk.RefGet(ctx, req.ref)
	if err != nil {
		return emptyHash, false, false, err
	}

	// Digest-form: the digest is the identity — no resolution, no
	// revalidation (an immutable binding cannot move), no network.
	if req.digest != nil {
		return *req.digest, !found || cached != *req.digest, found && cached != *req.digest, nil
	}

	// The local namespace is digest-addressed and never dialed: a
	// tag under it resolves to nothing, under every policy
	// (REQ-store-local-images overrides the pull policy wholesale).
	if IsLocalRegistry(req.ref.Context().RegistryStr()) {
		return emptyHash, false, false, fmt.Errorf("reference %s: the %s namespace is digest-addressed", req.ref, LocalRegistry)
	}

	switch req.policy {
	case PullNever:
		if !found {
			return emptyHash, false, false, fmt.Errorf("image %s not found in cache and pull policy is 'Never'", req.ref)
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
				return emptyHash, false, false, WrapRegistryError(err)
			}
			// Top-level to top-level: a HEAD on a multi-platform
			// reference returns the index digest, and the ref cache
			// records exactly that (REQ-store-pull-policy).
			if desc.Digest == cached {
				return cached, false, false, nil
			}
		}
	}

	desc, err := remote.Get(req.ref, s.remoteOpts(ctx)...)
	if err != nil {
		return emptyHash, false, false, WrapRegistryError(err)
	}
	// Retention is this request's first content-tier write: the
	// lease span starts here (REQ-store-single-writer).
	if err := lg.ensure(ctx); err != nil {
		return emptyHash, false, false, err
	}
	if err := s.writeOCIBlob(desc.Digest, func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(desc.Manifest)), nil
	}); err != nil {
		return emptyHash, false, false, err
	}
	return desc.Digest, true, found && cached != desc.Digest, nil
}

func (s *Store) remoteOpts(ctx context.Context) []remote.Option {
	opts := []remote.Option{remote.WithAuthFromKeychain(s.auth), remote.WithContext(ctx)}
	if s.transport != nil {
		opts = append(opts, remote.WithTransport(s.transport))
	}
	return opts
}

// Transport returns the custom registry RoundTripper configured on the
// store, or nil when using the registry client's default transport.
func (s *Store) Transport() http.RoundTripper {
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
	return fmt.Errorf("pull policy %s is not one of IfNotPresent, Always, Never", p)
}

func (f *fetcher) manifest(ctx context.Context, h v1.Hash) ([]byte, error) {
	desc, err := remote.Get(f.repo.Digest(h.String()), f.store.remoteOpts(ctx)...)
	if err != nil {
		return nil, WrapRegistryError(err)
	}
	return desc.Manifest, nil
}

func (f *fetcher) blob(ctx context.Context, h v1.Hash) (io.ReadCloser, error) {
	l, err := remote.Layer(f.repo.Digest(h.String()), f.store.remoteOpts(ctx)...)
	if err != nil {
		return nil, WrapRegistryError(err)
	}
	rc, err := l.Compressed()
	if err != nil {
		return nil, WrapRegistryError(err)
	}
	return WrapRegistryReadCloser(rc), nil
}

// assemble materializes the top-level artifact for req's platform
// and returns the platform-selected image. With f == nil it is a
// read-only pass: missing or unreadable local state returns
// errIncomplete and nothing is written. With f it is the mutating
// pass (caller holds the ingest lock): exactly the missing pieces
// are fetched by digest, retention is re-completed, and layers are
// unpacked — in the spec's ingest order (REQ-store-ingest-order).
func (s *Store) assemble(ctx context.Context, req request, top v1.Hash, f *fetcher) (*Image, error) {
	topRaw, err := s.ensureManifest(ctx, f, top)
	if err != nil {
		return nil, err
	}
	topKind, topMediaType, err := manifestKind(topRaw)
	if err != nil {
		return nil, fmt.Errorf("artifact %s: %w", top, err)
	}

	child := top
	childRaw := topRaw
	if topKind == kindIndex {
		idx, err := v1.ParseIndexManifest(bytes.NewReader(topRaw))
		if err != nil {
			return nil, fmt.Errorf("index %s: %w", top, err)
		}
		desc, err := selectChild(idx, req.platform)
		if err != nil {
			return nil, fmt.Errorf("index %s: %w", top, err)
		}
		// Same hazard as the config/layer check below: a digest-less
		// descriptor would resolve to the blob tier's directory.
		if desc.Digest.Algorithm == "" || desc.Digest.Hex == "" {
			return nil, fmt.Errorf("index %s: selected child descriptor has no digest", top)
		}
		child = desc.Digest
		childRaw, err = s.ensureManifest(ctx, f, child)
		if err != nil {
			return nil, err
		}
		childKind, _, err := manifestKind(childRaw)
		if err != nil {
			return nil, fmt.Errorf("manifest %s: %w", child, err)
		}
		if childKind == kindIndex {
			return nil, fmt.Errorf("platform-selected child %s of index %s is itself an index; nested indexes are not supported", child, top)
		}
	}

	m, err := v1.ParseManifest(bytes.NewReader(childRaw))
	if err != nil {
		return nil, fmt.Errorf("manifest %s: %w", child, err)
	}
	// A descriptor without a digest would resolve to the blob tier's
	// directory itself. Reject the malformed manifest outright.
	if m.Config.Digest.Algorithm == "" || m.Config.Digest.Hex == "" {
		return nil, fmt.Errorf("manifest %s: config descriptor has no digest", child)
	}
	for _, ld := range m.Layers {
		if ld.Digest.Algorithm == "" || ld.Digest.Hex == "" {
			return nil, fmt.Errorf("manifest %s: layer descriptor has no digest", child)
		}
	}

	cfgRaw, err := s.readBlob(ctx, f, m.Config.Digest)
	if err != nil {
		return nil, err
	}
	conf, err := v1.ParseConfigFile(bytes.NewReader(cfgRaw))
	if err != nil {
		return nil, fmt.Errorf("config %s: %w", m.Config.Digest, err)
	}

	// Only an explicit platform constrains a direct manifest
	// (REQ-store-platform-strict). An index child was already
	// selected by its index descriptor.
	if topKind == kindManifest && req.explicit {
		if !configMatchesPlatform(req.platform, conf) {
			return nil, fmt.Errorf("manifest %s is for platform %s, not the requested %s",
				child, (&v1.Platform{OS: conf.OS, Architecture: conf.Architecture, Variant: conf.Variant, OSVersion: conf.OSVersion}).String(),
				req.platform.String())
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
	for _, ld := range m.Layers {
		if err := s.ensureBlob(ctx, f, ld.Digest); err != nil {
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
			Digest:    top,
		}); err != nil {
			return nil, err
		}
	}

	var layers []layer.Layer
	if f == nil {
		digests := make([]v1.Hash, len(m.Layers))
		for i, ld := range m.Layers {
			digests[i] = ld.Digest
		}
		batch, err := s.bk.LayerIdxGetBatch(ctx, digests)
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
		layers = make([]layer.Layer, len(m.Layers))
		for i, ld := range m.Layers {
			l, err := s.bk.LayerIdxGet(ctx, ld.Digest)
			if err != nil && !isHealableLayerIdxErr(err) {
				return nil, err
			}
			if err != nil || !s.blobsPresent(l) {
				// Missing or unreadable index, or an index naming a
				// content blob that is gone: re-derive both from the
				// retained compressed layer (REQ-store-self-heal).
				l, err = s.unpackLayer(ctx, ld.Digest)
				if err != nil {
					return nil, fmt.Errorf("unpack layer %s: %w", ld.Digest, err)
				}
			}
			layers[i] = l
		}
	}

	return &Image{h: child, conf: conf, layers: layers}, nil
}

// isHealableLayerIdxErr reports whether a LayerIdx lookup error indicates a
// missing, foreign-version, or corrupt cached index record that self-heal can
// regenerate from the retained compressed layer (REQ-store-self-heal), as
// opposed to caller cancellation or database lifecycle errors.
func isHealableLayerIdxErr(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, errBinTruncated) || errors.Is(err, errBinTrailing)
}

func (s *Store) ociBlobPath(h v1.Hash) string {
	return filepath.Join(s.ociDir, "blobs", h.Algorithm, h.Hex)
}

// ensureManifest returns the manifest-or-index bytes at h from oci/,
// fetching and retaining them by digest when absent and the pass may
// mutate. The registry's manifest endpoint serves them. The fetch is
// digest-verified before anything is written
// (REQ-store-ingest-verified).
func (s *Store) ensureManifest(ctx context.Context, f *fetcher, h v1.Hash) ([]byte, error) {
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
		if IsLocalRegistry(f.repo.RegistryStr()) {
			return nil, fmt.Errorf("artifact %s is not retained in oci/ and %s images are store-resident, never fetched: the local commit is damaged", h, LocalRegistry)
		}
		return nil, fmt.Errorf("artifact %s is not retained in oci/ and pull policy %s forbids fetching it", h, f.policy)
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
func (s *Store) ensureBlob(ctx context.Context, f *fetcher, h v1.Hash) error {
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
func (s *Store) readBlob(ctx context.Context, f *fetcher, h v1.Hash) ([]byte, error) {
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
func (s *Store) fetchMissingBlob(ctx context.Context, f *fetcher, h v1.Hash) error {
	if f == nil {
		return errIncomplete
	}
	if !f.allowed {
		if IsLocalRegistry(f.repo.RegistryStr()) {
			return fmt.Errorf("blob %s is missing from oci/ and %s images are store-resident, never fetched: the local commit is damaged", h, LocalRegistry)
		}
		return fmt.Errorf("blob %s is missing from oci/ and pull policy %s forbids fetching it", h, f.policy)
	}
	return s.writeOCIBlob(h, func() (io.ReadCloser, error) { return f.blob(ctx, h) })
}

type artifactKind int

const (
	kindManifest artifactKind = iota
	kindIndex
)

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
		return 0, "", err
	}
	switch {
	case probe.MediaType.IsIndex():
		return kindIndex, probe.MediaType, nil
	case probe.MediaType.IsImage():
		return kindManifest, probe.MediaType, nil
	case probe.MediaType != "":
		return 0, "", fmt.Errorf("unsupported media type %q", probe.MediaType)
	case probe.FSLayers != nil:
		return 0, "", errors.New("docker schema 1 manifests are not supported")
	case probe.Manifests != nil:
		return kindIndex, types.OCIImageIndex, nil
	case probe.Config != nil:
		return kindManifest, types.OCIManifestSchema1, nil
	default:
		return 0, "", errors.New("unrecognized manifest: neither an index nor an image manifest")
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
		return errors.New("artifact is an image index, not an image manifest")
	}
	return nil
}

// writeOCIBlob publishes one oci/blobs entry atomically, skipping
// blobs already present (their content is fixed by their digest):
// one present before the write is skipped unread, one published
// meanwhile by a concurrent pull is the same bytes, the write never
// replacing it.
func (s *Store) writeOCIBlob(h v1.Hash, open func() (io.ReadCloser, error)) error {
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
func (s *Store) descriptorListed(h v1.Hash) (bool, error) {
	data, err := os.ReadFile(filepath.Join(s.ociDir, "index.json"))
	if err != nil {
		return false, err
	}
	var idx v1.IndexManifest
	if err := json.Unmarshal(data, &idx); err != nil {
		return false, fmt.Errorf("oci/index.json: %w", err)
	}
	for _, d := range idx.Manifests {
		if d.Digest == h {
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
		return fmt.Errorf("oci/index.json: %w", err)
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
		if e.Digest == (v1.Hash{}) {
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
func (s *Store) unpackLayer(ctx context.Context, ld v1.Hash) (layer.Layer, error) {
	blobPath := s.ociBlobPath(ld)
	vl, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return os.Open(blobPath)
	})
	if err != nil {
		return nil, err
	}
	rc, err := vl.Uncompressed()
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	l, err := s.extractTar(ctx, rc)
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
func (s *Store) extractTar(ctx context.Context, r io.Reader) (layer.Layer, error) {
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
			return nil, err
		}

		e := layer.Entry{Header: *hdr}

		if hdr.Typeflag == tar.TypeReg {
			key, _, err := s.cas.Put(tr)
			if err != nil {
				return nil, err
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
