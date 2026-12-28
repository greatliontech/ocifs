# ocifs — public API surface

The `ocifs` repository exposes two Go modules: the root `ocifs`
module (`github.com/greatliontech/ocifs`), providing store
initialization, credential resolution, stateless registry operations,
image acquisition, resolution, signature-carrier discovery,
deterministic image-index building, store-free local OCI layout and
archive detection, reading, and writing, local archive and index
ingest, export, archive, commit, holds, read-only store inspection,
removal, and garbage collection with zero filesystem-mount
dependencies, and the nested `mount` module
(`github.com/greatliontech/ocifs/mount`), providing live filesystem
projection mounting, mount-report inspection, and the `ocifs`
(`mount/cmd/ocifs`) and `ocifs-fskit` (`mount/cmd/ocifs-fskit`) CLIs.
Both modules expose exclusively `ocifs`-owned domain representations
for digests, platforms, references, image configurations, and
registry authentication, with zero third-party registry client types
in public signatures. This spec pins the observable behavior of both
surfaces. Go shapes (option names, signatures) live in the code and
its doc comments.

## Construction

**REQ-api-construction** (behavior): A consumer MUST be able to
configure at construction: a work directory (store root; default:
`ocifs` under the OS temp directory); extra directories to
synthesize in mounts; registry credentials as a map of registry or
registry/repository prefixes to credentials plus an opt-in to the
ambient default keychain (with an optional caller-supplied environment
lookup isolating configuration and helper resolution from the process
environment); a pull policy (default `IfNotPresent`,
semantics in `store.md`); a default platform (default derived from
the host — semantics and the darwin fallback in `store.md`);
automatic garbage collection on or off (default on); the collection
retention grace (default 24h) — both per `store.md`
REQ-store-gc-collect; verified cached exports on or off (default
off, per `export.md` REQ-export-verify); and a registry transport,
through which every registry round trip goes — the registry client's
own by default, which wraps a given one for its retries as well — for
a consumer that serves a registry in-process or pins its client. Construction
options apply only at construction and cannot mutate a constructed
store. Construction initializes the store — including its bookkeeping
database — and fails if the store cannot be initialized; a Close
counterpart releases the database's coordination resources, and
leaving a process-lifetime handle to exit is equally safe (the
database is crash-safe by its own contract).

**REQ-api-keychain** (behavior): Credential resolution MUST pick the
longest matching configured prefix, where a prefix matches only at a
path-segment boundary — the target equals the prefix or continues
with `/`. A prefix never matches inside a segment: credentials
scoped to `r.io/team` must not be sent for `r.io/teammate`, a
foreign repository whose name merely extends the string. With no
match, the default keychain applies if enabled — reading ambient
Docker and Podman configuration through the configured environment
lookup (process environment by default), honoring caller context cancellation
across credential helper subprocesses, rejecting path-traversal or
relative-`PATH` helper binaries, and bounding helper output — else anonymous. Resolution is
deterministic — overlapping prefixes never resolve differently across
calls. The same resolution is available to the consumer — both from a
constructed store and standalone without opening a store on disk — for
round trips it makes itself.

## Image acquisition and resolution

**REQ-api-acquire** (behavior): The library MUST offer image
acquisition by reference string (tag or digest form), resolved per
the pull policy and platform rules in `store.md`, and by digest with
explicit platform (`store.md` REQ-store-digest-entry). Both yield a
materialized image whose config file is accessible to the consumer,
and both run the verification seam (`verification-seam.md`) when a
verifier is configured at construction or per call. Every
by-reference acquisition — including pull, mount, export, and commit
base resolution — runs under the store's pull policy unless the call
states one for itself alone, subject to the store's `Never` ceiling
(`store.md` REQ-store-pull-policy), and runs any per-call verifier
monotonically after any store-configured verifier
(`verification-seam.md` REQ-seam-optional).

**REQ-api-resolve** (behavior): The library MUST offer resolution by
reference string (tag or digest form), resolved per the pull policy
and running the verification seam (`verification-seam.md`, including
any per-call verifier monotonically after any store-configured
verifier) after ensuring the resolved top-level artifact is retained
and structurally valid in `oci/`, yielding the requested reference,
the resolved top-level digest, its canonical media type, whether the
top-level artifact is an image index, and its sorted per-platform
child manifest descriptors (omitting `unknown/unknown` attestations
and platformless entries, and empty for a standalone manifest, whose
configuration and layer blobs are never fetched by resolution). An
admitted resolution records the reference-cache entry for the
top-level digest under the ingest lease (`store.md`
REQ-store-ingest-order, REQ-store-gc-safe) while materializing no
child manifests, configurations, layer blobs, layer indexes, or
exports and appending nothing to `oci/index.json`, so subsequent
resolutions under `IfNotPresent` or `Never` answer offline from the
retained top-level artifact and subsequent acquisitions under
`IfNotPresent` materialize missing child and layer blobs by digest
through that cached top-level identity. The policy a resolution runs
under is the store's unless the call states one for itself alone — a
consumer re-resolving a reference it holds cached asks `Always` of
that call — and a store held at `Never` grants no call a policy past
it.

## Mount

Mounting lives in the `ocifs/mount` module and produces a
**projection** — presentation semantics, per-backend fidelity,
identity, enumeration, projection reports (`projection.md`
REQ-proj-report), and read-only enforcement are pinned in
`projection.md`; this section pins only the consumer-facing surface
around it.

**REQ-api-mount-ro** (behavior): Mounting a materialized image
without an upper MUST produce a read-only projection
(`projection.md`) of its unified view; on linux the FUSE mount is
additionally private to the invoking user (no `allow_other`).

**REQ-api-self-access** (behavior): The process serving a mount
(linux FUSE serves in-process) MUST NOT access that mount through
kernel paths invisible to its language runtime; ocifs documents the
constraint rather than detecting it. Ordinary syscalls (read,
write, stat, readdir) against the own mount are safe — the runtime
parks the thread and the serving goroutines stay schedulable.
Unsafe: memory-mapping a mount-resident file and then faulting its
pages; exec'ing a mount-resident file via a vfork-suspended child
(with current Go runtimes, exec without a new user namespace); a
child's pre-exec working-directory change or chroot into the
mount. Each leaves a thread the
runtime believes is running while it waits — in the kernel — on the
process's own FUSE server; a concurrent garbage-collection
stop-the-world then deadlocks the whole process intermittently.
Consumers needing exec or mmap of mount content do so from a
separate process (with current Go runtimes a plainly-forked
user-namespace child suffices; a fully separate process is the
durable form).

**REQ-api-mount-writable** (behavior): A mount MUST accept an upper
(`writable.md`) — a caller-supplied directory, or a store-managed
named upper created on first use (`store.md`) — and then serve the
writable merged projection. The upper outlives its mount: unmount
leaves it intact for remounting or commit, and deleting an upper is
an explicit act, never a side effect of unmount. A store-managed
upper's base binding is validated at mount (`writable.md`
REQ-writable-base-binding).

**REQ-api-mount-darwin** (behavior): On darwin, mounting MUST be
appex-mediated: the library provides the filesystem (volume)
implementation and orchestration, the signed FSKit app extension is
the server the platform spawns when the volume is mounted
(`mount -F -t <type>`), and its configuration arrives per
`projection.md` REQ-proj-server — there is no in-process darwin
mount call. A store the sandboxed extension cannot open (anywhere
outside the app-group container, including the default temp-dir
work directory) cannot serve appex mounts: consumers intending
darwin mounts configure the work directory inside the app-group
container, and mounting against an inaccessible store fails.

**REQ-api-mountpoint** (behavior): The mountpoint MUST be the
caller's target path, or a store-managed mount directory when none
is given; relative targets resolve against the process working
directory. After a successful unmount the mountpoint directory
remains, holding nothing the projection served; a caller-supplied
target is the caller's property forever, while a store-managed
mount directory is store scaffolding the store may later reclaim
(`store.md` REQ-store-mount-registry) — on a backend with
declared read-only residuals (`projection.md` REQ-proj-ro), the
residual foreign files remain, with the directory spine containing
them, and only those.

**REQ-api-mount-id** (behavior): A caller-supplied mount id MUST be
a single path element (no separators, not `.` or `..`) — anything
else is rejected, so an id cannot place the mount directory outside
the store's `mounts/` tier — while a live mount handle exposes its
store-arbitrated mount identifier to the consumer.

**REQ-api-extra-dirs** (behavior): Extra directories configured at
construction MUST appear as directories in every mount — empty
unless the view already provides the path — anchor points for
consumers that bind or overlay onto the mounted tree. A configured
path that exists in the view as a non-directory, escapes the root,
or is absolute is a configuration error and fails mount
construction.

## Commit

**REQ-api-commit** (behavior): The library MUST offer commit of an
upper over its base image (`writable.md`): the base by reference
(resolved per the store's or per-call pull policy, with the
store-configured and optional per-call verification seam governing
base acquisition like any acquisition), the upper in either mount
form, no live mount required; the result is the committed image,
acquirable by its digest under the store's local namespace
(`store.md`), where post-commit local re-acquisition runs only any
store-configured verifier.

## Export

**REQ-api-export** (behavior): The library MUST offer export of a
materialized image into a caller-supplied target directory or the
store-managed export cache, per `export.md` — by reference string,
resolved per the store's or per-call pull policy and running the
store-configured and optional per-call verification seam like any
acquisition, and from an image already acquired — pulled or
committed — which exports exactly what that acquisition
materialized, its selected platform included, with no second
resolution and no second seam run: a consumer that needs both the
image's config and its export resolves once. The image is a snapshot
of its acquisition, not a reference: content collected from under it
since (`store.md` REQ-store-gc-collect) fails the export; only a
by-reference export acquires again.

## Archive

**REQ-api-archive** (behavior): The library MUST offer an archive of
an image already acquired — pulled or committed — in the form a
Docker daemon's image store loads, the caller naming the store's:
for the classic store a `manifest.json` naming the image's
configuration and its layers, the image's identity there the
configuration's digest; for the containerd store an OCI image
layout whose index names the image's manifest, the identity there
the manifest's digest, the acquisition's own; in either the
configuration's and each layer's bytes as the store retained them
(a pulled image's the registry's, compressed as served, which the
daemon reads by their framing; a committed image's its plain tar),
written to a caller's writer, the identity the daemon reports as
the loaded image's ID returned with it; no second resolution and
no second seam run. The archive carries the image's own
configuration, so a daemon loading it runs the image as it declares
itself. The image is a snapshot of its acquisition, pinned for the
archive's span (`store.md` REQ-store-gc-collect): one a collection
took before fails the archive as gone, nothing written, and a
re-acquisition restores it; an archive that fails after its first
byte — the caller's context ended, its writer refusing — leaves the
caller holding a partial stream, as any stream does.

## Hold

**REQ-api-hold** (behavior): The library MUST offer a hold over an
acquired image: a consumer's claim that the image — and an export
materialized under the hold — stays until the hold is released,
whatever removes its reference meanwhile; a hold is an in-flight
operation pinning the image's manifest (`store.md`
REQ-store-gc-roots), held-lock live, so a crashed holder releases it
with its process, and a held image is never condemned under it. The
hold comes first: an export materialized before the hold was taken is
the snapshot rule's (REQ-api-export), collectible meanwhile, so a
consumer that runs from an export holds, then exports — the export
under the pin re-materializing what a collection took. A hold over an
image collected before it, or condemned by a live sweep, is refused
distinguishably, the consumer re-acquiring. Emptying the store
(REQ-api-remove) reports a held image among the kept, as it reports
one a live mount serves; released, the image is garbage unless
something else roots it.

## Removal and collection

**REQ-api-remove** (behavior): The library MUST offer removal of a
cached reference (the `refs` row — the cached resolution, not the
remote), of a local image (the `localimages` row for a committed
digest, together with the local-namespace resolution rows its own
acquisitions recorded — otherwise an image would stay rooted by its
past mounts), and of a named upper (the upper's dialect tree and its
base binding — the explicit act REQ-api-mount-writable names).
Removal severs the root; content becomes garbage for collection
(`store.md` REQ-store-gc-roots) rather than being deleted inline.
Removing a named upper currently mounted, or a local image a live
mount serves, is refused. The library also offers removal of every
root at once — the operator's emptying of the store: every cached
reference and every local image no live mount serves, severed in one
write transaction, the local images a live mount kept reported back
rather than refused, so what a consumer can empty is emptied; what a
running mount holds stands until the next emptying, and what a live
in-flight operation pins — a hold (REQ-api-hold) among them, an
export in flight likewise — stands until that operation ends, its
reference severed all the same, the pinned reported among the kept
by digest as the store materialized it; a live `ops` row this version
cannot read pins what it cannot report, its references severed all
the same and collection halting visibly under it (REQ-api-gc) — a
live mount
row this version cannot read (`store.md` REQ-store-bookkeeping) may
serve any local image, so under one every local image is kept and
reported, the references severed all the same; named uppers, the
explicit act's, are untouched. Collection ignoring the grace then
reclaims the content, as after any removal.

**REQ-api-gc** (behavior): The library MUST offer explicit
collection: honoring the retention grace by default, ignoring it on
demand (the wipe-now operator intent automatic collection
deliberately does not serve), returning what was collected, what
was deferred, and any live foreign-version mount or ops rows that
halted image-tier collection (`store.md` REQ-store-bookkeeping) — every
verdict is a held-lock verdict, judgeable from any namespace that
can open the store, so no unjudgeable class exists to report, and
the report's type is the library's own to name, so a consumer can
spell what it holds the collection to. The CLI exposes the same
verb.

## Store inspection

**REQ-api-inspect** (behavior): The library MUST offer read-only
enumeration and lookup of store bookkeeping state without mutating
any bookkeeping keyspace or leaving lock-file debris, refusing
uninitialized store handles distinguishably and surfacing malformed
current-version bookkeeping rows as a distinguishable
corrupt-bookkeeping error: cached reference resolutions (`store.md`
REQ-store-bookkeeping `refs`) returned in deterministic
`(registry, repository, identifier)` order with canonical
tag-or-digest reference rendering and resolved top-level digest;
local images (`store.md` REQ-store-bookkeeping `localimages`,
skipping foreign-version rows as absent) returned in deterministic
digest order with local-namespace reference, UTC creation
timestamp, and best-effort retained platform descriptors sorted by
canonical `<os>/<arch>[/<variant>]` platform and child digest
(inspecting retained OCI blobs outside the database read
transaction, omitting `unknown/unknown` attestation descriptors,
filling missing index-descriptor platforms from child image
configurations, emitting a single platform entry from a standalone
manifest's configuration when present, and returning an empty
platform list when retained metadata is absent or carries no
platform); store-managed named uppers (`store.md`
REQ-store-bookkeeping `uppers`) returned in deterministic name
order with recorded base digest, upper dialect-tree path, and
held-lock active state probed outside the database read transaction
without creating or unlinking lock files under `locks/`; and mount
records (`store.md` REQ-store-bookkeeping `mounts`) enumerated in
deterministic mount-id order or queried by validated single-element
mount id (REQ-api-mount-id, refusing invalid ids and missing mount
rows with distinguishable errors), decoding rows inside the
database read transaction and probing held-lock liveness outside it
without unlinking dead mount claim files (preserving dead-mount
reclamation deferral for collection), reporting foreign-version
mount rows visibly with an empty projection report alongside their
held-lock liveness verdict, and exposing the recorded diagnostic
owner process identifier, served image digest, named upper when
bound, mountpoint path, report publication flag, and projection
report (`projection.md` REQ-proj-report) for current-version rows.

## Registry, signature carriers, building, layout, and local ingest

**REQ-api-registry** (behavior): The library MUST offer a stateless
OCI registry client usable standalone without opening a store on disk
and equally accessible from a constructed store, sharing the same
prefix-scoped and optional ambient keychain and custom transport
configuration (REQ-api-construction, REQ-api-keychain). The client
provides top-level manifest or index digest resolution by explicit
reference via `HEAD` (refusing implicit registries, implicit tags, and
the store's reserved local namespace), tag listing for an explicit
`<registry>/<repository>` path (honoring pagination and refusing tag
or digest suffixes, implicit registries, and the store's reserved
local namespace), lazy signature-carrier discovery (REQ-api-carriers,
exposing no third-party registry client types in the public contract),
and pushing of any verified image index to an explicit tag reference
(REQ-api-publish).

**REQ-api-registry-errors** (behavior): Every remote registry
operation across both the store and the registry client MUST report
registry HTTP and transport failures through a distinguishable
registry error exposing any HTTP status code, the request method and
redacted request URL (with URL userinfo passwords masked), and any
standard OCI distribution diagnostic error codes while omitting raw
upstream HTTP response bodies and request headers, matching a
distinguishable not-found sentinel when the HTTP status is `404` or
any diagnostic code is `MANIFEST_UNKNOWN`, `NAME_UNKNOWN`, or
`BLOB_UNKNOWN`, and preserving underlying context cancellation,
deadline, and network transport causes.

**REQ-api-carriers** (behavior): The library MUST offer lazy,
deterministic discovery of OCI signature carriers for a digest at its
repository: Sigstore bundle referrers (`dev.sigstore.bundle.v0.3+json`
attesting `https://sigstore.dev/cosign/sign/v1`, sorted by referrer
digest), followed by legacy cosign signature referrers
(`dev.cosign.artifact.sig.v1+json`, sorted by referrer digest,
simple-signing layers in manifest order), followed by the legacy
`<algorithm>-<hex>.sig` signature tag's simple-signing layers, working
across both the OCI Referrers API and its fallback tag. Each carrier
is fetched only as the caller advances the iterator, bounded at 4 MiB
per carrier layer; absent tags and stale 404 referrer manifests are
ignored as non-evidence, while malformed or oversized carriers surface
a distinguishable rejected-carrier error without halting iteration
over subsequent valid carriers.

**REQ-api-publish** (behavior): Pushing any verified image index to an
explicit tag reference through the registry client (REQ-api-registry)
MUST refuse implicit registries, implicit tags, digest references, and
the store's reserved local namespace, returning an unchanged outcome
without re-uploading when the remote tag already resolves to the
index's digest, and refusing with a distinguishable tag-taken error
when the tag holds another digest unless force is explicitly
requested.

**REQ-api-build** (behavior): The library MUST offer
container-engine-free deterministic assembly of multi-platform OCI
image indexes across `<os>/<arch>[/<variant>]` targets in canonical
sorted platform order from zero or more ordered directory layers per
platform over either scratch or an explicit base (a digest-pinned
remote image or index, or a local verified index, propagating
`OSVersion` and `Variant`). Configuration supports optional entrypoint
and command arguments (inheriting both from the base unless overridden
or cleared, and resetting any base-inherited command arguments whenever
the build overrides or clears the entrypoint unless command arguments
are also explicitly set), environment variables (`KEY=VALUE` entries
free of NUL and newline bytes, merging over inherited base environment
by key unless base environment is cleared), user (defaulting to
`65534:65534` on scratch and inherited from the base unless
overridden), working directory (defaulting to `/` on scratch and
inherited from the base unless overridden), exposed ports, volumes,
stop signal, caller-declared configuration labels, and caller-declared
index and per-platform manifest annotations, while unconditionally
stripping inherited base history, creation timestamp, author, legacy
build-origin fields, configuration labels, and manifest annotations,
subject, artifact type, and configuration-descriptor extras. Each
directory layer is packaged exclusively through a confined root handle
into canonical sorted slash-path PAX tar entries at Unix epoch `0`,
owned by `0:0` by default (with optional per-layer default numeric
ownership and per-path permission and numeric ownership overrides),
marking directories and declared executables `0755` (automatically
marking an absolute entrypoint path `0755` when present as a regular
file in an added layer, with optional strict checks requiring declared
executables or the entrypoint to exist in added layers) and other
regular files `0644`, recording in-rootfs symbolic links without
dereferencing host targets while rejecting link targets that escape
container `/` (with an option to forbid symbolic links altogether),
rejecting case-colliding paths by default (with an explicit opt-out),
refusing host special files and concurrent file size changes, and
compressing layers deterministically using gzip with zeroed header
metadata by default, zstd, or uncompressed tar; the resulting verified
image index exposes its top-level digest, its sorted per-platform
manifest descriptors, and deep-copied per-platform child image
configurations looked up by child manifest digest while rejecting
unknown or non-platform-child digests.

**REQ-api-layout** (behavior): The library MUST support store-free
local OCI layouts and archives: atomically staging and writing any
verified image index to a new OCI image-layout directory with `0755`
directories and `0644` files while refusing pre-existing target paths
and removing staging directories on failure; streaming any verified
image index deterministically as an OCI image-layout PAX tar archive
(uncompressed, deterministic gzip, or deterministic single-threaded
zstd, validating preconditions and index structure before writing any
byte and verifying every streamed blob's declared size and SHA-256
digest); classifying any local filesystem path without opening a
store or extracting archives into layout directory, tar/gzip/zstd
archive file, or neither while refusing empty paths and symbolic
links at the probed path or `oci-layout` marker; reading and
cryptographically verifying a strict OCI image-layout directory
offline while refusing symbolic links anywhere in the layout tree and
archive files; and reading and cryptographically verifying any local
OCI image-layout directory, OCI image-layout tar, gzipped-tar, or
zstd-compressed tar archive, or `docker save` archive into a verified
image index without opening a store on disk (unwrapping a
single-entry top-level wrapper index when present, normalizing
missing index-descriptor platforms from child configurations,
skipping `unknown/unknown` attestation descriptors, and verifying
index, child manifest, configuration, platform uniqueness, layer
SHA-256 digests, and uncompressed layer `diff_ids`), with
per-platform child manifest descriptors exposed in both canonical
sorted platform order and wire index-manifest declaration order and
deep-copied child image configurations inspectable by child manifest
digest.

**REQ-api-load** (behavior): The store MUST offer symmetric local
image-index ingestion and export: ingesting a verified image index or
an on-disk OCI image-layout directory, OCI image-layout tar,
gzipped-tar, or zstd-compressed tar archive, or `docker save` archive
into the store's local-image namespace under the ingest lease while
verifying all blob digests, filling missing index descriptor platforms
from child configurations, skipping `unknown/unknown` attestation
descriptors, and returning the ingested top-level digest and available
platforms for immediate offline acquisition under the store's local
namespace (`store.md` REQ-store-local-images), and exporting any
store-resident image or index by digest — optionally accepting an
explicit strict target platform (`store.md` REQ-store-platform-strict)
to verify a standalone manifest's platform or select and wrap only the
matching platform child of a multi-platform index without requiring
unmaterialized sibling platform blobs or recording a reference-cache
root — or from an acquired image handle, pinned for the call's span
and failing as gone (`store.md` REQ-store-gc-collect) if collected
beforehand, back as a verified image index (wrapping a single manifest
in a single-entry OCI image index carrying its configuration platform)
usable for layout writing, registry pushing, or local base
inheritance.

## CLI

**REQ-api-cli** (behavior): The `ocifs` CLI MUST mount an image at a
required mountpoint from a required image reference, with optional
work directory and extra directories, using the ambient default
keychain; on platforms with in-process mounting (linux, windows) it
serves until unmounted or signalled (SIGINT/SIGTERM trigger
unmount), while on darwin it orchestrates the appex-mediated mount
(REQ-api-mount-darwin) and does not serve. The CLI is a consumer of
the library surface and adds no semantics of its own.
