# `ocifs` Architecture

This document explains how `ocifs` is structured, why it is split into three Go modules, how its local store achieves crash safety and cross-process concurrency, and how OCI layers flow from registries through verification, export, live filesystem projection, and commit.

Normative behavioral contracts, error semantics, and invariants live under [`docs/specs/`](specs/api.md).

## Module Boundaries and Package DAG

`ocifs` ships as three Go modules in one repository:

- **`github.com/greatliontech/ocifs`** (root `go.mod`): pure Go OCI store, stateless registry client, acquisition, verification seam, signature carrier discovery, verified export, daemon archiving, deterministic multi-platform image building, OCI layout reading and writing, symmetric local archive/index ingestion and export, read-only store inspection, credential resolution, garbage collection, and upper commit. CI enforces that root `go.mod` and `go.sum` never depend on `go-fuse`, `fskit-go`, `projfs-go`, `purego`, `cobra`, `pflag`, or `go-winio`.
- **`github.com/greatliontech/ocifs/mount`** (`mount/go.mod`): live filesystem projection backends (`FUSE` on Linux, `FSKit` on macOS, `ProjFS` on Windows `amd64`), mount lifecycle orchestration, and the `ocifs-fskit` macOS app-extension binary (`mount/cmd/ocifs-fskit`). CI enforces that `mount/go.mod` and `mount/go.sum` never depend on CLI libraries (`cobra`, `pflag`, `mousetrap`).
- **`github.com/greatliontech/ocifs/cmd/ocifs`** (`cmd/ocifs/go.mod`): standalone leaf `ocifs` command-line interface consuming only `ocifs` and `ocifs/mount` domain surfaces (`TestLawZeroThirdPartyRegistryClientImportsInProductionCLI` enforces zero `go-containerregistry` imports in non-test CLI code).

```mermaid
flowchart TD
    CLI["cmd/ocifs (github.com/greatliontech/ocifs/cmd/ocifs)"] --> MOUNT["github.com/greatliontech/ocifs/mount"]
    CLI --> OCIFS["github.com/greatliontech/ocifs"]
    APPEX["mount/cmd/ocifs-fskit (macOS appex)"] --> FSKIT["mount/internal/fskitfs (macOS FSKit)"]
    MOUNT -. "mount -F -t OcifsFS" .-> APPEX
    MOUNT --> FUSE["mount/internal/fusefs (Linux FUSE)"]
    MOUNT --> PROJFS["mount/internal/projfsfs (Windows amd64 ProjFS)"]
    MOUNT --> OCIFS
    MOUNT --> STORE["internal/store"]
    MOUNT --> PROJ["internal/projection"]
    MOUNT --> OCI["internal/oci"]
    MOUNT --> OSLOCK["oslock (held-lock liveness)"]
    FUSE --> PROJ
    FUSE --> UPPER["internal/upper"]
    FUSE --> OCI
    FSKIT --> PROJ
    FSKIT --> STORE
    FSKIT --> UPPER
    FSKIT --> OCI
    PROJFS --> PROJ
    PROJFS --> OCI
    OCIFS --> STORE
    OCIFS --> OCI
    STORE --> CAS["internal/cas"]
    STORE --> COMMIT["internal/commit"]
    STORE --> EXPORT["internal/export"]
    STORE --> LAYER["internal/layer"]
    STORE --> PROJ
    STORE --> UPPER
    STORE --> OCI
    STORE --> ATOMIC["internal/atomicfile"]
    STORE --> PANDO["pando (bookkeeping DB)"]
    STORE --> OSLOCK
    EXPORT --> LAYER
    EXPORT --> OCI
    PROJ --> LAYER
    PROJ --> UPPER
    PROJ --> OCI
    COMMIT --> LAYER
    COMMIT --> UPPER
    COMMIT --> OCI
    CAS --> ATOMIC
    CAS --> OCI
    LAYER --> OCI
    UPPER --> OCI
```

### Package Responsibilities

| Package | Role |
| :--- | :--- |
| `ocifs` (root) | Public facade: owned OCI domain types (`Digest`, `Platform`, `Reference`, `ConfigFile`, `AuthConfig`, `Keychain`, `LocalRef`, `SourceKind`) and structured error surface (`Error`, `ReferenceError`, `PlatformError`, `StoreError`, `InUseError`, `PolicyError`, `GoneError`, `ArtifactError`, `AuthError`, `TagTakenError`, `CarrierError`, `BuildError`, `RegistryError`, `VerificationError`, `IntegrityError`, `UpperBaseError`, `ExportError`, `LayerError`, `UpperError`, `ProjectionError`, and immutable sentinels), store construction (`New`), stateless `Registry` (`NewRegistry`, `Resolve`, `ListTags`, `Push`, `DiscoverCarriers`), `Pull`, `Resolve`, `Export`, `Hold`, `GC`, `Remove*`, store inspection (`Refs`, `LocalImages`, `Uppers`, `Mounts`, `MountStatus`), `Commit`, `BuildIndex` (`BuildSpec.ValidateConfig`), `DetectSource` / `ReadSource` / `ReadLayout` / `Index.Platforms` / `Index.Manifests` / `Index.ConfigFile` / `Index.WriteLayout` / `Index.WriteArchive`, `Load` / `LoadIndex` / `Index` (`IndexWithPlatform`) / `Image.Index`, and `NewKeychain` / ambient auth (`authn.go`). |
| `internal/oci` | Leaf OCI domain kernel: value types (`Digest`, `Platform`, `Reference`, `ConfigFile`, `AuthConfig`, `Keychain`), strict reference/repository/digest/platform parsers and `LocalRef`, structured `Error` / `ReferenceError` / `PlatformError` types, and internal `go-containerregistry` conversion and keychain adapters keeping third-party types out of public APIs. |
| `internal/atomicfile` | Atomic temp-write, `Sync`, and non-replacing publish (`WriteNew`) or atomic replace helpers. |
| `internal/cas` | Content-addressed blob store keyed by digest (`blobs/<algo>/<hex>`), verifying SHA-256 on ingest. |
| `internal/layer` | Pure, filesystem-free OCI layer unification (`Unify`): path cleaning, escape rejection (`ErrPathEscape`), two-pass whiteout and opaque application, hardlink capture, and strictly byte-sorted `View`. |
| `internal/export` | Confined tree materialization (`Materialize`, `MaterializeVerified`) and verification (`Verify`, `VerifyReadOnly`, `VerifyWithRootMode`, `DirtyExportError`) operating exclusively through `*os.Root`. |
| `internal/upper` | Overlayfs-inspired writable upper directory dialect (`.wh.<name>`, `.wh..wh..opq`, xattr overrides for unprivileged ownership, mode, and special bits, and stand-ins for kinds kernels cannot carry user xattrs on). |
| `internal/projection` | Platform-independent read-only projection (`Projection`) with capability-driven omission/alteration reporting (`Report`), plus the writable merged write engine (`Merged`). |
| `internal/commit` | Diffs a writable upper against its base `layer.View` and emits a canonical, deterministic OCI diff layer tar stream. |
| `internal/store` | Crash-safe local store: OCI layout management, `pando` bookkeeping, `oslock` claim locks, structured store/policy/in-use/gone/artifact errors (`StoreError`, `InUseError`, `PolicyError`, `GoneError`, `ArtifactError`) and sanitized `RegistryError` wrapping, per-call `RequestOptions` (`ImageWithOptions`, `ResolveWithOptions`), platform selection, `ReadVerifiedSource` / `Load` / `LoadIndex` / `ReadIndex` / `ReadIndexForPlatform`, read-only store inspection (`Refs`, `LocalImages`, `Uppers`, `Mounts`, `MountStatus`), `ExportVerified`, `Archive`, `CommitUpper`, and mark/condemn/sweep GC. |
| `mount` | Public mount orchestration (`Mount`, `ImageMount`, `ReportOf`), structured mount error surface (`Error`, `MountError`, and immutable sentinels), mount registration, upper arbitration, and platform dispatch (`mount_linux.go`, `mount_darwin.go`, `mount_windows.go`, `mount_other.go`). |
| `mount/internal/fusefs` | Linux FUSE server (`go-fuse/v2`) for read-only and writable projections, including dynamic path tracking via `go-fuse` parent chains and weak inode registries. |
| `mount/internal/fskitfs` | macOS FSKit volume and `FileSystem` implementation hosted inside the sandboxed appex (`mount/cmd/ocifs-fskit` and `packaging/darwin/`). |
| `mount/internal/projfsfs` | Windows `amd64` Projected File System provider (`projfs-go`), NTFS name validation (`ValidName`), and unmount tombstone cleanup. |
| `cmd/ocifs` | Standalone leaf CLI module (`github.com/greatliontech/ocifs/cmd/ocifs`): persistent per-user workdir resolution, human and `--json` output presentation, exit-code classification (`0` / `1` / `2`), dynamic offline shell completion, and subcommands across store lifecycle (`pull`, `resolve`, `load`, `save`, `ls`, `rm`, `gc`), filesystem projection (`export`, `archive`, `mount`, `report`, `commit`), and containerless building, layout verification, and remote registries (`build`, `layout verify`, `push`, `tags`, `carriers`, `version`, `completion`). |

## On-Disk Store Layout

A store initialized at `<workdir>` uses a tiered directory layout verified on every `NewStore`:

```text
<workdir>/
├── oci/
│   ├── oci-layout                 # {"imageLayoutVersion": "1.0.0"}
│   ├── index.json                 # Retained OCI manifest/index descriptors
│   └── blobs/<algo>/<hex>         # Raw OCI manifests, configs, and layer tarballs
├── blobs/<algo>/<hex>             # Unpacked regular-file content CAS
├── bookkeeping/
│   ├── db                         # Transactional pando KV store (format v3)
│   └── db.lock                    # Cross-process pando coordination sidecar
├── exports/<algo>/<hex>/          # Digest-keyed cached export trees (shared, read-only)
├── mounts/<mount-id>/mnt/         # Default store-managed mountpoint directory
├── uppers/<upper-name>/upper/     # Store-managed named writable upper directory
└── locks/
    ├── ingest                     # Single-writer ingest and GC lease
    ├── mount-<mount-id>           # Live mount liveness claim
    ├── upper-<upper-name>         # Exclusive writable-mount arbitration claim
    ├── op-<op-id>                 # In-flight export, archive, index, load, sweep, or Hold claim
    └── export-<algo>-<hex>        # Per-digest ExportVerified heal serialization lock
```

### Bookkeeping Keyspaces (`pando`)

`internal/store/bookkeeping.go` stores all mutable metadata inside a single cross-process `pando` format-v3 database (`bookkeeping/db`, paired with its `pando`-managed `bookkeeping/db.lock` sidecar) and refuses pre-pando or incompatible-format-version databases before creating store tiers (`ErrPrePandoStore`, `ErrIncompatibleBookkeepingStore`). Structured rows (`layeridx`, `mounts`, `ops`, `localimages`) use compact, length-prefixed, version-tagged binary records (`binenc.go`) with bounded pre-allocation checks, while `refs` and `uppers` store plain ASCII digest strings:

- `refs`: `<lowercased-registry>\x00<repository>\x00<identifier>` to the plain ASCII top-level manifest or index digest string.
- `layeridx`: unpacked tar header indexes keyed by `<algo>\x00<hex>`. Regenerable caches that self-heal from retained OCI blobs when missing, truncated, or written by a foreign format version.
- `mounts`: live mount records (diagnostic owner identity, served image digest, upper name, mountpoint, published flag, and `projection.Report`).
- `uppers`: named upper base-image bindings (plain digest string, enforcing single-base lineage).
- `ops`: extra-transactional operations (`export`, `archive`, `index`, `load`, `sweep`, `hold`) pinning digests and tracking temporary paths for crash cleanup.
- `localimages`: locally committed or loaded images and indexes (`createdUnix` timestamp, acquirable offline via `LocalRef(digest)`).
- `gc`: grace-period first-seen timestamps and active sweep condemnation markers.

## Concurrency, Held-Lock Liveness, and Garbage Collection

### Held-Lock Liveness (`oslock`)

`ocifs` never trusts PIDs, timestamps, or stale-lock heuristics to decide whether another process is still alive. Every active claim holds an OS-enforced exclusive file lock under `locks/` acquired via `oslock`:

- **Ingest lease (`locks/ingest`):** serializes multi-step registry pulls, layer unpacking, local commits, and garbage collection sweeps.
- **Mount, upper, and op claims (`locks/mount-*`, `locks/upper-*`, `locks/op-*`):** a record is alive if and only if its claim lock is held. If the owning process crashes, the OS kernel immediately releases the file lock, and the next store open (`DebrisSweep`) or `Collect` pass deterministically identifies and reclaims the dead row, temporary files, and lock file.
- **Verified export serialization (`locks/export-<algo>-<hex>`):** serializes cache verification and dirty-tree replacement per manifest digest so concurrent `ExportVerified` callers never condemn or delete each other's newly published pristine tree.
- **Locking soundness probe:** `NewStore` verifies at open time that two distinct file descriptions conflict on a probe lock, refusing filesystems with broken advisory locking (`ErrLockingUnsound`).

### Mark, Condemn, and Sweep

`Store.Collect` runs under the ingest lease in three phases:

1. **Mark & Grace:** Snapshots every live root (cached refs, local images, live mounts, named uppers, and live op pins including `Hold` claims), walks the OCI descriptor graph to collect reachable digests, enumerates on-disk blobs and exports, and records or checks first-seen timestamps against the retention grace period.
2. **Transactional Condemnation:** Inside one `pando` write transaction (`condemn`), re-marks live roots and path ownership under the DB write grant and records condemnation markers for unreachable items past grace. If any live mount or op row carries an unreadable foreign format version, image-tier deletion halts conservatively and reports those rows in `GCResult.ForeignVersionRows`. Unleased root publishers (such as `Hold` or mount registration) consult the condemned set inside the same bookkeeping transaction and fail with `ErrCondemned` rather than rooting a digest a live sweep is deleting.
3. **Sweep:** Moves condemned export directories aside to sweep-owned `.export-gc-<sweepID>.<uuid>` temporaries before deleting them (preserving atomic visibility), unlinks condemned OCI/CAS blobs, batches `oci/index.json` descriptor pruning into a single write, and clears condemnation markers. Failed removals stay in `GCResult.Deferred` for the next pass.

## Acquisition, Verification Seam, and Layer Unification

1. **Resolution (`Resolve` / `Pull`):** Resolves the reference under the store's or per-call `PullPolicy` (`PullIfNotPresent`, `PullAlways`, `PullNever`, bounded by a store held at `PullNever`) using the prefix-scoped + ambient keychain (`authn.go`). Admitted `Resolve` calls retain the top-level artifact in `oci/blobs/` and record its `refs` cache row under the ingest lease without materializing child manifests, configs, or layers.
2. **Verification seam (`WithVerifier` / `*WithVerifier`):** Before any child manifest is selected or any layer is unpacked, the store's `Verifier` and any monotonic per-call `Verifier` receive an isolated copy of `ResolvedIdentity` (requested reference, top-level digest, canonical media type, index vs manifest flag, sorted platform child descriptors, and raw top-level manifest/index bytes). Cached references still invoke the seam on every request, and rejected requests write nothing to `refs` or `oci/index.json`.
3. **Platform selection & layer assembly:** Selects the requested or default platform child manifest, unpacks missing layers into the content CAS + `layeridx` (streaming regular file bodies through SHA-256 verification), and passes all layer entry lists to `layer.Unify`.
4. **Unification (`internal/layer`):** Cleans paths, rejects escapes or overlong paths with `ErrPathEscape`, applies whiteouts and opaques in pass 1 before content entries in pass 2 within each layer, captures hardlink content and attributes at link position, and outputs a strictly sorted `layer.View`.

## Confined Export and Verified Healing

`internal/export` materializes a `layer.View` exclusively through `*os.Root`:

- Every directory creation, file write, symlink, hardlink, and attribute update resolves inside the root handle by construction, preventing symlink traversal escapes.
- Regular files are copied out of the CAS (never hardlinked) so hostile tar modes such as setuid or `0000` can never mutate shared CAS blobs.
- Directory attributes are applied bottom-up after children are populated, with root `"."` applied strictly last, and in `Chown -> Chtimes -> Chmod` order so restrictive modes (`0000`, `0111`, `0400`) never block subsequent timestamp updates or sibling creation.
- `ExportVerified` uses single-pass `MaterializeVerified` (computing SHA-256 while copying out of CAS and failing closed with `*IntegrityError` / `ErrIntegrity` on corruption). On Unix, cached hits first attempt an unlocked strictly read-only check (`VerifyReadOnly`) before falling back to `exportLock` with temporary permission lifting (`Verify` / `VerifyWithRootMode`) for legitimately restrictive `0000`/`0111`/`0400` entries. On Windows, verification serializes under `exportLock` so directory renames never race open directory handles.

## Writable Mounts and Commit Pipeline

On Linux, writable mounts layer an `internal/upper` directory over a read-only `layer.View` inside `internal/projection.Merged`:

- **Upper dialect:** Whiteouts (`.wh.<name>`) and opaque directories (`.wh..wh..opq`) record deletions. Unprivileged ownership (`user.ocifs.owner`), special mode bits (`user.ocifs.mode`), host-refused xattrs (`user.ocifs.xattr.<name>`), and stand-ins (`user.ocifs.kind` for `char`/`block`/`fifo`/`socket`/`symlink`, paired with `user.ocifs.target` for symlinks and `user.ocifs.rdev` for devices) allow non-root processes to mutate container metadata faithfully without requiring `CAP_CHOWN` or `CAP_MKNOD`.
- **Copy-up and truncation:** Opening a base file for write copies it up once into the upper tree. Opening with `O_TRUNC` (`OpenWriteTruncate`) performs a zero-byte copy-up directly without reading base bytes.
- **Commit (`internal/commit` and `internal/store.CommitUpper`):** `internal/commit` walks the upper tree against the base `layer.View` (binary-searching `base.Entries()` and memoizing `entryDiffers` across hardlink group checks and emission alongside multi-link inode hashes) and emits minimal whiteouts, opaques, and modified entries into a canonical tar layer. `internal/store.CommitUpper` then appends that layer to the base image config and manifest and records the resulting image under `localimages` for acquisition via `LocalRef(digest)`.
