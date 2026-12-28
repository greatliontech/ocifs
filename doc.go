// Package ocifs acquires, verifies, caches, exports, archives, builds,
// reads, writes, loads, pushes, and commits OCI images over a
// crash-safe local store and stateless registry client.
//
// Live filesystem projection mounting (FUSE on Linux, FSKit on macOS, ProjFS on
// Windows) lives in the sibling github.com/greatliontech/ocifs/mount module so
// consumers of the store, builder, layout, and registry surface carry zero
// mount-backend or CLI dependencies. All exported signatures use ocifs-owned
// domain value and credential types ([Digest], [Platform], [Reference],
// [ConfigFile], [AuthConfig], [Keychain]) with zero third-party registry
// dependencies in public signatures.
//
// # Store and Registry Construction
//
// Call [New] with functional [Option] values to open or initialize a store at
// [WithWorkDir], or call [NewRegistry] to construct a standalone stateless
// [*Registry] client without opening a store on disk ([OCIFS.Registry] returns
// a client sharing an open store's credentials and transport):
//
//   - [WithPullPolicy] selects [PullIfNotPresent] (default), [PullAlways], or
//     [PullNever].
//   - [WithDefaultPlatform] overrides the default target platform (host OS/arch,
//     or linux/<arch> on macOS).
//   - [WithAuthSource], [WithEnableDefaultKeychain], and [WithGetenv] configure
//     prefix-scoped and ambient Docker/Podman credentials. [NewKeychain] exposes
//     the same credential resolver standalone.
//   - [WithTransport] routes every registry round trip through a caller-supplied
//     HTTP transport.
//   - [WithVerifier] installs a consumer-supplied trust hook invoked after
//     top-level resolution and before any content is materialized, including for
//     cached references. [Registry.DiscoverCarriers] and [OCIFS.DiscoverCarriers]
//     lazily enumerate OCI referrer and legacy signature-tag carriers for a
//     digest.
//   - [WithVerifyCachedExports] enables integrity verification and atomic
//     self-healing on every cached export served by the store.
//   - [WithAutoGC] and [WithGCGrace] control automatic garbage collection after
//     unrooting transitions.
//
// Always call [OCIFS.Close] when finished with a store handle.
//
// # Acquisition, Holds, Export, and Archiving
//
// [OCIFS.Resolve] resolves a tag or digest reference through the configured
// [Verifier] without downloading or unpacking layer content, while
// [Registry.Resolve] and [Registry.ListTags] perform stateless remote HEAD
// resolution and paginated tag enumeration. [OCIFS.Pull] materializes the
// platform-selected image into the local store and returns an [*Image] bound to
// that store.
//
// To protect an acquired image and its cached export from concurrent garbage
// collection across reference removals, take a [*Hold] via [OCIFS.Hold] before
// exporting and release it via [Hold.Release].
//
// [OCIFS.Export], [Image.Export], [Image.ExportVerified], [Image.ExportTo], and
// [Image.ExportVerifiedTo] materialize a unified OCI view through an *os.Root
// handle so paths and symlinks cannot escape the target tree. Exported files are
// copied rather than hardlinked into the content CAS. [Image.Archive] writes an
// image in [DockerArchive] or [OCILayout] format for loading into container
// daemons.
//
// # Deterministic Building, OCI Layouts, Registry Push, and Symmetric Local Ingest
//
// [BuildIndex] (and [OCIFS.BuildIndex]) assembles deterministic multi-platform
// [*Index] values from zero or more ordered [LayerSource] directories per
// platform over scratch, a digest-pinned remote base, or a local verified
// [*Index], supporting [CompressionGzip], [CompressionZstd], and
// [CompressionNone], full [ImageConfig] metadata, confined in-root symlinks,
// and [EntryOverride] ownership and permission overrides.
//
// [Index.WriteLayout] atomically writes a verified [*Index] to an OCI Image
// Layout directory, and [ReadLayout] reads and cryptographically verifies an
// existing layout offline. [Index.ConfigFile] returns a deep copy of any
// platform child manifest's [*ConfigFile] by child digest. [Registry.Push]
// publishes any verified [*Index] to an explicit tag reference, refusing to
// overwrite another digest unless [PushWithForce] is supplied.
//
// [OCIFS.LoadIndex] and [OCIFS.Load] ingest a verified [*Index], an OCI Image
// Layout directory or archive, or a docker save tarball into the store's local
// namespace for offline acquisition via [LocalRef]. Symmetrically,
// [OCIFS.Index] and [Image.Index] export any store-resident image or index
// (including images produced by [OCIFS.Commit]) back as a verified [*Index].
//
// # Store Inspection
//
// [OCIFS.Refs], [OCIFS.LocalImages], [OCIFS.Uppers], [OCIFS.Mounts], and
// [OCIFS.MountStatus] provide read-only transactional inspection of cached
// reference resolutions ([RefRecord]), committed or locally loaded image roots
// and their retained platforms ([LocalImageRecord]), store-managed named uppers
// and their held-lock active state ([UpperRecord]), and registered mounts with
// held-lock liveness verdicts, foreign-version visibility, report publication
// state, and [Report] entries ([MountStatus]). Claim locks and retained OCI
// blobs are probed outside database read transactions without leaving lock-file
// debris or disturbing dead-mount reclamation deferral.
//
// # Errors
//
// Package-level sentinel errors share the immutable string-backed [Error] type:
// [ErrNilStore], [ErrNilRegistry], [ErrNilIndex], [ErrNilImage], [ErrNilWriter],
// [ErrEmptyWorkDir], [ErrEmptyPath], [ErrMissingUpper], [ErrMultipleUppers],
// [ErrInvalidMountID], [ErrMountNotFound], [ErrInvalidUpperName],
// [ErrCorruptBookkeeping], [ErrCommitUnsupported], [ErrPreLayoutStore],
// [ErrPreDatabaseStore], [ErrPrePandoStore], [ErrIncompatibleBookkeepingStore],
// [ErrLockingUnsound], [ErrInvalidPullPolicy], [ErrPolicyNever],
// [ErrInvalidArchiveForm], [ErrInvalidCompression], [ErrInUse], [ErrGone],
// [ErrDamagedLocalImage], [ErrCondemned], [ErrRegistry], [ErrNotFound],
// [ErrUnexpectedHTTPStatus], [ErrIntegrity], [ErrArtifactFormat],
// [ErrBuildSpec], [ErrTagTaken], [ErrRejectedCarrier], [ErrInvalidDigest],
// [ErrInvalidPlatform], [ErrPlatformMismatch], [ErrInvalidReference],
// [ErrLocalNamespace], [ErrAuth], [ErrPathEscape], [ErrCorruptUpper], and
// [ErrInvalidExtraDir]. Match sentinels with [errors.Is] and structured errors
// ([*ReferenceError], [*PlatformError], [*StoreError] including
// [StoreBookkeepingIO], [*InUseError], [*PolicyError], [*GoneError],
// [*ArtifactError], [*AuthError], [*TagTakenError], [*CarrierError],
// [*BuildError], [*RegistryError], [*VerificationError], [*IntegrityError],
// [*UpperBaseError], [*LayerError], [*ExportError], [*UpperError],
// [*ProjectionError]) with [errors.As].
//
// Normative contracts live under docs/specs/ (starting with docs/specs/api.md).
package ocifs
