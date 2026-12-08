// Package ocifs acquires, verifies, caches, exports, archives, builds,
// publishes, and commits OCI images over a crash-safe local store.
//
// Live filesystem projection mounting (FUSE on Linux, FSKit on macOS, ProjFS on
// Windows) lives in the sibling github.com/greatliontech/ocifs/mount module so
// consumers of the store and export surface carry zero mount-backend or CLI
// dependencies.
//
// # Store Construction and Configuration
//
// Call [New] with functional [Option] values to open or initialize a store at
// [WithWorkDir]. Configuration is fixed at construction time:
//
//   - [WithPullPolicy] selects [PullIfNotPresent] (default), [PullAlways], or
//     [PullNever].
//   - [WithDefaultPlatform] overrides the default target platform (host OS/arch,
//     or linux/<arch> on macOS).
//   - [WithAuthSource], [WithEnableDefaultKeychain], and [WithGetenv] configure
//     prefix-scoped and ambient Docker/Podman credentials. [NewKeychain] exposes
//     the same credential resolver without opening a store on disk.
//   - [WithVerifier] installs a consumer-supplied trust hook invoked after
//     top-level resolution and before any content is materialized, including for
//     cached references. [DiscoverCarriers] lazily enumerates OCI referrer and
//     legacy signature-tag carriers for a digest.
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
// [Verifier] without downloading or unpacking layer content. [OCIFS.Pull]
// materializes the platform-selected image into the local store and returns an
// [*Image] bound to that store.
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
// # Containerless Building, Publishing, and Commit
//
// [BuildIndex] and [Publish] (and their [OCIFS] methods) build deterministic
// multi-platform OCI image indexes from directory trees without a container
// daemon, refusing to overwrite a tag naming another digest unless
// [PublishRequest.Force] is set. On Linux and macOS, [OCIFS.Commit] converts a
// writable mount upper directory into a new local OCI image acquirable through
// [LocalRef].
//
// # Errors
//
// Package-level sentinel errors share the immutable string-backed [Error] type:
// [ErrIntegrity], [ErrGone], [ErrCondemned], [ErrRejectedCarrier], and
// [ErrTagTaken]. Match sentinels with [errors.Is] and structured errors
// ([*IntegrityError], [*VerificationError]) with [errors.As].
//
// Normative contracts live under docs/specs/ (starting with docs/specs/api.md).
package ocifs
