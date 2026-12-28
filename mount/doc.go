// Package mount serves OCI images acquired by github.com/greatliontech/ocifs as
// live read-only or writable kernel filesystem projections.
//
// Supported platform backends:
//
//   - Linux: in-process FUSE (read-only and writable mounts with copy-up,
//     whiteouts, opaque directories, and unprivileged metadata overrides).
//   - macOS: read-only FSKit mounts orchestrated via the signed appex
//     (mount/cmd/ocifs-fskit and packaging/darwin/).
//   - Windows (amd64): read-only Windows Projected File System (ProjFS) mounts.
//
// # Mounting and Lifecycle
//
// Call [Mount] with an open [*ocifs.OCIFS] store, an image reference (tag,
// digest, or [ocifs.LocalRef]), and optional [Option] values:
//
//   - [WithTargetPath] mounts at a caller-supplied directory instead of a
//     store-managed path.
//   - [WithID] assigns a caller-chosen mount identifier, validated against
//     control bytes and path separators and arbitrated for uniqueness across
//     live mounts.
//   - [WithPlatform] selects an explicit target platform.
//   - [WithPullPolicy] overrides the store's pull policy for this mount call
//     (bounded by a store configured with [ocifs.PullNever]).
//   - [WithVerifier] layers a monotonic per-call [ocifs.Verifier] after any
//     store-configured verifier for this mount call.
//   - [WithContext] bounds acquisition and mount setup.
//   - [WithUpperDir] and [WithNamedUpper] enable writable mounts on Linux over
//     either a caller-managed directory or a store-managed upper bound to the
//     base image digest. Pass [ImageMount.UpperPath] (or the named upper) to
//     [ocifs.OCIFS.Commit] after unmounting to materialize changes as a new
//     local OCI image.
//
// Call [ImageMount.ID], [ImageMount.MountPoint], [ImageMount.Digest], and
// [ImageMount.ConfigFile] to inspect the active mount's store-arbitrated
// identifier, filesystem root, child manifest digest, and OCI configuration.
// Call [ImageMount.Unmount] to detach and deregister a mount, or
// [ImageMount.Wait] to block until the mount exits and deregistration finishes.
// Each live mount holds an OS file lock in the store's locks tier so crashed
// processes are automatically detected and reclaimed by subsequent store opens
// or garbage collection passes.
//
// # Projection Reports
//
// Entries that a platform filesystem cannot represent verbatim (such as device
// nodes, symlinks, FIFOs, case collisions, or NTFS-illegal names) are never
// dropped silently. [ReportOf] returns the persisted [Report] of every
// [DispositionOmitted], [DispositionAltered], or [DispositionResidual] entry
// and its symbolic [Reason].
//
// # Errors
//
// Package-level sentinel errors share the immutable string-backed [Error] type
// ([ErrNilStore], [ErrMultipleUppers], [ErrInvalidMountID],
// [ErrInvalidUpperName], [ErrCorruptBookkeeping], [ErrInUse],
// [ErrInvalidExtraDir], [ErrMountUnsupported], and [ErrWritableUnsupported]).
// Match sentinels with [errors.Is] and structured mount precondition or
// backend execution failures ([*MountError], alongside store and OCI domain
// errors from github.com/greatliontech/ocifs) with [errors.As].
//
// Normative contracts live in docs/specs/projection.md, docs/specs/writable.md,
// and docs/specs/api.md.
package mount
