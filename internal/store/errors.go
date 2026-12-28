package store

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"

	"github.com/greatliontech/ocifs/internal/oci"
)

const (
	// ErrNilStore refuses operations on a nil or uninitialized store handle.
	ErrNilStore Error = "ocifs: nil OCIFS store"
	// ErrInvalidMountID refuses a mount id that is not a single printable
	// path element (api.md REQ-api-mount-id).
	ErrInvalidMountID Error = "ocifs: mount id is not a single path element"
	// ErrMountNotFound reports that no mount record exists for the queried id.
	ErrMountNotFound Error = "ocifs: mount record not found"
	// ErrInvalidUpperName refuses a named upper whose name is not a single
	// printable path element (api.md REQ-api-mount-id).
	ErrInvalidUpperName Error = "ocifs: upper name is not a single path element"
	// ErrCorruptBookkeeping reports an on-disk bookkeeping database or row whose
	// key or current-version payload violates the wire format (store.md REQ-store-bookkeeping).
	ErrCorruptBookkeeping Error = "ocifs: corrupt bookkeeping record"

	// ErrPreLayoutStore reports a work directory written by an ocifs
	// version predating the tiered store layout.
	ErrPreLayoutStore Error = "work directory holds a pre-layout ocifs store; delete it and re-pull"
	// ErrPreDatabaseStore reports a work directory written by an ocifs
	// version whose bookkeeping lived in file tiers (refs/, layers/)
	// rather than the bookkeeping database.
	ErrPreDatabaseStore Error = "work directory holds a pre-database ocifs store; delete it and re-pull"
	// ErrPrePandoStore reports a work directory whose bookkeeping/ tier
	// holds a pre-pando database.
	ErrPrePandoStore Error = "work directory holds a pre-pando bookkeeping database; delete it and re-pull"
	// ErrIncompatibleBookkeepingStore reports a work directory whose
	// bookkeeping/ tier holds a pando database written with an unsupported
	// format version.
	ErrIncompatibleBookkeepingStore Error = "work directory holds an incompatible bookkeeping database format version; delete it and re-pull"
	// ErrLockingUnsound reports a store filesystem whose advisory locks
	// do not conflict between two open file descriptions.
	ErrLockingUnsound Error = "store filesystem's advisory locking is unsound: a second try-lock on a held lock did not conflict; use a filesystem with working advisory locks"
	// ErrLockProbeIO reports an I/O or lock acquisition failure while
	// running the store's locking-soundness probe.
	ErrLockProbeIO Error = "ocifs: locking-soundness probe failed"
	// ErrBookkeepingIO reports an operational bookkeeping database
	// failure (capacity, lock, reader-table, or I/O fault).
	ErrBookkeepingIO Error = "ocifs: bookkeeping database I/O failure"

	// ErrGone refuses a hold, archive, or index export over an image a
	// collection took before it: the consumer re-acquires.
	ErrGone Error = "the image is no longer the store's; re-acquire"
	// ErrDamagedLocalImage reports a local-namespace image whose retained
	// manifest or layer blobs are missing from oci/.
	ErrDamagedLocalImage Error = "ocifs: local image is damaged"

	// ErrNilIndex refuses operations on a nil or uninitialized image index.
	ErrNilIndex Error = "ocifs: nil Index"
	// ErrNilImage refuses operations on a nil or uninitialized image handle.
	ErrNilImage Error = "ocifs: nil Image"
	// ErrNilWriter refuses archive streaming given a nil io.Writer.
	ErrNilWriter Error = "ocifs: nil writer"
	// ErrEmptyPath refuses layout or load operations given an empty or
	// whitespace-only filesystem path.
	ErrEmptyPath Error = "ocifs: empty path"
	// ErrInvalidPullPolicy refuses a PullPolicy value outside
	// PullIfNotPresent, PullAlways, and PullNever.
	ErrInvalidPullPolicy Error = "ocifs: invalid pull policy"
	// ErrPolicyNever refuses an operation that requires network resolution
	// or blob fetching forbidden by PullNever.
	ErrPolicyNever Error = "ocifs: pull policy Never forbids remote fetch"
	// ErrInvalidArchiveForm refuses an ArchiveForm value outside
	// DockerArchive and OCILayout.
	ErrInvalidArchiveForm Error = "ocifs: invalid archive form"
	// ErrInUse refuses mutating or reusing a mount id, mountpoint, named
	// upper, or local image currently held by a live mount.
	ErrInUse Error = "ocifs: resource is in use"
	// ErrArtifactFormat classifies malformed, inconsistent, escaping, or
	// oversized OCI manifests, configs, layers, layouts, and archives.
	ErrArtifactFormat Error = "ocifs: invalid OCI artifact or archive format"
)

// StoreErrorKind classifies a store initialization, adoption, or locking
// soundness failure.
type StoreErrorKind uint8

const (
	// StorePreLayout reports a store directory predating oci/oci-layout.
	StorePreLayout StoreErrorKind = iota
	// StorePreDatabase reports a store directory holding legacy refs/ or layers/ file tiers.
	StorePreDatabase
	// StorePrePando reports a bookkeeping/ directory holding non-pando files.
	StorePrePando
	// StoreIncompatibleBookkeeping reports a pando database with an unsupported format version.
	StoreIncompatibleBookkeeping
	// StoreLockingUnsound reports a filesystem whose advisory locks fail to exclude a second opener.
	StoreLockingUnsound
	// StoreLockProbeIO reports an I/O or lock acquisition failure while running the locking soundness probe.
	StoreLockProbeIO
	// StoreCorruptBookkeeping reports corruption detected while opening or querying the bookkeeping database.
	StoreCorruptBookkeeping
	// StoreBookkeepingIO reports an operational bookkeeping database failure (capacity, lock, reader-table, or I/O fault).
	StoreBookkeepingIO
)

// String returns a stable symbolic name for k.
func (k StoreErrorKind) String() string {
	switch k {
	case StorePreLayout:
		return "pre_layout"
	case StorePreDatabase:
		return "pre_database"
	case StorePrePando:
		return "pre_pando"
	case StoreIncompatibleBookkeeping:
		return "incompatible_bookkeeping"
	case StoreLockingUnsound:
		return "locking_unsound"
	case StoreLockProbeIO:
		return "lock_probe_io"
	case StoreCorruptBookkeeping:
		return "corrupt_bookkeeping"
	case StoreBookkeepingIO:
		return "bookkeeping_io"
	default:
		return "store_error_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// StoreError reports a structured store initialization, format-adoption,
// bookkeeping-header, or locking-soundness failure.
type StoreError struct {
	Kind        StoreErrorKind
	Path        string
	GotVersion  uint32
	WantVersion uint32
	Err         error
	detail      string
}

// Error formats the store failure deterministically from Kind, Path,
// GotVersion, WantVersion, detail, and Err.
func (e *StoreError) Error() string {
	if e == nil {
		return "ocifs: store open failure"
	}
	var b strings.Builder
	if e.Path != "" {
		b.WriteString(e.Path)
		b.WriteString(": ")
	}
	switch e.Kind {
	case StorePreLayout:
		b.WriteString(string(ErrPreLayoutStore))
	case StorePreDatabase:
		b.WriteString(string(ErrPreDatabaseStore))
	case StorePrePando:
		b.WriteString(string(ErrPrePandoStore))
	case StoreIncompatibleBookkeeping:
		b.WriteString(string(ErrIncompatibleBookkeepingStore))
		if e.GotVersion != 0 || e.WantVersion != 0 {
			b.WriteString(" (format version ")
			b.WriteString(strconv.FormatUint(uint64(e.GotVersion), 10))
			b.WriteString(", want ")
			b.WriteString(strconv.FormatUint(uint64(e.WantVersion), 10))
			b.WriteByte(')')
		}
	case StoreLockingUnsound:
		b.WriteString(string(ErrLockingUnsound))
	case StoreLockProbeIO:
		b.WriteString("locking-soundness probe")
	case StoreCorruptBookkeeping:
		b.WriteString(string(ErrCorruptBookkeeping))
	case StoreBookkeepingIO:
		b.WriteString("bookkeeping database")
	default:
		b.WriteString("ocifs: store error (")
		b.WriteString(e.Kind.String())
		b.WriteByte(')')
	}
	if e.detail != "" {
		b.WriteString(": ")
		b.WriteString(e.detail)
	}
	if e.Err != nil {
		b.WriteString(": ")
		b.WriteString(e.Err.Error())
	}
	return b.String()
}

// Unwrap returns the single underlying causal error, if any.
func (e *StoreError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is matches the sentinel corresponding to Kind.
func (e *StoreError) Is(target error) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case StorePreLayout:
		return target == ErrPreLayoutStore
	case StorePreDatabase:
		return target == ErrPreDatabaseStore
	case StorePrePando:
		return target == ErrPrePandoStore
	case StoreIncompatibleBookkeeping:
		return target == ErrIncompatibleBookkeepingStore
	case StoreLockingUnsound:
		return target == ErrLockingUnsound
	case StoreLockProbeIO:
		return target == ErrLockProbeIO
	case StoreCorruptBookkeeping:
		return target == ErrCorruptBookkeeping
	case StoreBookkeepingIO:
		return target == ErrBookkeepingIO
	default:
		return false
	}
}

// InUseKind classifies a live-claim or non-empty-state resource conflict.
type InUseKind uint8

const (
	// InUseMountID reports a mount identifier held by a live mount.
	InUseMountID InUseKind = iota
	// InUseMountpointNotEmpty reports a dead mount's leftover mountpoint directory containing files.
	InUseMountpointNotEmpty
	// InUseUpper reports a store-managed named upper held by a live writable mount.
	InUseUpper
	// InUseImage reports a local image served by a live mount.
	InUseImage
	// InUseImageForeignMount reports a local image whose removal is refused because a live mount row has an unreadable foreign format version.
	InUseImageForeignMount
)

// String returns a stable symbolic name for k.
func (k InUseKind) String() string {
	switch k {
	case InUseMountID:
		return "mount_id"
	case InUseMountpointNotEmpty:
		return "mountpoint_not_empty"
	case InUseUpper:
		return "upper"
	case InUseImage:
		return "image"
	case InUseImageForeignMount:
		return "image_foreign_mount"
	default:
		return "in_use_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// InUseError reports that a mount identifier, mountpoint directory, named
// upper, or local image cannot be claimed or removed because it is in use.
type InUseError struct {
	Kind     InUseKind
	Resource string
	Holder   string
}

// Error formats the conflict deterministically from Kind, Resource, and Holder.
func (e *InUseError) Error() string {
	if e == nil {
		return string(ErrInUse)
	}
	var b strings.Builder
	switch e.Kind {
	case InUseMountID:
		b.WriteString("ocifs: mount id ")
		b.WriteString(strconv.Quote(e.Resource))
		b.WriteString(" is in use by a live mount")
	case InUseMountpointNotEmpty:
		b.WriteString("ocifs: mount id ")
		b.WriteString(strconv.Quote(e.Resource))
		b.WriteString(": leftover mountpoint is not empty")
	case InUseUpper:
		b.WriteString("ocifs: upper ")
		b.WriteString(strconv.Quote(e.Resource))
		b.WriteString(" is served by a live writable mount")
	case InUseImage:
		b.WriteString("ocifs: image ")
		b.WriteString(e.Resource)
		b.WriteString(" is served by live mount ")
		b.WriteString(strconv.Quote(e.Holder))
	case InUseImageForeignMount:
		b.WriteString("ocifs: image ")
		b.WriteString(e.Resource)
		b.WriteString(" removal refused: live mount row ")
		b.WriteString(strconv.Quote(e.Holder))
		b.WriteString(" is unreadable to this version")
	default:
		b.WriteString("ocifs: resource ")
		b.WriteString(strconv.Quote(e.Resource))
		b.WriteString(" is in use (")
		b.WriteString(e.Kind.String())
		b.WriteByte(')')
	}
	return b.String()
}

// Is matches ErrInUse for every non-nil InUseError.
func (e *InUseError) Is(target error) bool {
	return e != nil && target == ErrInUse
}

// PolicyErrorKind classifies a pull-policy validation or offline-fetch refusal.
type PolicyErrorKind uint8

const (
	// PolicyInvalid reports a PullPolicy value outside IfNotPresent, Always, and Never.
	PolicyInvalid PolicyErrorKind = iota
	// PolicyHeldAtNever reports any per-call pull policy stronger than a store configured with PullNever.
	PolicyHeldAtNever
	// PolicyUncached reports a tag reference absent from the local refs cache under PullNever.
	PolicyUncached
	// PolicyMissingArtifact reports a manifest or index digest absent from oci/ under PullNever.
	PolicyMissingArtifact
	// PolicyMissingBlob reports a config or layer blob digest absent from oci/ under PullNever.
	PolicyMissingBlob
)

// String returns a stable symbolic name for k.
func (k PolicyErrorKind) String() string {
	switch k {
	case PolicyInvalid:
		return "invalid"
	case PolicyHeldAtNever:
		return "held_at_never"
	case PolicyUncached:
		return "uncached"
	case PolicyMissingArtifact:
		return "missing_artifact"
	case PolicyMissingBlob:
		return "missing_blob"
	default:
		return "policy_error_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// PolicyError reports a pull-policy validation error or a remote fetch
// forbidden by PullNever.
type PolicyError struct {
	Kind      PolicyErrorKind
	Policy    PullPolicy
	Reference string
	Digest    oci.Digest
}

// Error formats the pull-policy refusal deterministically from Kind,
// Policy, Reference, and Digest.
func (e *PolicyError) Error() string {
	if e == nil {
		return string(ErrInvalidPullPolicy)
	}
	var b strings.Builder
	switch e.Kind {
	case PolicyInvalid:
		b.WriteString("ocifs: pull policy ")
		b.WriteString(e.Policy.String())
		b.WriteString(" is not one of IfNotPresent, Always, Never")
	case PolicyHeldAtNever:
		b.WriteString("ocifs: pull policy ")
		b.WriteString(e.Policy.String())
		b.WriteString(" asked of a store held at Never")
		if e.Reference != "" {
			b.WriteString(" for ")
			b.WriteString(strconv.Quote(e.Reference))
		}
	case PolicyUncached:
		b.WriteString("ocifs: image ")
		b.WriteString(strconv.Quote(e.Reference))
		b.WriteString(" is not cached and pull policy is ")
		b.WriteString(e.Policy.String())
	case PolicyMissingArtifact:
		b.WriteString("ocifs: artifact ")
		b.WriteString(e.Digest.String())
		b.WriteString(" is not retained in oci/ and pull policy ")
		b.WriteString(e.Policy.String())
		b.WriteString(" forbids fetching it")
	case PolicyMissingBlob:
		b.WriteString("ocifs: blob ")
		b.WriteString(e.Digest.String())
		b.WriteString(" is missing from oci/ and pull policy ")
		b.WriteString(e.Policy.String())
		b.WriteString(" forbids fetching it")
	default:
		b.WriteString("ocifs: pull policy error (")
		b.WriteString(e.Kind.String())
		b.WriteString(") for ")
		b.WriteString(e.Policy.String())
	}
	return b.String()
}

// Is matches ErrInvalidPullPolicy when Kind is PolicyInvalid and
// ErrPolicyNever for PullNever refusals.
func (e *PolicyError) Is(target error) bool {
	if e == nil {
		return false
	}
	switch target {
	case ErrInvalidPullPolicy:
		return e.Kind == PolicyInvalid
	case ErrPolicyNever:
		switch e.Kind {
		case PolicyHeldAtNever, PolicyUncached, PolicyMissingArtifact, PolicyMissingBlob:
			return true
		}
	}
	return false
}

// GoneKind distinguishes garbage-collected store snapshots from damaged
// store-resident local images.
type GoneKind uint8

const (
	// GoneCollected reports content garbage-collected or condemned before or after acquisition.
	GoneCollected GoneKind = iota
	// GoneDamagedLocal reports missing oci/ content for a store-resident ocifs.local image.
	GoneDamagedLocal
)

// String returns a stable symbolic name for k.
func (k GoneKind) String() string {
	switch k {
	case GoneCollected:
		return "collected"
	case GoneDamagedLocal:
		return "damaged_local"
	default:
		return "gone_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// GoneError reports that an image or one of its retained blobs is missing
// from oci/ due to garbage collection or local-image damage.
type GoneError struct {
	Kind   GoneKind
	Digest oci.Digest
	Blob   oci.Digest
}

// Error formats the missing-artifact condition deterministically from
// Kind, Digest, and Blob.
func (e *GoneError) Error() string {
	if e == nil {
		return string(ErrGone)
	}
	var b strings.Builder
	switch e.Kind {
	case GoneCollected:
		b.WriteString("ocifs: image ")
		b.WriteString(e.Digest.String())
		if !e.Blob.IsZero() && e.Blob != e.Digest {
			b.WriteString(" (blob ")
			b.WriteString(e.Blob.String())
			b.WriteByte(')')
		}
		b.WriteString(": ")
		b.WriteString(string(ErrGone))
	case GoneDamagedLocal:
		b.WriteString("ocifs: local image ")
		b.WriteString(e.Digest.String())
		if !e.Blob.IsZero() && e.Blob != e.Digest {
			b.WriteString(" is missing retained blob ")
			b.WriteString(e.Blob.String())
		} else {
			b.WriteString(" is missing from oci/")
		}
		b.WriteString(" (")
		b.WriteString(oci.LocalRegistry)
		b.WriteString(" images are store-resident and never fetched)")
	default:
		b.WriteString("ocifs: gone (")
		b.WriteString(e.Kind.String())
		b.WriteString(") ")
		b.WriteString(e.Digest.String())
	}
	return b.String()
}

// Is matches ErrGone when Kind is GoneCollected and ErrDamagedLocalImage
// when Kind is GoneDamagedLocal.
func (e *GoneError) Is(target error) bool {
	if e == nil {
		return false
	}
	switch target {
	case ErrGone:
		return e.Kind == GoneCollected
	case ErrDamagedLocalImage:
		return e.Kind == GoneDamagedLocal
	default:
		return false
	}
}

// ArtifactErrorKind classifies an OCI layout, archive, index, manifest,
// configuration, or layer verification refusal.
type ArtifactErrorKind uint8

const (
	// ArtifactInvalidLayout reports an invalid OCI Image Layout directory structure or oci-layout marker.
	ArtifactInvalidLayout ArtifactErrorKind = iota
	// ArtifactInvalidArchive reports a malformed tar, gzip, zstd, or docker-save archive structure.
	ArtifactInvalidArchive
	// ArtifactInvalidIndex reports a malformed or empty OCI Image Index manifest.
	ArtifactInvalidIndex
	// ArtifactInvalidManifest reports a malformed OCI Image Manifest or layer/DiffID count mismatch.
	ArtifactInvalidManifest
	// ArtifactInvalidConfig reports a malformed OCI Image Configuration or inconsistent platform metadata.
	ArtifactInvalidConfig
	// ArtifactInvalidLayer reports a corrupt compressed or uncompressed OCI layer stream or missing layer entry.
	ArtifactInvalidLayer
	// ArtifactUnsupportedMediaType reports an unsupported manifest or descriptor mediaType or Docker Schema 1 payload.
	ArtifactUnsupportedMediaType
	// ArtifactNestedIndex reports an unsupported nested OCI Image Index where an image manifest or layer was required.
	ArtifactNestedIndex
	// ArtifactMissingDigest reports a missing or syntactically invalid SHA-256 content digest in a descriptor.
	ArtifactMissingDigest
	// ArtifactDigestMismatch reports a verified content SHA-256 mismatch between Actual and expected Digest.
	ArtifactDigestMismatch
	// ArtifactDiffIDMismatch reports an uncompressed layer SHA-256 DiffID mismatch against ConfigFile.RootFS.DiffIDs.
	ArtifactDiffIDMismatch
	// ArtifactSizeMismatch reports a negative declared size or byte length mismatch against declared size.
	ArtifactSizeMismatch
	// ArtifactSizeLimit reports an entry, blob, layer, entry count, or archive stream exceeding Limit.
	ArtifactSizeLimit
	// ArtifactSymlink reports a disallowed symbolic link or invalid symbolic link target.
	ArtifactSymlink
	// ArtifactPathTraversal reports an archive entry or symbolic link target escaping root confinement.
	ArtifactPathTraversal
	// ArtifactDuplicateEntry reports a duplicate entry path in an archive.
	ArtifactDuplicateEntry
	// ArtifactDuplicatePlatform reports duplicate resolved platform entries in an image index or archive.
	ArtifactDuplicatePlatform
)

// String returns a stable symbolic name for k.
func (k ArtifactErrorKind) String() string {
	switch k {
	case ArtifactInvalidLayout:
		return "invalid_layout"
	case ArtifactInvalidArchive:
		return "invalid_archive"
	case ArtifactInvalidIndex:
		return "invalid_index"
	case ArtifactInvalidManifest:
		return "invalid_manifest"
	case ArtifactInvalidConfig:
		return "invalid_config"
	case ArtifactInvalidLayer:
		return "invalid_layer"
	case ArtifactUnsupportedMediaType:
		return "unsupported_media_type"
	case ArtifactNestedIndex:
		return "nested_index"
	case ArtifactMissingDigest:
		return "missing_digest"
	case ArtifactDigestMismatch:
		return "digest_mismatch"
	case ArtifactDiffIDMismatch:
		return "diff_id_mismatch"
	case ArtifactSizeMismatch:
		return "size_mismatch"
	case ArtifactSizeLimit:
		return "size_limit"
	case ArtifactSymlink:
		return "symlink"
	case ArtifactPathTraversal:
		return "path_traversal"
	case ArtifactDuplicateEntry:
		return "duplicate_entry"
	case ArtifactDuplicatePlatform:
		return "duplicate_platform"
	default:
		return "artifact_error_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// ArtifactError reports a structured OCI layout, archive, index,
// manifest, configuration, or layer verification failure.
type ArtifactError struct {
	Kind   ArtifactErrorKind
	Path   string
	Digest oci.Digest
	Actual oci.Digest
	Limit  int64
	Err    error
	detail string
}

// NewArtifactError constructs an ArtifactError with optional leaf
// diagnostic detail, keeping detail unexported on the public struct.
func NewArtifactError(
	kind ArtifactErrorKind,
	path string,
	digest, actual oci.Digest,
	limit int64,
	err error,
	detail string,
) *ArtifactError {
	return &ArtifactError{
		Kind:   kind,
		Path:   path,
		Digest: digest,
		Actual: actual,
		Limit:  limit,
		Err:    err,
		detail: detail,
	}
}

// Error formats the artifact verification failure deterministically from
// Kind, Path, Digest, Actual, Limit, detail, and Err.
func (e *ArtifactError) Error() string {
	if e == nil {
		return string(ErrArtifactFormat)
	}
	var b strings.Builder
	b.WriteString("ocifs: artifact ")
	switch e.Kind {
	case ArtifactInvalidLayout:
		b.WriteString("invalid OCI layout")
	case ArtifactInvalidArchive:
		b.WriteString("invalid archive")
	case ArtifactInvalidIndex:
		b.WriteString("invalid image index")
	case ArtifactInvalidManifest:
		b.WriteString("invalid image manifest")
	case ArtifactInvalidConfig:
		b.WriteString("invalid image config")
	case ArtifactInvalidLayer:
		b.WriteString("invalid image layer")
	case ArtifactUnsupportedMediaType:
		b.WriteString("unsupported media type")
	case ArtifactNestedIndex:
		b.WriteString("nested image index is not supported")
	case ArtifactMissingDigest:
		b.WriteString("missing or invalid sha256 digest")
	case ArtifactDigestMismatch:
		b.WriteString("digest mismatch")
	case ArtifactDiffIDMismatch:
		b.WriteString("layer diff_id mismatch")
	case ArtifactSizeMismatch:
		b.WriteString("size mismatch")
	case ArtifactSizeLimit:
		b.WriteString("exceeds size limit")
	case ArtifactSymlink:
		b.WriteString("disallowed or invalid symbolic link")
	case ArtifactPathTraversal:
		b.WriteString("path escapes root")
	case ArtifactDuplicateEntry:
		b.WriteString("duplicate archive entry")
	case ArtifactDuplicatePlatform:
		b.WriteString("duplicate platform entry")
	default:
		b.WriteString(e.Kind.String())
	}
	if e.Path != "" {
		b.WriteString(": path ")
		b.WriteString(strconv.Quote(e.Path))
	}
	if !e.Digest.IsZero() {
		b.WriteString(": digest ")
		b.WriteString(e.Digest.String())
	}
	if !e.Actual.IsZero() {
		b.WriteString(" (got ")
		b.WriteString(e.Actual.String())
		b.WriteByte(')')
	}
	if e.Limit != 0 {
		b.WriteString(": limit ")
		b.WriteString(strconv.FormatInt(e.Limit, 10))
	}
	if e.detail != "" {
		b.WriteString(": ")
		b.WriteString(e.detail)
	}
	if e.Err != nil {
		b.WriteString(": ")
		b.WriteString(e.Err.Error())
	}
	return b.String()
}

// Unwrap returns the underlying OS, filesystem, or context cause, if any.
func (e *ArtifactError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is matches ErrArtifactFormat for every non-nil ArtifactError.
func (e *ArtifactError) Is(target error) bool {
	return e != nil && target == ErrArtifactFormat
}

// WrapArtifactCause classifies an operational child failure during OCI
// layout, archive, or index reading/writing into *ArtifactError while
// extracting bare context cancellation/deadline, authentication,
// gone-artifact, sanitized remote-registry, pre-classified *ArtifactError
// (enriching missing Path/Digest coordinates), *os.PathError, and
// *os.LinkError causes without retaining outer untyped or *url.Error
// wrappers.
func WrapArtifactCause(kind ArtifactErrorKind, p string, d oci.Digest, err error) error {
	return WrapArtifactCauseContext(nil, kind, p, d, err)
}

// WrapArtifactCauseContext classifies an operational child failure like
// WrapArtifactCause while mapping context.Cause(ctx) to ctx.Err() when
// ctx has been canceled or exceeded its deadline with a custom cause.
func WrapArtifactCauseContext(ctx context.Context, kind ArtifactErrorKind, p string, d oci.Digest, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ContextErr(ctx, err); ctxErr != nil {
		return ctxErr
	}
	if authErr, ok := ExtractAuthError(err); ok {
		return authErr
	}
	var ge *GoneError
	if errors.As(err, &ge) {
		return ge
	}
	var re *RegistryError
	if errors.As(err, &re) {
		return WrapRegistryErrorContext(ctx, err)
	}
	var ae *ArtifactError
	if errors.As(err, &ae) {
		if (ae.Path != "" || p == "") && (!ae.Digest.IsZero() || d.IsZero()) {
			return ae
		}
		cp := *ae
		if cp.Path == "" && p != "" {
			cp.Path = p
		}
		if cp.Digest.IsZero() && !d.IsZero() {
			cp.Digest = d
		}
		return &cp
	}
	var pe *os.PathError
	if errors.As(err, &pe) {
		return pe
	}
	var le *os.LinkError
	if errors.As(err, &le) {
		return le
	}
	if isOSCause(err) {
		return &ArtifactError{Kind: kind, Path: p, Digest: d, Err: err}
	}
	return &ArtifactError{Kind: kind, Path: p, Digest: d, detail: err.Error()}
}

// isOSCause reports whether err is a direct OS, filesystem, or network
// operational error suitable for preserving in Unwrap(), as opposed to a
// third-party or codec parser leaf that must be consumed into detail.
func isOSCause(err error) bool {
	if err == nil {
		return false
	}
	switch err.(type) {
	case *os.PathError, *os.LinkError, *os.SyscallError, *net.OpError, *net.DNSError, syscall.Errno:
		return true
	}
	switch err {
	case fs.ErrNotExist, fs.ErrPermission, fs.ErrExist, fs.ErrClosed, fs.ErrInvalid:
		return true
	}
	return false
}
