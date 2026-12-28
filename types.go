package ocifs

import (
	"github.com/greatliontech/ocifs/internal/export"
	"github.com/greatliontech/ocifs/internal/layer"
	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/projection"
	"github.com/greatliontech/ocifs/internal/store"
	"github.com/greatliontech/ocifs/internal/upper"
)

// OCI domain value and credential types owned by package ocifs so zero
// third-party registry library types cross public signatures.
type (
	Digest        = oci.Digest
	Platform      = oci.Platform
	Reference     = oci.Reference
	ConfigFile    = oci.ConfigFile
	RuntimeConfig = oci.RuntimeConfig
	RootFS        = oci.RootFS
	HistoryEntry  = oci.HistoryEntry
	AuthConfig    = oci.AuthConfig
	Keychain      = oci.Keychain
	Error         = oci.Error
)

// LocalRegistry is the reserved local repository namespace: ocifs never
// consults the network for any reference under it (store.md
// REQ-store-local-images).
const LocalRegistry = oci.LocalRegistry

// Package-level immutable sentinel errors classifying OCI domain, store,
// registry, authentication, carrier, layout, archive, build, layer
// unification, export, upper dialect, and projection refusals.
const (
	ErrNilStore                     Error = store.ErrNilStore
	ErrNilRegistry                  Error = "ocifs: nil Registry"
	ErrNilIndex                     Error = store.ErrNilIndex
	ErrNilImage                     Error = store.ErrNilImage
	ErrNilWriter                    Error = store.ErrNilWriter
	ErrEmptyWorkDir                 Error = "ocifs: empty work directory"
	ErrEmptyPath                    Error = store.ErrEmptyPath
	ErrMissingUpper                 Error = "ocifs: commit requires CommitWithUpperDir or CommitWithNamedUpper"
	ErrMultipleUppers               Error = "ocifs: at most one upper may be specified"
	ErrInvalidMountID               Error = store.ErrInvalidMountID
	ErrMountNotFound                Error = store.ErrMountNotFound
	ErrInvalidUpperName             Error = store.ErrInvalidUpperName
	ErrCorruptBookkeeping           Error = store.ErrCorruptBookkeeping
	ErrCommitUnsupported            Error = "commit is not available on this platform: the POSIX upper dialect reader is linux/darwin; the windows arm lands with the ProjFS dialect"
	ErrPreLayoutStore               Error = store.ErrPreLayoutStore
	ErrPreDatabaseStore             Error = store.ErrPreDatabaseStore
	ErrPrePandoStore                Error = store.ErrPrePandoStore
	ErrIncompatibleBookkeepingStore Error = store.ErrIncompatibleBookkeepingStore
	ErrLockingUnsound               Error = store.ErrLockingUnsound
	ErrLockProbeIO                  Error = store.ErrLockProbeIO
	ErrBookkeepingIO                Error = store.ErrBookkeepingIO
	ErrInvalidPullPolicy            Error = store.ErrInvalidPullPolicy
	ErrPolicyNever                  Error = store.ErrPolicyNever
	ErrInvalidArchiveForm           Error = store.ErrInvalidArchiveForm
	ErrInvalidCompression           Error = "ocifs: invalid compression"
	ErrInUse                        Error = store.ErrInUse
	ErrGone                         Error = store.ErrGone
	ErrDamagedLocalImage            Error = store.ErrDamagedLocalImage
	ErrCondemned                    Error = store.ErrCondemned
	ErrRegistry                     Error = store.ErrRegistry
	ErrNotFound                     Error = store.ErrNotFound
	ErrUnexpectedHTTPStatus         Error = store.ErrUnexpectedHTTPStatus
	ErrIntegrity                    Error = store.ErrIntegrity
	ErrArtifactFormat               Error = store.ErrArtifactFormat
	ErrBuildSpec                    Error = "ocifs: invalid build specification"
	ErrTagTaken                     Error = "ocifs: tag already names another artifact"
	ErrRejectedCarrier              Error = "ocifs: malformed or oversized signature carrier"
	ErrInvalidDigest                Error = oci.ErrInvalidDigest
	ErrInvalidPlatform              Error = oci.ErrInvalidPlatform
	ErrPlatformMismatch             Error = oci.ErrPlatformMismatch
	ErrInvalidReference             Error = oci.ErrInvalidReference
	ErrLocalNamespace               Error = oci.ErrLocalNamespace
	ErrAuth                         Error = oci.ErrAuth
	ErrPathEscape                   Error = layer.ErrPathEscape
	ErrCorruptUpper                 Error = upper.ErrCorruptUpper
	ErrInvalidExtraDir              Error = projection.ErrInvalidExtraDir
)

// Structured domain error types and their closed classification kinds.
type (
	ReferenceError      = oci.ReferenceError
	ReferenceErrorKind  = oci.ReferenceErrorKind
	PlatformError       = oci.PlatformError
	PlatformErrorKind   = oci.PlatformErrorKind
	StoreError          = store.StoreError
	StoreErrorKind      = store.StoreErrorKind
	InUseError          = store.InUseError
	InUseKind           = store.InUseKind
	PolicyError         = store.PolicyError
	PolicyErrorKind     = store.PolicyErrorKind
	GoneError           = store.GoneError
	GoneKind            = store.GoneKind
	ArtifactError       = store.ArtifactError
	ArtifactErrorKind   = store.ArtifactErrorKind
	RegistryError       = store.RegistryError
	VerificationError   = store.VerificationError
	IntegrityError      = store.IntegrityError
	UpperBaseError      = store.UpperBaseError
	LayerError          = layer.LayerError
	LayerErrorKind      = layer.LayerErrorKind
	ExportError         = export.ExportError
	ExportErrorKind     = export.ExportErrorKind
	UpperError          = upper.UpperError
	UpperErrorKind      = upper.UpperErrorKind
	ProjectionError     = projection.ProjectionError
	ProjectionErrorKind = projection.ProjectionErrorKind
)

const (
	RefInvalidSyntax         = oci.RefInvalidSyntax
	RefInvalidDigest         = oci.RefInvalidDigest
	RefInvalidTag            = oci.RefInvalidTag
	RefInvalidRepository     = oci.RefInvalidRepository
	RefLocalReserved         = oci.RefLocalReserved
	RefLocalInvalidAuthority = oci.RefLocalInvalidAuthority
	RefLocalTagUnsupported   = oci.RefLocalTagUnsupported
)

const (
	PlatformInvalid   = oci.PlatformInvalid
	PlatformNotFound  = oci.PlatformNotFound
	PlatformAmbiguous = oci.PlatformAmbiguous
	PlatformMismatch  = oci.PlatformMismatch
)

const (
	StorePreLayout               = store.StorePreLayout
	StorePreDatabase             = store.StorePreDatabase
	StorePrePando                = store.StorePrePando
	StoreIncompatibleBookkeeping = store.StoreIncompatibleBookkeeping
	StoreLockingUnsound          = store.StoreLockingUnsound
	StoreLockProbeIO             = store.StoreLockProbeIO
	StoreCorruptBookkeeping      = store.StoreCorruptBookkeeping
	StoreBookkeepingIO           = store.StoreBookkeepingIO
)

const (
	InUseMountID            = store.InUseMountID
	InUseMountpointNotEmpty = store.InUseMountpointNotEmpty
	InUseUpper              = store.InUseUpper
	InUseImage              = store.InUseImage
	InUseImageForeignMount  = store.InUseImageForeignMount
)

const (
	PolicyInvalid         = store.PolicyInvalid
	PolicyHeldAtNever     = store.PolicyHeldAtNever
	PolicyUncached        = store.PolicyUncached
	PolicyMissingArtifact = store.PolicyMissingArtifact
	PolicyMissingBlob     = store.PolicyMissingBlob
)

const (
	GoneCollected    = store.GoneCollected
	GoneDamagedLocal = store.GoneDamagedLocal
)

const (
	ArtifactInvalidLayout        = store.ArtifactInvalidLayout
	ArtifactInvalidArchive       = store.ArtifactInvalidArchive
	ArtifactInvalidIndex         = store.ArtifactInvalidIndex
	ArtifactInvalidManifest      = store.ArtifactInvalidManifest
	ArtifactInvalidConfig        = store.ArtifactInvalidConfig
	ArtifactInvalidLayer         = store.ArtifactInvalidLayer
	ArtifactUnsupportedMediaType = store.ArtifactUnsupportedMediaType
	ArtifactNestedIndex          = store.ArtifactNestedIndex
	ArtifactMissingDigest        = store.ArtifactMissingDigest
	ArtifactDigestMismatch       = store.ArtifactDigestMismatch
	ArtifactDiffIDMismatch       = store.ArtifactDiffIDMismatch
	ArtifactSizeMismatch         = store.ArtifactSizeMismatch
	ArtifactSizeLimit            = store.ArtifactSizeLimit
	ArtifactSymlink              = store.ArtifactSymlink
	ArtifactPathTraversal        = store.ArtifactPathTraversal
	ArtifactDuplicateEntry       = store.ArtifactDuplicateEntry
	ArtifactDuplicatePlatform    = store.ArtifactDuplicatePlatform
)

const (
	LayerPathEscape = layer.LayerPathEscape
	LayerRootNotDir = layer.LayerRootNotDir
)

const (
	ExportUnsupportedType = export.ExportUnsupportedType
	ExportFIFOUnsupported = export.ExportFIFOUnsupported
	ExportCaseCollision   = export.ExportCaseCollision
	ExportCopy            = export.ExportCopy
)

const (
	UpperCorruptMarker       = upper.UpperCorruptMarker
	UpperCorruptRoot         = upper.UpperCorruptRoot
	UpperUnsupportedHostNode = upper.UpperUnsupportedHostNode
	UpperCorruptStandIn      = upper.UpperCorruptStandIn
	UpperCorruptXattr        = upper.UpperCorruptXattr
	UpperUnknownMachinery    = upper.UpperUnknownMachinery
	UpperReservedName        = upper.UpperReservedName
	UpperInvalidPath         = upper.UpperInvalidPath
	UpperReservedXattr       = upper.UpperReservedXattr
	UpperEmptyXattr          = upper.UpperEmptyXattr
	UpperInvalidStandIn      = upper.UpperInvalidStandIn
)

const (
	ProjInvalidViewParent       = projection.ProjInvalidViewParent
	ProjExtraDirEscape          = projection.ProjExtraDirEscape
	ProjExtraDirUnrepresentable = projection.ProjExtraDirUnrepresentable
	ProjExtraDirConflict        = projection.ProjExtraDirConflict
)

// ParseDigest parses and validates s as a canonical lowercase 64-nybble
// SHA-256 OCI content digest (`sha256:<hex>`).
func ParseDigest(s string) (Digest, error) {
	return oci.ParseDigest(s)
}

// SHA256Bytes returns the canonical SHA-256 Digest of b.
func SHA256Bytes(b []byte) Digest {
	return oci.SHA256Bytes(b)
}

// ParsePlatform parses `<os>/<arch>` or `<os>/<arch>/<variant>`,
// validating each segment with ValidPlatformToken.
func ParsePlatform(raw string) (Platform, error) {
	return oci.ParsePlatform(raw)
}

// FormatPlatform renders `<os>/<arch>` or `<os>/<arch>/<variant>`, or
// `""` when all three components are empty.
func FormatPlatform(osName, arch, variant string) string {
	return oci.FormatPlatform(osName, arch, variant)
}

// ValidPlatformToken reports whether s is a non-empty canonical OCI
// platform segment (`[a-z0-9_-]+`).
func ValidPlatformToken(s string) bool {
	return oci.ValidPlatformToken(s)
}

// ParseReference parses a strict explicit OCI tag or digest reference,
// normalizing mixed-case Docker Hub authorities and canonical
// digest-form ocifs.local references.
func ParseReference(raw string) (Reference, error) {
	return oci.ParseReference(raw)
}

// ParseRemoteReference parses a strict explicit OCI tag or digest
// reference, normalizing mixed-case Docker Hub authorities and refusing
// the reserved ocifs.local namespace.
func ParseRemoteReference(raw string) (Reference, error) {
	return oci.ParseRemoteReference(raw)
}

// ParseStoreReference parses a store image reference with Docker Hub
// and `:latest` defaulting, permitting canonical digest-form
// ocifs.local references while refusing local ports, trailing dots, and
// local tags.
func ParseStoreReference(raw string) (Reference, error) {
	return oci.ParseStoreReference(raw)
}

// ParseTag parses a strict explicit `<registry>/<repository>:<tag>`
// reference, normalizing mixed-case Docker Hub authorities and refusing
// digest references and the reserved ocifs.local namespace.
func ParseTag(raw string) (Reference, error) {
	return oci.ParseTag(raw)
}

// ParseDigestReference parses a strict explicit
// `<registry>/<repository>@<digest>` reference, normalizing mixed-case
// Docker Hub authorities and permitting canonical ocifs.local digest
// references while refusing ports or trailing dots on ocifs.local.
func ParseDigestReference(raw string) (Reference, error) {
	return oci.ParseDigestReference(raw)
}

// ParseRemoteDigestReference parses a strict explicit digest reference
// and refuses the reserved ocifs.local namespace.
func ParseRemoteDigestReference(raw string) (Reference, error) {
	return oci.ParseRemoteDigestReference(raw)
}

// ParseRepository parses a strict explicit `<registry>/<repository>`
// reference without a tag or digest, normalizing mixed-case Docker Hub
// authorities and refusing the reserved ocifs.local namespace.
func ParseRepository(raw string) (Reference, error) {
	return oci.ParseRepository(raw)
}

// IsLocalRegistry reports whether reg names the reserved ocifs.local
// namespace across case variants, optional ports, bracketed hosts,
// surrounding whitespace, and trailing DNS dots.
func IsLocalRegistry(reg string) bool {
	return oci.IsLocalRegistry(reg)
}
