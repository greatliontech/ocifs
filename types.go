package ocifs

import (
	"github.com/greatliontech/ocifs/internal/export"
	"github.com/greatliontech/ocifs/internal/layer"
	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/projection"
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

// Package-level sentinel errors classifying OCI domain, layer
// unification, upper dialect, and projection refusals.
const (
	ErrInvalidDigest    Error = oci.ErrInvalidDigest
	ErrInvalidPlatform  Error = oci.ErrInvalidPlatform
	ErrPlatformMismatch Error = oci.ErrPlatformMismatch
	ErrInvalidReference Error = oci.ErrInvalidReference
	ErrLocalNamespace   Error = oci.ErrLocalNamespace
	ErrAuth             Error = oci.ErrAuth
	ErrPathEscape       Error = layer.ErrPathEscape
	ErrCorruptUpper     Error = upper.ErrCorruptUpper
	ErrInvalidExtraDir  Error = projection.ErrInvalidExtraDir
)

// Structured domain error types and their closed classification kinds.
type (
	ReferenceError      = oci.ReferenceError
	ReferenceErrorKind  = oci.ReferenceErrorKind
	PlatformError       = oci.PlatformError
	PlatformErrorKind   = oci.PlatformErrorKind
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
