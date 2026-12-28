package ocifs

import (
	"strconv"
	"strings"
)

const errAuthOutputLimit Error = "auth helper output limit exceeded"

// AuthErrorKind classifies an authentication configuration or credential
// helper failure.
type AuthErrorKind uint8

const (
	// AuthConfigTooLarge reports a Docker/Podman config file or DOCKER_AUTH_CONFIG payload exceeding MaxAuthConfigBytes.
	AuthConfigTooLarge AuthErrorKind = iota
	// AuthConfigParse reports an unreadable or invalid JSON Docker/Podman config payload.
	AuthConfigParse
	// AuthInvalidBase64 reports a malformed base64 auth entry or missing username:password separator.
	AuthInvalidBase64
	// AuthInvalidHelperName reports a credential helper name containing path separators, drive colons, NUL bytes, or dot segments.
	AuthInvalidHelperName
	// AuthHelperExec reports a credential helper lookup, execution, or context failure.
	AuthHelperExec
	// AuthHelperOutputTooLarge reports credential helper stdout exceeding MaxAuthHelperBytes.
	AuthHelperOutputTooLarge
	// AuthHelperOutputParse reports invalid JSON stdout from a credential helper.
	AuthHelperOutputParse
)

// String returns a stable symbolic name for k.
func (k AuthErrorKind) String() string {
	switch k {
	case AuthConfigTooLarge:
		return "config_too_large"
	case AuthConfigParse:
		return "config_parse"
	case AuthInvalidBase64:
		return "invalid_base64"
	case AuthInvalidHelperName:
		return "invalid_helper_name"
	case AuthHelperExec:
		return "helper_exec"
	case AuthHelperOutputTooLarge:
		return "helper_output_too_large"
	case AuthHelperOutputParse:
		return "helper_output_parse"
	default:
		return "auth_error_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// AuthError reports a structured credential configuration or credential
// helper failure.
type AuthError struct {
	Kind   AuthErrorKind
	Source string
	Err    error
	detail string
}

// Error formats the authentication failure deterministically from Kind,
// Source, detail, and Err.
func (e *AuthError) Error() string {
	if e == nil {
		return string(ErrAuth)
	}
	var b strings.Builder
	b.WriteString("ocifs: auth ")
	switch e.Kind {
	case AuthConfigTooLarge:
		b.WriteString("config exceeds ")
		b.WriteString(strconv.Itoa(MaxAuthConfigBytes))
		b.WriteString(" bytes")
	case AuthConfigParse:
		b.WriteString("parsing config")
	case AuthInvalidBase64:
		b.WriteString("invalid base64 auth entry")
	case AuthInvalidHelperName:
		b.WriteString("invalid credential helper name")
	case AuthHelperExec:
		b.WriteString("credential helper execution failed")
	case AuthHelperOutputTooLarge:
		b.WriteString("credential helper output exceeds ")
		b.WriteString(strconv.Itoa(MaxAuthHelperBytes))
		b.WriteString(" bytes")
	case AuthHelperOutputParse:
		b.WriteString("parsing credential helper output")
	default:
		b.WriteString(e.Kind.String())
	}
	if e.Source != "" {
		b.WriteString(": ")
		b.WriteString(strconv.Quote(e.Source))
	}
	if e.Err != nil {
		b.WriteString(": ")
		b.WriteString(e.Err.Error())
	}
	if e.detail != "" {
		b.WriteString(": ")
		b.WriteString(e.detail)
	}
	return b.String()
}

// Unwrap returns the underlying OS, exec, or context cause, if any.
func (e *AuthError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is matches ErrAuth for every non-nil AuthError.
func (e *AuthError) Is(target error) bool {
	return e != nil && target == ErrAuth
}

// TagTakenError reports that pushing to Reference without PushWithForce was
// refused because Reference already resolves to Existing rather than Incoming.
type TagTakenError struct {
	Reference string
	Existing  Digest
	Incoming  Digest
}

// Error formats the tag collision deterministically from Reference,
// Existing, and Incoming.
func (e *TagTakenError) Error() string {
	if e == nil {
		return string(ErrTagTaken)
	}
	var b strings.Builder
	b.WriteString("ocifs: push ")
	b.WriteString(strconv.Quote(e.Reference))
	b.WriteString(" holds ")
	b.WriteString(e.Existing.String())
	b.WriteString(", incoming index is ")
	b.WriteString(e.Incoming.String())
	return b.String()
}

// Is matches ErrTagTaken for every non-nil TagTakenError.
func (e *TagTakenError) Is(target error) bool {
	return e != nil && target == ErrTagTaken
}

// CarrierErrorKind classifies a rejected OCI signature carrier.
type CarrierErrorKind uint8

const (
	// CarrierInvalidReferrerDigest reports a referrer descriptor carrying an empty or invalid digest.
	CarrierInvalidReferrerDigest CarrierErrorKind = iota
	// CarrierUnexpectedIndex reports a carrier manifest with an image-index media type.
	CarrierUnexpectedIndex
	// CarrierCorruptManifest reports a carrier manifest failing digest verification or JSON parsing.
	CarrierCorruptManifest
	// CarrierMissingConfig reports a carrier manifest with a zero config digest.
	CarrierMissingConfig
	// CarrierLayerCount reports a carrier manifest whose layer count violates the carrier format.
	CarrierLayerCount
	// CarrierSizeOutOfBounds reports a carrier layer whose declared or read byte size lies outside [0, MaxCarrierBytes].
	CarrierSizeOutOfBounds
	// CarrierInvalidLayerDigest reports a carrier layer descriptor carrying an empty or invalid digest.
	CarrierInvalidLayerDigest
	// CarrierMissingLayerBlob reports a carrier manifest whose referenced layer blob returned not-found.
	CarrierMissingLayerBlob
	// CarrierCorruptLayerBlob reports a carrier layer blob failing wire size or digest verification.
	CarrierCorruptLayerBlob
)

// String returns a stable symbolic name for k.
func (k CarrierErrorKind) String() string {
	switch k {
	case CarrierInvalidReferrerDigest:
		return "invalid_referrer_digest"
	case CarrierUnexpectedIndex:
		return "unexpected_index"
	case CarrierCorruptManifest:
		return "corrupt_manifest"
	case CarrierMissingConfig:
		return "missing_config"
	case CarrierLayerCount:
		return "layer_count"
	case CarrierSizeOutOfBounds:
		return "size_out_of_bounds"
	case CarrierInvalidLayerDigest:
		return "invalid_layer_digest"
	case CarrierMissingLayerBlob:
		return "missing_layer_blob"
	case CarrierCorruptLayerBlob:
		return "corrupt_layer_blob"
	default:
		return "carrier_error_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// CarrierError reports a malformed or oversized signature carrier rejected
// during DiscoverCarriers without halting iteration over later carriers.
type CarrierError struct {
	Kind   CarrierErrorKind
	Where  string
	Size   int64
	detail string
}

// Error formats the rejected carrier deterministically from Kind, Where,
// Size, and detail.
func (e *CarrierError) Error() string {
	if e == nil {
		return string(ErrRejectedCarrier)
	}
	var b strings.Builder
	b.WriteString("ocifs: carrier")
	if e.Where != "" {
		b.WriteByte(' ')
		b.WriteString(e.Where)
	}
	b.WriteString(": ")
	switch e.Kind {
	case CarrierInvalidReferrerDigest:
		b.WriteString("invalid referrer digest")
	case CarrierUnexpectedIndex:
		b.WriteString("unexpected index media type")
	case CarrierCorruptManifest:
		b.WriteString("corrupt carrier manifest")
	case CarrierMissingConfig:
		b.WriteString("carrier manifest missing config descriptor")
	case CarrierLayerCount:
		b.WriteString("invalid carrier layer count")
	case CarrierSizeOutOfBounds:
		b.WriteString("carrier size ")
		b.WriteString(strconv.FormatInt(e.Size, 10))
		b.WriteString(" out of bounds [0, ")
		b.WriteString(strconv.Itoa(MaxCarrierBytes))
		b.WriteByte(']')
	case CarrierInvalidLayerDigest:
		b.WriteString("invalid carrier layer digest")
	case CarrierMissingLayerBlob:
		b.WriteString("missing carrier layer blob")
	case CarrierCorruptLayerBlob:
		b.WriteString("corrupt carrier layer blob")
	default:
		b.WriteString(e.Kind.String())
	}
	if e.detail != "" {
		b.WriteString(": ")
		b.WriteString(e.detail)
	}
	return b.String()
}

// Is matches ErrRejectedCarrier for every non-nil CarrierError.
func (e *CarrierError) Is(target error) bool {
	return e != nil && target == ErrRejectedCarrier
}

// BuildErrorKind classifies a BuildIndex specification or operational
// failure.
type BuildErrorKind uint8

const (
	// BuildInvalidCompression reports an unsupported Compression value on BuildSpec.
	BuildInvalidCompression BuildErrorKind = iota
	// BuildEmptyPlatforms reports a BuildSpec with zero target platforms.
	BuildEmptyPlatforms
	// BuildInvalidPlatform reports a BuildSpec.Platforms key with invalid OS/Architecture/Variant tokens or non-empty OSVersion.
	BuildInvalidPlatform
	// BuildInvalidConfig reports an invalid ImageConfig or index annotation map in BuildSpec.
	BuildInvalidConfig
	// BuildInvalidBaseSpec reports mutually exclusive Base.Ref/Base.Index, a nil Base.Index, or a non-digest/local Base.Ref.
	BuildInvalidBaseSpec
	// BuildInvalidLayerSpec reports an empty layer Dir, negative UID/GID, invalid executable/override path syntax, duplicate override path, or unsupported override mode bits.
	BuildInvalidLayerSpec
	// BuildBaseFetch reports a remote registry failure while fetching Base.Ref.
	BuildBaseFetch
	// BuildBasePlatformMismatch reports a base image or index that does not uniquely match the target platform or produces duplicate resolved platform entries.
	BuildBasePlatformMismatch
	// BuildBaseArtifactInvalid reports a base image or index with malformed manifest/config descriptors, nested index entries, or invalid variant tokens.
	BuildBaseArtifactInvalid
	// BuildLayerWalk reports an operational host filesystem failure, special file, non-directory layer root, or concurrent file mutation during layer packaging.
	BuildLayerWalk
	// BuildSymlink reports a symbolic link violating ForbidSymlinks, escaping container root, or targeted by a permission-mode override.
	BuildSymlink
	// BuildCaseCollision reports case-colliding entry paths in a layer directory when AllowCaseCollisions is false.
	BuildCaseCollision
	// BuildMissingRequiredPath reports a required entrypoint, required executable, or EntryOverride path absent from the packaged layer tree.
	BuildMissingRequiredPath
)

// String returns a stable symbolic name for k.
func (k BuildErrorKind) String() string {
	switch k {
	case BuildInvalidCompression:
		return "invalid_compression"
	case BuildEmptyPlatforms:
		return "empty_platforms"
	case BuildInvalidPlatform:
		return "invalid_platform"
	case BuildInvalidConfig:
		return "invalid_config"
	case BuildInvalidBaseSpec:
		return "invalid_base_spec"
	case BuildInvalidLayerSpec:
		return "invalid_layer_spec"
	case BuildBaseFetch:
		return "base_fetch"
	case BuildBasePlatformMismatch:
		return "base_platform_mismatch"
	case BuildBaseArtifactInvalid:
		return "base_artifact_invalid"
	case BuildLayerWalk:
		return "layer_walk"
	case BuildSymlink:
		return "symlink"
	case BuildCaseCollision:
		return "case_collision"
	case BuildMissingRequiredPath:
		return "missing_required_path"
	default:
		return "build_error_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// BuildError reports a structured BuildIndex validation or packaging
// failure. LayerIndex is -1 when the failure is not scoped to a single
// LayerSource entry.
type BuildError struct {
	Kind       BuildErrorKind
	Platform   Platform
	LayerIndex int
	Path       string
	Err        error
	detail     string
}

// Error formats the build failure deterministically from Kind, Platform,
// LayerIndex, Path, detail, and Err.
func (e *BuildError) Error() string {
	if e == nil {
		return string(ErrBuildSpec)
	}
	var b strings.Builder
	b.WriteString("ocifs: build")
	if !e.Platform.IsZero() {
		b.WriteString(" platform ")
		b.WriteString(strconv.Quote(e.Platform.String()))
	}
	if e.LayerIndex >= 0 {
		b.WriteString(" layer ")
		b.WriteString(strconv.Itoa(e.LayerIndex))
	}
	b.WriteString(": ")
	switch e.Kind {
	case BuildInvalidCompression:
		b.WriteString("unsupported compression")
	case BuildEmptyPlatforms:
		b.WriteString("at least one platform is required")
	case BuildInvalidPlatform:
		b.WriteString("invalid platform")
	case BuildInvalidConfig:
		b.WriteString("invalid image config")
	case BuildInvalidBaseSpec:
		b.WriteString("invalid base specification")
	case BuildInvalidLayerSpec:
		b.WriteString("invalid layer specification")
	case BuildBaseFetch:
		b.WriteString("fetching remote base")
	case BuildBasePlatformMismatch:
		b.WriteString("base platform mismatch")
	case BuildBaseArtifactInvalid:
		b.WriteString("invalid base artifact")
	case BuildLayerWalk:
		b.WriteString("packaging layer directory")
	case BuildSymlink:
		b.WriteString("invalid or disallowed symbolic link")
	case BuildCaseCollision:
		b.WriteString("case-colliding layer paths")
	case BuildMissingRequiredPath:
		b.WriteString("required path not found in layer")
	default:
		b.WriteString(e.Kind.String())
	}
	if e.Path != "" {
		b.WriteString(": path ")
		b.WriteString(strconv.Quote(e.Path))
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
func (e *BuildError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is matches ErrBuildSpec strictly for BuildSpec schema, configuration,
// platform, compression, base-spec, and layer-spec validation kinds (never
// for operational filesystem, symlink, case-collision, missing-file, or
// remote-base-fetch failures), and additionally matches
// ErrInvalidCompression when Kind is BuildInvalidCompression.
func (e *BuildError) Is(target error) bool {
	if e == nil {
		return false
	}
	switch target {
	case ErrInvalidCompression:
		return e.Kind == BuildInvalidCompression
	case ErrBuildSpec:
		switch e.Kind {
		case BuildInvalidCompression,
			BuildEmptyPlatforms,
			BuildInvalidPlatform,
			BuildInvalidConfig,
			BuildInvalidBaseSpec,
			BuildInvalidLayerSpec:
			return true
		}
	}
	return false
}
