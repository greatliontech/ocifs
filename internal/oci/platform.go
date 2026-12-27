package oci

import "strings"

// Platform identifies an OCI target operating system, CPU architecture,
// optional CPU variant, and optional OS version. Platform is comparable
// and usable as a Go map key.
type Platform struct {
	OS           string
	Architecture string
	Variant      string
	OSVersion    string
}

// ValidPlatformToken reports whether s is a non-empty canonical OCI
// platform segment (`[a-z0-9_-]+`).
func ValidPlatformToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if !isLower && !isDigit && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// FormatPlatform renders `<os>/<arch>` or `<os>/<arch>/<variant>`, or
// `""` when all three components are empty.
func FormatPlatform(osName, arch, variant string) string {
	if osName == "" && arch == "" && variant == "" {
		return ""
	}
	if variant != "" {
		return osName + "/" + arch + "/" + variant
	}
	return osName + "/" + arch
}

// ParsePlatform parses `<os>/<arch>` or `<os>/<arch>/<variant>`,
// validating each segment with ValidPlatformToken.
func ParsePlatform(raw string) (Platform, error) {
	osName, rest, ok := strings.Cut(raw, "/")
	if !ok {
		return Platform{}, &PlatformError{Kind: PlatformInvalid, Requested: raw}
	}
	arch, variant, hasVariant := strings.Cut(rest, "/")
	if hasVariant && (variant == "" || strings.Contains(variant, "/")) {
		return Platform{}, &PlatformError{Kind: PlatformInvalid, Requested: raw}
	}
	if !ValidPlatformToken(osName) || !ValidPlatformToken(arch) || (variant != "" && !ValidPlatformToken(variant)) {
		return Platform{}, &PlatformError{Kind: PlatformInvalid, Requested: raw}
	}
	return Platform{
		OS:           osName,
		Architecture: arch,
		Variant:      variant,
	}, nil
}

// IsZero reports whether p is the zero Platform.
func (p Platform) IsZero() bool {
	return p == (Platform{})
}

// Equals reports whether p and other have identical OS, Architecture,
// Variant, and OSVersion fields.
func (p Platform) Equals(other Platform) bool {
	return p == other
}

// String renders `<os>/<arch>[/<variant>][:<os.version>]`, or `""` when p
// is the zero Platform.
func (p Platform) String() string {
	base := FormatPlatform(p.OS, p.Architecture, p.Variant)
	if p.OSVersion != "" {
		return base + ":" + p.OSVersion
	}
	return base
}

// MarshalText implements encoding.TextMarshaler for lossless text
// representation, refusing zero platforms and platforms carrying OSVersion
// (which `<os>/<arch>[/<variant>]` cannot represent).
func (p Platform) MarshalText() ([]byte, error) {
	if p.OSVersion != "" || !ValidPlatformToken(p.OS) || !ValidPlatformToken(p.Architecture) || (p.Variant != "" && !ValidPlatformToken(p.Variant)) {
		return nil, &PlatformError{Kind: PlatformInvalid, Requested: p.String()}
	}
	return []byte(FormatPlatform(p.OS, p.Architecture, p.Variant)), nil
}

// UnmarshalText implements encoding.TextUnmarshaler, requiring a valid
// non-zero `<os>/<arch>[/<variant>]` platform string.
func (p *Platform) UnmarshalText(text []byte) error {
	if p == nil {
		return &PlatformError{Kind: PlatformInvalid, Requested: string(text)}
	}
	parsed, err := ParsePlatform(string(text))
	if err != nil {
		return err
	}
	*p = parsed
	return nil
}
