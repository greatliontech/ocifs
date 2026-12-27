package oci

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// Digest is a comparable OCI content digest (`<algorithm>:<hex>`).
type Digest struct {
	Algorithm string
	Hex       string
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
		if !isHex {
			return false
		}
	}
	return true
}

// ParseDigest parses and validates s as a canonical lowercase 64-nybble
// SHA-256 OCI content digest (`sha256:<hex>`).
func ParseDigest(s string) (Digest, error) {
	hexPart, ok := strings.CutPrefix(s, "sha256:")
	if !ok || !isLowerHex64(hexPart) {
		return Digest{}, NewReferenceError(RefInvalidDigest, s, "")
	}
	return Digest{Algorithm: "sha256", Hex: hexPart}, nil
}

// SHA256Bytes returns the canonical SHA-256 Digest of b.
func SHA256Bytes(b []byte) Digest {
	sum := sha256.Sum256(b)
	return Digest{
		Algorithm: "sha256",
		Hex:       hex.EncodeToString(sum[:]),
	}
}

// IsZero reports whether d is the zero Digest.
func (d Digest) IsZero() bool {
	return d == (Digest{})
}

// Valid reports whether d is a canonical lowercase 64-nybble SHA-256 digest.
func (d Digest) Valid() bool {
	return d.Algorithm == "sha256" && isLowerHex64(d.Hex)
}

// String renders `<algorithm>:<hex>`, or `""` for the zero Digest.
func (d Digest) String() string {
	if d.IsZero() {
		return ""
	}
	return d.Algorithm + ":" + d.Hex
}

// MarshalText implements encoding.TextMarshaler, requiring a valid
// non-zero SHA-256 digest.
func (d Digest) MarshalText() ([]byte, error) {
	if !d.Valid() {
		return nil, NewReferenceError(RefInvalidDigest, d.String(), "")
	}
	return []byte(d.String()), nil
}

// UnmarshalText implements encoding.TextUnmarshaler, requiring a valid
// non-zero SHA-256 digest.
func (d *Digest) UnmarshalText(text []byte) error {
	if d == nil {
		return NewReferenceError(RefInvalidDigest, string(text), "nil Digest receiver")
	}
	parsed, err := ParseDigest(string(text))
	if err != nil {
		return err
	}
	*d = parsed
	return nil
}
