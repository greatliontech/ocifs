// Package oci defines the OCI domain value types, structured errors,
// archive-framing detectors, and go-containerregistry bridge conversions
// shared across ocifs packages without exposing third-party registry types
// on domain structs or methods.
package oci

import (
	"strconv"
	"strings"
)

// Error is an immutable sentinel error returned by ocifs domain operations.
type Error string

// Error implements error.
func (e Error) Error() string { return string(e) }

const (
	// ErrInvalidDigest reports a malformed or unsupported OCI content digest.
	ErrInvalidDigest Error = "ocifs: invalid digest"
	// ErrInvalidPlatform reports a malformed OCI platform string or token.
	ErrInvalidPlatform Error = "ocifs: invalid platform"
	// ErrPlatformMismatch reports that an image or index does not match a
	// requested platform, or matches multiple index entries ambiguously.
	ErrPlatformMismatch Error = "ocifs: platform mismatch"
	// ErrInvalidReference reports a malformed or disallowed OCI reference,
	// tag, digest reference, or repository name.
	ErrInvalidReference Error = "ocifs: invalid reference"
	// ErrLocalNamespace reports an invalid or disallowed use of the reserved
	// ocifs.local repository namespace.
	ErrLocalNamespace Error = "ocifs: invalid or reserved ocifs.local namespace"
	// ErrAuth reports an authentication configuration or credential helper failure.
	ErrAuth Error = "ocifs: authentication configuration failure"
)

// ReferenceErrorKind classifies a Reference or Digest parsing refusal.
type ReferenceErrorKind uint8

const (
	// RefInvalidSyntax reports a malformed OCI reference.
	RefInvalidSyntax ReferenceErrorKind = iota
	// RefInvalidDigest reports a malformed or unsupported OCI digest.
	RefInvalidDigest
	// RefInvalidTag reports a malformed or disallowed explicit tag reference.
	RefInvalidTag
	// RefInvalidRepository reports a malformed explicit repository name.
	RefInvalidRepository
	// RefLocalReserved reports a reference in the reserved ocifs.local
	// namespace passed to a remote-only operation.
	RefLocalReserved
	// RefLocalInvalidAuthority reports an ocifs.local authority carrying a
	// port, brackets, or trailing DNS dot.
	RefLocalInvalidAuthority
	// RefLocalTagUnsupported reports a tag-form reference under the
	// digest-only ocifs.local namespace.
	RefLocalTagUnsupported
)

// String returns a stable symbolic name for k.
func (k ReferenceErrorKind) String() string {
	switch k {
	case RefInvalidSyntax:
		return "invalid_syntax"
	case RefInvalidDigest:
		return "invalid_digest"
	case RefInvalidTag:
		return "invalid_tag"
	case RefInvalidRepository:
		return "invalid_repository"
	case RefLocalReserved:
		return "local_reserved"
	case RefLocalInvalidAuthority:
		return "local_invalid_authority"
	case RefLocalTagUnsupported:
		return "local_tag_unsupported"
	default:
		return "reference_error_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// ReferenceError reports a structured OCI reference, repository, tag, or
// digest validation failure.
type ReferenceError struct {
	Kind   ReferenceErrorKind
	Value  string
	detail string
}

// NewReferenceError constructs a ReferenceError with optional leaf parser detail.
func NewReferenceError(kind ReferenceErrorKind, value, detail string) *ReferenceError {
	return &ReferenceError{
		Kind:   kind,
		Value:  value,
		detail: detail,
	}
}

// Error formats the reference error deterministically from Kind and Value,
// appending leaf parser detail when present without shadowing typed fields.
func (e *ReferenceError) Error() string {
	if e == nil {
		return string(ErrInvalidReference)
	}
	var b strings.Builder
	switch e.Kind {
	case RefInvalidSyntax:
		b.WriteString("ocifs: invalid reference ")
		b.WriteString(strconv.Quote(e.Value))
	case RefInvalidDigest:
		b.WriteString("ocifs: invalid digest ")
		b.WriteString(strconv.Quote(e.Value))
	case RefInvalidTag:
		b.WriteString("ocifs: invalid tag reference ")
		b.WriteString(strconv.Quote(e.Value))
	case RefInvalidRepository:
		b.WriteString("ocifs: invalid repository ")
		b.WriteString(strconv.Quote(e.Value))
	case RefLocalReserved:
		b.WriteString("ocifs: reference ")
		b.WriteString(strconv.Quote(e.Value))
		b.WriteString(" uses reserved local namespace ")
		b.WriteString(LocalRegistry)
	case RefLocalInvalidAuthority:
		b.WriteString("ocifs: reference ")
		b.WriteString(strconv.Quote(e.Value))
		b.WriteString(" uses invalid ")
		b.WriteString(LocalRegistry)
		b.WriteString(" authority")
	case RefLocalTagUnsupported:
		b.WriteString("ocifs: reference ")
		b.WriteString(strconv.Quote(e.Value))
		b.WriteString(" uses tag form in digest-only ")
		b.WriteString(LocalRegistry)
		b.WriteString(" namespace")
	default:
		b.WriteString("ocifs: invalid reference (")
		b.WriteString(e.Kind.String())
		b.WriteString(") ")
		b.WriteString(strconv.Quote(e.Value))
	}
	if e.detail != "" {
		b.WriteString(": ")
		b.WriteString(e.detail)
	}
	return b.String()
}

// Is matches ErrInvalidReference for every non-nil ReferenceError,
// ErrInvalidDigest when Kind is RefInvalidDigest, and ErrLocalNamespace
// for reserved local-namespace violations.
func (e *ReferenceError) Is(target error) bool {
	if e == nil {
		return false
	}
	switch target {
	case ErrInvalidReference:
		return true
	case ErrInvalidDigest:
		return e.Kind == RefInvalidDigest
	case ErrLocalNamespace:
		return e.Kind == RefLocalReserved ||
			e.Kind == RefLocalInvalidAuthority ||
			e.Kind == RefLocalTagUnsupported
	default:
		return false
	}
}

// PlatformErrorKind classifies a platform parsing or selection failure.
type PlatformErrorKind uint8

const (
	// PlatformInvalid reports a syntactically invalid platform string or token.
	PlatformInvalid PlatformErrorKind = iota
	// PlatformNotFound reports that an image index has no manifest matching
	// the requested platform.
	PlatformNotFound
	// PlatformAmbiguous reports that an image index has multiple manifests
	// matching an under-specified requested platform.
	PlatformAmbiguous
	// PlatformMismatch reports that a direct image manifest's configuration
	// platform disagrees with an explicit platform request.
	PlatformMismatch
)

// String returns a stable symbolic name for k.
func (k PlatformErrorKind) String() string {
	switch k {
	case PlatformInvalid:
		return "invalid"
	case PlatformNotFound:
		return "not_found"
	case PlatformAmbiguous:
		return "ambiguous"
	case PlatformMismatch:
		return "mismatch"
	default:
		return "platform_error_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// PlatformError reports a structured platform validation or selection failure.
type PlatformError struct {
	Kind      PlatformErrorKind
	Digest    Digest
	Requested string
	Available []string
}

// Error formats the platform failure deterministically from Kind, Digest,
// Requested, and Available.
func (e *PlatformError) Error() string {
	if e == nil {
		return string(ErrInvalidPlatform)
	}
	var b strings.Builder
	switch e.Kind {
	case PlatformInvalid:
		b.WriteString("ocifs: invalid platform ")
		b.WriteString(strconv.Quote(e.Requested))
		if !e.Digest.IsZero() {
			b.WriteString(" for ")
			b.WriteString(e.Digest.String())
		}
		if len(e.Available) > 0 {
			b.WriteString(" (available: ")
			b.WriteString(strings.Join(e.Available, ", "))
			b.WriteByte(')')
		}
	case PlatformNotFound:
		b.WriteString("ocifs: no manifest for platform ")
		b.WriteString(strconv.Quote(e.Requested))
		if !e.Digest.IsZero() {
			b.WriteString(" in ")
			b.WriteString(e.Digest.String())
		}
		b.WriteString(" (available: ")
		if len(e.Available) > 0 {
			b.WriteString(strings.Join(e.Available, ", "))
		} else {
			b.WriteString("none")
		}
		b.WriteByte(')')
	case PlatformAmbiguous:
		b.WriteString("ocifs: ambiguous platform ")
		b.WriteString(strconv.Quote(e.Requested))
		if !e.Digest.IsZero() {
			b.WriteString(" in ")
			b.WriteString(e.Digest.String())
		}
		if len(e.Available) > 0 {
			b.WriteString(": matches ")
			b.WriteString(strings.Join(e.Available, ", "))
		}
	case PlatformMismatch:
		b.WriteString("ocifs: platform mismatch for ")
		b.WriteString(strconv.Quote(e.Requested))
		if !e.Digest.IsZero() {
			b.WriteString(" on ")
			b.WriteString(e.Digest.String())
		}
		if len(e.Available) > 0 {
			b.WriteString(" (have ")
			b.WriteString(strings.Join(e.Available, ", "))
			b.WriteByte(')')
		}
	default:
		b.WriteString("ocifs: platform error (")
		b.WriteString(e.Kind.String())
		b.WriteString(") for ")
		b.WriteString(strconv.Quote(e.Requested))
		if !e.Digest.IsZero() {
			b.WriteString(" on ")
			b.WriteString(e.Digest.String())
		}
		if len(e.Available) > 0 {
			b.WriteString(" (")
			b.WriteString(strings.Join(e.Available, ", "))
			b.WriteByte(')')
		}
	}
	return b.String()
}

// Is matches ErrInvalidPlatform when Kind is PlatformInvalid and
// ErrPlatformMismatch when Kind is PlatformNotFound, PlatformAmbiguous,
// or PlatformMismatch.
func (e *PlatformError) Is(target error) bool {
	if e == nil {
		return false
	}
	switch target {
	case ErrInvalidPlatform:
		return e.Kind == PlatformInvalid
	case ErrPlatformMismatch:
		return e.Kind == PlatformNotFound ||
			e.Kind == PlatformAmbiguous ||
			e.Kind == PlatformMismatch
	default:
		return false
	}
}
