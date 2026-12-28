package projection

import (
	"strconv"
	"strings"

	"github.com/greatliontech/ocifs/internal/oci"
)

// Error is an immutable sentinel error returned by package projection.
type Error = oci.Error

// ErrInvalidExtraDir reports an invalid or conflicting extra-directory
// configuration passed to projection.New.
const ErrInvalidExtraDir oci.Error = "projection: invalid extra directory"

// ProjectionErrorKind classifies a projection construction refusal.
type ProjectionErrorKind uint8

const (
	// ProjInvalidViewParent reports a unified view entry whose parent is
	// missing from the view or is not a directory.
	ProjInvalidViewParent ProjectionErrorKind = iota
	// ProjExtraDirEscape reports a configured extra directory that is
	// absolute or escapes the mount root.
	ProjExtraDirEscape
	// ProjExtraDirUnrepresentable reports an extra directory containing a
	// path segment the backend platform cannot represent.
	ProjExtraDirUnrepresentable
	// ProjExtraDirConflict reports an extra directory that collides with a
	// non-directory entry in the unified view.
	ProjExtraDirConflict
)

// String returns a stable symbolic name for k.
func (k ProjectionErrorKind) String() string {
	switch k {
	case ProjInvalidViewParent:
		return "invalid_view_parent"
	case ProjExtraDirEscape:
		return "extra_dir_escape"
	case ProjExtraDirUnrepresentable:
		return "extra_dir_unrepresentable"
	case ProjExtraDirConflict:
		return "extra_dir_conflict"
	default:
		return "projection_error_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// ProjectionError reports a structured projection construction refusal.
type ProjectionError struct {
	Kind     ProjectionErrorKind
	ExtraDir string
	Path     string
	Err      error
}

// Error formats the projection refusal deterministically from Kind,
// ExtraDir, Path, and Err.
func (e *ProjectionError) Error() string {
	if e == nil {
		return string(ErrInvalidExtraDir)
	}
	var b strings.Builder
	switch e.Kind {
	case ProjInvalidViewParent:
		b.WriteString("projection: view entry ")
		b.WriteString(strconv.Quote(e.Path))
		b.WriteString(" has missing or non-directory parent")
	case ProjExtraDirEscape:
		b.WriteString("projection: extra directory ")
		b.WriteString(strconv.Quote(e.ExtraDir))
		b.WriteString(" escapes the mount root")
	case ProjExtraDirUnrepresentable:
		b.WriteString("projection: extra directory ")
		b.WriteString(strconv.Quote(e.ExtraDir))
		b.WriteString(": ")
		b.WriteString(strconv.Quote(e.Path))
		b.WriteString(" is not representable on this platform")
	case ProjExtraDirConflict:
		b.WriteString("projection: extra directory ")
		b.WriteString(strconv.Quote(e.ExtraDir))
		b.WriteString(": ")
		b.WriteString(strconv.Quote(e.Path))
		b.WriteString(" exists as a non-directory in the view")
	default:
		b.WriteString("projection: ")
		b.WriteString(e.Kind.String())
		if e.Path != "" {
			b.WriteString(": ")
			b.WriteString(strconv.Quote(e.Path))
		}
	}
	if e.Err != nil {
		b.WriteString(": ")
		b.WriteString(e.Err.Error())
	}
	return b.String()
}

// Unwrap returns the underlying causal error, if any.
func (e *ProjectionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is matches ErrInvalidExtraDir for extra-directory configuration refusals.
func (e *ProjectionError) Is(target error) bool {
	if e == nil {
		return false
	}
	if target == ErrInvalidExtraDir {
		switch e.Kind {
		case ProjExtraDirEscape,
			ProjExtraDirUnrepresentable,
			ProjExtraDirConflict:
			return true
		}
	}
	return false
}

// Errno is the kernel's symbolic error space: the small set of
// failure meanings every backend maps onto its own vocabulary
// (syscall errno on FUSE, fskit.Errno on FSKit, HRESULT on ProjFS),
// so one kernel condition surfaces consistently on every platform.
type Errno int

const (
	// ErrNotFound: the addressed entry is not presented.
	ErrNotFound Errno = iota + 1
	// ErrNotDir: a directory operation addressed a non-directory.
	ErrNotDir
	// ErrNotSupported: the operation is outside the backend's
	// declared capabilities.
	ErrNotSupported
	// ErrReadOnly: a mutation was attempted against a read-only
	// projection (REQ-proj-ro).
	ErrReadOnly
	// ErrIO: content or state could not be read.
	ErrIO
	// ErrIdentityRange: an upper inode number lies at or above the
	// upper-born partition base and cannot be represented without
	// aliasing (REQ-proj-identity's derivation envelope).
	ErrIdentityRange
	// ErrExists: the target name is already presented.
	ErrExists
	// ErrNotEmpty: the merged directory presents content.
	ErrNotEmpty
	// ErrReserved: the name lies in the dialect's reserved namespace
	// (REQ-writable-reserved).
	ErrReserved
	// ErrCrossDevice: the rename needs userspace fallback — the
	// source directory holds base-visible content
	// (REQ-writable-rename's EXDEV rule).
	ErrCrossDevice
	// ErrNoAttr: the requested extended attribute is not present.
	ErrNoAttr
	// ErrInvalid: the operation's arguments are invalid (rename into
	// the source's own subtree, xattr flag misuse).
	ErrInvalid
	// ErrIsDir: a non-directory operation addressed a directory.
	ErrIsDir
)

func (e Errno) Error() string {
	switch e {
	case ErrNotFound:
		return "entry not found"
	case ErrNotDir:
		return "not a directory"
	case ErrNotSupported:
		return "not supported"
	case ErrReadOnly:
		return "read-only projection"
	case ErrIO:
		return "i/o error"
	case ErrIdentityRange:
		return "upper inode outside the representable identity range"
	case ErrExists:
		return "entry already exists"
	case ErrNotEmpty:
		return "directory not empty"
	case ErrReserved:
		return "name in the reserved namespace"
	case ErrCrossDevice:
		return "rename crosses the base boundary"
	case ErrNoAttr:
		return "no such attribute"
	case ErrInvalid:
		return "invalid argument"
	case ErrIsDir:
		return "is a directory"
	default:
		return "unknown projection error"
	}
}
