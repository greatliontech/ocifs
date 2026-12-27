package upper

import (
	"strconv"
	"strings"

	"github.com/greatliontech/ocifs/internal/oci"
)

// Error is an immutable sentinel error returned by package upper.
type Error = oci.Error

const (
	// ErrNeedsStandIn reports an override the node kind cannot carry
	// natively (the kernel refuses user xattrs on symlinks, FIFOs, and
	// sockets). The caller converts the node first (ConvertToStandIn)
	// and retries.
	ErrNeedsStandIn Error = "upper: node kind cannot carry overrides; convert to a stand-in"

	// ErrCorruptUpper reports an impossible on-disk upper dialect state
	// (malformed override xattrs, unknown machinery xattrs, degenerate
	// markers, or invalid stand-ins).
	ErrCorruptUpper Error = "upper: corrupt upper dialect record"
)

// UpperErrorKind classifies an upper walker corruption finding or writer
// precondition refusal.
type UpperErrorKind uint8

const (
	// UpperCorruptMarker reports a degenerate whiteout or misplaced opaque marker.
	UpperCorruptMarker UpperErrorKind = iota
	// UpperCorruptRoot reports root machinery without an owner record or a non-directory root.
	UpperCorruptRoot
	// UpperUnsupportedHostNode reports an on-disk host node type the dialect never stores.
	UpperUnsupportedHostNode
	// UpperCorruptStandIn reports a malformed or non-empty stand-in node.
	UpperCorruptStandIn
	// UpperCorruptXattr reports a malformed fidelity-override xattr payload or empty escape name.
	UpperCorruptXattr
	// UpperUnknownMachinery reports an unrecognized xattr in the reserved user.ocifs.* namespace.
	UpperUnknownMachinery
	// UpperReservedName reports a writer path whose basename lies in the reserved .wh. marker namespace.
	UpperReservedName
	// UpperInvalidPath reports a writer path that is empty, absolute, or not a clean relative path.
	UpperInvalidPath
	// UpperReservedXattr reports a caller xattr operation targeting the reserved user.ocifs.* namespace.
	UpperReservedXattr
	// UpperEmptyXattr reports an empty extended-attribute name.
	UpperEmptyXattr
	// UpperInvalidStandIn reports an invalid stand-in kind, missing symlink target, or non-convertible host node.
	UpperInvalidStandIn
)

// String returns a stable symbolic name for k.
func (k UpperErrorKind) String() string {
	switch k {
	case UpperCorruptMarker:
		return "corrupt_marker"
	case UpperCorruptRoot:
		return "corrupt_root"
	case UpperUnsupportedHostNode:
		return "unsupported_host_node"
	case UpperCorruptStandIn:
		return "corrupt_stand_in"
	case UpperCorruptXattr:
		return "corrupt_xattr"
	case UpperUnknownMachinery:
		return "unknown_machinery"
	case UpperReservedName:
		return "reserved_name"
	case UpperInvalidPath:
		return "invalid_path"
	case UpperReservedXattr:
		return "reserved_xattr"
	case UpperEmptyXattr:
		return "empty_xattr"
	case UpperInvalidStandIn:
		return "invalid_stand_in"
	default:
		return "upper_error_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// UpperError reports a structured upper dialect corruption or writer
// contract refusal.
type UpperError struct {
	Kind   UpperErrorKind
	Path   string
	Attr   string
	Err    error
	detail string
}

// Error formats the upper failure deterministically from Kind, Path, Attr,
// detail, and Err.
func (e *UpperError) Error() string {
	if e == nil {
		return string(ErrCorruptUpper)
	}
	var b strings.Builder
	b.WriteString("upper: ")
	switch e.Kind {
	case UpperCorruptMarker:
		b.WriteString("corrupt dialect marker")
	case UpperCorruptRoot:
		b.WriteString("corrupt upper root record")
	case UpperUnsupportedHostNode:
		b.WriteString("unsupported host node type")
	case UpperCorruptStandIn:
		b.WriteString("corrupt stand-in record")
	case UpperCorruptXattr:
		b.WriteString("corrupt dialect xattr")
	case UpperUnknownMachinery:
		b.WriteString("unknown machinery xattr")
	case UpperReservedName:
		b.WriteString("name in reserved marker namespace")
	case UpperInvalidPath:
		b.WriteString("path is not a clean relative path")
	case UpperReservedXattr:
		b.WriteString("xattr in reserved machinery namespace")
	case UpperEmptyXattr:
		b.WriteString("empty xattr name")
	case UpperInvalidStandIn:
		b.WriteString("invalid stand-in request")
	default:
		b.WriteString(e.Kind.String())
	}
	if e.Path != "" {
		b.WriteString(": path ")
		b.WriteString(strconv.Quote(e.Path))
	}
	if e.Attr != "" {
		if e.Path == "" {
			b.WriteByte(':')
		}
		b.WriteString(" attr ")
		b.WriteString(strconv.Quote(e.Attr))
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

// Unwrap returns the underlying causal error, if any.
func (e *UpperError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is matches ErrCorruptUpper when Kind classifies an impossible on-disk
// upper dialect state.
func (e *UpperError) Is(target error) bool {
	if e == nil {
		return false
	}
	if target == ErrCorruptUpper {
		switch e.Kind {
		case UpperCorruptMarker,
			UpperCorruptRoot,
			UpperUnsupportedHostNode,
			UpperCorruptStandIn,
			UpperCorruptXattr,
			UpperUnknownMachinery:
			return true
		}
	}
	return false
}
