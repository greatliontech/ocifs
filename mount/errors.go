package mount

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"

	"github.com/greatliontech/ocifs"
)

// Error is an immutable sentinel error returned by package mount.
type Error = ocifs.Error

const (
	// ErrNilStore refuses Mount or ReportOf calls given a nil or uninitialized OCIFS store.
	ErrNilStore Error = ocifs.ErrNilStore
	// ErrMultipleUppers refuses Mount calls specifying both WithUpperDir and WithNamedUpper.
	ErrMultipleUppers Error = ocifs.ErrMultipleUppers
	// ErrInvalidMountID refuses a mount identifier that is not a single printable path element.
	ErrInvalidMountID Error = ocifs.ErrInvalidMountID
	// ErrInvalidUpperName refuses a named upper whose name is not a single printable path element.
	ErrInvalidUpperName Error = ocifs.ErrInvalidUpperName
	// ErrCorruptBookkeeping reports a corrupt on-disk bookkeeping database or mount record row.
	ErrCorruptBookkeeping Error = ocifs.ErrCorruptBookkeeping
	// ErrInUse refuses mounting when the requested mount identifier, leftover mountpoint, or named upper is already in use.
	ErrInUse Error = ocifs.ErrInUse
	// ErrInvalidExtraDir refuses mounting when a configured extra directory escapes root, is unrepresentable, or conflicts with a non-directory entry.
	ErrInvalidExtraDir Error = ocifs.ErrInvalidExtraDir
	// ErrMountUnsupported refuses Mount on platforms without a projection backend.
	ErrMountUnsupported Error = "mount: mounting is not supported on this platform"
	// ErrWritableUnsupported refuses writable mounts on platforms whose backend serves read-only projections only.
	ErrWritableUnsupported Error = "mount: writable mounts are not supported on this platform"
)

// MountErrorKind classifies a mount setup or backend command execution
// failure.
type MountErrorKind uint8

const (
	// MountUpperNotDir reports a caller-supplied WithUpperDir path that is not a directory.
	MountUpperNotDir MountErrorKind = iota
	// MountBackendExec reports a platform mount/umount subprocess execution failure.
	MountBackendExec
)

// String returns a stable symbolic name for k.
func (k MountErrorKind) String() string {
	switch k {
	case MountUpperNotDir:
		return "upper_not_dir"
	case MountBackendExec:
		return "backend_exec"
	default:
		return "mount_error_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// MountError reports a structured mount directory precondition or platform
// mount/umount execution failure.
type MountError struct {
	Kind   MountErrorKind
	Op     string
	Path   string
	Err    error
	detail string
}

// Error formats the mount failure deterministically from Kind, Op, Path,
// detail, and Err.
func (e *MountError) Error() string {
	if e == nil {
		return "mount: operation failed"
	}
	var b strings.Builder
	b.WriteString("mount")
	if e.Op != "" {
		b.WriteByte(' ')
		b.WriteString(e.Op)
	}
	b.WriteString(": ")
	switch e.Kind {
	case MountUpperNotDir:
		b.WriteString("upper path ")
		b.WriteString(strconv.Quote(e.Path))
		b.WriteString(" is not a directory")
	case MountBackendExec:
		b.WriteString("backend command failed")
		if e.Path != "" {
			b.WriteString(" for ")
			b.WriteString(strconv.Quote(e.Path))
		}
	default:
		b.WriteString(e.Kind.String())
		if e.Path != "" {
			b.WriteString(" ")
			b.WriteString(strconv.Quote(e.Path))
		}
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

// Unwrap returns the underlying OS or exec cause, if any.
func (e *MountError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func extractMountOSExecCause(err error) error {
	var pe *os.PathError
	if errors.As(err, &pe) {
		return pe
	}
	var le *os.LinkError
	if errors.As(err, &le) {
		return le
	}
	var se *os.SyscallError
	if errors.As(err, &se) {
		return se
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee
	}
	var xe *exec.Error
	if errors.As(err, &xe) {
		return xe
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno
	}
	return nil
}

func wrapMountBackendErr(op, path string, err error) error {
	if err == nil {
		return nil
	}
	var me *MountError
	if errors.As(err, &me) {
		return me
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if _, ok := err.(Error); ok {
		return &MountError{Kind: MountBackendExec, Op: op, Path: path, Err: err}
	}
	if cause := extractMountOSExecCause(err); cause != nil {
		return &MountError{Kind: MountBackendExec, Op: op, Path: path, Err: cause}
	}
	return &MountError{
		Kind:   MountBackendExec,
		Op:     op,
		Path:   path,
		detail: strings.TrimSpace(err.Error()),
	}
}
