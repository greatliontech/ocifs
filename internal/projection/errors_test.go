package projection

import (
	"errors"
	"testing"
)

func TestProjectionErrorFormatting(t *testing.T) {
	var nilPE *ProjectionError
	if nilPE.Error() != string(ErrInvalidExtraDir) || nilPE.Unwrap() != nil || nilPE.Is(ErrInvalidExtraDir) {
		t.Fatalf("nil ProjectionError behavior wrong: %q / %v / %v", nilPE.Error(), nilPE.Unwrap(), nilPE.Is(ErrInvalidExtraDir))
	}

	cases := []struct {
		err          *ProjectionError
		kindStr      string
		wantExtraDir bool
		wantNotDir   bool
		wantStr      string
	}{
		{
			err:          &ProjectionError{Kind: ProjInvalidViewParent, Path: "etc/hosts"},
			kindStr:      "invalid_view_parent",
			wantExtraDir: false,
			wantNotDir:   false,
			wantStr:      `projection: view entry "etc/hosts" has missing or non-directory parent`,
		},
		{
			err:          &ProjectionError{Kind: ProjExtraDirEscape, ExtraDir: "../boot", Path: "../boot"},
			kindStr:      "extra_dir_escape",
			wantExtraDir: true,
			wantNotDir:   false,
			wantStr:      `projection: extra directory "../boot" escapes the mount root`,
		},
		{
			err:          &ProjectionError{Kind: ProjExtraDirUnrepresentable, ExtraDir: "mnt/CON", Path: "CON", Err: ErrNotDir},
			kindStr:      "extra_dir_unrepresentable",
			wantExtraDir: true,
			wantNotDir:   true,
			wantStr:      `projection: extra directory "mnt/CON": "CON" is not representable on this platform: not a directory`,
		},
		{
			err:          &ProjectionError{Kind: ProjExtraDirConflict, ExtraDir: "etc/hosts/sub", Path: "etc/hosts", Err: ErrNotDir},
			kindStr:      "extra_dir_conflict",
			wantExtraDir: true,
			wantNotDir:   true,
			wantStr:      `projection: extra directory "etc/hosts/sub": "etc/hosts" exists as a non-directory in the view: not a directory`,
		},
		{
			err:          &ProjectionError{Kind: ProjectionErrorKind(99), Path: "x"},
			kindStr:      "projection_error_kind(99)",
			wantExtraDir: false,
			wantNotDir:   false,
			wantStr:      `projection: projection_error_kind(99): "x"`,
		},
	}

	for _, tc := range cases {
		if ks := tc.err.Kind.String(); ks != tc.kindStr {
			t.Fatalf("ProjectionErrorKind.String() = %q, want %q", ks, tc.kindStr)
		}
		if s := tc.err.Error(); s != tc.wantStr {
			t.Fatalf("ProjectionError.Error() = %q, want %q", s, tc.wantStr)
		}
		if got := errors.Is(tc.err, ErrInvalidExtraDir); got != tc.wantExtraDir {
			t.Fatalf("errors.Is(%v, ErrInvalidExtraDir) = %v, want %v", tc.err.Kind, got, tc.wantExtraDir)
		}
		if got := errors.Is(tc.err, ErrNotDir); got != tc.wantNotDir {
			t.Fatalf("errors.Is(%v, ErrNotDir) = %v, want %v", tc.err.Kind, got, tc.wantNotDir)
		}
		var eno Errno
		if got := errors.As(tc.err, &eno) && eno == ErrNotDir; got != tc.wantNotDir {
			t.Fatalf("errors.As(%v, &Errno) = %v, want %v", tc.err.Kind, got, tc.wantNotDir)
		}
	}
}

func TestErrnoFormatting(t *testing.T) {
	cases := []struct {
		err  Errno
		want string
	}{
		{ErrNotFound, "entry not found"},
		{ErrNotDir, "not a directory"},
		{ErrNotSupported, "not supported"},
		{ErrReadOnly, "read-only projection"},
		{ErrIO, "i/o error"},
		{ErrIdentityRange, "upper inode outside the representable identity range"},
		{ErrExists, "entry already exists"},
		{ErrNotEmpty, "directory not empty"},
		{ErrReserved, "name in the reserved namespace"},
		{ErrCrossDevice, "rename crosses the base boundary"},
		{ErrNoAttr, "no such attribute"},
		{ErrInvalid, "invalid argument"},
		{ErrIsDir, "is a directory"},
		{Errno(99), "unknown projection error"},
	}
	for _, tc := range cases {
		if got := tc.err.Error(); got != tc.want {
			t.Fatalf("Errno(%d).Error() = %q, want %q", int(tc.err), got, tc.want)
		}
	}
}
