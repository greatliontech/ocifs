package upper

import (
	"errors"
	"testing"
)

const errUnderlyingCause Error = "underlying test cause"

func TestUpperErrorFormatting(t *testing.T) {
	var nilErr *UpperError
	if nilErr.Error() != string(ErrCorruptUpper) || nilErr.Unwrap() != nil || nilErr.Is(ErrCorruptUpper) {
		t.Fatalf("nil UpperError behavior wrong: %q / %v / %v", nilErr.Error(), nilErr.Unwrap(), nilErr.Is(ErrCorruptUpper))
	}

	cases := []struct {
		err         *UpperError
		kindStr     string
		wantCorrupt bool
		wantStr     string
	}{
		{
			err:         &UpperError{Kind: UpperCorruptMarker, Path: ".wh.", detail: "degenerate whiteout marker"},
			kindStr:     "corrupt_marker",
			wantCorrupt: true,
			wantStr:     `upper: corrupt dialect marker: path ".wh.": degenerate whiteout marker`,
		},
		{
			err:         &UpperError{Kind: UpperCorruptRoot, Path: ".", detail: "machinery without owner record"},
			kindStr:     "corrupt_root",
			wantCorrupt: true,
			wantStr:     `upper: corrupt upper root record: path ".": machinery without owner record`,
		},
		{
			err:         &UpperError{Kind: UpperUnsupportedHostNode, Path: "dev/sda", detail: "0o60000"},
			kindStr:     "unsupported_host_node",
			wantCorrupt: true,
			wantStr:     `upper: unsupported host node type: path "dev/sda": 0o60000`,
		},
		{
			err:         &UpperError{Kind: UpperCorruptStandIn, Path: "si", Attr: XattrKind, detail: `unknown stand-in kind "door"`},
			kindStr:     "corrupt_stand_in",
			wantCorrupt: true,
			wantStr:     `upper: corrupt stand-in record: path "si" attr "user.ocifs.kind": unknown stand-in kind "door"`,
		},
		{
			err:         &UpperError{Kind: UpperCorruptXattr, Path: "f", Attr: XattrOwner, detail: `malformed owner "root"`},
			kindStr:     "corrupt_xattr",
			wantCorrupt: true,
			wantStr:     `upper: corrupt dialect xattr: path "f" attr "user.ocifs.owner": malformed owner "root"`,
		},
		{
			err:         &UpperError{Kind: UpperUnknownMachinery, Path: "f", Attr: "user.ocifs.future"},
			kindStr:     "unknown_machinery",
			wantCorrupt: true,
			wantStr:     `upper: unknown machinery xattr: path "f" attr "user.ocifs.future"`,
		},
		{
			err:         &UpperError{Kind: UpperReservedName, Path: ".wh.x"},
			kindStr:     "reserved_name",
			wantCorrupt: false,
			wantStr:     `upper: name in reserved marker namespace: path ".wh.x"`,
		},
		{
			err:         &UpperError{Kind: UpperInvalidPath, Path: "../out"},
			kindStr:     "invalid_path",
			wantCorrupt: false,
			wantStr:     `upper: path is not a clean relative path: path "../out"`,
		},
		{
			err:         &UpperError{Kind: UpperReservedXattr, Attr: XattrMode},
			kindStr:     "reserved_xattr",
			wantCorrupt: false,
			wantStr:     `upper: xattr in reserved machinery namespace: attr "user.ocifs.mode"`,
		},
		{
			err:         &UpperError{Kind: UpperEmptyXattr, Path: "f"},
			kindStr:     "empty_xattr",
			wantCorrupt: false,
			wantStr:     `upper: empty xattr name: path "f"`,
		},
		{
			err:         &UpperError{Kind: UpperInvalidStandIn, Path: "ln", Err: errUnderlyingCause},
			kindStr:     "invalid_stand_in",
			wantCorrupt: false,
			wantStr:     `upper: invalid stand-in request: path "ln": underlying test cause`,
		},
		{
			err:         &UpperError{Kind: UpperErrorKind(99)},
			kindStr:     "upper_error_kind(99)",
			wantCorrupt: false,
			wantStr:     `upper: upper_error_kind(99)`,
		},
	}

	for _, tc := range cases {
		if got := tc.err.Kind.String(); got != tc.kindStr {
			t.Fatalf("Kind.String() = %q, want %q", got, tc.kindStr)
		}
		if got := tc.err.Error(); got != tc.wantStr {
			t.Fatalf("UpperError.Error() = %q, want %q", got, tc.wantStr)
		}
		if got := errors.Is(tc.err, ErrCorruptUpper); got != tc.wantCorrupt {
			t.Fatalf("errors.Is(%v, ErrCorruptUpper) = %v, want %v", tc.err.Kind, got, tc.wantCorrupt)
		}
		if errors.Is(tc.err, ErrNeedsStandIn) {
			t.Fatalf("UpperError unexpectedly matched ErrNeedsStandIn: %v", tc.err)
		}
		if tc.err.Err != nil && !errors.Is(tc.err, errUnderlyingCause) {
			t.Fatalf("UpperError Unwrap failed to match %v", errUnderlyingCause)
		}
	}
}
