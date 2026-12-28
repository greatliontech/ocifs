package export

import (
	"errors"
	"strings"
	"testing"

	"github.com/greatliontech/ocifs/internal/oci"
)

const errExportTestCause Error = "underlying export cause"

func TestExportErrorTypesFormatting(t *testing.T) {
	want := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("a", 64)}
	got := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("b", 64)}

	// IntegrityError: nil, zero Actual (invalid digest), non-zero Actual (SHA-256 mismatch).
	var nilIE *IntegrityError
	if nilIE.Error() != string(ErrIntegrity) || nilIE.Is(ErrIntegrity) {
		t.Fatalf("nil IntegrityError behavior wrong: %q / %v", nilIE.Error(), nilIE.Is(ErrIntegrity))
	}
	badDigIE := &IntegrityError{Digest: oci.Digest{Algorithm: "md5", Hex: "1234"}, Path: "/cas/md5/1234"}
	if s := badDigIE.Error(); s != `ocifs: integrity check failed for "md5:1234" (/cas/md5/1234): missing or unsupported sha256 digest` {
		t.Fatalf("IntegrityError(zero Actual).Error() = %q", s)
	}
	mismatchIE := &IntegrityError{Digest: want, Actual: got, Path: "/cas/sha256/aaa"}
	wantMismatch := "ocifs: integrity check failed for " + want.String() + " (/cas/sha256/aaa): got " + got.String() + ", want " + want.String()
	if s := mismatchIE.Error(); s != wantMismatch {
		t.Fatalf("IntegrityError(mismatch).Error() = %q, want %q", s, wantMismatch)
	}
	if !errors.Is(mismatchIE, ErrIntegrity) || errors.Is(mismatchIE, ErrDirtyExport) {
		t.Fatalf("IntegrityError.Is unexpected match")
	}

	// ExportError across all kinds.
	var nilEE *ExportError
	if nilEE.Error() != "export: materialization failure" || nilEE.Unwrap() != nil {
		t.Fatalf("nil ExportError behavior wrong: %q / %v", nilEE.Error(), nilEE.Unwrap())
	}
	exportCases := []struct {
		err     *ExportError
		kindStr string
		wantStr string
	}{
		{
			err:     &ExportError{Kind: ExportUnsupportedType, Path: "dev/sock", Typeflag: 'S'},
			kindStr: "unsupported_type",
			wantStr: `export: entry "dev/sock" has unsupported type 'S'`,
		},
		{
			err:     &ExportError{Kind: ExportFIFOUnsupported, Path: "run/pipe"},
			kindStr: "fifo_unsupported",
			wantStr: `export: entry "run/pipe": FIFO nodes cannot be materialized on windows`,
		},
		{
			err:     &ExportError{Kind: ExportCaseCollision, Path: "etc/config", OtherPath: "etc/Config"},
			kindStr: "case_collision",
			wantStr: `export: target filesystem cannot hold both "etc/Config" and "etc/config" as distinct entries`,
		},
		{
			err:     &ExportError{Kind: ExportCopy, Path: "bin/app", Digest: want, Err: errExportTestCause},
			kindStr: "copy",
			wantStr: `export: entry "bin/app": content ` + want.String() + `: underlying export cause`,
		},
		{
			err:     &ExportError{Kind: ExportErrorKind(77), Path: "x", Err: errExportTestCause},
			kindStr: "export_error_kind(77)",
			wantStr: `export: export_error_kind(77): "x": underlying export cause`,
		},
	}
	for _, tc := range exportCases {
		if ks := tc.err.Kind.String(); ks != tc.kindStr {
			t.Fatalf("ExportErrorKind.String() = %q, want %q", ks, tc.kindStr)
		}
		if s := tc.err.Error(); s != tc.wantStr {
			t.Fatalf("ExportError.Error() = %q, want %q", s, tc.wantStr)
		}
		if tc.err.Err != nil && !errors.Is(tc.err, errExportTestCause) {
			t.Fatalf("ExportError.Unwrap did not match %v", errExportTestCause)
		}
	}

	// DirtyExportError across all kinds.
	var nilDE *DirtyExportError
	if nilDE.Error() != string(ErrDirtyExport) || nilDE.Unwrap() != nil || nilDE.Is(ErrDirtyExport) {
		t.Fatalf("nil DirtyExportError behavior wrong: %q / %v / %v", nilDE.Error(), nilDE.Unwrap(), nilDE.Is(ErrDirtyExport))
	}
	dirtyCases := []struct {
		err     *DirtyExportError
		kindStr string
		wantStr string
	}{
		{
			err:     &DirtyExportError{Kind: DirtyIO, Path: "etc", Err: errExportTestCause, detail: "open directory"},
			kindStr: "io",
			wantStr: `export verify: inspection i/o failure: path "etc": open directory: underlying export cause`,
		},
		{
			err:     &DirtyExportError{Kind: DirtyRestoreMode, Path: "vault", Err: errExportTestCause},
			kindStr: "restore_mode",
			wantStr: `export verify: restore mode failure: path "vault": underlying export cause`,
		},
		{
			err:     &DirtyExportError{Kind: DirtyUnexpectedEntry, Path: "rogue"},
			kindStr: "unexpected_entry",
			wantStr: `export verify: unexpected entry: path "rogue"`,
		},
		{
			err:     &DirtyExportError{Kind: DirtyMissingEntry, Path: "bin/tool"},
			kindStr: "missing_entry",
			wantStr: `export verify: missing entry: path "bin/tool"`,
		},
		{
			err:     &DirtyExportError{Kind: DirtyKindMismatch, Path: "bin/tool", detail: "not a regular file"},
			kindStr: "kind_mismatch",
			wantStr: `export verify: entry kind mismatch: path "bin/tool": not a regular file`,
		},
		{
			err:     &DirtyExportError{Kind: DirtyModeMismatch, Path: "bin/tool", detail: "got -rw-r--r--, want -rwxr-xr-x"},
			kindStr: "mode_mismatch",
			wantStr: `export verify: entry mode mismatch: path "bin/tool": got -rw-r--r--, want -rwxr-xr-x`,
		},
		{
			err:     &DirtyExportError{Kind: DirtySymlinkTarget, Path: "bin/current", detail: `got "wrong", want "tool"`},
			kindStr: "symlink_target",
			wantStr: `export verify: symlink target mismatch: path "bin/current": got "wrong", want "tool"`,
		},
		{
			err:     &DirtyExportError{Kind: DirtySizeMismatch, Path: "bin/tool", detail: "got 10, want 20"},
			kindStr: "size_mismatch",
			wantStr: `export verify: regular file size mismatch: path "bin/tool": got 10, want 20`,
		},
		{
			err:     &DirtyExportError{Kind: DirtyDigestMismatch, Path: "bin/tool", detail: "got " + got.String() + ", want " + want.String()},
			kindStr: "digest_mismatch",
			wantStr: `export verify: regular file digest mismatch: path "bin/tool": got ` + got.String() + `, want ` + want.String(),
		},
		{
			err:     &DirtyExportError{Kind: DirtyInvalidDigest, Path: "bin/tool", detail: `""`},
			kindStr: "invalid_digest",
			wantStr: `export verify: missing or unsupported sha256 digest: path "bin/tool": ""`,
		},
		{
			err:     &DirtyExportError{Kind: DirtyUnsupportedType, Path: "x", detail: `'S'`},
			kindStr: "unsupported_type",
			wantStr: `export verify: unsupported entry type: path "x": 'S'`,
		},
		{
			err:     &DirtyExportError{Kind: DirtyExportKind(88)},
			kindStr: "dirty_export_kind(88)",
			wantStr: `export verify: dirty_export_kind(88)`,
		},
	}
	for _, tc := range dirtyCases {
		if ks := tc.err.Kind.String(); ks != tc.kindStr {
			t.Fatalf("DirtyExportKind.String() = %q, want %q", ks, tc.kindStr)
		}
		if s := tc.err.Error(); s != tc.wantStr {
			t.Fatalf("DirtyExportError.Error() = %q, want %q", s, tc.wantStr)
		}
		if !errors.Is(tc.err, ErrDirtyExport) || errors.Is(tc.err, ErrIntegrity) {
			t.Fatalf("DirtyExportError.Is wrong for %v", tc.err)
		}
		if tc.err.Err != nil && !errors.Is(tc.err, errExportTestCause) {
			t.Fatalf("DirtyExportError.Unwrap did not match %v", errExportTestCause)
		}
	}
}
