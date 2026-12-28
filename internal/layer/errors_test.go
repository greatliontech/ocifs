package layer

import (
	"errors"
	"testing"
)

func TestLayerErrorFormatting(t *testing.T) {
	var nilErr *LayerError
	if nilErr.Error() != string(ErrPathEscape) || nilErr.Is(ErrPathEscape) {
		t.Fatalf("nil LayerError behavior wrong: %q / %v", nilErr.Error(), nilErr.Is(ErrPathEscape))
	}

	cases := []struct {
		err     *LayerError
		kindStr string
		wantStr string
	}{
		{
			err:     &LayerError{Kind: LayerPathEscape, Layer: 2, Path: "../etc/shadow"},
			kindStr: "path_escape",
			wantStr: `layer 2 entry "../etc/shadow": layer entry escapes the image root`,
		},
		{
			err:     &LayerError{Kind: LayerRootNotDir, Layer: 0, Path: "./"},
			kindStr: "root_not_dir",
			wantStr: `layer 0 entry "./": non-directory at the image root`,
		},
		{
			err:     &LayerError{Kind: LayerErrorKind(42), Layer: 1, Path: "x"},
			kindStr: "layer_error_kind(42)",
			wantStr: `layer 1 entry "x": layer_error_kind(42)`,
		},
	}

	const errOther Error = "other layer error"
	for _, tc := range cases {
		if got := tc.err.Kind.String(); got != tc.kindStr {
			t.Fatalf("Kind.String() = %q, want %q", got, tc.kindStr)
		}
		if got := tc.err.Error(); got != tc.wantStr {
			t.Fatalf("LayerError.Error() = %q, want %q", got, tc.wantStr)
		}
		if !errors.Is(tc.err, ErrPathEscape) {
			t.Fatalf("errors.Is(%v, ErrPathEscape) = false, want true", tc.err)
		}
		if errors.Is(tc.err, errOther) {
			t.Fatalf("LayerError unexpectedly matched %v", errOther)
		}
	}
}
