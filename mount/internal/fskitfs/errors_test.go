package fskitfs

import (
	"errors"
	"testing"

	"github.com/greatliontech/ocifs/internal/oci"
)

func TestConfigErrorTypesFormattingAndUnwrap(t *testing.T) {
	var nilCE *ConfigError
	if nilCE.Error() != "fskitfs: invalid mount configuration" || nilCE.Unwrap() != nil {
		t.Fatalf("nil ConfigError = %q / %v", nilCE.Error(), nilCE.Unwrap())
	}

	_, platErr := oci.ParsePlatform("INVALID")
	cases := []struct {
		err     *ConfigError
		kindStr string
		wantStr string
	}{
		{
			err:     &ConfigError{Kind: ConfigMissingStore},
			kindStr: "missing_store",
			wantStr: "fskitfs: mount resource names no store root",
		},
		{
			err:     &ConfigError{Kind: ConfigMissingImage},
			kindStr: "missing_image",
			wantStr: "fskitfs: mount options name no image (image=repository@digest)",
		},
		{
			err:     &ConfigError{Kind: ConfigImageNotDigest, Value: "r.io/a:latest"},
			kindStr: "image_not_digest",
			wantStr: `fskitfs: image "r.io/a:latest" is not digest-form`,
		},
		{
			err:     &ConfigError{Kind: ConfigInvalidPlatform, Value: "INVALID", Err: platErr},
			kindStr: "invalid_platform",
			wantStr: `fskitfs: invalid platform "INVALID": ` + platErr.Error(),
		},
		{
			err:     &ConfigError{Kind: ConfigMissingState},
			kindStr: "missing_state",
			wantStr: "fskitfs: mount options name no per-mount state directory",
		},
		{
			err:     &ConfigError{Kind: ConfigErrorKind(66), Value: "x"},
			kindStr: "config_error_kind(66)",
			wantStr: `fskitfs: config_error_kind(66): "x"`,
		},
	}
	for _, tc := range cases {
		if ks := tc.err.Kind.String(); ks != tc.kindStr {
			t.Fatalf("ConfigErrorKind.String() = %q, want %q", ks, tc.kindStr)
		}
		if s := tc.err.Error(); s != tc.wantStr {
			t.Fatalf("ConfigError.Error() = %q, want %q", s, tc.wantStr)
		}
	}
	if !errors.Is(cases[3].err, oci.ErrInvalidPlatform) {
		t.Fatal("ConfigInvalidPlatform did not unwrap oci.ErrInvalidPlatform")
	}

	// Verify ParseConfig emitters produce exact ConfigErrorKind values.
	var ce *ConfigError
	if _, err := ParseConfig("", nil); !errors.As(err, &ce) || ce.Kind != ConfigMissingStore {
		t.Fatalf("ParseConfig(empty) = %v (%+v), want ConfigMissingStore", err, ce)
	}
	if _, err := ParseConfig("/stores/s", nil); !errors.As(err, &ce) || ce.Kind != ConfigMissingImage {
		t.Fatalf("ParseConfig(no image) = %v (%+v), want ConfigMissingImage", err, ce)
	}
	if _, err := ParseConfig("/stores/s", []string{"image=r.io/a:v1"}); !errors.As(err, &ce) || ce.Kind != ConfigImageNotDigest || ce.Value != "r.io/a:v1" {
		t.Fatalf("ParseConfig(tag image) = %v (%+v), want ConfigImageNotDigest", err, ce)
	}
}
