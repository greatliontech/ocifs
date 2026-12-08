package fskitfs

import (
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func FuzzParseConfig(f *testing.F) {
	f.Add("file:///Users/a/Library/Group%20Containers/group.ocifs/store", "image=ghcr.io/org/app@sha256:abc,platform=linux/arm64", "extra=tmp,extra=var%20run,state=/tmp/st")
	f.Add("/var/lib/ocifs", "image=r.io/x@sha256:123", "")
	f.Add("", "image=r.io/x@sha256:123", "state=/s")
	f.Add("file://", "image=r.io/x:tag", "extra=a")
	f.Add("/store", "image=%ZZ,extra=a,b=c,baretoken", "platform=linux/amd64")
	f.Add("http://example.com/store", "image=r.io/x@sha256:123", "state=/s")

	f.Fuzz(func(t *testing.T, resourceURL, optArg1, optArg2 string) {
		cfg, err := ParseConfig(resourceURL, []string{optArg1, optArg2})
		if err == nil {
			if cfg.Store == "" {
				t.Fatalf("ParseConfig(%q, ...) returned empty Store", resourceURL)
			}
			if cfg.Store != filepath.Clean(cfg.Store) {
				t.Fatalf("ParseConfig(%q, ...) returned unclean Store %q", resourceURL, cfg.Store)
			}
			if cfg.Image == "" || !strings.Contains(cfg.Image, "@") {
				t.Fatalf("ParseConfig(%q, ...) accepted non-digest Image %q", resourceURL, cfg.Image)
			}
		}

		// Verify the percent-encoded mount-option round-trip contract across
		// multi-element option vectors even when values carry commas, spaces,
		// equals signs, or percent escapes.
		storePath := "/tmp/store"
		img := optArg1 + "@sha256:" + optArg2
		plat := optArg2
		extra1 := optArg1
		extra2 := optArg2
		state := resourceURL
		args := []string{
			"image=" + url.QueryEscape(img) + ",platform=" + url.QueryEscape(plat),
			"extra=" + url.QueryEscape(extra1) + ",extra=" + url.QueryEscape(extra2) + ",state=" + url.QueryEscape(state),
		}
		got, err := ParseConfig(storePath, args)
		if err != nil {
			t.Fatalf("round-trip ParseConfig failed: %v", err)
		}
		if got.Store != filepath.Clean(storePath) {
			t.Fatalf("round-trip Store = %q, want %q", got.Store, filepath.Clean(storePath))
		}
		if got.Image != img {
			t.Fatalf("round-trip Image = %q, want %q", got.Image, img)
		}
		if got.Platform != plat {
			t.Fatalf("round-trip Platform = %q, want %q", got.Platform, plat)
		}
		if !slices.Equal(got.ExtraDirs, []string{extra1, extra2}) {
			t.Fatalf("round-trip ExtraDirs = %q, want %q", got.ExtraDirs, []string{extra1, extra2})
		}
		if got.State != state {
			t.Fatalf("round-trip State = %q, want %q", got.State, state)
		}
	})
}
