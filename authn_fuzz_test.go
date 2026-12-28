package ocifs

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func FuzzDockerConfigAndAuthKey(f *testing.F) {
	f.Add([]byte(`{}`), "ghcr.io/org/app", "https://index.docker.io/v1/")
	f.Add([]byte(`{"auths":{"https://registry.example.com/v2/":{"auth":"dXNlcjpwYXNz"}}}`), "registry.example.com/ns/img", "HTTP://DOCKER.IO/v1/")
	f.Add([]byte(`{"auths":{"r.io/v2":{"username":"u","password":"p"}},"credHelpers":{"r.io":"osxkeychain"}}`), "r.io/v2/sub", "r.io/v2")
	f.Add([]byte(`{"auths":{"ghcr.io":{"auth":"not-base64!!!"}}}`), "ghcr.io/a/b", "  GHCR.IO/Org/Repo/  ")
	f.Add([]byte(`{"auths":{"ghcr.io":{"auth":"bm9jb2xvbg=="}}}`), "ghcr.io/a/b", "docker.io")
	f.Add([]byte(`{"auths":{"":{"username":"a"}," ":{"username":"b"}},"credHelpers":{"":"h1"," ":"h2"}}`), " ", "")
	f.Add([]byte(`{"auths":{"https://ghcr.io/org//repo":{"username":"u","password":"p"}}}`), "https://ghcr.io/org//repo", "https:///v1/")
	f.Add([]byte(`{"auths":{"r.io/team":{"username":"u","password":"p"}}}`), "r.io/team/../other", "r.io/team/..")
	f.Add([]byte(`{"auths":{"r.io":{"username":"u","password":"p"}}}`), "r.io/ /", "/https://r.io")
	f.Add([]byte(`{}`), "http://https://r.io", "http://https://r.io")
	f.Add([]byte(`not json`), "", "")

	f.Fuzz(func(t *testing.T, rawCfg []byte, targetStr, authKey string) {
		norm := normalizeAuthKey(authKey)
		if again := normalizeAuthKey(norm); again != norm {
			t.Fatalf("normalizeAuthKey not idempotent on %q -> %q -> %q", authKey, norm, again)
		}
		normTarget := normalizeAuthKey(targetStr)
		if again := normalizeAuthKey(normTarget); again != normTarget {
			t.Fatalf("normalizeAuthKey not idempotent on target %q -> %q -> %q", targetStr, normTarget, again)
		}
		for _, k := range []string{norm, normTarget} {
			if k != "" && (strings.Contains(k, "//") || strings.HasPrefix(k, "/") || strings.HasSuffix(k, "/")) {
				t.Fatalf("normalizeAuthKey produced non-clean key %q", k)
			}
		}

		prefixes := targetSegmentPrefixes(targetStr)

		if len(rawCfg) > MaxAuthConfigBytes {
			return
		}
		var cfg dockerConfigFile
		if err := json.Unmarshal(rawCfg, &cfg); err != nil {
			return
		}

		// Exercise credHelper and inline auth matching purely in-process and
		// verify deterministic tie-breaking across repeated invocations.
		for _, pfx := range prefixes {
			h1, k1 := matchCredHelper(cfg.CredHelpers, pfx)
			h2, k2 := matchCredHelper(cfg.CredHelpers, pfx)
			if h1 != h2 || k1 != k2 {
				t.Fatalf("matchCredHelper non-deterministic for %q: (%q,%q) vs (%q,%q)", pfx, h1, k1, h2, k2)
			}
			a1, err1 := matchFileAuth(cfg.Auths, pfx)
			a2, err2 := matchFileAuth(cfg.Auths, pfx)
			if (err1 == nil) != (err2 == nil) || a1 != a2 {
				t.Fatalf("matchFileAuth non-deterministic for %q: (%+v,%v) vs (%+v,%v)", pfx, a1, err1, a2, err2)
			}
		}

		// Exercise resolveFromConfig with helper execution disabled and verify
		// determinism across repeated invocations.
		cfgNoHelpers := &dockerConfigFile{Auths: cfg.Auths}
		kc := &ocifsKeychain{}
		r1, err1 := kc.resolveFromConfig(context.Background(), cfgNoHelpers, "fuzz", targetStr)
		r2, err2 := kc.resolveFromConfig(context.Background(), cfgNoHelpers, "fuzz", targetStr)
		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("resolveFromConfig error non-determinism: %v vs %v", err1, err2)
		}
		if err1 == nil && r1 != r2 {
			t.Fatalf("resolveFromConfig auth non-determinism: %+v vs %+v", r1, r2)
		}
	})
}
