package ocifs

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"pgregory.net/rapid"

	"github.com/greatliontech/ocifs/internal/oci"
)

func TestMain(m *testing.M) {
	base := strings.TrimSuffix(filepath.Base(os.Args[0]), ".exe")
	if helper, ok := strings.CutPrefix(base, "docker-credential-"); ok {
		runFakeCredHelper(helper)
		return
	}
	os.Exit(m.Run())
}

func runFakeCredHelper(mode string) {
	input, _ := io.ReadAll(os.Stdin)
	server := string(input)
	switch mode {
	case "hang":
		if marker := os.Getenv("OCIFS_TEST_CRED_HANG_READY"); marker != "" {
			_ = os.WriteFile(marker, []byte("ready"), 0o600)
		}
		time.Sleep(30 * time.Second)
	case "flood":
		chunk := strings.Repeat("A", 64<<10)
		for range 32 {
			if _, err := os.Stdout.WriteString(chunk); err != nil {
				os.Exit(1)
			}
		}
	case "notfound":
		_, _ = os.Stdout.WriteString("credentials not found in native keychain\n")
		os.Exit(1)
	case "notfoundstderr":
		_, _ = os.Stderr.WriteString("credentials not found in native keychain\n")
		os.Exit(1)
	case "token":
		_, _ = fmt.Fprintf(os.Stdout, `{"ServerURL":%q,"Username":"<token>","Secret":"tok-secret-123"}`, server)
	case "echo":
		_, _ = fmt.Fprintf(os.Stdout, `{"ServerURL":%q,"Username":"helper-user","Secret":%q}`, server, "pw:"+server)
	case "chatter":
		// Emit > maxAuthHelperStderrBytes (64 KiB) to stderr before valid JSON on stdout.
		_, _ = os.Stderr.WriteString(strings.Repeat("E", 128<<10))
		_, _ = fmt.Fprintf(os.Stdout, `{"ServerURL":%q,"Username":"chatter-user","Secret":"chatter-pw"}`, server)
	case "envcheck":
		if os.Getenv("OCIFS_TEST_POISON_SECRET") != "" {
			_, _ = os.Stderr.WriteString("leaked host OCIFS_TEST_POISON_SECRET\n")
			os.Exit(1)
		}
		dbus := os.Getenv("DBUS_SESSION_BUS_ADDRESS")
		custom := os.Getenv("OCIFS_CUSTOM_VAULT_VAR")
		_, _ = fmt.Fprintf(os.Stdout, `{"ServerURL":%q,"Username":%q,"Secret":%q}`, server, dbus+"|"+custom, "ok")
	case "vaulturlerr":
		if custom := os.Getenv("OCIFS_TEST_CRED_STDERR"); custom != "" {
			_, _ = os.Stderr.WriteString(custom + "\n")
			os.Exit(1)
		}
		_, _ = os.Stderr.WriteString("vault failure at https://user:secret@vault.local/v1\n")
		os.Exit(1)
	case "crashsecret":
		_, _ = os.Stdout.WriteString(`{"ServerURL":"https://vault.local","Username":"u","Secret":"top-secret-stdout-token"}`)
		_, _ = os.Stderr.WriteString("helper crashed talking to https://vaultuser:vaultsecret@vault.local/v1\n")
		os.Exit(1)
	case "verifytext":
		if countFile := os.Getenv("OCIFS_TEST_CRED_CALL_FILE"); countFile != "" {
			raw, _ := os.ReadFile(countFile)
			n, _ := strconv.Atoi(strings.TrimSpace(string(raw)))
			n++
			_ = os.WriteFile(countFile, []byte(strconv.Itoa(n)), 0o600)
			if n == 1 {
				return
			}
		}
		_, _ = os.Stderr.WriteString("helper proxy: Content-Length header 5 does not match expected size 9\n")
		os.Exit(1)
	case "badjson":
		_, _ = os.Stdout.WriteString("{not-valid-helper-json\n")
	case "emptyout":
	case "emptyjson":
		_, _ = os.Stdout.WriteString(`{"ServerURL":"https://vault.local","Username":"","Secret":""}`)
	default:
		_, _ = fmt.Fprintf(os.Stderr, "unknown helper %s\n", mode)
		os.Exit(1)
	}
}

func installFakeCredHelpers(t *testing.T, names ...string) string {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	binDir := t.TempDir()
	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}
	for _, name := range names {
		dst := filepath.Join(binDir, "docker-credential-"+name+ext)
		if err := os.Symlink(self, dst); err != nil {
			raw, rerr := os.ReadFile(self)
			if rerr != nil {
				t.Fatal(rerr)
			}
			if werr := os.WriteFile(dst, raw, 0o755); werr != nil {
				t.Fatal(werr)
			}
		}
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return binDir
}

func resolvedUser(t *testing.T, kc Keychain, target string) string {
	t.Helper()
	cfg, err := kc.ResolveAuth(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	return cfg.Username
}

// TestKeychainLongestPrefixWins pins REQ-api-keychain's anchor
// cases: the longest configured registry or registry/repository
// prefix wins, and no match resolves anonymously when the default
// keychain is not enabled.
func TestKeychainLongestPrefixWins(t *testing.T) {
	kc := &ocifsKeychain{creds: map[string]AuthConfig{
		"registry.example.com":          {Username: "registry"},
		"registry.example.com/team":     {Username: "team"},
		"registry.example.com/team/app": {Username: "app"},
	}}
	for target, want := range map[string]string{
		"registry.example.com/team/app": "app",
		"registry.example.com/team/web": "team",
		"registry.example.com/other":    "registry",
		// Segment boundary: team's credentials must not leak to the
		// foreign repository teammate; the registry-wide entry applies.
		"registry.example.com/teammate/app": "registry",
		"registry.example.com/team/apps":    "team",
	} {
		if got := resolvedUser(t, kc, target); got != want {
			t.Fatalf("ResolveAuth(%q) = user %q, want %q", target, got, want)
		}
	}

	a, err := kc.ResolveAuth(context.Background(), "other.io/x")
	if err != nil {
		t.Fatal(err)
	}
	if !a.IsZero() {
		t.Fatalf("no-match resolution = %+v, want anonymous", a)
	}
}

// TestPropertyKeychainDeterministicLongestPrefix pins
// REQ-api-keychain as a for-all: resolution through WithAuthSource
// and ResolveAuth equals a constructive ground-truth longest-matching-prefix
// oracle (without invoking normalizeAuthKey) and never varies across calls,
// whatever overlapping, aliased, or invalid prefix spellings are configured.
func TestPropertyKeychainDeterministicLongestPrefix(t *testing.T) {
	type prefixVariant struct {
		canonical string
		raw       string
	}
	type targetVariant struct {
		canonical string
		raw       string
	}
	type authBinding struct {
		prefix prefixVariant
		tag    string
	}
	prefixGen := rapid.SampledFrom([]prefixVariant{
		{canonical: "r1.io", raw: "r1.io"},
		{canonical: "r1.io", raw: "https://R1.IO/"},
		{canonical: "r1.io", raw: "http://R1.io/v1/"},
		{canonical: "r1.io/a", raw: "r1.io/a"},
		{canonical: "r1.io/a", raw: "R1.IO/a/"},
		{canonical: "r1.io/a", raw: "https://R1.IO//a/"},
		{canonical: "r1.io/ab", raw: "r1.io/ab"},
		{canonical: "r1.io/a/b", raw: "r1.io/a/b"},
		{canonical: "r1.io/a/b", raw: "https://R1.IO//a//b/"},
		{canonical: "r2.io", raw: "r2.io"},
		{canonical: "r2.io", raw: "http://r2.io/v2/"},
		{canonical: "r2.io", raw: "R2.IO/v2/"},
		{canonical: "r2.io/v2", raw: "r2.io/v2"},
		{canonical: "r2.io/v2", raw: "/R2.IO//v2"},
		{canonical: "index.docker.io", raw: "docker.io"},
		{canonical: "index.docker.io", raw: "index.docker.io"},
		{canonical: "index.docker.io", raw: "registry-1.docker.io"},
		{canonical: "index.docker.io", raw: "https://index.docker.io/v1/"},
		{canonical: "index.docker.io", raw: "docker.io/v2/"},
		{canonical: "index.docker.io/library", raw: "docker.io/library"},
		{canonical: "index.docker.io/library", raw: "INDEX.DOCKER.IO//library/"},
		{canonical: "", raw: ""},
		{canonical: "", raw: "   "},
		{canonical: "", raw: "https://"},
		{canonical: "", raw: "https:///v1/"},
		{canonical: "", raw: "/https://r1.io"},
		{canonical: "", raw: "http://https://r1.io"},
		{canonical: "", raw: "r1.io/a/.."},
		{canonical: "", raw: "r1.io/a/../b"},
		{canonical: "", raw: "r1.io/./a"},
		{canonical: "", raw: "r1.io/ /"},
	})
	bindingGen := rapid.Custom(func(rt *rapid.T) authBinding {
		return authBinding{
			prefix: prefixGen.Draw(rt, "prefix"),
			tag:    rapid.SampledFrom([]string{"u1", "u2", "u3", "u4"}).Draw(rt, "tag"),
		}
	})
	bindingsGen := rapid.SliceOfN(bindingGen, 1, 6)
	targetGen := rapid.SampledFrom([]targetVariant{
		{canonical: "r1.io", raw: "r1.io"},
		{canonical: "r1.io", raw: "HTTPS://R1.IO/v2/"},
		{canonical: "r1.io/a", raw: "r1.io/a"},
		{canonical: "r1.io/a/z", raw: "HTTPS://R1.IO/a/z"},
		{canonical: "r1.io/a/b", raw: "/r1.io/a/b"},
		{canonical: "r1.io/a/b", raw: "https://R1.IO//a//b/"},
		{canonical: "r1.io/a/b/c", raw: "R1.IO/a//b/c/"},
		{canonical: "r1.io/ab", raw: "r1.io/ab"},
		{canonical: "r1.io/abc", raw: "r1.io/abc"},
		{canonical: "r1.io/z", raw: "r1.io/z"},
		{canonical: "r2.io", raw: "r2.io"},
		{canonical: "r2.io", raw: "http://R2.IO/v1/"},
		{canonical: "r2.io/v2", raw: "r2.io/v2"},
		{canonical: "r2.io/v2/app", raw: "https://R2.IO/v2//app/"},
		{canonical: "r2.io/other", raw: "r2.io/other"},
		{canonical: "index.docker.io", raw: "https://index.docker.io/v1/"},
		{canonical: "index.docker.io/library/alpine", raw: "docker.io/library/alpine"},
		{canonical: "index.docker.io/library/alpine", raw: "https://REGISTRY-1.DOCKER.IO//library//alpine/"},
		{canonical: "index.docker.io/custom/app", raw: "docker.io/custom/app"},
		{canonical: "unmatched.io/org/app", raw: "unmatched.io/org/app"},
		{canonical: "", raw: ""},
		{canonical: "", raw: "   "},
		{canonical: "", raw: "https://"},
		{canonical: "", raw: "https:///v1/"},
		{canonical: "", raw: "/https://r1.io"},
		{canonical: "", raw: "r1.io/a/.."},
		{canonical: "", raw: "r1.io/a/../other"},
		{canonical: "", raw: "r1.io/./a"},
		{canonical: "", raw: "r1.io/ /"},
	})

	rapid.Check(t, func(rt *rapid.T) {
		bindings := bindingsGen.Draw(rt, "bindings")
		opts := make([]Option, 0, len(bindings))
		canonCreds := make(map[string]string, len(bindings))
		for _, b := range bindings {
			opts = append(opts, WithAuthSource(b.prefix.raw, AuthConfig{Username: b.tag, Password: "pw:" + b.tag}))
			if b.prefix.canonical != "" {
				canonCreds[b.prefix.canonical] = b.tag
			}
		}
		kc := NewKeychain(opts...)
		target := targetGen.Draw(rt, "target")

		// Constructive oracle: longest ground-truth canonical prefix matching
		// target.canonical at a '/' segment boundary, with deterministic
		// last-option-wins on equal canonical prefixes.
		wantKey := ""
		if target.canonical != "" {
			for k := range canonCreds {
				boundary := len(target.canonical) == len(k) || (len(target.canonical) > len(k) && target.canonical[len(k)] == '/')
				if strings.HasPrefix(target.canonical, k) && boundary && len(k) > len(wantKey) {
					wantKey = k
				}
			}
		}

		for range 3 {
			cfg, err := kc.ResolveAuth(context.Background(), target.raw)
			if err != nil {
				rt.Fatal(err)
			}
			if wantKey == "" {
				if !cfg.IsZero() {
					rt.Fatalf("ResolveAuth(%q) = %+v, want anonymous", target.raw, cfg)
				}
				continue
			}
			wantTag := canonCreds[wantKey]
			wantCfg := AuthConfig{Username: wantTag, Password: "pw:" + wantTag}
			if cfg != wantCfg {
				rt.Fatalf("ResolveAuth(%q) = %+v, want %+v (prefix %q)", target.raw, cfg, wantCfg, wantKey)
			}
		}
	})
}

func isolateAmbientAuthEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DOCKER_AUTH_CONFIG", "")
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	t.Setenv("REGISTRY_AUTH_FILE", "")
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
}

// The exported keychain resolves as the store does (REQ-api-keychain):
// the longest configured prefix at a segment boundary, the default
// keychain where enabled for a miss, anonymous otherwise. The
// ambient keychain is a Docker configuration of the test's own, so
// the default arm resolves a credential only that keychain holds.
func TestKeychainExportedResolvesAsTheStore(t *testing.T) {
	isolateAmbientAuthEnv(t)
	dockerConfig := t.TempDir()
	if err := os.WriteFile(filepath.Join(dockerConfig, "config.json"), []byte(`{"auths":{"r.io":{"auth":"`+base64.StdEncoding.EncodeToString([]byte("ambient:secret"))+`"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DOCKER_CONFIG", dockerConfig)
	source := WithAuthSource("r.io/team", AuthConfig{Username: "team"})
	miss := "r.io/teammate/plugin"

	withDefault, err := New(WithWorkDir(t.TempDir()), source, WithEnableDefaultKeychain())
	if err != nil {
		t.Fatal(err)
	}
	defer withDefault.Close()
	kc := withDefault.Keychain()
	if got := resolvedUser(t, kc, "r.io/team/plugin"); got != "team" {
		t.Fatalf("prefix hit resolved %q, want team", got)
	}
	if got := resolvedUser(t, kc, miss); got != "ambient" {
		t.Fatalf("a miss under the default keychain resolved %q, want the ambient credential", got)
	}

	without, err := New(WithWorkDir(t.TempDir()), source)
	if err != nil {
		t.Fatal(err)
	}
	defer without.Close()
	a, err := without.Keychain().ResolveAuth(context.Background(), miss)
	if err != nil {
		t.Fatal(err)
	}
	if !a.IsZero() {
		t.Fatalf("a miss without the default keychain resolved %+v, want anonymous", a)
	}
}

func TestKeychainContextCancellationAndHelperBounds(t *testing.T) {
	isolateAmbientAuthEnv(t)
	installFakeCredHelpers(t, "hang", "flood", "notfound", "token", "echo", "chatter", "crashsecret", "badjson")

	// 1. Hung credential helper aborts promptly when ctx cancels.
	hangDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(hangDir, "config.json"), []byte(`{"credsStore":"hang"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DOCKER_CONFIG", hangDir)
	kc := &ocifsKeychain{includeDefaultKeychain: true}

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := kc.ResolveAuth(ctx, "r.io/team/app")
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("hung helper err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("hung helper took %s after 120ms deadline", elapsed)
	}

	// 2. Oversized helper stdout (> MaxAuthHelperBytes) fails closed, and crashing/malformed helpers
	//    exclude raw subprocess stdout/stderr at construction while preserving typed causes.
	floodDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(floodDir, "config.json"), []byte(`{"credsStore":"flood"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DOCKER_CONFIG", floodDir)
	var floodAE *AuthError
	if _, err := kc.ResolveAuth(context.Background(), "r.io/team/app"); !errors.Is(err, ErrAuth) || !errors.As(err, &floodAE) || floodAE.Kind != AuthHelperOutputTooLarge || floodAE.Source != "docker-credential-flood" {
		t.Fatalf("flooding helper err = %v (%+v), want AuthHelperOutputTooLarge", err, floodAE)
	}

	crashDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(crashDir, "config.json"), []byte(`{"credsStore":"crashsecret"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DOCKER_CONFIG", crashDir)
	var crashAE *AuthError
	var crashExit *exec.ExitError
	_, crashErr := kc.ResolveAuth(context.Background(), "r.io/team/app")
	if !errors.Is(crashErr, ErrAuth) || !errors.As(crashErr, &crashAE) || crashAE.Kind != AuthHelperExec || crashAE.Source != "docker-credential-crashsecret" || crashAE.Unwrap() == nil || !errors.As(crashErr, &crashExit) {
		t.Fatalf("crashing helper err = %v (%+v), want AuthHelperExec unwrapping *exec.ExitError", crashErr, crashAE)
	}
	for _, secret := range []string{"top-secret-stdout-token", "vaultsecret", "vault.local"} {
		if strings.Contains(crashErr.Error(), secret) {
			t.Fatalf("crashing helper leaked subprocess output %q in %q", secret, crashErr.Error())
		}
	}

	badJSONDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(badJSONDir, "config.json"), []byte(`{"credsStore":"badjson"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DOCKER_CONFIG", badJSONDir)
	var parseAE *AuthError
	if _, err := kc.ResolveAuth(context.Background(), "r.io/team/app"); !errors.Is(err, ErrAuth) || !errors.As(err, &parseAE) || parseAE.Kind != AuthHelperOutputParse || parseAE.Source != "docker-credential-badjson" || parseAE.Unwrap() != nil {
		t.Fatalf("badjson helper err = %v (%+v), want AuthHelperOutputParse with nil Unwrap", err, parseAE)
	}

	// 3. Path-traversal and colon-bearing helper names are refused before exec.
	for _, badHelper := range []string{"../evil", "C:evil", `sub\evil`} {
		travDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(travDir, "config.json"), []byte(`{"credsStore":`+strconv.Quote(badHelper)+`}`), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("DOCKER_CONFIG", travDir)
		var nameAE *AuthError
		if _, err := kc.ResolveAuth(context.Background(), "r.io/team/app"); !errors.Is(err, ErrAuth) || !errors.As(err, &nameAE) || nameAE.Kind != AuthInvalidHelperName || nameAE.Source != badHelper {
			t.Fatalf("bad helper %q err = %v (%+v), want AuthInvalidHelperName", badHelper, err, nameAE)
		}
	}

	// 4a. credHelpers at registry level MUST override a LIVE global credsStore ("echo"),
	//     and verbose stderr (>64 KiB) must not fail valid helper stdout.
	liveStoreDir := t.TempDir()
	liveStoreJSON := `{
		"credsStore": "echo",
		"credHelpers": {
			"https://tok.io": "token",
			"chat.io": "chatter"
		}
	}`
	if err := os.WriteFile(filepath.Join(liveStoreDir, "config.json"), []byte(liveStoreJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DOCKER_CONFIG", liveStoreDir)

	tokOverEchoCfg, err := kc.ResolveAuth(context.Background(), "tok.io/team/app")
	if err != nil {
		t.Fatal(err)
	}
	if tokOverEchoCfg.IdentityToken != "tok-secret-123" || tokOverEchoCfg.Username != "" {
		t.Fatalf("credHelpers shadowed by live credsStore: got %+v", tokOverEchoCfg)
	}
	if got := resolvedUser(t, kc, "chat.io/team/app"); got != "chatter-user" {
		t.Fatalf("chatter helper (>64 KiB stderr) resolved %q, want chatter-user", got)
	}
	// Docker Hub alias ("docker.io") sent to credsStore normalizes to defaultDockerHubAuthKey.
	hubAliasCfg, err := kc.ResolveAuth(context.Background(), "docker.io/library/alpine")
	if err != nil {
		t.Fatal(err)
	}
	if hubAliasCfg.Password != "pw:"+defaultDockerHubAuthKey {
		t.Fatalf("docker.io credsStore serverKey = %q, want %q", hubAliasCfg.Password, "pw:"+defaultDockerHubAuthKey)
	}

	// 4b. <token> maps to IdentityToken, and "credentials not found in native keychain"
	//     falls back to inline auths (ignoring empty {} placeholders).
	mixedDir := t.TempDir()
	fallbackAuth := base64.StdEncoding.EncodeToString([]byte("inline-user:inline-pass"))
	mixedJSON := `{
		"credsStore": "notfound",
		"credHelpers": {
			"https://tok.io": "token",
			"index.docker.io": "echo"
		},
		"auths": {
			"fallback.io": {"auth": "` + fallbackAuth + `"}
		}
	}`
	if err := os.WriteFile(filepath.Join(mixedDir, "config.json"), []byte(mixedJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DOCKER_CONFIG", mixedDir)

	tokCfg, err := kc.ResolveAuth(context.Background(), "tok.io/repo")
	if err != nil {
		t.Fatal(err)
	}
	if tokCfg.IdentityToken != "tok-secret-123" || tokCfg.Username != "" {
		t.Fatalf("<token> helper resolved %+v, want IdentityToken=tok-secret-123", tokCfg)
	}

	hubCfg, err := kc.ResolveAuth(context.Background(), "index.docker.io/library/alpine")
	if err != nil {
		t.Fatal(err)
	}
	if hubCfg.Username != "helper-user" || hubCfg.Password != "pw:index.docker.io" {
		t.Fatalf("Docker Hub credHelper resolved %+v", hubCfg)
	}

	if got := resolvedUser(t, kc, "fallback.io/org/img"); got != "inline-user" {
		t.Fatalf("notfound credsStore fallback resolved %q, want inline-user", got)
	}

	noneAuth, err := kc.ResolveAuth(context.Background(), "unknown.io/org/img")
	if err != nil || !noneAuth.IsZero() {
		t.Fatalf("notfound credsStore with no inline auth = %+v, %v; want Anonymous", noneAuth, err)
	}

	// 5. Multi-file fallthrough (populated DOCKER_CONFIG without match -> REGISTRY_AUTH_FILE),
	//    multi-segment Podman repository prefixes, repo-scoped "/v2" non-widening, empty
	//    placeholder non-shadowing, and fail-closed DOCKER_AUTH_CONFIG JSON parsing.
	dockerNoMatch := t.TempDir()
	hubInline := base64.StdEncoding.EncodeToString([]byte("hub-user:hub-pass"))
	v2RepoAuth := base64.StdEncoding.EncodeToString([]byte("v2-user:v2-pass"))
	dockerNoMatchJSON := `{
		"auths": {
			"https://index.docker.io/v1/": {},
			"index.docker.io": {"auth": "` + hubInline + `"},
			"r.io/v2": {"auth": "` + v2RepoAuth + `"}
		}
	}`
	if err := os.WriteFile(filepath.Join(dockerNoMatch, "config.json"), []byte(dockerNoMatchJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DOCKER_CONFIG", dockerNoMatch)

	podmanFile := filepath.Join(t.TempDir(), "auth.json")
	podAuth := base64.StdEncoding.EncodeToString([]byte("podman-user:podman-pass"))
	if err := os.WriteFile(podmanFile, []byte(`{"auths":{"quay.io/team":{"auth":"`+podAuth+`"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("REGISTRY_AUTH_FILE", podmanFile)

	// Empty "https://index.docker.io/v1/": {} placeholder must not shadow "index.docker.io".
	if got := resolvedUser(t, kc, "docker.io/library/busybox"); got != "hub-user" {
		t.Fatalf("Docker Hub with empty v1 placeholder resolved %q, want hub-user", got)
	}
	// Scheme-less "r.io/v2" is repository-scoped and must NOT widen to "r.io/other".
	if got := resolvedUser(t, kc, "r.io/v2/app"); got != "v2-user" {
		t.Fatalf("r.io/v2/app resolved %q, want v2-user", got)
	}
	leakAuth, err := kc.ResolveAuth(context.Background(), "r.io/other")
	if err != nil || !leakAuth.IsZero() {
		t.Fatalf("r.io/v2 leaked to r.io/other: %+v, %v; want Anonymous", leakAuth, err)
	}

	// Miss in DOCKER_CONFIG falls through to XDG_CONFIG_HOME/containers/auth.json when
	// REGISTRY_AUTH_FILE is unset, and REGISTRY_AUTH_FILE suppresses XDG Podman files when set.
	xdgCfg := t.TempDir()
	xdgContainers := filepath.Join(xdgCfg, "containers")
	if err := os.MkdirAll(xdgContainers, 0o700); err != nil {
		t.Fatal(err)
	}
	xdgAuth := base64.StdEncoding.EncodeToString([]byte("xdg-user:xdg-pass"))
	if err := os.WriteFile(filepath.Join(xdgContainers, "auth.json"), []byte(`{"auths":{"xdg.io/ns":{"auth":"`+xdgAuth+`"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_CONFIG_HOME", xdgCfg)
	t.Setenv("REGISTRY_AUTH_FILE", "")
	if got := resolvedUser(t, kc, "xdg.io/ns/app"); got != "xdg-user" {
		t.Fatalf("XDG_CONFIG_HOME/containers/auth.json fallthrough resolved %q, want xdg-user", got)
	}

	t.Setenv("REGISTRY_AUTH_FILE", podmanFile)
	suppressedXDG, err := kc.ResolveAuth(context.Background(), "xdg.io/ns/app")
	if err != nil || !suppressedXDG.IsZero() {
		t.Fatalf("REGISTRY_AUTH_FILE did not suppress XDG_CONFIG_HOME/containers/auth.json: %+v, %v", suppressedXDG, err)
	}

	// Miss in DOCKER_CONFIG falls through to REGISTRY_AUTH_FILE and matches multi-segment prefix.
	if got := resolvedUser(t, kc, "quay.io/team/sub/app"); got != "podman-user" {
		t.Fatalf("REGISTRY_AUTH_FILE multi-segment repo key resolved %q, want podman-user", got)
	}
	missPodman, err := kc.ResolveAuth(context.Background(), "quay.io/teammate/app")
	if err != nil || !missPodman.IsZero() {
		t.Fatalf("quay.io/teammate/app = %+v, %v; want Anonymous", missPodman, err)
	}

	envAuth := base64.StdEncoding.EncodeToString([]byte("env-user:env-pass"))
	t.Setenv("DOCKER_AUTH_CONFIG", `{"auths":{"ghcr.io":{"auth":"`+envAuth+`"}}}`)
	if got := resolvedUser(t, kc, "ghcr.io/org/pkg"); got != "env-user" {
		t.Fatalf("DOCKER_AUTH_CONFIG resolved %q, want env-user", got)
	}

	t.Setenv("DOCKER_AUTH_CONFIG", "{malformed-json")
	if _, err := kc.ResolveAuth(context.Background(), "ghcr.io/org/pkg"); err == nil {
		t.Fatal("malformed DOCKER_AUTH_CONFIG succeeded unexpectedly")
	}
}

func TestNewKeychainAndWithGetenvIsolation(t *testing.T) {
	// 1. Install a failing `docker-credential-envcheck` on the host PATH and a valid
	// `docker-credential-envcheck` in an isolated directory NOT on host PATH!
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}
	writeHelperCopy := func(dir, helperName string) {
		dst := filepath.Join(dir, "docker-credential-"+helperName+ext)
		if sErr := os.Symlink(self, dst); sErr != nil {
			raw, rErr := os.ReadFile(self)
			if rErr != nil {
				t.Fatal(rErr)
			}
			if wErr := os.WriteFile(dst, raw, 0o755); wErr != nil {
				t.Fatal(wErr)
			}
		}
	}

	// Put a shell/broken binary on host PATH under the SAME name `docker-credential-envcheck`
	// so falling back to host PATH fails deterministically.
	hostBin := t.TempDir()
	badHostHelper := filepath.Join(hostBin, "docker-credential-envcheck"+ext)
	if err := os.WriteFile(badHostHelper, []byte("not-a-valid-executable"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", hostBin+string(os.PathListSeparator)+os.Getenv("PATH"))

	isoBin := t.TempDir()
	writeHelperCopy(isoBin, "envcheck")

	// Poison every ambient process variable (including writing real malformed files on disk!).
	poisonHome := t.TempDir()
	if err := os.MkdirAll(filepath.Join(poisonHome, ".docker"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(poisonHome, ".docker", "config.json"), []byte("{poison-home-docker"), 0o600); err != nil {
		t.Fatal(err)
	}
	poisonDockerCfg := t.TempDir()
	if err := os.WriteFile(filepath.Join(poisonDockerCfg, "config.json"), []byte("{poison-docker-cfg"), 0o600); err != nil {
		t.Fatal(err)
	}
	poisonRegFile := filepath.Join(t.TempDir(), "poison-reg.json")
	if err := os.WriteFile(poisonRegFile, []byte("{poison-reg-auth"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", poisonHome)
	t.Setenv("USERPROFILE", poisonHome)
	t.Setenv("DOCKER_AUTH_CONFIG", "{poison-malformed-json")
	t.Setenv("DOCKER_CONFIG", poisonDockerCfg)
	t.Setenv("REGISTRY_AUTH_FILE", poisonRegFile)
	t.Setenv("OCIFS_TEST_POISON_SECRET", "must-not-leak-into-child-env")
	t.Setenv("OCIFS_CUSTOM_VAULT_VAR", "host-vault-value")

	// 2. Leave DOCKER_CONFIG unset in `envMap` so `homeDir()` isolation (`$HOME/.docker/config.json`
	// and `$HOME/.config/containers/auth.json`) is directly exercised!
	isoHome := t.TempDir()
	if err := os.MkdirAll(filepath.Join(isoHome, ".docker"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(isoHome, ".config", "containers"), 0o700); err != nil {
		t.Fatal(err)
	}
	dcAuth := base64.StdEncoding.EncodeToString([]byte("iso-home-docker:secret"))
	if err := os.WriteFile(filepath.Join(isoHome, ".docker", "config.json"), []byte(`{
		"credHelpers": {"helper.example.com": "envcheck"},
		"auths": {"ghcr.io/private": {"auth": "`+dcAuth+`"}}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	podAuth := base64.StdEncoding.EncodeToString([]byte("iso-home-podman:secret"))
	if err := os.WriteFile(filepath.Join(isoHome, ".config", "containers", "auth.json"), []byte(`{
		"auths": {"quay.io/private": {"auth": "`+podAuth+`"}}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}

	envMap := map[string]string{
		"HOME":                     isoHome,
		"USERPROFILE":              isoHome,
		"PATH":                     isoBin,
		"DBUS_SESSION_BUS_ADDRESS": "unix:path=/run/user/1000/bus",
		"OCIFS_CUSTOM_VAULT_VAR":   "isolated-vault-value",
	}
	getenv := func(k string) string { return envMap[k] }

	standalone := NewKeychain(
		WithAuthSource("r.io/explicit", AuthConfig{Username: "explicit-user", Password: "pw"}),
		WithEnableDefaultKeychain(),
		WithGetenv(getenv),
	)
	ofs, err := New(
		WithWorkDir(t.TempDir()),
		WithAuthSource("r.io/explicit", AuthConfig{Username: "explicit-user", Password: "pw"}),
		WithEnableDefaultKeychain(),
		WithGetenv(getenv),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()

	for name, kc := range map[string]Keychain{
		"NewKeychain":    standalone,
		"OCIFS.Keychain": ofs.Keychain(),
	} {
		if got := resolvedUser(t, kc, "r.io/explicit/pkg"); got != "explicit-user" {
			t.Fatalf("%s explicit prefix = %q, want explicit-user", name, got)
		}
		if got := resolvedUser(t, kc, "ghcr.io/private/plugin"); got != "iso-home-docker" {
			t.Fatalf("%s isolated HOME .docker/config.json = %q, want iso-home-docker", name, got)
		}
		if got := resolvedUser(t, kc, "quay.io/private/plugin"); got != "iso-home-podman" {
			t.Fatalf("%s isolated HOME .config/containers/auth.json = %q, want iso-home-podman", name, got)
		}
		if got := resolvedUser(t, kc, "helper.example.com/team/plugin"); got != "unix:path=/run/user/1000/bus|isolated-vault-value" {
			t.Fatalf("%s helper env forwarding = %q, want unix:path=/run/user/1000/bus|isolated-vault-value", name, got)
		}
		anon, rErr := kc.ResolveAuth(context.Background(), "unmatched.example.com/pkg")
		if rErr != nil || !anon.IsZero() {
			t.Fatalf("%s unmatched = (%+v, %v), want Anonymous", name, anon, rErr)
		}
	}

	// 3. Relative PATH entry must be refused with exec.ErrDot (never executing CWD-relative binary or leaking host PATH).
	relParent := t.TempDir()
	relBin := filepath.Join(relParent, "relbin")
	if err := os.MkdirAll(relBin, 0o755); err != nil {
		t.Fatal(err)
	}
	writeHelperCopy(relBin, "envcheck")
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(relParent); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chdir(origWD) }()

	envMap["PATH"] = "relbin"
	if _, err := standalone.ResolveAuth(context.Background(), "helper.example.com/team/plugin"); !errors.Is(err, exec.ErrDot) {
		t.Fatalf("relative PATH helper err = %v, want exec.ErrDot", err)
	}

	// 4. Clearing PATH in the injected getenv must NOT fall back to process os.Getenv("PATH")!
	envMap["PATH"] = ""
	if _, err := standalone.ResolveAuth(context.Background(), "helper.example.com/team/plugin"); !errors.Is(err, exec.ErrNotFound) {
		t.Fatalf("empty PATH helper err = %v, want exec.ErrNotFound", err)
	}
}

func TestMatchHelpersAndAuthsDeterministicWithEmptyRawKey(t *testing.T) {
	helpers := map[string]string{
		"":  "empty-helper",
		" ": "space-helper",
	}
	auths := map[string]dockerAuthEntry{
		"":  {Username: "empty-user"},
		" ": {Username: "space-user"},
	}
	for range 64 {
		h, key := matchCredHelper(helpers, "")
		if h != "empty-helper" || key != "" {
			t.Fatalf("matchCredHelper = (%q, %q), want (%q, %q)", h, key, "empty-helper", "")
		}
		ac, err := matchFileAuth(auths, "")
		if err != nil {
			t.Fatalf("matchFileAuth: %v", err)
		}
		if ac.Username != "empty-user" {
			t.Fatalf("matchFileAuth username = %q, want %q", ac.Username, "empty-user")
		}
	}
}

func TestNormalizeAuthKeyEdgeCases(t *testing.T) {
	cases := []struct {
		raw  string
		want string
	}{
		{raw: "https://ghcr.io/org//repo", want: "ghcr.io/org/repo"},
		{raw: "r.io//team", want: "r.io/team"},
		{raw: "r.io///team///app//", want: "r.io/team/app"},
		{raw: "r.io/team/..", want: ""},
		{raw: "r.io/team/../other", want: ""},
		{raw: "r.io/./team", want: ""},
		{raw: "r.io/team/.", want: ""},
		{raw: ".", want: ""},
		{raw: "..", want: ""},
		{raw: "https://.", want: ""},
		{raw: "https://..", want: ""},
		{raw: "https:///v1/", want: ""},
		{raw: "https:///ghcr.io/org", want: ""},
		{raw: "https://index.docker.io/v1", want: "index.docker.io"},
		{raw: "https://r.io/team/v2/", want: "r.io/team/v2"},
		{raw: "docker.io/v2/", want: "index.docker.io"},
		{raw: "docker.io/v2", want: "index.docker.io/v2"},
		{raw: "http://localhost:5000/v2/", want: "localhost:5000"},
		{raw: "localhost:5000/team", want: "localhost:5000/team"},
		{raw: "r.io/ /", want: ""},
		{raw: "r.io/\u00a0/team", want: ""},
		{raw: "r.io/\x00/team", want: ""},
		{raw: "r.io/\x1f/team", want: ""},
		{raw: "r.io/\x7f/team", want: ""},
		{raw: `r.io\team`, want: ""},
		{raw: "/https://r.io", want: ""},
		{raw: "/http://r.io", want: ""},
		{raw: "http://https://r.io", want: ""},
		{raw: "https://http://r.io", want: ""},
	}
	for _, tc := range cases {
		got := normalizeAuthKey(tc.raw)
		if got != tc.want {
			t.Fatalf("normalizeAuthKey(%q) = %q, want %q", tc.raw, got, tc.want)
		}
		if again := normalizeAuthKey(got); again != got {
			t.Fatalf("normalizeAuthKey(%q) -> %q -> %q (not idempotent)", tc.raw, got, again)
		}
	}

	ctx := context.Background()
	secret := AuthConfig{Username: "team-user", Password: "team-secret"}
	kc := NewKeychain(WithAuthSource("r.io/team", secret))
	for _, rejectedTarget := range []string{
		"r.io/team/../other",
		"r.io/team/..",
		"r.io/./team/app",
		"https:///r.io/team/app",
		"/https://r.io/team/app",
	} {
		got, err := kc.ResolveAuth(ctx, rejectedTarget)
		if err != nil {
			t.Fatalf("ResolveAuth(%q) unexpected err: %v", rejectedTarget, err)
		}
		if !got.IsZero() {
			t.Fatalf("ResolveAuth(%q) = %+v, want anonymous AuthConfig{}", rejectedTarget, got)
		}
	}

	collapsedHit, err := kc.ResolveAuth(ctx, "https://R.IO//team//app/")
	if err != nil {
		t.Fatalf("ResolveAuth(collapsed //): %v", err)
	}
	if collapsedHit != secret {
		t.Fatalf("ResolveAuth(collapsed //) = %+v, want %+v", collapsedHit, secret)
	}

	// Dot-segment prefixes supplied to WithAuthSource must be rejected rather
	// than cleaned/widened to the parent registry authority.
	nonWideningKC := NewKeychain(WithAuthSource("r.io/team/..", secret))
	for _, probe := range []string{"r.io", "r.io/other", "r.io/team"} {
		got, err := nonWideningKC.ResolveAuth(ctx, probe)
		if err != nil || !got.IsZero() {
			t.Fatalf("WithAuthSource(r.io/team/..) resolved %q -> (%+v, %v), want anonymous", probe, got, err)
		}
	}
}

func TestWithAuthSourceCanonicalizationAndEndToEndAuth(t *testing.T) {
	isolateAmbientAuthEnv(t)
	installFakeCredHelpers(t, "echo", "token")

	// 1. Direct prefixMatches & normalizeAuthKey boundary guards.
	if prefixMatches("", "r.io") || prefixMatches("r.io", "") || prefixMatches("", "") {
		t.Fatal("prefixMatches accepted an empty target or prefix")
	}
	for raw, want := range map[string]string{
		"":                            "",
		"   ":                         "",
		"///":                         "",
		"https://":                    "",
		"http://":                     "",
		"https:// /team":              "",
		"/ /team":                     "",
		"docker.io":                   "index.docker.io",
		"registry-1.docker.io":        "index.docker.io",
		"https://index.docker.io/v1/": "index.docker.io",
		"HTTP://DOCKER.IO/v2/":        "index.docker.io",
		"docker.io/MyOrg":             "index.docker.io/MyOrg",
		"GHCR.IO/myorg/":              "ghcr.io/myorg",
		"https://r.io/team/":          "r.io/team",
		"/r.io/team/app/":             "r.io/team/app",
		"r.io/v2":                     "r.io/v2",
		"r.io/v2/":                    "r.io",
	} {
		if got := normalizeAuthKey(raw); got != want {
			t.Fatalf("normalizeAuthKey(%q) = %q, want %q", raw, got, want)
		}
	}
	if got := targetSegmentPrefixes("https://"); got != nil {
		t.Fatalf("targetSegmentPrefixes(https://) = %v, want nil", got)
	}

	// 2. Nil receiver, nil ctx, and pre-canceled ctx on BOTH creds hit and miss.
	var nilKC *ocifsKeychain
	//lint:ignore SA1012 intentionally exercising nil context handling
	if ac, err := nilKC.ResolveAuth(nil, "docker.io/library/alpine"); err != nil || !ac.IsZero() {
		t.Fatalf("nilKC.ResolveAuth(nil, ...) = (%+v, %v), want zero, nil", ac, err)
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := nilKC.ResolveAuth(canceledCtx, "docker.io/library/alpine"); !errors.Is(err, context.Canceled) {
		t.Fatalf("nilKC.ResolveAuth(canceled, ...) = %v, want context.Canceled", err)
	}
	if _, _, err := nilKC.execCredentialHelper(canceledCtx, "echo", "docker.io"); !errors.Is(err, context.Canceled) {
		t.Fatalf("nilKC.execCredentialHelper(canceled, ...) = %v, want context.Canceled", err)
	}

	// Deterministic last-option-wins across Docker Hub aliases + case/scheme/slash canonicalization
	// + empty/scheme-only WithAuthSource no-op rejection.
	authOpts := []Option{
		WithAuthSource("", AuthConfig{Username: "empty-must-be-ignored", Password: "bad"}),
		WithAuthSource("https://", AuthConfig{Username: "scheme-only-ignored", Password: "bad"}),
		WithAuthSource("docker.io", AuthConfig{Username: "hub-first", Password: "pw1"}),
		WithAuthSource("registry-1.docker.io", AuthConfig{Username: "hub-override", Password: "pw2"}),
		WithAuthSource("docker.io/myorg", AuthConfig{Username: "hub-myorg", Password: "pw-org"}),
		WithAuthSource("GHCR.IO/myorg", AuthConfig{Username: "ghcr-myorg", Password: "pw-ghcr"}),
		WithAuthSource("https://r.io/team/", AuthConfig{Username: "r-team", Password: "pw-team"}),
	}
	kc := NewKeychain(authOpts...)

	//lint:ignore SA1012 intentionally exercising nil context handling
	if ac, err := kc.ResolveAuth(nil, "docker.io/myorg/app"); err != nil || ac.Username != "hub-myorg" {
		t.Fatalf("kc.ResolveAuth(nil, docker.io/myorg/app) = (%+v, %v), want hub-myorg", ac, err)
	}
	// Pre-canceled ctx MUST fail before returning an o.creds hit AND on a miss.
	if _, err := kc.ResolveAuth(canceledCtx, "docker.io/myorg/app"); !errors.Is(err, context.Canceled) {
		t.Fatalf("kc.ResolveAuth(canceled, hit) = %v, want context.Canceled", err)
	}
	if _, err := kc.ResolveAuth(canceledCtx, "unmatched.example.com/app"); !errors.Is(err, context.Canceled) {
		t.Fatalf("kc.ResolveAuth(canceled, miss) = %v, want context.Canceled", err)
	}

	for target, wantUser := range map[string]string{
		"docker.io/myorg/app":            "hub-myorg",
		"index.docker.io/myorg/app":      "hub-myorg",
		"registry-1.docker.io/myorg/app": "hub-myorg",
		"docker.io/other/app":            "hub-override",
		"https://index.docker.io/v1/":    "hub-override",
		"https://ghcr.io/myorg/app/":     "ghcr-myorg",
		"/r.io/team/app":                 "r-team",
		"unmatched.example.com/app":      "",
		"":                               "",
		"https://":                       "",
	} {
		ac, err := kc.ResolveAuth(context.Background(), target)
		if err != nil {
			t.Fatalf("ResolveAuth(%q): %v", target, err)
		}
		if ac.Username != wantUser {
			t.Fatalf("ResolveAuth(%q) = %q, want %q", target, ac.Username, wantUser)
		}
	}

	// 3. Ambient credsStore / credHelpers / auths queried with URL-form targets
	// ("https://ghcr.io/org/repo" and "https://index.docker.io/v1/").
	ambDir := t.TempDir()
	ghcrInline := base64.StdEncoding.EncodeToString([]byte("ghcr-inline:secret"))
	ambJSON := `{
		"credsStore": "echo",
		"credHelpers": {
			"https://tok.example.io": "token"
		},
		"auths": {
			"https://ghcr.io": {"auth": "` + ghcrInline + `"}
		}
	}`
	if err := os.WriteFile(filepath.Join(ambDir, "config.json"), []byte(ambJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DOCKER_CONFIG", ambDir)

	ambKC := NewKeychain(WithEnableDefaultKeychain())
	hubAmb, err := ambKC.ResolveAuth(context.Background(), "https://index.docker.io/v1/")
	if err != nil {
		t.Fatal(err)
	}
	if hubAmb.Username != "helper-user" || hubAmb.Password != "pw:"+defaultDockerHubAuthKey {
		t.Fatalf("ambient credsStore for https://index.docker.io/v1/ = %+v, want pw:%s", hubAmb, defaultDockerHubAuthKey)
	}
	ghcrAmb, err := ambKC.ResolveAuth(context.Background(), "https://ghcr.io/org/repo")
	if err != nil {
		t.Fatal(err)
	}
	// credsStore ("echo") runs before inline auths and MUST receive "ghcr.io", never "https:".
	if ghcrAmb.Username != "helper-user" || ghcrAmb.Password != "pw:ghcr.io" {
		t.Fatalf("ambient credsStore for https://ghcr.io/org/repo = %+v, want pw:ghcr.io", ghcrAmb)
	}
	tokAmb, err := ambKC.ResolveAuth(context.Background(), "https://tok.example.io/org/repo/")
	if err != nil || tokAmb.IdentityToken != "tok-secret-123" {
		t.Fatalf("ambient credHelpers for https://tok.example.io/org/repo/ = (%+v, %v)", tokAmb, err)
	}
	// Inline auths alone (without credsStore) queried via URL target.
	inlineOnlyDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(inlineOnlyDir, "config.json"), []byte(`{"auths":{"https://ghcr.io":{"auth":"`+ghcrInline+`"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DOCKER_CONFIG", inlineOnlyDir)
	if got := resolvedUser(t, ambKC, "https://ghcr.io/org/repo"); got != "ghcr-inline" {
		t.Fatalf("ambient inline auths for https://ghcr.io/org/repo = %q, want ghcr-inline", got)
	}
	if emptyAmb, err := ambKC.ResolveAuth(context.Background(), "https://"); err != nil || !emptyAmb.IsZero() {
		t.Fatalf("ambient ResolveAuth(https://) = (%+v, %v), want zero", emptyAmb, err)
	}

	// 4. End-to-end OCIFS.Pull and Registry.Resolve across aliased/cased/schemed WithAuthSource prefixes.
	amd64 := Platform{OS: "linux", Architecture: "amd64"}
	fixture := testPlatformImage(t, oci.ToV1Platform(amd64), "hello", "world")
	wantDigV1, err := fixture.Digest()
	if err != nil {
		t.Fatal(err)
	}
	innerReg := newInProcessMultiHostAuthRegistry(t, fixture, map[string][2]string{
		"index.docker.io/myorg/app": {"hub-myorg", "pw-org"},
		"index.docker.io/other/app": {"hub-override", "pw2"},
		"ghcr.io/myorg/app":         {"ghcr-myorg", "pw-ghcr"},
		"r.io/team/app":             {"r-team", "pw-team"},
		"unmatched.io/team/app":     {"nobody", "secret"},
	})

	storeOpts := append([]Option{
		WithWorkDir(filepath.Join(t.TempDir(), "work")),
		WithDefaultPlatform(amd64),
		WithPullPolicy(PullAlways),
		WithTransport(innerReg),
	}, authOpts...)
	ofs, err := New(storeOpts...)
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()
	reg := ofs.Registry()

	for _, ref := range []string{
		"docker.io/myorg/app:v1",
		"index.docker.io/myorg/app:v1",
		"registry-1.docker.io/myorg/app:v1",
		"docker.io/other/app:v1",
		"ghcr.io/myorg/app:v1",
		"r.io/team/app:v1",
	} {
		gotDig, rErr := reg.Resolve(context.Background(), ref)
		if rErr != nil {
			t.Fatalf("Registry.Resolve(%q): %v", ref, rErr)
		}
		if gotDig.String() != wantDigV1.String() {
			t.Fatalf("Registry.Resolve(%q) = %s, want %s", ref, gotDig, wantDigV1)
		}
		pulled, pErr := ofs.Pull(context.Background(), ref)
		if pErr != nil {
			t.Fatalf("OCIFS.Pull(%q): %v", ref, pErr)
		}
		if pulled.Digest().String() != wantDigV1.String() {
			t.Fatalf("OCIFS.Pull(%q) = %s, want %s", ref, pulled.Digest(), wantDigV1)
		}
	}

	// Unmatched registry must receive anonymous credentials (not the ignored "" WithAuthSource!) and be refused.
	if _, err := reg.Resolve(context.Background(), "unmatched.io/team/app:v1"); !errors.Is(err, ErrRegistry) {
		t.Fatalf("Registry.Resolve(unmatched) = %v, want ErrRegistry", err)
	}
	if _, err := ofs.Pull(context.Background(), "unmatched.io/team/app:v1"); !errors.Is(err, ErrRegistry) {
		t.Fatalf("OCIFS.Pull(unmatched) = %v, want ErrRegistry", err)
	}
}

func newInProcessMultiHostAuthRegistry(t *testing.T, img v1.Image, repoCreds map[string][2]string) http.RoundTripper {
	t.Helper()
	inner := registry.New(registry.Logger(log.New(io.Discard, "", 0)))
	open := handlerRoundTripper{h: inner}
	for repoKey := range repoCreds {
		ref, err := name.ParseReference(repoKey + ":v1")
		if err != nil {
			t.Fatal(err)
		}
		if err := remote.Write(ref, img, remote.WithTransport(open)); err != nil {
			t.Fatal(err)
		}
	}

	extractRepo := func(urlPath string) string {
		rest, ok := strings.CutPrefix(urlPath, "/v2/")
		if !ok || rest == "" {
			return ""
		}
		for _, marker := range []string{"/manifests/", "/blobs/"} {
			if idx := strings.Index(rest, marker); idx > 0 {
				return rest[:idx]
			}
		}
		return ""
	}

	gated := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := canonicalRegistryHost(r.URL.Host)
		if host == "" {
			host = canonicalRegistryHost(r.Host)
		}
		if r.URL.Path == "/token" {
			scope := r.URL.Query().Get("scope")
			repo := ""
			if after, ok := strings.CutPrefix(scope, "repository:"); ok {
				repo, _, _ = strings.Cut(after, ":")
			}
			key := host
			if repo != "" {
				key = host + "/" + repo
			}
			want, ok := repoCreds[key]
			u, p, hasBasic := r.BasicAuth()
			if !ok || !hasBasic || u != want[0] || p != want[1] {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"token":"tok:`+key+`"}`)
			return
		}

		repo := extractRepo(r.URL.Path)
		if repo == "" {
			if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer tok:"+host+"/") {
				w.Header().Set("WWW-Authenticate", `Bearer realm="https://`+r.URL.Host+`/token",service="fixture"`)
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			inner.ServeHTTP(w, r)
			return
		}
		key := host + "/" + repo
		if r.Header.Get("Authorization") != "Bearer tok:"+key {
			w.Header().Set("WWW-Authenticate", `Bearer realm="https://`+r.URL.Host+`/token",service="fixture",scope="repository:`+repo+`:pull"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		inner.ServeHTTP(w, r)
	})
	return handlerRoundTripper{h: gated}
}
