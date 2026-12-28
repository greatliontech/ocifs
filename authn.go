package ocifs

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
	"unicode"
)

const (
	// MaxAuthConfigBytes bounds the size of an ambient Docker/Podman
	// credential configuration file or DOCKER_AUTH_CONFIG payload.
	MaxAuthConfigBytes = 1 << 20

	// MaxAuthHelperBytes bounds stdout read from a docker-credential-*
	// helper process so a runaway helper cannot exhaust memory.
	MaxAuthHelperBytes = 1 << 20

	maxAuthHelperStderrBytes = 64 << 10
	authHelperWaitDelay      = 250 * time.Millisecond
	tokenUsername            = "<token>"
	credsNotFoundMsg         = "credentials not found in native keychain"
	defaultRegistryHost      = "index.docker.io"
	defaultDockerHubAuthKey  = "https://index.docker.io/v1/"
)

type ocifsKeychain struct {
	creds                  map[string]AuthConfig
	includeDefaultKeychain bool
	getenv                 func(string) string
}

var _ Keychain = (*ocifsKeychain)(nil)

func (o *ocifsKeychain) env(key string) string {
	if o != nil && o.getenv != nil {
		return o.getenv(key)
	}
	return os.Getenv(key)
}

func (o *ocifsKeychain) homeDir() string {
	if o != nil && o.getenv != nil {
		if runtime.GOOS == "windows" {
			return cmp.Or(o.getenv("USERPROFILE"), o.getenv("HOME"))
		}
		return o.getenv("HOME")
	}
	h, _ := os.UserHomeDir()
	return h
}

// ResolveAuth picks the credential whose configured registry or
// registry/repository prefix is the longest match for target. With no
// match, the ambient default keychain applies when enabled — honoring
// ctx cancellation and output bounds across credential helper
// subprocesses — else a zero AuthConfig for anonymous access
// (REQ-api-keychain).
func (o *ocifsKeychain) ResolveAuth(ctx context.Context, target string) (AuthConfig, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return AuthConfig{}, err
	}
	if o == nil {
		return AuthConfig{}, nil
	}
	normTarget := normalizeAuthKey(target)
	if normTarget == "" {
		return AuthConfig{}, nil
	}
	best, found := "", false
	for k := range o.creds {
		if prefixMatches(normTarget, k) && (!found || len(k) > len(best)) {
			best, found = k, true
		}
	}
	if found {
		return o.creds[best], nil
	}
	if o.includeDefaultKeychain {
		return o.resolveAmbientKeychain(ctx, normTarget)
	}
	return AuthConfig{}, nil
}

// prefixMatches reports whether prefix matches target at a
// path-segment boundary: the target is the prefix or continues with
// a path separator. A prefix never matches inside a segment —
// credentials scoped to r.io/team must not reach r.io/teammate
// (REQ-api-keychain).
func prefixMatches(target, prefix string) bool {
	if target == "" || prefix == "" {
		return false
	}
	if !strings.HasPrefix(target, prefix) {
		return false
	}
	return len(target) == len(prefix) || target[len(prefix)] == '/'
}

type dockerConfigFile struct {
	Auths       map[string]dockerAuthEntry `json:"auths"`
	CredsStore  string                     `json:"credsStore"`
	CredHelpers map[string]string          `json:"credHelpers"`
}

type dockerAuthEntry struct {
	Username      string `json:"username"`
	Password      string `json:"password"`
	Auth          string `json:"auth"`
	IdentityToken string `json:"identitytoken"`
	RegistryToken string `json:"registrytoken"`
}

type helperResponse struct {
	ServerURL string `json:"ServerURL"`
	Username  string `json:"Username"`
	Secret    string `json:"Secret"`
}

func (o *ocifsKeychain) resolveAmbientKeychain(ctx context.Context, target string) (AuthConfig, error) {
	if envRaw := o.env("DOCKER_AUTH_CONFIG"); envRaw != "" {
		if len(envRaw) > MaxAuthConfigBytes {
			return AuthConfig{}, &AuthError{Kind: AuthConfigTooLarge, Source: "DOCKER_AUTH_CONFIG"}
		}
		var envCfg dockerConfigFile
		if err := json.Unmarshal([]byte(envRaw), &envCfg); err != nil {
			return AuthConfig{}, &AuthError{Kind: AuthConfigParse, Source: "DOCKER_AUTH_CONFIG", detail: err.Error()}
		}
		auth, err := o.resolveFromConfig(ctx, &envCfg, "DOCKER_AUTH_CONFIG", target)
		if err != nil {
			return AuthConfig{}, err
		}
		if !auth.IsZero() {
			return auth, nil
		}
	}

	for _, cfgPath := range o.ambientConfigPaths() {
		if err := ctx.Err(); err != nil {
			return AuthConfig{}, err
		}
		cfg, err := loadDockerConfigFile(cfgPath)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				// Ambient config disappeared between Stat and Open. Skip it.
				continue
			}
			return AuthConfig{}, err
		}
		auth, err := o.resolveFromConfig(ctx, cfg, cfgPath, target)
		if err != nil {
			return AuthConfig{}, err
		}
		if !auth.IsZero() {
			return auth, nil
		}
	}
	return AuthConfig{}, nil
}

func (o *ocifsKeychain) ambientConfigPaths() []string {
	home := o.homeDir()
	dockerCfg := o.env("DOCKER_CONFIG")
	regAuth := o.env("REGISTRY_AUTH_FILE")

	var candidates []string
	if dockerCfg != "" {
		candidates = append(candidates, filepath.Join(dockerCfg, "config.json"))
	}
	if regAuth != "" {
		candidates = append(candidates, filepath.Clean(regAuth))
	}
	if dockerCfg == "" && home != "" {
		candidates = append(candidates, filepath.Join(home, ".docker", "config.json"))
	}
	if regAuth == "" {
		if xdgRun := o.env("XDG_RUNTIME_DIR"); xdgRun != "" {
			candidates = append(candidates, filepath.Join(xdgRun, "containers", "auth.json"))
		}
		configDir := o.env("XDG_CONFIG_HOME")
		if configDir == "" && home != "" {
			configDir = filepath.Join(home, ".config")
		}
		if configDir != "" {
			candidates = append(candidates, filepath.Join(configDir, "containers", "auth.json"))
		}
	}

	var existing []string
	seen := make(map[string]bool, len(candidates))
	for _, p := range candidates {
		clean := filepath.Clean(p)
		if seen[clean] {
			continue
		}
		seen[clean] = true
		if regularFileExists(clean) {
			existing = append(existing, clean)
		}
	}
	return existing
}

func regularFileExists(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && !fi.IsDir()
}

func loadDockerConfigFile(path string) (*dockerConfigFile, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		return nil, &AuthError{Kind: AuthConfigParse, Source: path, Err: err}
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, MaxAuthConfigBytes+1))
	if err != nil {
		return nil, &AuthError{Kind: AuthConfigParse, Source: path, Err: err}
	}
	if len(raw) > MaxAuthConfigBytes {
		return nil, &AuthError{Kind: AuthConfigTooLarge, Source: path}
	}
	var cfg dockerConfigFile
	if len(bytes.TrimSpace(raw)) == 0 {
		return &cfg, nil
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, &AuthError{Kind: AuthConfigParse, Source: path, detail: err.Error()}
	}
	return &cfg, nil
}

func (o *ocifsKeychain) resolveFromConfig(ctx context.Context, cfg *dockerConfigFile, source, target string) (AuthConfig, error) {
	normTarget := normalizeAuthKey(target)
	if normTarget == "" {
		return AuthConfig{}, nil
	}
	prefixes := targetSegmentPrefixes(normTarget)
	reg, _, _ := strings.Cut(normTarget, "/")

	// 1. Per-registry / per-repository credHelpers (longest segment prefix wins).
	for _, pfx := range prefixes {
		if helper, serverKey := matchCredHelper(cfg.CredHelpers, pfx); helper != "" {
			ac, found, err := o.execCredentialHelper(ctx, helper, serverKey)
			if err != nil {
				return AuthConfig{}, err
			}
			if found {
				return ac, nil
			}
		}
	}

	// 2. Global credsStore queried once at the registry level.
	if cfg.CredsStore != "" {
		serverKey := registryServerKey(reg)
		ac, found, err := o.execCredentialHelper(ctx, cfg.CredsStore, serverKey)
		if err != nil {
			return AuthConfig{}, err
		}
		if found {
			return ac, nil
		}
	}

	// 3. Inline auths (longest segment prefix wins, supporting both
	//    registry-level Docker auths and repository-scoped Podman auths).
	for _, pfx := range prefixes {
		ac, err := matchFileAuth(cfg.Auths, pfx)
		if err != nil {
			var ae *AuthError
			if errors.As(err, &ae) && ae.Source == "" {
				cp := *ae
				cp.Source = source
				return AuthConfig{}, &cp
			}
			return AuthConfig{}, err
		}
		if !ac.IsZero() {
			return ac, nil
		}
	}
	return AuthConfig{}, nil
}

func targetSegmentPrefixes(target string) []string {
	full := normalizeAuthKey(target)
	if full == "" {
		return nil
	}
	var out []string
	for cur := full; ; {
		out = append(out, cur)
		idx := strings.LastIndexByte(cur, '/')
		if idx < 0 {
			break
		}
		cur = cur[:idx]
	}
	return out
}

func canonicalRegistryHost(host string) string {
	h := strings.ToLower(strings.TrimSpace(host))
	switch h {
	case "docker.io", "registry-1.docker.io", defaultRegistryHost:
		return defaultRegistryHost
	}
	return h
}

func registryServerKey(reg string) string {
	if canonicalRegistryHost(reg) == defaultRegistryHost {
		return defaultDockerHubAuthKey
	}
	return strings.ToLower(strings.TrimSpace(reg))
}

func matchCredHelper(helpers map[string]string, normTarget string) (helper, serverKey string) {
	if len(helpers) == 0 {
		return "", ""
	}
	bestRaw := ""
	found := false
	for rawK, h := range helpers {
		if h == "" {
			continue
		}
		if normalizeAuthKey(rawK) == normTarget && (!found || rawK < bestRaw) {
			bestRaw = rawK
			found = true
		}
	}
	if !found {
		return "", ""
	}
	return helpers[bestRaw], bestRaw
}

func matchFileAuth(auths map[string]dockerAuthEntry, normTarget string) (AuthConfig, error) {
	if len(auths) == 0 {
		return AuthConfig{}, nil
	}
	bestRaw := ""
	found := false
	for rawK, entry := range auths {
		if entry == (dockerAuthEntry{}) {
			continue
		}
		if normalizeAuthKey(rawK) == normTarget && (!found || rawK < bestRaw) {
			bestRaw = rawK
			found = true
		}
	}
	if !found {
		return AuthConfig{}, nil
	}
	return decodeAuthEntry(auths[bestRaw])
}

// normalizeAuthKey canonicalizes registry/repository prefixes and
// Docker/Podman config keys as a total idempotent projection:
//   - strips outer whitespace and rejects interior whitespace, ASCII
//     control characters, or backslashes.
//   - strips http(s):// schemes (case-insensitively), rejecting empty
//     URL authorities (such as "https://" or "https:///v1/") and
//     invalid authorities (".", "..", "http:", "https:").
//   - strips leading/trailing slashes, collapses interior "//", and
//     rejects "." or ".." path segments rather than cleaning/widening.
//   - strips legacy top-level /v1 or /v2 API suffixes ONLY when the key
//     carried an http(s):// scheme or trailing slash (so a scheme-less
//     repository key such as "r.io/v2" never widens to registry-wide "r.io").
//   - lowercases the registry hostname while preserving repository path case,
//     and unifies Docker Hub's historical hostnames onto index.docker.io.
func normalizeAuthKey(k string) string {
	s := strings.TrimSpace(k)
	if s == "" {
		return ""
	}
	for _, r := range s {
		if unicode.IsSpace(r) || r < 0x20 || r == 0x7f || r == '\\' {
			return ""
		}
	}
	lower := strings.ToLower(s)
	hadScheme := false
	switch {
	case strings.HasPrefix(lower, "https://"):
		s = s[len("https://"):]
		hadScheme = true
	case strings.HasPrefix(lower, "http://"):
		s = s[len("http://"):]
		hadScheme = true
	}
	if hadScheme && (s == "" || s[0] == '/') {
		return ""
	}
	hadTrailingSlash := strings.HasSuffix(s, "/")
	if !hadScheme {
		s = strings.TrimLeft(s, "/")
	}
	s = strings.TrimRight(s, "/")
	if s == "" {
		return ""
	}
	rawHost, rawRest, _ := strings.Cut(s, "/")
	host := canonicalRegistryHost(rawHost)
	if host == "." || host == ".." || host == "http:" || host == "https:" {
		return ""
	}
	var segs []string
	if rawRest != "" {
		for seg := range strings.SplitSeq(rawRest, "/") {
			if seg == "" {
				continue
			}
			if seg == "." || seg == ".." {
				return ""
			}
			segs = append(segs, seg)
		}
	}
	if (hadScheme || hadTrailingSlash) && len(segs) == 1 && (segs[0] == "v1" || segs[0] == "v2") {
		segs = nil
	}
	if len(segs) == 0 {
		return host
	}
	return host + "/" + strings.Join(segs, "/")
}

func decodeAuthEntry(e dockerAuthEntry) (AuthConfig, error) {
	username := e.Username
	password := e.Password
	if e.Auth != "" {
		raw, err := base64.StdEncoding.DecodeString(e.Auth)
		if err != nil {
			return AuthConfig{}, &AuthError{Kind: AuthInvalidBase64, detail: err.Error()}
		}
		u, p, ok := strings.Cut(string(raw), ":")
		if !ok {
			return AuthConfig{}, &AuthError{Kind: AuthInvalidBase64, detail: "missing ':' separator"}
		}
		username = u
		password = strings.Trim(p, "\x00")
	}
	return AuthConfig{
		Username:      username,
		Password:      password,
		IdentityToken: e.IdentityToken,
		RegistryToken: e.RegistryToken,
	}, nil
}

var forwardedHelperEnvKeys = [...]string{
	"PATH",
	"PATHEXT",
	"HOME",
	"USERPROFILE",
	"USER",
	"LOGNAME",
	"APPDATA",
	"LOCALAPPDATA",
	"PROGRAMDATA",
	"SYSTEMDRIVE",
	"SYSTEMROOT",
	"WINDIR",
	"COMSPEC",
	"TEMP",
	"TMP",
	"TMPDIR",
	"XDG_CONFIG_HOME",
	"XDG_RUNTIME_DIR",
	"XDG_DATA_HOME",
	"DBUS_SESSION_BUS_ADDRESS",
	"GNUPGHOME",
	"PASSWORD_STORE_DIR",
	"GPG_TTY",
	"DISPLAY",
	"WAYLAND_DISPLAY",
	"DOCKER_CONFIG",
	"REGISTRY_AUTH_FILE",
	"HTTP_PROXY",
	"HTTPS_PROXY",
	"NO_PROXY",
	"http_proxy",
	"https_proxy",
	"no_proxy",
	"SSL_CERT_FILE",
	"SSL_CERT_DIR",
	"AWS_PROFILE",
	"AWS_REGION",
	"AWS_DEFAULT_REGION",
	"AWS_ACCESS_KEY_ID",
	"AWS_SECRET_ACCESS_KEY",
	"AWS_SESSION_TOKEN",
	"AWS_SHARED_CREDENTIALS_FILE",
	"AWS_CONFIG_FILE",
	"AWS_CA_BUNDLE",
	"AWS_WEB_IDENTITY_TOKEN_FILE",
	"AWS_ROLE_ARN",
	"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
	"AWS_CONTAINER_CREDENTIALS_FULL_URI",
	"AWS_CONTAINER_AUTHORIZATION_TOKEN",
	"AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
	"GOOGLE_APPLICATION_CREDENTIALS",
	"CLOUDSDK_CONFIG",
	"AZURE_CONFIG_DIR",
	"AZURE_TENANT_ID",
	"AZURE_CLIENT_ID",
	"AZURE_CLIENT_SECRET",
	"AZURE_FEDERATED_TOKEN_FILE",
	"GH_TOKEN",
	"GITHUB_TOKEN",
	"GH_HOST",
}

func normEnvKey(k string) string {
	if runtime.GOOS == "windows" {
		return strings.ToUpper(k)
	}
	return k
}

func buildHelperEnv(getenv func(string) string) []string {
	ambient := os.Environ()
	seen := make(map[string]bool, len(forwardedHelperEnvKeys)+len(ambient))
	out := make([]string, 0, len(forwardedHelperEnvKeys)+8)

	addKey := func(k string) {
		if k == "" {
			return
		}
		nk := normEnvKey(k)
		if seen[nk] {
			return
		}
		if v := getenv(k); v != "" {
			seen[nk] = true
			out = append(out, k+"="+v)
		}
	}

	for _, k := range forwardedHelperEnvKeys {
		addKey(k)
	}
	for _, kv := range ambient {
		k, _, ok := strings.Cut(kv, "=")
		if !ok || k == "" {
			continue
		}
		addKey(k)
	}
	return out
}

func checkLookPathCandidate(prog, cand string) (string, error) {
	if !filepath.IsAbs(cand) {
		return "", &exec.Error{Name: prog, Err: exec.ErrDot}
	}
	return cand, nil
}

func lookPathInEnv(prog, pathEnv, pathExtEnv string) (string, error) {
	if runtime.GOOS == "windows" {
		var exts []string
		rawExt := cmp.Or(pathExtEnv, `.COM;.EXE;.BAT;.CMD`)
		for e := range strings.SplitSeq(rawExt, ";") {
			e = strings.TrimSpace(e)
			if e == "" {
				continue
			}
			if !strings.HasPrefix(e, ".") {
				e = "." + e
			}
			exts = append(exts, strings.ToLower(e))
		}
		hasExt := filepath.Ext(prog) != ""
		for _, dir := range filepath.SplitList(pathEnv) {
			if dir == "" {
				continue
			}
			if hasExt {
				cand := filepath.Join(dir, prog)
				if fi, err := os.Stat(cand); err == nil && !fi.IsDir() {
					return checkLookPathCandidate(prog, cand)
				}
			}
			for _, ext := range exts {
				cand := filepath.Join(dir, prog+ext)
				if fi, err := os.Stat(cand); err == nil && !fi.IsDir() {
					return checkLookPathCandidate(prog, cand)
				}
			}
		}
		return "", &exec.Error{Name: prog, Err: exec.ErrNotFound}
	}

	for _, dir := range filepath.SplitList(pathEnv) {
		if dir == "" {
			dir = "."
		}
		cand := filepath.Join(dir, prog)
		if fi, err := os.Stat(cand); err == nil && !fi.IsDir() && fi.Mode()&0o111 != 0 {
			return checkLookPathCandidate(prog, cand)
		}
	}
	return "", &exec.Error{Name: prog, Err: exec.ErrNotFound}
}

func (o *ocifsKeychain) execCredentialHelper(ctx context.Context, helper, serverKey string) (AuthConfig, bool, error) {
	if helper == "" || strings.ContainsAny(helper, `/\:`+"\x00") || helper == "." || helper == ".." {
		return AuthConfig{}, false, &AuthError{Kind: AuthInvalidHelperName, Source: helper}
	}
	if err := ctx.Err(); err != nil {
		return AuthConfig{}, false, err
	}

	prog := "docker-credential-" + helper
	execPath := prog
	var childEnv []string
	if o != nil && o.getenv != nil {
		resolved, lErr := lookPathInEnv(prog, o.getenv("PATH"), o.getenv("PATHEXT"))
		if lErr != nil {
			return AuthConfig{}, false, &AuthError{Kind: AuthHelperExec, Source: prog, Err: lErr}
		}
		execPath = resolved
		childEnv = buildHelperEnv(o.getenv)
	}

	cmd := exec.CommandContext(ctx, execPath, "get")
	if childEnv != nil {
		cmd.Env = childEnv
	}
	cmd.Stdin = strings.NewReader(serverKey)
	cmd.WaitDelay = authHelperWaitDelay

	stdout := limitedBuffer{limit: MaxAuthHelperBytes}
	stderr := limitedBuffer{limit: maxAuthHelperStderrBytes, discardOnOverflow: true}
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return AuthConfig{}, false, &AuthError{Kind: AuthHelperExec, Source: prog, Err: ctxErr}
		}
		if stdout.exceeded {
			return AuthConfig{}, false, &AuthError{Kind: AuthHelperOutputTooLarge, Source: prog}
		}
		outTrim := strings.TrimSpace(stdout.buf.String())
		errTrim := strings.TrimSpace(stderr.buf.String())
		if outTrim == credsNotFoundMsg || errTrim == credsNotFoundMsg {
			return AuthConfig{}, false, nil
		}
		return AuthConfig{}, false, &AuthError{Kind: AuthHelperExec, Source: prog, Err: err}
	}

	raw := bytes.TrimSpace(stdout.buf.Bytes())
	if len(raw) == 0 || string(raw) == credsNotFoundMsg {
		return AuthConfig{}, false, nil
	}
	var resp helperResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return AuthConfig{}, false, &AuthError{Kind: AuthHelperOutputParse, Source: prog, detail: err.Error()}
	}
	if resp.Username == "" && resp.Secret == "" {
		return AuthConfig{}, false, nil
	}
	if resp.Username == tokenUsername {
		return AuthConfig{IdentityToken: resp.Secret}, true, nil
	}
	return AuthConfig{Username: resp.Username, Password: resp.Secret}, true, nil
}

type limitedBuffer struct {
	buf               bytes.Buffer
	limit             int
	exceeded          bool
	discardOnOverflow bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	rem := b.limit - b.buf.Len()
	if len(p) <= rem {
		return b.buf.Write(p)
	}
	if rem > 0 {
		_, _ = b.buf.Write(p[:rem])
	}
	b.exceeded = true
	if b.discardOnOverflow {
		return len(p), nil
	}
	return 0, errAuthOutputLimit
}
