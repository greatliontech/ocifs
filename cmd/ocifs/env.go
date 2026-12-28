package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/user"
	"path"
	"runtime"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/greatliontech/ocifs"
	"github.com/spf13/cobra"
)

type cliEnv struct {
	cwd       string
	goos      string
	getenv    func(string) string
	userHome  func() (string, error)
	stdin     io.Reader
	stdout    io.Writer
	stderr    io.Writer
	transport http.RoundTripper
	sigCh     <-chan os.Signal
}

func osUserEntryHome() (string, error) {
	u, err := user.Current()
	if err != nil {
		return "", err
	}
	return u.HomeDir, nil
}

func defaultCLIEnv() cliEnv {
	return cliEnv{
		goos:     runtime.GOOS,
		userHome: osUserEntryHome,
		stdin:    os.Stdin,
		stdout:   os.Stdout,
		stderr:   os.Stderr,
	}
}

func (e cliEnv) effectiveGOOS() string {
	if e.goos != "" {
		return e.goos
	}
	return runtime.GOOS
}

func (e cliEnv) effectiveGetenv() func(string) string {
	if e.getenv != nil {
		return e.getenv
	}
	return os.Getenv
}

func (e cliEnv) get(key string) string {
	return e.effectiveGetenv()(key)
}

func (e cliEnv) effectiveCwd() string {
	if e.cwd != "" {
		return e.cwd
	}
	if wd, err := os.Getwd(); err == nil {
		return wd
	}
	return "."
}

func (e cliEnv) effectiveStdin() io.Reader {
	if e.stdin != nil {
		return e.stdin
	}
	return strings.NewReader("")
}

func (e cliEnv) effectiveStdout() io.Writer {
	if e.stdout != nil {
		return e.stdout
	}
	return io.Discard
}

func (e cliEnv) effectiveStderr() io.Writer {
	if e.stderr != nil {
		return e.stderr
	}
	return io.Discard
}

func isASCIIAlpha(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
}

func isWinSep(c byte) bool {
	return c == '\\' || c == '/'
}

func toUpperASCII(c byte) byte {
	if c >= 'a' && c <= 'z' {
		return c - ('a' - 'A')
	}
	return c
}

func winFromSlash(p string) string {
	return strings.ReplaceAll(p, "/", `\`)
}

func cutWinPath(p string) (before, after string, found bool) {
	for i := range len(p) {
		if isWinSep(p[i]) {
			return p[:i], p[i+1:], true
		}
	}
	return p, "", false
}

func winHasPrefixFold(s, prefix string) bool {
	if len(s) < len(prefix) {
		return false
	}
	for i := range len(prefix) {
		if isWinSep(prefix[i]) {
			if !isWinSep(s[i]) {
				return false
			}
		} else if toUpperASCII(s[i]) != prefix[i] {
			return false
		}
	}
	return len(s) == len(prefix) || isWinSep(s[len(prefix)])
}

func winUNCLen(p string, prefixLen int) int {
	count := 0
	for i := prefixLen; i < len(p); i++ {
		if isWinSep(p[i]) {
			count++
			if count == 2 {
				return i
			}
		}
	}
	return len(p)
}

func validWinVolumeLen(p string, n int) int {
	for rem := p[:n]; rem != ""; {
		var seg string
		seg, rem, _ = cutWinPath(rem)
		if seg == ".." {
			return 0
		}
	}
	return n
}

func windowsVolumeLen(p string) int {
	if len(p) >= 2 && isASCIIAlpha(p[0]) && p[1] == ':' {
		return 2
	}
	if len(p) == 0 || !isWinSep(p[0]) {
		return 0
	}
	if winHasPrefixFold(p, `\\.`) || winHasPrefixFold(p, `\\?`) || winHasPrefixFold(p, `\??`) {
		if len(p) == 3 {
			return 3
		}
		if winHasPrefixFold(p[4:], "UNC") {
			return validWinVolumeLen(p, winUNCLen(p, len(`\\.\UNC\`)))
		}
		_, rest, ok := cutWinPath(p[4:])
		if !ok {
			return validWinVolumeLen(p, len(p))
		}
		return validWinVolumeLen(p, len(p)-len(rest)-1)
	}
	if len(p) >= 2 && isWinSep(p[1]) {
		return validWinVolumeLen(p, winUNCLen(p, 2))
	}
	return 0
}

func isValidWinVolumeSeg(s string) bool {
	return s != "" && s != "." && s != ".."
}

func hasValidWinUNCServerShare(rest string) bool {
	server, afterServer, ok := cutWinPath(rest)
	if !ok || !isValidWinVolumeSeg(server) {
		return false
	}
	share, _, _ := cutWinPath(afterServer)
	return isValidWinVolumeSeg(share)
}

func isWindowsAbsPath(p string) bool {
	if len(p) >= 3 && isASCIIAlpha(p[0]) && p[1] == ':' {
		return isWinSep(p[2])
	}
	if len(p) < 2 || !isWinSep(p[0]) {
		return false
	}
	if winHasPrefixFold(p, `\\.`) || winHasPrefixFold(p, `\\?`) || winHasPrefixFold(p, `\??`) {
		if len(p) <= 4 {
			return false
		}
		rest := p[4:]
		if winHasPrefixFold(rest, "UNC") {
			if len(rest) <= 4 {
				return false
			}
			return hasValidWinUNCServerShare(rest[4:])
		}
		dev, _, hasSep := cutWinPath(rest)
		return hasSep && isValidWinVolumeSeg(dev)
	}
	if isWinSep(p[1]) {
		return hasValidWinUNCServerShare(p[2:])
	}
	return false
}

func cleanWindowsPath(p string) string {
	volLen := windowsVolumeLen(p)
	rem := p[volLen:]
	if rem == "" {
		if volLen > 1 && isWinSep(p[0]) && isWinSep(p[1]) {
			return winFromSlash(p)
		}
		return winFromSlash(p) + "."
	}

	rooted := isWinSep(rem[0])
	n := len(rem)
	buf := make([]byte, 0, len(p)+2)
	r, dotdot := 0, 0
	if rooted {
		buf = append(buf, '\\')
		r, dotdot = 1, 1
	}

	for r < n {
		switch {
		case isWinSep(rem[r]):
			r++
		case rem[r] == '.' && (r+1 == n || isWinSep(rem[r+1])):
			r++
		case rem[r] == '.' && r+1 < n && rem[r+1] == '.' && (r+2 == n || isWinSep(rem[r+2])):
			r += 2
			switch {
			case len(buf) > dotdot:
				w := len(buf) - 1
				for w > dotdot && buf[w] != '\\' {
					w--
				}
				buf = buf[:w]
			case !rooted:
				if len(buf) > 0 {
					buf = append(buf, '\\')
				}
				buf = append(buf, '.', '.')
				dotdot = len(buf)
			}
		default:
			if (rooted && len(buf) != 1) || (!rooted && len(buf) != 0) {
				buf = append(buf, '\\')
			}
			for ; r < n && !isWinSep(rem[r]); r++ {
				buf = append(buf, rem[r])
			}
		}
	}

	if len(buf) == 0 {
		buf = append(buf, '.')
	}

	if volLen == 0 {
		if len(buf) >= 3 && buf[0] == '\\' && buf[1] == '?' && buf[2] == '?' {
			buf = append([]byte{'\\', '.'}, buf...)
		} else {
			for _, c := range buf {
				if c == '\\' {
					break
				}
				if c == ':' {
					buf = append([]byte{'.', '\\'}, buf...)
					break
				}
			}
		}
		return string(buf)
	}
	return winFromSlash(p[:volLen]) + string(buf)
}

func windowsDir(p string) string {
	volLen := windowsVolumeLen(p)
	vol := winFromSlash(p[:volLen])
	i := len(p) - 1
	for i >= volLen && !isWinSep(p[i]) {
		i--
	}
	dir := cleanWindowsPath(p[volLen : i+1])
	if dir == "." && len(vol) > 2 {
		return vol
	}
	return vol + dir
}

func isAbsForGOOS(goos, p string) bool {
	if goos == "windows" {
		return isWindowsAbsPath(p)
	}
	return path.IsAbs(p)
}

func cleanPathForGOOS(goos, p string) string {
	if goos == "windows" {
		return cleanWindowsPath(p)
	}
	return path.Clean(p)
}

func dirForGOOS(goos, p string) string {
	if goos == "windows" {
		return windowsDir(p)
	}
	return path.Dir(p)
}

func resolveWindowsPath(baseDir, p string) string {
	if p == "" {
		return cleanWindowsPath(baseDir)
	}
	if isWindowsAbsPath(p) || baseDir == "" {
		return cleanWindowsPath(p)
	}
	pVol := windowsVolumeLen(p)
	bVol := windowsVolumeLen(baseDir)
	if pVol == 0 && isWinSep(p[0]) {
		if bVol > 0 {
			return cleanWindowsPath(baseDir[:bVol] + p)
		}
		return cleanWindowsPath(p)
	}
	if pVol == 2 && p[1] == ':' {
		if bVol == 2 && strings.EqualFold(baseDir[:2], p[:2]) {
			if len(baseDir) > 0 && (isWinSep(baseDir[len(baseDir)-1]) || baseDir[len(baseDir)-1] == ':') {
				return cleanWindowsPath(baseDir + p[2:])
			}
			return cleanWindowsPath(baseDir + `\` + p[2:])
		}
		return cleanWindowsPath(p)
	}
	if pVol > 0 {
		return cleanWindowsPath(p)
	}
	if len(baseDir) > 0 && (isWinSep(baseDir[len(baseDir)-1]) || baseDir[len(baseDir)-1] == ':') {
		return cleanWindowsPath(baseDir + p)
	}
	return cleanWindowsPath(baseDir + `\` + p)
}

func resolvePOSIXPath(baseDir, p string) string {
	if path.IsAbs(p) {
		return path.Clean(p)
	}
	return path.Clean(path.Join(baseDir, p))
}

func resolvePathForGOOS(goos, baseDir, p string) string {
	if goos == "windows" {
		return resolveWindowsPath(baseDir, p)
	}
	return resolvePOSIXPath(baseDir, p)
}

func (e cliEnv) resolvePath(p string) string {
	return resolvePathForGOOS(e.effectiveGOOS(), e.effectiveCwd(), p)
}

func (e cliEnv) resolveWorkDir(workdirChanged bool, workdirFlag string) (string, error) {
	if workdirChanged {
		if strings.TrimSpace(workdirFlag) == "" {
			return "", &cliUsageError{kind: usageErrEmptyValue, flag: "--workdir"}
		}
		return e.resolvePath(workdirFlag), nil
	}
	if raw := e.get("OCIFS_WORKDIR"); raw != "" {
		if strings.TrimSpace(raw) == "" {
			return "", &cliUsageError{kind: usageErrEmptyValue, flag: "OCIFS_WORKDIR"}
		}
		return e.resolvePath(raw), nil
	}
	var homeFn func() (string, error)
	if e.getenv == nil {
		homeFn = e.userHome
		if homeFn == nil {
			homeFn = osUserEntryHome
		}
	} else if e.userHome != nil {
		homeFn = e.userHome
	}
	return resolveDefaultWorkDir(e.effectiveGOOS(), e.effectiveGetenv(), homeFn)
}

func resolveHome(goos string, get func(string) string, userHome func() (string, error)) string {
	var envHome string
	if goos == "windows" {
		envHome = get("USERPROFILE")
	} else {
		envHome = get("HOME")
	}
	if isAbsForGOOS(goos, envHome) {
		return envHome
	}
	if userHome != nil {
		if h, err := userHome(); err == nil && isAbsForGOOS(goos, h) {
			return h
		}
	}
	return ""
}

func resolveDefaultWorkDir(goos string, getenv func(string) string, userHome func() (string, error)) (string, error) {
	get := getenv
	if get == nil {
		get = os.Getenv
	}
	switch goos {
	case "darwin":
		home := resolveHome("darwin", get, userHome)
		if home == "" {
			return "", errNoDefaultWorkDir
		}
		return resolvePOSIXPath(home, "Library/Application Support/ocifs"), nil
	case "windows":
		if localAppData := get("LOCALAPPDATA"); isWindowsAbsPath(localAppData) {
			return resolveWindowsPath(localAppData, "ocifs"), nil
		}
		home := resolveHome("windows", get, userHome)
		if home == "" {
			return "", errNoDefaultWorkDir
		}
		return resolveWindowsPath(home, `AppData\Local\ocifs`), nil
	default:
		if xdg := get("XDG_DATA_HOME"); path.IsAbs(xdg) {
			return resolvePOSIXPath(xdg, "ocifs"), nil
		}
		home := resolveHome(goos, get, userHome)
		if home == "" {
			return "", errNoDefaultWorkDir
		}
		return resolvePOSIXPath(home, ".local/share/ocifs"), nil
	}
}

func parsePolicyValue(raw string) (ocifs.PullPolicy, error) {
	switch raw {
	case "if-not-present":
		return ocifs.PullIfNotPresent, nil
	case "always":
		return ocifs.PullAlways, nil
	case "never":
		return ocifs.PullNever, nil
	default:
		return 0, &cliUsageError{kind: usageErrInvalidChoice, flag: "--policy", value: raw}
	}
}

func parseOptionalPolicyFlag(cmd *cobra.Command, raw string) (*ocifs.PullPolicy, error) {
	if !cmd.Flags().Changed("policy") {
		return nil, nil
	}
	p, err := parsePolicyValue(raw)
	if err != nil {
		return nil, err
	}
	return &p, nil
}

func parseCompressionValue(raw, flagName string) (ocifs.Compression, error) {
	switch raw {
	case "", "gzip":
		return ocifs.CompressionGzip, nil
	case "zstd":
		return ocifs.CompressionZstd, nil
	case "none":
		return ocifs.CompressionNone, nil
	default:
		return 0, &cliUsageError{kind: usageErrInvalidChoice, flag: flagName, value: raw}
	}
}

func (e cliEnv) baseOptions() []ocifs.Option {
	opts := []ocifs.Option{
		ocifs.WithEnableDefaultKeychain(),
		ocifs.WithGetenv(e.effectiveGetenv()),
	}
	if e.transport != nil {
		opts = append(opts, ocifs.WithTransport(e.transport))
	}
	return opts
}

func (e cliEnv) newRegistry() *ocifs.Registry {
	return ocifs.NewRegistry(e.baseOptions()...)
}

func (e cliEnv) openStoreAt(workDir string, autoGC bool, extraOpts ...ocifs.Option) (*ocifs.OCIFS, error) {
	opts := append([]ocifs.Option{
		ocifs.WithWorkDir(workDir),
		ocifs.WithAutoGC(autoGC),
	}, e.baseOptions()...)
	opts = append(opts, extraOpts...)
	return ocifs.New(opts...)
}

func (e cliEnv) openStore(cmd *cobra.Command, workdirFlag string, autoGC bool, extraOpts ...ocifs.Option) (*ocifs.OCIFS, error) {
	workDir, err := e.resolveWorkDir(cmd.Flags().Changed("workdir"), workdirFlag)
	if err != nil {
		return nil, err
	}
	return e.openStoreAt(workDir, autoGC, extraOpts...)
}

func exportStoreIndex(ctx context.Context, ofs *ocifs.OCIFS, source string, plat *ocifs.Platform, policy *ocifs.PullPolicy) (*ocifs.Index, error) {
	if h, ok := parseBareOrLocalDigest(source); ok {
		var idxOpts []ocifs.IndexOption
		if plat != nil {
			idxOpts = append(idxOpts, ocifs.IndexWithPlatform(*plat))
		}
		return ofs.Index(ctx, h, idxOpts...)
	}
	var pullOpts []ocifs.PullOption
	if plat != nil {
		pullOpts = append(pullOpts, ocifs.PullWithPlatform(*plat))
	}
	if policy != nil {
		pullOpts = append(pullOpts, ocifs.PullWithPolicy(*policy))
	}
	img, err := ofs.Pull(ctx, source, pullOpts...)
	if err != nil {
		return nil, err
	}
	return img.Index(ctx)
}

func stageArchiveFile(parentDir, outPath string, replace bool, writeFn func(io.Writer) error) error {
	tmpFile, err := os.CreateTemp(parentDir, ".ocifs-archive-*")
	if err != nil {
		return &cliOpError{op: "stage archive", path: outPath, err: err}
	}
	tmpPath := tmpFile.Name()
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := writeFn(tmpFile); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Chmod(0o644); err != nil {
		_ = tmpFile.Close()
		return &cliOpError{op: "chmod staged archive", path: outPath, err: err}
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return &cliOpError{op: "sync staged archive", path: outPath, err: err}
	}
	if err := tmpFile.Close(); err != nil {
		return &cliOpError{op: "close staged archive", path: outPath, err: err}
	}
	if replace {
		if err := os.Rename(tmpPath, outPath); err != nil {
			return &cliOpError{op: "commit archive", path: outPath, err: err}
		}
		committed = true
		return nil
	}
	linkErr := os.Link(tmpPath, outPath)
	_ = os.Remove(tmpPath)
	committed = true
	if linkErr != nil {
		if errors.Is(linkErr, fs.ErrExist) {
			return &os.PathError{Op: "archive", Path: outPath, Err: fs.ErrExist}
		}
		return &cliOpError{op: "commit archive", path: outPath, err: linkErr}
	}
	return nil
}

func writeNewIndexArchiveFile(goos, outPath string, idx *ocifs.Index, comp ocifs.Compression) error {
	if _, err := os.Lstat(outPath); err == nil {
		return &os.PathError{Op: "archive", Path: outPath, Err: fs.ErrExist}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	parent := dirForGOOS(goos, outPath)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return &cliOpError{op: "stage archive", path: outPath, err: err}
	}
	return stageArchiveFile(parent, outPath, false, func(w io.Writer) error {
		return idx.WriteArchive(w, comp)
	})
}

type platformEntryJSON struct {
	Platform string `json:"platform"`
	Digest   string `json:"digest"`
}

func toPlatformEntriesJSON(in []ocifs.PlatformImage) []platformEntryJSON {
	out := make([]platformEntryJSON, 0, len(in))
	for _, p := range in {
		out = append(out, platformEntryJSON{
			Platform: p.Platform.String(),
			Digest:   p.Digest.String(),
		})
	}
	return out
}

func writeJSON(w io.Writer, v any) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return err
	}
	_, err := w.Write(buf.Bytes())
	return err
}

func writeLine(w io.Writer, s string) error {
	_, err := io.WriteString(w, s+"\n")
	return err
}

// displayCell returns s verbatim when s is valid UTF-8 containing only
// printable non-control runes (no tabs, newlines, C0/C1 controls, or Cf/Cc),
// and quotes s with strconv.QuoteToASCII otherwise so table output cannot
// forge columns or inject terminal control sequences.
func displayCell(s string) string {
	if !utf8.ValidString(s) {
		return strconv.QuoteToASCII(s)
	}
	for _, r := range s {
		if r == '\t' || r == '\n' || r == '\r' || !unicode.IsPrint(r) {
			return strconv.QuoteToASCII(s)
		}
	}
	return s
}
