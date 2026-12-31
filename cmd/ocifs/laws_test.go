package main

import (
	"errors"
	"go/parser"
	"go/token"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
	"unicode"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

func collectCommandPaths(cmd *cobra.Command, prefix []string) [][]string {
	var out [][]string
	out = append(out, prefix)
	for _, sub := range cmd.Commands() {
		next := make([]string, 0, len(prefix)+1)
		next = append(next, prefix...)
		next = append(next, sub.Name())
		out = append(out, collectCommandPaths(sub, next)...)
	}
	return out
}

// TestLawZeroThirdPartyRegistryClientImportsInProductionCLI mechanically
// verifies via go/ast that zero non-test cmd/ocifs/*.go files import
// github.com/google/go-containerregistry.
func TestLawZeroThirdPartyRegistryClientImportsInProductionCLI(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read cmd/ocifs dir: %v", err)
	}
	fset := token.NewFileSet()
	scanned := 0
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		scanned++
		f, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			pkgPath, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatalf("%s: unquote import %s: %v", name, imp.Path.Value, err)
			}
			if pkgPath == "github.com/google/go-containerregistry" ||
				strings.HasPrefix(pkgPath, "github.com/google/go-containerregistry/") {
				pos := fset.Position(imp.Pos())
				t.Fatalf("%s:%d: forbidden go-containerregistry import %q in non-test CLI file", name, pos.Line, pkgPath)
			}
		}
	}
	if scanned < 7 {
		t.Fatalf("expected >=7 non-test CLI .go files, scanned %d", scanned)
	}
}

// TestLawAllCommandsHelpCompletionAndVersionExitsZero walks every subcommand
// in the CLI tree and verifies help (-h, --help, help <path>), completion, and
// version output exit 0 on stdout with empty stderr and zero filesystem side
// effects.
func TestLawAllCommandsHelpCompletionAndVersionExitsZero(t *testing.T) {
	h := newHarness(t).cloneWithEnv(map[string]string{})
	tree := newRootCmd(h.env)
	paths := collectCommandPaths(tree, nil)
	if len(paths) < 20 {
		t.Fatalf("expected full command surface (>=20 nodes), got %d", len(paths))
	}

	// Root no-arg invocation and bare `help` print help to stdout and exit 0.
	code, out, errOut := h.run()
	if code != 0 || out == "" || errOut != "" {
		t.Fatalf("root no-arg: code=%d stdout=%dB stderr=%q", code, len(out), errOut)
	}
	code, out, errOut = h.run("help")
	if code != 0 || out == "" || errOut != "" {
		t.Fatalf("bare help: code=%d stdout=%dB stderr=%q", code, len(out), errOut)
	}
	codeNil, outNil, errNil := runCLI(nil, h.env, nil), h.stdout.String(), h.stderr.String()
	_ = outNil
	if codeNil != 0 || errNil != "" {
		t.Fatalf("root nil ctx/args: code=%d stderr=%q", codeNil, errNil)
	}

	for _, cmdPath := range paths {
		for _, flag := range []string{"-h", "--help"} {
			args := append(append([]string{}, cmdPath...), flag)
			code, out, errOut := h.run(args...)
			if code != 0 {
				t.Fatalf("%v: exit=%d, want 0 (stderr=%q)", args, code, errOut)
			}
			if out == "" {
				t.Fatalf("%v: empty help stdout", args)
			}
			if errOut != "" {
				t.Fatalf("%v: unexpected stderr %q", args, errOut)
			}
		}
		if len(cmdPath) > 0 && cmdPath[0] != "help" {
			helpArgs := append([]string{"help"}, cmdPath...)
			code, out, errOut := h.run(helpArgs...)
			if code != 0 || out == "" || errOut != "" {
				t.Fatalf("%v: exit=%d stdout=%dB stderr=%q", helpArgs, code, len(out), errOut)
			}
		}
	}

	for _, sh := range []string{"bash", "zsh", "fish", "powershell"} {
		code, out, errOut := h.run("completion", sh)
		if code != 0 || out == "" || errOut != "" {
			t.Fatalf("completion %s: code=%d stdout=%dB stderr=%q", sh, code, len(out), errOut)
		}
	}

	code, out, errOut = h.run("--version")
	if code != 0 || !strings.HasPrefix(out, "ocifs ") || errOut != "" {
		t.Fatalf("--version: code=%d out=%q stderr=%q", code, out, errOut)
	}
	code, out, errOut = h.run("version")
	if code != 0 || !strings.HasPrefix(out, "ocifs ") || errOut != "" {
		t.Fatalf("version: code=%d out=%q stderr=%q", code, out, errOut)
	}

	// Verify resolveVersion deterministic precedence law.
	if got := resolveVersion("v1.2.3", &debug.BuildInfo{Main: debug.Module{Version: "v0.9.0"}}, true); got != "v1.2.3" {
		t.Fatalf("resolveVersion stamped = %q, want v1.2.3", got)
	}
	if got := resolveVersion("dev", &debug.BuildInfo{Main: debug.Module{Version: "v0.18.0"}}, true); got != "v0.18.0" {
		t.Fatalf("resolveVersion buildinfo = %q, want v0.18.0", got)
	}
	if got := resolveVersion("dev", &debug.BuildInfo{Main: debug.Module{Version: "(devel)"}}, true); got != "dev" {
		t.Fatalf("resolveVersion devel = %q, want dev", got)
	}
	if got := resolveVersion("", nil, false); got != "dev" {
		t.Fatalf("resolveVersion fallback = %q, want dev", got)
	}

	// Neither cwd nor home was created by stateless help/version/completion calls.
	entries, err := os.ReadDir(h.rootDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("stateless meta/help commands created unexpected disk entries: %v", entries)
	}
}

// TestLawAllJSONOutputsParseCleanlyWithZeroNullArrays exercises --json across
// every JSON-producing command on empty and populated stores and verifies
// valid JSON with zero null values and zero stderr pollution.
func TestLawAllJSONOutputsParseCleanlyWithZeroNullArrays(t *testing.T) {
	srv, host := startLoopbackRegistry(t)
	h := newHarness(t)
	h.env.transport = srv.Client().Transport

	storeDir := filepath.Join(h.rootDir, "store")
	layerDir := filepath.Join(h.rootDir, "layer")
	if err := os.MkdirAll(filepath.Join(layerDir, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(layerDir, "bin", "hello"), []byte("#!/bin/sh\necho hi\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	layoutDir := filepath.Join(h.rootDir, "built-layout")
	builtArchive := filepath.Join(h.rootDir, "built-layout.tar.gz")
	savedDir := filepath.Join(h.rootDir, "saved-layout")
	savedArchive := filepath.Join(h.rootDir, "saved-layout.tar.zst")
	exportDir := filepath.Join(h.rootDir, "exported")
	archiveFile := filepath.Join(h.rootDir, "image.tar")
	tagRef := host + "/laws/app:v1"
	archiveTagRef := host + "/laws/app:v1-archive"

	// Empty store JSON views must emit [] rather than null for every slice.
	for _, args := range [][]string{
		{"version", "--json"},
		{"ls", "-w", storeDir, "--json"},
		{"ls", "refs", "-w", storeDir, "--json"},
		{"ls", "images", "-w", storeDir, "--json"},
		{"ls", "uppers", "-w", storeDir, "--json"},
		{"ls", "mounts", "-w", storeDir, "--json"},
		{"gc", "-w", storeDir, "--json"},
		{"rm", "all", "-w", storeDir, "--json"},
		{"rm", "all", "--gc", "-w", storeDir, "--json"},
	} {
		code, out, errOut := h.run(args...)
		if code != 0 || errOut != "" {
			t.Fatalf("%v: code=%d stderr=%q", args, code, errOut)
		}
		assertValidJSONWithoutNulls(t, strings.Join(args, " "), out)
	}

	// Stateless build + layout + archive + push + tags + carriers with empty
	// home/env (proving zero store creation when --load is omitted).
	stateless := h.cloneWithEnv(map[string]string{})
	stateless.env.transport = srv.Client().Transport

	for _, args := range [][]string{
		{"build", "--platform", "linux/amd64", "--layer", layerDir, "--entrypoint", "/bin/hello", "--layout", layoutDir, "--archive", builtArchive, "--push", tagRef, "--json"},
		{"layout", "verify", layoutDir, "--json"},
		{"push", layoutDir, tagRef, "--json"},
		{"push", builtArchive, archiveTagRef, "--json"},
		{"tags", host + "/laws/app", "--json"},
		{"carriers", tagRef, "--json"},
	} {
		code, out, errOut := stateless.run(args...)
		if code != 0 || errOut != "" {
			t.Fatalf("stateless %v: code=%d stderr=%q", args, code, errOut)
		}
		assertValidJSONWithoutNulls(t, strings.Join(args, " "), out)
	}

	// Store lifecycle JSON commands (including single-manifest resolve so
	// platforms: [] is verified non-null alongside index resolve).
	singleRef := host + "/laws/single:v1"
	pushSyntheticImage(t, singleRef, "linux", "amd64", []tarEntrySpec{{name: "only.txt", body: "1"}})

	code, loadOut, errOut := h.run("load", builtArchive, "-w", storeDir, "--json")
	if code != 0 || errOut != "" {
		t.Fatalf("load --json: code=%d stderr=%q", code, errOut)
	}
	loadedMap := assertValidJSONWithoutNulls(t, "load --json", loadOut).(map[string]any)
	localRef := loadedMap["local_ref"].(string)

	for _, args := range [][]string{
		{"resolve", singleRef, "-w", storeDir, "--json"},
		{"resolve", tagRef, "-w", storeDir, "--json"},
		{"pull", tagRef, "--platform", "linux/amd64", "-w", storeDir, "--json"},
		{"save", localRef, savedDir, "-w", storeDir, "--json"},
		{"save", "--archive", "--compression", "zstd", localRef, savedArchive, "-w", storeDir, "--json"},
		{"export", "--verify", tagRef, exportDir, "--platform", "linux/amd64", "-w", storeDir, "--json"},
		{"archive", tagRef, "--platform", "linux/amd64", "--format", "oci", "-o", archiveFile, "-w", storeDir, "--json"},
		{"ls", "-w", storeDir, "--json"},
		{"rm", "ref", singleRef, tagRef, "-w", storeDir, "--json"},
		{"rm", "image", localRef, "-w", storeDir, "--json"},
		{"gc", "--ignore-grace", "-w", storeDir, "--json"},
	} {
		code, out, errOut := h.run(args...)
		if code != 0 || errOut != "" {
			t.Fatalf("%v: code=%d stderr=%q", args, code, errOut)
		}
		assertValidJSONWithoutNulls(t, strings.Join(args, " "), out)
	}

	if runtime.GOOS == "linux" || runtime.GOOS == "darwin" {
		upperDir := filepath.Join(h.rootDir, "upper")
		if err := os.MkdirAll(upperDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(upperDir, "extra.txt"), []byte("ok"), 0o644); err != nil {
			t.Fatal(err)
		}
		code, out, errOut := h.run("commit", tagRef, "--platform", "linux/amd64", "--upper-dir", upperDir, "-w", storeDir, "--json")
		if code != 0 || errOut != "" {
			t.Fatalf("commit --json: code=%d stderr=%q", code, errOut)
		}
		assertValidJSONWithoutNulls(t, "commit --json", out)
	}
}

// TestLawDisplayCellNeverEmitsControlOrTabNewlineRunes verifies that
// displayCell escapes tabs, newlines, NULs, C0/C1 controls, Cf format runes,
// and invalid UTF-8 bytes while preserving printable Unicode verbatim.
func TestLawDisplayCellNeverEmitsControlOrTabNewlineRunes(t *testing.T) {
	if got := displayCell("plain/path-1.0_ok"); got != "plain/path-1.0_ok" {
		t.Fatalf("displayCell altered printable ASCII: %q", got)
	}
	if got := displayCell("αβγ/日本語"); got != "αβγ/日本語" {
		t.Fatalf("displayCell altered printable Unicode: %q", got)
	}
	for _, tricky := range []string{
		"col1\tcol2",
		"line1\nline2",
		"cr\rhere",
		"nul\x00byte",
		"esc\x1b[31mred",
		"bidi\u202Eoverride",
		string([]byte{0xff, 0xfe, 'a'}),
	} {
		got := displayCell(tricky)
		if got == tricky {
			t.Fatalf("displayCell(%x) returned input unescaped", tricky)
		}
		for _, r := range got {
			if r == '\t' || r == '\n' || r == '\r' || !unicode.IsPrint(r) {
				t.Fatalf("displayCell(%x) emitted non-printable rune %U in %q", tricky, r, got)
			}
		}
	}
}

type failOnNetworkRoundTripper struct {
	t *testing.T
}

func (f failOnNetworkRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	f.t.Helper()
	f.t.Fatalf("dynamic completion attempted forbidden network request: %s %s", req.Method, req.URL)
	return nil, nil
}

func parseAndAssertSanitizedCompletionOutput(t *testing.T, label, out string, noDesc bool) ([]string, cobra.ShellCompDirective) {
	t.Helper()
	if !strings.HasSuffix(out, "\n") {
		t.Fatalf("%s: completion stdout missing trailing newline: %q", label, out)
	}
	trimmed := strings.TrimSuffix(out, "\n")
	lines := strings.Split(trimmed, "\n")
	if len(lines) == 0 {
		t.Fatalf("%s: empty completion stdout", label)
	}
	last := lines[len(lines)-1]
	if !strings.HasPrefix(last, ":") {
		t.Fatalf("%s: missing trailing directive line in %q", label, out)
	}
	dirInt, err := strconv.Atoi(last[1:])
	if err != nil {
		t.Fatalf("%s: invalid directive line %q: %v", label, last, err)
	}
	directive := cobra.ShellCompDirective(dirInt)
	if directive&cobra.ShellCompDirectiveError != 0 {
		t.Fatalf("%s: unexpected ShellCompDirectiveError in directive %d (%q)", label, directive, out)
	}
	candidates := lines[:len(lines)-1]
	for i, line := range candidates {
		tabs := strings.Count(line, "\t")
		if noDesc && tabs > 0 {
			t.Fatalf("%s: candidate[%d] %q contains tab in __completeNoDesc output", label, i, line)
		}
		if tabs > 1 {
			t.Fatalf("%s: candidate[%d] %q contains %d tabs (want <=1)", label, i, line, tabs)
		}
		val, _, _ := strings.Cut(line, "\t")
		if val == "" || strings.TrimSpace(val) != val {
			t.Fatalf("%s: candidate[%d] value %q is empty or has leading/trailing whitespace", label, i, val)
		}
		for _, r := range line {
			if r == '\t' {
				continue
			}
			if r == '\r' || r < 0x20 || !unicode.IsPrint(r) {
				t.Fatalf("%s: candidate[%d] %q contains control or non-printable rune %U", label, i, line, r)
			}
		}
	}
	return candidates, directive
}

// TestLawDynamicCompletionOfflineReadOnlyAndSanitized walks every command and
// every flag in newRootCmd and verifies that dynamic completion probes
// (__complete and __completeNoDesc) register explicit completion functions on
// all commands and value flags, execute strictly offline, exit 0, leave an
// uninitialized store directory completely non-existent on disk, never emit
// ShellCompDirectiveError, and emit strictly sanitized single-tab lines.
func TestLawDynamicCompletionOfflineReadOnlyAndSanitized(t *testing.T) {
	uninitStoreDir := filepath.Join(t.TempDir(), "uninitialized-store")
	uninitFlagDir := filepath.Join(t.TempDir(), "uninitialized-flag-store")

	h := newHarness(t).cloneWithEnv(map[string]string{
		"OCIFS_WORKDIR": uninitStoreDir,
	})
	h.env.transport = failOnNetworkRoundTripper{t: t}

	tree := newRootCmd(h.env)
	tree.InitDefaultHelpCmd()
	paths := collectCommandPaths(tree, nil)
	if len(paths) < 23 {
		t.Fatalf("expected >=23 command nodes (including help), got %d", len(paths))
	}

	assertUninitializedUntouched := func(contextLabel string) {
		t.Helper()
		for _, p := range []string{uninitStoreDir, uninitFlagDir} {
			if _, err := os.Lstat(p); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("%s: completion touched uninitialized store path %s (err=%v)", contextLabel, p, err)
			}
		}
	}

	for _, cmdPath := range paths {
		target, rest, err := tree.Find(cmdPath)
		if err != nil || len(rest) > 0 || target == nil {
			t.Fatalf("tree.Find(%v) = (%v, %v, %v)", cmdPath, target, rest, err)
		}
		if target.ValidArgsFunction == nil {
			t.Fatalf("command %q is missing explicit ValidArgsFunction", target.CommandPath())
		}

		for _, reqCmd := range []string{cobra.ShellCompRequestCmd, cobra.ShellCompNoDescRequestCmd} {
			noDesc := reqCmd == cobra.ShellCompNoDescRequestCmd
			probeArgs := make([]string, 0, len(cmdPath)+2)
			probeArgs = append(probeArgs, reqCmd)
			probeArgs = append(probeArgs, cmdPath...)
			probeArgs = append(probeArgs, "")

			code, out, errOut := h.run(probeArgs...)
			if code != 0 {
				t.Fatalf("%v: exit=%d stderr=%q", probeArgs, code, errOut)
			}
			comps, dir := parseAndAssertSanitizedCompletionOutput(t, strings.Join(probeArgs, " "), out, noDesc)
			if len(cmdPath) == 0 || (len(cmdPath) == 1 && (cmdPath[0] == "rm" || cmdPath[0] == "layout")) {
				if len(comps) == 0 || dir != cobra.ShellCompDirectiveNoFileComp {
					t.Fatalf("%v: expected non-empty subcommand completions with NoFileComp, got (%v, %v)", probeArgs, comps, dir)
				}
			}
			assertUninitializedUntouched(strings.Join(probeArgs, " "))
		}

		target.Flags().VisitAll(func(fl *pflag.Flag) {
			if fl.Value.Type() != "bool" {
				if _, ok := target.GetFlagCompletionFunc(fl.Name); !ok {
					t.Fatalf("command %q flag --%s (%s) is missing explicit RegisterFlagCompletionFunc", target.CommandPath(), fl.Name, fl.Value.Type())
				}
			}

			probeArgs := make([]string, 0, len(cmdPath)+3)
			probeArgs = append(probeArgs, cobra.ShellCompRequestCmd)
			probeArgs = append(probeArgs, cmdPath...)
			probeArgs = append(probeArgs, "--"+fl.Name, "")

			code, out, errOut := h.run(probeArgs...)
			if code != 0 {
				t.Fatalf("%v: exit=%d stderr=%q", probeArgs, code, errOut)
			}
			parseAndAssertSanitizedCompletionOutput(t, strings.Join(probeArgs, " "), out, false)
			assertUninitializedUntouched(strings.Join(probeArgs, " "))

			if fl.Name == "workdir" {
				flagWorkdirProbe := make([]string, 0, len(cmdPath)+4)
				flagWorkdirProbe = append(flagWorkdirProbe, cobra.ShellCompRequestCmd)
				flagWorkdirProbe = append(flagWorkdirProbe, cmdPath...)
				flagWorkdirProbe = append(flagWorkdirProbe, "-w", uninitFlagDir, "")
				codeW, outW, errOutW := h.run(flagWorkdirProbe...)
				if codeW != 0 {
					t.Fatalf("%v: exit=%d stderr=%q", flagWorkdirProbe, codeW, errOutW)
				}
				parseAndAssertSanitizedCompletionOutput(t, strings.Join(flagWorkdirProbe, " "), outW, false)
				assertUninitializedUntouched(strings.Join(flagWorkdirProbe, " "))
			}
		})
	}
}
