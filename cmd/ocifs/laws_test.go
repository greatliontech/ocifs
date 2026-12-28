package main

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
	"unicode"

	"github.com/spf13/cobra"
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
