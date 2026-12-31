package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/greatliontech/ocifs"
)

// TestEdgeMultiPlatformBuildInheritanceOverridesSaveAndPush exercises:
//   - multi-platform build from -f spec.json with relative paths resolved against
//     filepath.Dir(specFile), octal string overrides ("0755", "0640", uid/gid),
//     local layout base inheritance (both string and {"layout": ...}), remote
//     digest base inheritance (both string and {"ref": ...}), and combined
//     --layout + --load + --push (--force);
//   - multi-platform save preserving all platforms when exported by bare
//     sha256:<hex> or ocifs.local/... without --platform, vs narrowing to a
//     single platform when --platform is specified;
//   - push --from auto / layout / store across layout directories, bare digests,
//     ocifs.local references, and cached tag references;
//   - archive -o - raw tar streaming into load.
func TestEdgeMultiPlatformBuildInheritanceOverridesSaveAndPush(t *testing.T) {
	srv, host := startLoopbackRegistry(t)
	h := newHarness(t)
	h.env.transport = srv.Client().Transport

	storeDir := filepath.Join(h.rootDir, "store")

	// 1. Build a 2-platform base layout directory via CLI flags.
	baseLayer := filepath.Join(h.rootDir, "base-layer")
	if err := os.MkdirAll(filepath.Join(baseLayer, "etc"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(baseLayer, "etc", "base.conf"), []byte("base=1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	baseLayout := filepath.Join(h.rootDir, "base-layout")
	baseRemoteTag := host + "/edge/base:v1"
	code, baseBuildOut, errOut := h.run(
		"build",
		"--platform", "linux/amd64",
		"--platform", "linux/arm64",
		"--layer", baseLayer,
		"--env", "BASE_VAR=keep",
		"--entrypoint", "/bin/base",
		"--cmd", "--default",
		"--layout", baseLayout,
		"--push", baseRemoteTag,
		"--json",
	)
	if code != 0 {
		t.Fatalf("base build failed: %s", errOut)
	}
	var baseBuilt buildOutputJSON
	if err := json.Unmarshal([]byte(baseBuildOut), &baseBuilt); err != nil {
		t.Fatal(err)
	}
	baseDigestRef := host + "/edge/base@" + baseBuilt.Digest

	// 2. Write a nested spec directory to test relative path resolution against
	// filepath.Dir(specFile), octal mode overrides, per-platform config, and
	// both local-layout and remote-digest base inheritance.
	specDir := filepath.Join(h.rootDir, "specs", "nested")
	childLayer := filepath.Join(h.rootDir, "specs", "child-layer")
	if err := os.MkdirAll(specDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(childLayer, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(childLayer, "bin", "tool"), []byte("#!/bin/sh\necho tool\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(childLayer, "secret.cfg"), []byte("token=abc\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	modeExec := "0755"
	modeCfg := "640"
	uid := 1001
	gid := 1002
	childSpec := buildSpecJSON{
		Compression: "zstd",
		Config: &imageConfigJSON{
			ClearCmd:     true,
			ClearBaseEnv: true,
			Entrypoint:   []string{"/bin/tool"},
		},
		Platforms: map[string]platformSpecJSON{
			"linux/amd64": {
				Base: &baseSourceJSON{Layout: "../../base-layout"},
				Layers: []layerSourceJSON{{
					Dir: "../child-layer",
					Overrides: map[string]entryOverrideJSON{
						"/bin/tool":   {Mode: &modeExec, UID: &uid, GID: &gid},
						"/secret.cfg": {Mode: &modeCfg, UID: &uid, GID: &gid},
					},
				}},
			},
			"linux/arm64": {
				Base: &baseSourceJSON{Ref: baseDigestRef},
				Layers: []layerSourceJSON{{
					Dir:                 "../child-layer",
					AllowCaseCollisions: true,
					Overrides: map[string]entryOverrideJSON{
						"/bin/tool":   {Mode: &modeExec},
						"/secret.cfg": {Mode: &modeCfg},
					},
				}},
				Config: &imageConfigJSON{
					ClearEntrypoint: true,
					Env:             []string{"ARCH=arm64"},
				},
			},
		},
	}
	specRaw, err := json.Marshal(childSpec)
	if err != nil {
		t.Fatal(err)
	}
	specPath := filepath.Join(specDir, "spec.json")
	if err := os.WriteFile(specPath, specRaw, 0o644); err != nil {
		t.Fatal(err)
	}

	childLayout := filepath.Join(h.rootDir, "child-layout")
	childTag := host + "/edge/child:v1"
	code, childOut, errOut := h.run(
		"build",
		"-f", specPath,
		"--clear-cmd",
		"--clear-base-env",
		"--layout", childLayout,
		"--load",
		"-w", storeDir,
		"--push", childTag,
		"--json",
	)
	if code != 0 {
		t.Fatalf("child build failed: %s", errOut)
	}
	var childBuilt buildOutputJSON
	if err := json.Unmarshal([]byte(childOut), &childBuilt); err != nil {
		t.Fatal(err)
	}
	if len(childBuilt.Platforms) != 2 || childBuilt.LocalRef == "" || childBuilt.Pushed == nil {
		t.Fatalf("unexpected child build JSON: %+v", childBuilt)
	}

	// Also test string-form base in JSON spec via stdin (-f -) across 2 platforms sharing the cached local base layout,
	// CLI --base with an explicit remote digest reference, composable --entrypoint/--clear-entrypoint & --cmd/--clear-cmd
	// overrides over -f specs, and build --push --force overwriting an existing remote tag!
	hStdin := newHarness(t)
	hStdin.env.transport = srv.Client().Transport
	hStdin.env.stdin = strings.NewReader(`{"config":{"entrypoint":["/bin/old"],"cmd":["--old"]},"platforms":{"linux/amd64":{"base":` + strconv.Quote(baseLayout) + `},"linux/arm64":{"base":` + strconv.Quote(baseLayout) + `}}}`)
	code, outHumanBuild, errOut := hStdin.run("build", "-f", "-", "--clear-entrypoint", "--clear-cmd")
	if code != 0 || !strings.HasPrefix(outHumanBuild, "sha256:") {
		t.Fatalf("stdin build with --clear-entrypoint/--clear-cmd failed: code=%d out=%q err=%q", code, outHumanBuild, errOut)
	}
	hStdinOverride := newHarness(t)
	hStdinOverride.env.transport = srv.Client().Transport
	hStdinOverride.env.stdin = strings.NewReader(`{"config":{"clear_entrypoint":true,"clear_cmd":true},"platforms":{"linux/amd64":{}}}`)
	code, outOverrideBuild, errOut := hStdinOverride.run("build", "-f", "-", "--entrypoint", "/bin/new", "--cmd", "--arg", "--push", childTag, "--force")
	if code != 0 || !strings.HasPrefix(outOverrideBuild, "sha256:") {
		t.Fatalf("stdin build with --entrypoint/--cmd/--push --force failed: code=%d out=%q err=%q", code, outOverrideBuild, errOut)
	}
	if code, _, errOut = h.run("push", childLayout, childTag, "--from", "layout", "--force"); code != 0 {
		t.Fatalf("push --from layout --force failed: %s", errOut)
	}
	code, outRemoteBase, errOut := h.run("build", "--platform", "linux/amd64", "--base", baseDigestRef)
	if code != 0 || !strings.HasPrefix(outRemoteBase, "sha256:") {
		t.Fatalf("remote --base build failed: code=%d out=%q err=%q", code, outRemoteBase, errOut)
	}
	code, _, errOut = h.run("push", baseLayout, host+"/edge/abs-push:v1")
	if code != 0 {
		t.Fatalf("abs layout push failed: %s", errOut)
	}

	// 3. Multi-platform save by bare digest preserves both platforms; save with --platform narrows to 1!
	savedMulti := filepath.Join(h.rootDir, "saved-multi")
	code, saveHuman, errOut := h.run("save", childBuilt.Digest, savedMulti, "-w", storeDir)
	if code != 0 || strings.TrimSpace(saveHuman) != childBuilt.Digest {
		t.Fatalf("save bare digest: code=%d out=%q err=%q", code, saveHuman, errOut)
	}
	code, verifyHuman, errOut := h.run("layout", "verify", savedMulti)
	if code != 0 || !strings.Contains(verifyHuman, "linux/amd64\t") || !strings.Contains(verifyHuman, "linux/arm64\t") {
		t.Fatalf("layout verify savedMulti: code=%d out=%q err=%q", code, verifyHuman, errOut)
	}

	savedSingle := filepath.Join(h.rootDir, "saved-single")
	code, saveSingleJSON, errOut := h.run("save", childBuilt.Digest, savedSingle, "--platform", "linux/arm64", "-w", storeDir, "--json")
	if code != 0 {
		t.Fatalf("save single platform: %s", errOut)
	}
	var singleLayout layoutOutputJSON
	if err := json.Unmarshal([]byte(saveSingleJSON), &singleLayout); err != nil {
		t.Fatal(err)
	}
	if len(singleLayout.Platforms) != 1 || singleLayout.Platforms[0].Platform != "linux/arm64" {
		t.Fatalf("save --platform linux/arm64 platforms = %+v, want 1 arm64 entry", singleLayout.Platforms)
	}

	savedTagSingle := filepath.Join(h.rootDir, "saved-tag-single")
	if code, _, errOut = h.run("save", childTag, savedTagSingle, "--platform", "linux/arm64", "-w", storeDir); code != 0 {
		t.Fatalf("save tag --platform linux/arm64: %s", errOut)
	}

	// 4. push --from auto/store with bare digest, localRef, and --platform.
	code, pushHuman, errOut := h.run("push", childBuilt.Digest, host+"/edge/from-bare:v1", "-w", storeDir)
	if code != 0 || strings.TrimSpace(pushHuman) != childBuilt.Digest {
		t.Fatalf("push bare digest: code=%d out=%q err=%q", code, pushHuman, errOut)
	}
	code, _, errOut = h.run("push", childBuilt.LocalRef, host+"/edge/from-local-single:v1", "--from", "store", "--platform", "linux/amd64", "-w", storeDir)
	if code != 0 {
		t.Fatalf("push localRef --platform: %s", errOut)
	}

	// 5. Human output modes for resolve, pull, export (cached & target), tags, archive (-o file & -o -), load, ls, rm, gc.
	code, resHuman, errOut := h.run("resolve", childTag, "--policy", "always", "-w", storeDir)
	if code != 0 || strings.TrimSpace(resHuman) != childBuilt.Digest {
		t.Fatalf("resolve human: code=%d out=%q err=%q", code, resHuman, errOut)
	}
	code, pullHuman, errOut := h.run("pull", childTag, "--platform", "linux/amd64", "--policy", "if-not-present", "-w", storeDir)
	if code != 0 || !strings.HasPrefix(pullHuman, "sha256:") {
		t.Fatalf("pull human: code=%d out=%q err=%q", code, pullHuman, errOut)
	}
	code, pullNever, errOut := h.run("pull", childTag, "--platform", "linux/amd64", "--policy", "never", "-w", storeDir)
	if code != 0 || pullNever != pullHuman {
		t.Fatalf("pull --policy never: code=%d out=%q err=%q", code, pullNever, errOut)
	}
	code, resNever, errOut := h.run("resolve", childTag, "--policy", "never", "-w", storeDir)
	if code != 0 || strings.TrimSpace(resNever) != childBuilt.Digest {
		t.Fatalf("resolve --policy never: code=%d out=%q err=%q", code, resNever, errOut)
	}
	code, _, errOut = h.run("push", childTag, host+"/edge/from-cached-tag:v1", "--platform", "linux/amd64", "-w", storeDir)
	if code != 0 {
		t.Fatalf("push cached tag in --from auto: %s", errOut)
	}
	code, expCachedHuman, errOut := h.run("export", childTag, "--platform", "linux/amd64", "--policy", "never", "-w", storeDir)
	if code != 0 || strings.TrimSpace(expCachedHuman) == "" {
		t.Fatalf("export cached human: code=%d out=%q err=%q", code, expCachedHuman, errOut)
	}
	cachedRoot := strings.TrimSpace(expCachedHuman)
	if _, err := os.Stat(filepath.Join(cachedRoot, "etc", "base.conf")); err != nil {
		t.Fatalf("inherited /etc/base.conf missing in export: %v", err)
	}
	if fi, err := os.Stat(filepath.Join(cachedRoot, "bin", "tool")); err != nil || (runtime.GOOS != "windows" && fi.Mode()&0o111 == 0) {
		t.Fatalf("overridden /bin/tool mode=%v err=%v, want executable", fi.Mode(), err)
	}

	// archive -o - streams raw tar bytes to stdout; write to file and load into fresh store!
	code, rawTarStream, errOut := h.run("archive", childTag, "--platform", "linux/amd64", "--format", "docker", "-o", "-", "-w", storeDir)
	if code != 0 || len(rawTarStream) == 0 {
		t.Fatalf("archive -o -: code=%d len=%d err=%q", code, len(rawTarStream), errOut)
	}
	streamTarFile := filepath.Join(h.rootDir, "streamed.tar")
	if err := os.WriteFile(streamTarFile, []byte(rawTarStream), 0o644); err != nil {
		t.Fatal(err)
	}
	freshStore := filepath.Join(h.rootDir, "fresh-store")
	code, loadHuman, errOut := h.run("load", streamTarFile, "-w", freshStore)
	if code != 0 || !strings.HasPrefix(loadHuman, "ocifs.local/commits@sha256:") {
		t.Fatalf("load human: code=%d out=%q err=%q", code, loadHuman, errOut)
	}
	archOutFile := filepath.Join(h.rootDir, "file-out.tar")
	code, archHuman, errOut := h.run("archive", childTag, "--platform", "linux/amd64", "-o", archOutFile, "-w", storeDir)
	if code != 0 || !strings.HasPrefix(archHuman, "sha256:") {
		t.Fatalf("archive -o file human: code=%d out=%q err=%q", code, archHuman, errOut)
	}
	if fi, err := os.Stat(archOutFile); err != nil || (runtime.GOOS != "windows" && fi.Mode().Perm() != 0o644) {
		t.Fatalf("archive -o file mode = %v (err=%v), want 0644", fi.Mode().Perm(), err)
	}

	code, tagsHuman, errOut := h.run("tags", host+"/edge/child")
	if code != 0 || strings.TrimSpace(tagsHuman) != "v1" {
		t.Fatalf("tags human: code=%d out=%q err=%q", code, tagsHuman, errOut)
	}

	if runtime.GOOS == "linux" || runtime.GOOS == "darwin" {
		uDir := filepath.Join(h.rootDir, "u-dir")
		if err := os.MkdirAll(uDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(uDir, "added.txt"), []byte("committed"), 0o644); err != nil {
			t.Fatal(err)
		}
		code, commitHuman, errOut := h.run("commit", childTag, "--platform", "linux/amd64", "--upper-dir", uDir, "--policy", "never", "-w", storeDir)
		if code != 0 || !strings.HasPrefix(commitHuman, "ocifs.local/commits@sha256:") {
			t.Fatalf("commit human: code=%d out=%q err=%q", code, commitHuman, errOut)
		}
	}

	for _, args := range [][]string{
		{"ls", "-w", storeDir},
		{"ls", "refs", "-w", storeDir},
		{"ls", "images", "-w", storeDir},
		{"ls", "uppers", "-w", storeDir},
		{"ls", "mounts", "-w", storeDir},
	} {
		code, out, errOut := h.run(args...)
		if code != 0 || out == "" {
			t.Fatalf("%v human: code=%d err=%q", args, code, errOut)
		}
	}

	code, rmRefHuman, errOut := h.run("rm", "ref", childTag, "-w", storeDir)
	if code != 0 || !strings.Contains(rmRefHuman, "removed ref ") {
		t.Fatalf("rm ref human: code=%d out=%q err=%q", code, rmRefHuman, errOut)
	}
	code, rmImgHuman, errOut := h.run("rm", "image", childBuilt.Digest, "-w", storeDir)
	if code != 0 || !strings.Contains(rmImgHuman, "removed image ") {
		t.Fatalf("rm image human: code=%d out=%q err=%q", code, rmImgHuman, errOut)
	}
	code, rmAllHuman, errOut := h.run("rm", "all", "--gc", "-w", storeDir)
	if code != 0 {
		t.Fatalf("rm all --gc human: code=%d out=%q err=%q", code, rmAllHuman, errOut)
	}

	// 6. CLI config override precedence over -f per-platform config blocks
	// (both all-platform and --platform subset targeting, plus clearing user/working-dir/stop-signal).
	overrideLayer := filepath.Join(h.rootDir, "override-layer")
	if err := os.MkdirAll(filepath.Join(overrideLayer, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, binName := range []string{"global-ep", "amd-ep", "arm-ep", "cli-ep"} {
		if err := os.WriteFile(filepath.Join(overrideLayer, "bin", binName), []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	overrideSpec := buildSpecJSON{
		Config: &imageConfigJSON{
			Entrypoint:   []string{"/bin/global-ep"},
			Cmd:          []string{"--global-cmd"},
			Env:          []string{"SHARED=global", "GLOBAL_ONLY=1"},
			ClearBaseEnv: true,
			User:         "1000:1000",
			WorkingDir:   "/global",
			StopSignal:   "SIGINT",
			ExposedPorts: []string{"80/tcp"},
			Volumes:      []string{"/global-vol"},
			Labels:       map[string]string{"tier": "global", "keep": "yes"},
		},
		Platforms: map[string]platformSpecJSON{
			"linux/amd64": {
				Base:   &baseSourceJSON{Layout: baseLayout},
				Layers: []layerSourceJSON{{Dir: overrideLayer}},
				Config: &imageConfigJSON{
					ClearEntrypoint: true,
					ClearCmd:        true,
					Env:             []string{"SHARED=amd-plat", "PLAT_AMD=1"},
					ClearBaseEnv:    true,
					User:            "2001:2001",
					WorkingDir:      "/amd-plat",
					StopSignal:      "SIGQUIT",
					ExposedPorts:    []string{"8081/tcp"},
					Volumes:         []string{"/amd-vol"},
					Labels:          map[string]string{"tier": "amd-plat"},
				},
			},
			"linux/arm64": {
				Base:   &baseSourceJSON{Layout: baseLayout},
				Layers: []layerSourceJSON{{Dir: overrideLayer}},
				Config: &imageConfigJSON{
					Entrypoint:        []string{"/bin/arm-ep"},
					RequireEntrypoint: true,
					Cmd:               []string{"--arm-cmd"},
					Env:               []string{"SHARED=arm-plat", "PLAT_ARM=1"},
					ClearBaseEnv:      true,
					User:              "2002:2002",
					WorkingDir:        "/arm-plat",
					StopSignal:        "SIGUSR2",
					ExposedPorts:      []string{"8082/tcp"},
					Volumes:           []string{"/arm-vol"},
					Labels:            map[string]string{"tier": "arm-plat"},
					Annotations:       map[string]string{"org.example.plat": "arm64"},
				},
			},
		},
	}
	overrideSpecBytes, err := json.Marshal(overrideSpec)
	if err != nil {
		t.Fatal(err)
	}
	overrideSpecPath := filepath.Join(h.rootDir, "override-spec.json")
	if err := os.WriteFile(overrideSpecPath, overrideSpecBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	readPlatformConfigs := func(layoutDir string) map[string]*ocifs.ConfigFile {
		t.Helper()
		idx, rerr := ocifs.ReadLayout(t.Context(), layoutDir)
		if rerr != nil {
			t.Fatalf("ReadLayout(%s): %v", layoutDir, rerr)
		}
		out := make(map[string]*ocifs.ConfigFile)
		for _, p := range idx.Platforms() {
			cf, cerr := idx.ConfigFile(p.Digest)
			if cerr != nil {
				t.Fatal(cerr)
			}
			out[p.Platform.String()] = cf
		}
		return out
	}

	// Case 6a: All-platform CLI overrides beat both global and per-platform JSON config blocks
	// without duplicating env keys, and --clear-base-env=false restores inherited BASE_VAR=keep.
	allOverrideLayout := filepath.Join(h.rootDir, "all-override-layout")
	code, _, errOut = h.run(
		"build",
		"-f", overrideSpecPath,
		"--entrypoint", "/bin/cli-ep",
		"--require-entrypoint",
		"--cmd", "--cli-cmd",
		"--env", "SHARED=cli-val",
		"--env", "CLI_ADDED=9",
		"--clear-base-env=false",
		"--user", "3003:3003",
		"--working-dir", "/cli-work",
		"--stop-signal", "SIGUSR1",
		"--expose", "9090/tcp",
		"--volume", "/cli-vol",
		"--label", "tier=cli-tier",
		"--layout", allOverrideLayout,
	)
	if code != 0 {
		t.Fatalf("all-platform CLI override build failed: %s", errOut)
	}
	allCfgs := readPlatformConfigs(allOverrideLayout)
	for _, platName := range []string{"linux/amd64", "linux/arm64"} {
		cf := allCfgs[platName]
		if !slices.Equal(cf.Config.Entrypoint, []string{"/bin/cli-ep"}) {
			t.Fatalf("%s Entrypoint = %v, want [/bin/cli-ep]", platName, cf.Config.Entrypoint)
		}
		if !slices.Equal(cf.Config.Cmd, []string{"--cli-cmd"}) {
			t.Fatalf("%s Cmd = %v, want [--cli-cmd]", platName, cf.Config.Cmd)
		}
		if cf.Config.User != "3003:3003" || cf.Config.WorkingDir != "/cli-work" || cf.Config.StopSignal != "SIGUSR1" {
			t.Fatalf("%s User/WorkingDir/StopSignal = %q / %q / %q", platName, cf.Config.User, cf.Config.WorkingDir, cf.Config.StopSignal)
		}
		if cf.Config.Labels["tier"] != "cli-tier" || cf.Config.Labels["keep"] != "yes" {
			t.Fatalf("%s Labels = %v", platName, cf.Config.Labels)
		}
		if _, ok := cf.Config.ExposedPorts["9090/tcp"]; !ok {
			t.Fatalf("%s ExposedPorts missing 9090/tcp: %v", platName, cf.Config.ExposedPorts)
		}
		if _, ok := cf.Config.Volumes["/cli-vol"]; !ok {
			t.Fatalf("%s Volumes missing /cli-vol: %v", platName, cf.Config.Volumes)
		}
		sharedCount := 0
		for _, e := range cf.Config.Env {
			if strings.HasPrefix(e, "SHARED=") {
				sharedCount++
				if e != "SHARED=cli-val" {
					t.Fatalf("%s SHARED env = %q, want SHARED=cli-val", platName, e)
				}
			}
		}
		if sharedCount != 1 || !slices.Contains(cf.Config.Env, "BASE_VAR=keep") || !slices.Contains(cf.Config.Env, "CLI_ADDED=9") {
			t.Fatalf("%s Env = %v (sharedCount=%d)", platName, cf.Config.Env, sharedCount)
		}
	}

	// Case 6b: --platform subset targeting mutates ONLY linux/arm64 (including --clear-entrypoint,
	// --require-entrypoint=false, --clear-cmd, and empty --user/--working-dir/--stop-signal) while
	// leaving linux/amd64 untouched, and adding a new --platform linux/riscv64 inherits global config
	// plus CLI overrides.
	subsetOverrideLayout := filepath.Join(h.rootDir, "subset-override-layout")
	code, _, errOut = h.run(
		"build",
		"-f", overrideSpecPath,
		"--platform", "linux/arm64",
		"--platform", "linux/riscv64",
		"--clear-entrypoint",
		"--require-entrypoint=false",
		"--clear-cmd",
		"--env", "SHARED=subset-cli",
		"--user", "",
		"--working-dir", "",
		"--stop-signal", "",
		"--expose", "7070/udp",
		"--volume", "/subset-vol",
		"--label", "tier=subset-cli",
		"--layout", subsetOverrideLayout,
	)
	if code != 0 {
		t.Fatalf("subset --platform CLI override build failed: %s", errOut)
	}
	subCfgs := readPlatformConfigs(subsetOverrideLayout)
	amdCfg := subCfgs["linux/amd64"]
	if amdCfg.Config.User != "2001:2001" || amdCfg.Config.WorkingDir != "/amd-plat" || amdCfg.Config.StopSignal != "SIGQUIT" {
		t.Fatalf("untargeted linux/amd64 mutated: %+v", amdCfg.Config)
	}
	if amdCfg.Config.Labels["tier"] != "amd-plat" || !slices.Contains(amdCfg.Config.Env, "SHARED=amd-plat") {
		t.Fatalf("untargeted linux/amd64 labels/env mutated: labels=%v env=%v", amdCfg.Config.Labels, amdCfg.Config.Env)
	}
	if _, leaked := amdCfg.Config.ExposedPorts["7070/udp"]; leaked {
		t.Fatalf("untargeted linux/amd64 leaked 7070/udp: %v", amdCfg.Config.ExposedPorts)
	}
	armCfg := subCfgs["linux/arm64"]
	if len(armCfg.Config.Entrypoint) != 0 || len(armCfg.Config.Cmd) != 0 {
		t.Fatalf("targeted linux/arm64 Entrypoint=%v Cmd=%v, want cleared", armCfg.Config.Entrypoint, armCfg.Config.Cmd)
	}
	if armCfg.Config.User != "65534:65534" || armCfg.Config.WorkingDir != "/" || armCfg.Config.StopSignal != "" {
		t.Fatalf("targeted linux/arm64 cleared User/WorkingDir/StopSignal = %q / %q / %q", armCfg.Config.User, armCfg.Config.WorkingDir, armCfg.Config.StopSignal)
	}
	if armCfg.Config.Labels["tier"] != "subset-cli" || !slices.Contains(armCfg.Config.Env, "SHARED=subset-cli") {
		t.Fatalf("targeted linux/arm64 labels=%v env=%v", armCfg.Config.Labels, armCfg.Config.Env)
	}
	riscvCfg := subCfgs["linux/riscv64"]
	if !slices.Contains(riscvCfg.Config.Env, "GLOBAL_ONLY=1") || !slices.Contains(riscvCfg.Config.Env, "SHARED=subset-cli") {
		t.Fatalf("added linux/riscv64 env = %v, want inherited global + subset CLI", riscvCfg.Config.Env)
	}

	// Also verify -f spec without any CLI config overrides (!hasCLIConfigOverrides) delegates
	// directly to BuildIndex's canonical resolveEffectiveConfig (including newly added --platform).
	noCLIOverrideLayout := filepath.Join(h.rootDir, "no-cli-override-layout")
	if code, _, errOut = h.run("build", "-f", overrideSpecPath, "--platform", "linux/riscv64", "--layout", noCLIOverrideLayout); code != 0 {
		t.Fatalf("build -f without CLI config overrides failed: %s", errOut)
	}
	noCLICfgs := readPlatformConfigs(noCLIOverrideLayout)
	if !slices.Equal(noCLICfgs["linux/riscv64"].Config.Entrypoint, []string{"/bin/global-ep"}) || len(noCLICfgs["linux/amd64"].Config.Entrypoint) != 0 {
		t.Fatalf("no-cli-override configs = amd:%+v riscv:%+v", noCLICfgs["linux/amd64"].Config, noCLICfgs["linux/riscv64"].Config)
	}

	hPlatMaps := newHarness(t)
	hPlatMaps.env.stdin = strings.NewReader(`{"config":{"annotations":{"g":"1"}},"platforms":{"linux/amd64":{"config":{"labels":{"p":"1"},"annotations":{"p":"2"}}}}}`)
	if code, _, errOut = hPlatMaps.run("build", "-f", "-", "--user", "1000:1000"); code != 0 {
		t.Fatalf("per-platform labels/annotations build with CLI override failed: %s", errOut)
	}
}

// TestEdgeResolveOfflineCacheSaveArchiveBuildArchiveAndStatelessPush exercises:
//  1. `ocifs resolve` caching admitted `refs` rows for both standalone
//     manifests (`is_index: false, platforms: []`) and multi-platform indexes
//     (`is_index: true`) so `ocifs resolve --policy never` succeeds offline
//     while unmaterialized `ocifs pull --policy never` refuses with
//     ErrPolicyNever.
//  2. `ocifs save --archive [--compression gzip|zstd|none]` to both files
//     (human & `--json`) and `-` stdout, round-tripping through `ocifs load`
//     and stateless `ocifs push`.
//  3. `ocifs build` inheriting from a `.tar.zst` archive base (`--base-layout`
//     and `--base` and JSON `"base"`) and emitting `--archive out.tar.gz`.
//  4. Stateless `ocifs push <archive.tar.gz> <tag>` (`--from auto` and
//     `--from source`) without creating any store directory on disk.
func TestEdgeResolveOfflineCacheSaveArchiveBuildArchiveAndStatelessPush(t *testing.T) {
	srv, host := startLoopbackRegistry(t)
	h := newHarness(t)
	h.env.transport = srv.Client().Transport
	if err := os.MkdirAll(h.cwd, 0o755); err != nil {
		t.Fatal(err)
	}

	// 1. Standalone manifest vs multi-platform index resolve & offline re-resolution.
	singleTag := host + "/archiveflow/single:v1"
	singleDigest := pushSyntheticImage(t, singleTag, "linux", "amd64", []tarEntrySpec{{name: "single.txt", body: "hello-single"}})

	baseLayer := filepath.Join(h.rootDir, "base-layer")
	if err := os.MkdirAll(filepath.Join(baseLayer, "etc"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(baseLayer, "etc", "from-archive-base.txt"), []byte("archive-base-ok\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	baseArchiveRel := "base.tar.zst"
	baseArchiveAbs := filepath.Join(h.cwd, baseArchiveRel)
	indexTag := host + "/archiveflow/multi:v1"

	code, buildBaseRaw, errOut := h.run(
		"build",
		"--platform", "linux/amd64",
		"--platform", "linux/arm64",
		"--compression", "zstd",
		"--layer", baseLayer,
		"--env", "FROM_ARCHIVE_BASE=1",
		"--archive", baseArchiveRel,
		"--push", indexTag,
		"--json",
	)
	if code != 0 {
		t.Fatalf("build base archive failed: %s", errOut)
	}
	var baseBuilt buildOutputJSON
	if err := json.Unmarshal([]byte(buildBaseRaw), &baseBuilt); err != nil {
		t.Fatal(err)
	}
	if baseBuilt.Archive != baseArchiveAbs {
		t.Fatalf("baseBuilt.Archive = %q, want %q", baseBuilt.Archive, baseArchiveAbs)
	}
	if fi, err := os.Stat(baseArchiveAbs); err != nil || (runtime.GOOS != "windows" && fi.Mode().Perm() != 0o644) {
		t.Fatalf("base.tar.zst mode = %v (err=%v), want 0644", fi.Mode().Perm(), err)
	}

	resolveStore := filepath.Join(h.rootDir, "resolve-only-store")
	code, resSingleRaw, errOut := h.run("resolve", singleTag, "-w", resolveStore, "--json")
	if code != 0 {
		t.Fatalf("resolve singleTag: %s", errOut)
	}
	var resSingle resolveOutputJSON
	if err := json.Unmarshal([]byte(resSingleRaw), &resSingle); err != nil {
		t.Fatal(err)
	}
	if resSingle.Reference != singleTag || resSingle.Digest != singleDigest.String() || resSingle.IsIndex || resSingle.MediaType == "" || len(resSingle.Platforms) != 0 {
		t.Fatalf("resolve singleTag JSON = %+v", resSingle)
	}

	code, resMultiRaw, errOut := h.run("resolve", indexTag, "-w", resolveStore, "--json")
	if code != 0 {
		t.Fatalf("resolve indexTag: %s", errOut)
	}
	var resMulti resolveOutputJSON
	if err := json.Unmarshal([]byte(resMultiRaw), &resMulti); err != nil {
		t.Fatal(err)
	}
	if !resMulti.IsIndex || resMulti.Digest != baseBuilt.Digest || len(resMulti.Platforms) != 2 {
		t.Fatalf("resolve indexTag JSON = %+v", resMulti)
	}

	// Subsequent offline `resolve --policy never` succeeds from cached refs + top-level oci/ blob,
	// whereas `pull --policy never` fails with ErrPolicyNever because resolve did not fetch layers!
	code, resSingleOfflineRaw, errOut := h.run("resolve", "--policy", "never", singleTag, "-w", resolveStore, "--json")
	if code != 0 || resSingleOfflineRaw != resSingleRaw {
		t.Fatalf("offline resolve singleTag: code=%d out=%s err=%s", code, resSingleOfflineRaw, errOut)
	}
	code, resMultiOfflineRaw, errOut := h.run("resolve", "--policy", "never", indexTag, "-w", resolveStore, "--json")
	if code != 0 || resMultiOfflineRaw != resMultiRaw {
		t.Fatalf("offline resolve indexTag: code=%d out=%s err=%s", code, resMultiOfflineRaw, errOut)
	}
	errPullOffline := executeForTypedError(t, h.env, "pull", "--policy", "never", "--platform", "linux/amd64", indexTag, "-w", resolveStore)
	if !errors.Is(errPullOffline, ocifs.ErrPolicyNever) {
		t.Fatalf("pull --policy never after metadata-only resolve err = %v, want ErrPolicyNever", errPullOffline)
	}

	// 2. `ocifs build` from archive base (`--base-layout base.tar.zst`, `--base base.tar.zst`, and JSON `"base"`)
	// emitting `--archive out.tar.gz`!
	appLayer := filepath.Join(h.rootDir, "app-layer")
	if err := os.MkdirAll(filepath.Join(appLayer, "app"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(appLayer, "app", "hello.txt"), []byte("child-over-archive\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	outArchiveRel := "out.tar.gz"
	outArchiveAbs := filepath.Join(h.cwd, outArchiveRel)
	code, childBuildRaw, errOut := h.run(
		"build",
		"--platform", "linux/amd64",
		"--platform", "linux/arm64",
		"--base-layout", baseArchiveRel,
		"--layer", appLayer,
		"--archive", outArchiveRel,
		"--json",
	)
	if code != 0 {
		t.Fatalf("build --base-layout base.tar.zst --archive out.tar.gz failed: %s", errOut)
	}
	var childBuilt buildOutputJSON
	if err := json.Unmarshal([]byte(childBuildRaw), &childBuilt); err != nil {
		t.Fatal(err)
	}
	if childBuilt.Archive != outArchiveAbs || len(childBuilt.Platforms) != 2 {
		t.Fatalf("childBuilt = %+v", childBuilt)
	}
	// Equivalent build using `--base base.tar.zst` (auto-detected via DetectSource) yields identical digest!
	code, childViaBaseFlag, errOut := h.run(
		"build",
		"--platform", "linux/amd64",
		"--platform", "linux/arm64",
		"--base", baseArchiveRel,
		"--layer", appLayer,
	)
	if code != 0 || strings.TrimSpace(childViaBaseFlag) != childBuilt.Digest {
		t.Fatalf("build --base base.tar.zst = %q (code=%d err=%s), want %s", childViaBaseFlag, code, errOut, childBuilt.Digest)
	}

	// 3. Stateless `ocifs push <archive.tar.gz> <tag>` and `ocifs push <layout-dir> <tag>`
	// using bare relative names (no `./` or `/`) under `--from auto` and `--from source`
	// with empty HOME/env, proving DetectSource dispatches statelessly and creates zero store directory!
	statelessSandbox := filepath.Join(h.rootDir, "stateless-sandbox")
	if err := os.MkdirAll(statelessSandbox, 0o755); err != nil {
		t.Fatal(err)
	}
	stateless := h.cloneWithEnv(map[string]string{})
	stateless.cwd = statelessSandbox
	stateless.env.cwd = statelessSandbox
	stateless.env.transport = srv.Client().Transport

	if code, _, errOut := stateless.run(
		"build",
		"--platform", "linux/amd64",
		"--platform", "linux/arm64",
		"--base-layout", baseArchiveAbs,
		"--layer", appLayer,
		"--layout", "rel-layout-dir",
		"--archive", "rel-archive.tar.gz",
	); code != 0 {
		t.Fatalf("stateless build rel-layout-dir & rel-archive.tar.gz: %s", errOut)
	}

	autoTag := host + "/archiveflow/pushed-auto:v1"
	code, pushAutoRaw, errOut := stateless.run("push", "rel-archive.tar.gz", autoTag, "--json")
	if code != 0 {
		t.Fatalf("stateless push --from auto archive failed: %s", errOut)
	}
	var pushedAuto pushOutputJSON
	if err := json.Unmarshal([]byte(pushAutoRaw), &pushedAuto); err != nil {
		t.Fatal(err)
	}
	if pushedAuto.From != "archive" || pushedAuto.Digest != childBuilt.Digest || pushedAuto.Unchanged {
		t.Fatalf("pushedAuto = %+v, want from=archive digest=%s", pushedAuto, childBuilt.Digest)
	}

	autoLayoutTag := host + "/archiveflow/pushed-auto-layout:v1"
	code, pushAutoLayoutRaw, errOut := stateless.run("push", "rel-layout-dir", autoLayoutTag, "--json")
	if code != 0 {
		t.Fatalf("stateless push --from auto bare relative layout failed: %s", errOut)
	}
	var pushedAutoLayout pushOutputJSON
	if err := json.Unmarshal([]byte(pushAutoLayoutRaw), &pushedAutoLayout); err != nil {
		t.Fatal(err)
	}
	if pushedAutoLayout.From != "layout" || pushedAutoLayout.Digest != childBuilt.Digest {
		t.Fatalf("pushedAutoLayout = %+v, want from=layout digest=%s", pushedAutoLayout, childBuilt.Digest)
	}

	sourceTag := host + "/archiveflow/pushed-source:v1"
	code, pushSrcRaw, errOut := stateless.run("push", "rel-archive.tar.gz", sourceTag, "--from", "source", "--json")
	if code != 0 {
		t.Fatalf("stateless push --from source archive failed: %s", errOut)
	}
	var pushedSrc pushOutputJSON
	if err := json.Unmarshal([]byte(pushSrcRaw), &pushedSrc); err != nil {
		t.Fatal(err)
	}
	if pushedSrc.From != "archive" || pushedSrc.Digest != childBuilt.Digest {
		t.Fatalf("pushedSrc = %+v", pushedSrc)
	}

	code, pushLayoutSrcRaw, errOut := stateless.run("push", "rel-layout-dir", host+"/archiveflow/pushed-layout-src:v1", "--from", "source", "--json")
	if code != 0 {
		t.Fatalf("stateless push --from source layout failed: %s", errOut)
	}
	var pushedLayoutSrc pushOutputJSON
	if err := json.Unmarshal([]byte(pushLayoutSrcRaw), &pushedLayoutSrc); err != nil {
		t.Fatal(err)
	}
	if pushedLayoutSrc.From != "layout" {
		t.Fatalf("pushedLayoutSrc.From = %q, want layout", pushedLayoutSrc.From)
	}

	sandboxEntries, err := os.ReadDir(statelessSandbox)
	if err != nil || len(sandboxEntries) != 2 {
		t.Fatalf("stateless archive/layout push created unexpected files in cwd: %v (err=%v)", sandboxEntries, err)
	}

	// 4. `ocifs save --archive` across gzip (default), zstd, and none (both file and `-` stdout),
	// round-tripping through `ocifs load`, `ocifs export --verify`, and `ocifs push`!
	saveStore := filepath.Join(h.rootDir, "save-store")
	code, loadedChildRef, errOut := h.run("load", outArchiveAbs, "-w", saveStore)
	if code != 0 {
		t.Fatalf("load out.tar.gz: %s", errOut)
	}
	localRef := strings.TrimSpace(loadedChildRef)

	expVerifyDir := filepath.Join(h.rootDir, "verify-inherited-archive")
	if code, _, errOut := h.run("export", "--verify", localRef, expVerifyDir, "--platform", "linux/amd64", "-w", saveStore); code != 0 {
		t.Fatalf("export --verify archive-built image: %s", errOut)
	}
	if b, err := os.ReadFile(filepath.Join(expVerifyDir, "etc", "from-archive-base.txt")); err != nil || string(b) != "archive-base-ok\n" {
		t.Fatalf("missing inherited base file from archive base: %q (%v)", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(expVerifyDir, "app", "hello.txt")); err != nil || string(b) != "child-over-archive\n" {
		t.Fatalf("missing child layer file: %q (%v)", b, err)
	}

	for _, comp := range []string{"", "gzip", "zstd", "none"} {
		suffix := comp
		if suffix == "" {
			suffix = "default-gzip"
		}
		fileTarget := filepath.Join(h.rootDir, "saved-"+suffix+".tar")
		saveArgs := []string{"save", "--archive", localRef, fileTarget, "-w", saveStore}
		if comp != "" {
			saveArgs = append(saveArgs, "--compression", comp)
		}
		code, saveOut, errOut := h.run(saveArgs...)
		if code != 0 || strings.TrimSpace(saveOut) != childBuilt.Digest {
			t.Fatalf("save --archive (%s): code=%d out=%q err=%q", suffix, code, saveOut, errOut)
		}
		if fi, err := os.Stat(fileTarget); err != nil || (runtime.GOOS != "windows" && fi.Mode().Perm() != 0o644) {
			t.Fatalf("saved archive (%s) mode = %v (err=%v), want 0644", suffix, fi.Mode().Perm(), err)
		}

		// Round-trip file archive through `ocifs load` and `ocifs push`!
		rtStore := filepath.Join(h.rootDir, "rt-store-"+suffix)
		code, rtLoadRaw, errOut := h.run("load", fileTarget, "-w", rtStore, "--json")
		if code != 0 {
			t.Fatalf("reload saved archive (%s): %s", suffix, errOut)
		}
		var rtLoaded loadOutputJSON
		if err := json.Unmarshal([]byte(rtLoadRaw), &rtLoaded); err != nil {
			t.Fatal(err)
		}
		if rtLoaded.Digest != childBuilt.Digest || len(rtLoaded.Platforms) != 2 {
			t.Fatalf("reloaded saved archive (%s) = %+v", suffix, rtLoaded)
		}
		if code, _, errOut := stateless.run("push", fileTarget, host+"/archiveflow/rt-"+suffix+":v1"); code != 0 {
			t.Fatalf("push saved archive (%s): %s", suffix, errOut)
		}
	}

	// Stream `ocifs save --archive --compression zstd <localRef> -` to stdout and reload into a fresh store!
	code, rawArchiveStdout, errOut := h.run("save", "--archive", "--compression", "zstd", localRef, "-", "-w", saveStore)
	if code != 0 || len(rawArchiveStdout) == 0 || errOut != "" {
		t.Fatalf("save --archive - stdout: code=%d len=%d err=%q", code, len(rawArchiveStdout), errOut)
	}
	stdoutSavedFile := filepath.Join(h.rootDir, "stdout-saved.tar.zst")
	if err := os.WriteFile(stdoutSavedFile, []byte(rawArchiveStdout), 0o644); err != nil {
		t.Fatal(err)
	}
	stdoutStore := filepath.Join(h.rootDir, "stdout-store")
	code, stdoutLoadRaw, errOut := h.run("load", stdoutSavedFile, "-w", stdoutStore, "--json")
	if code != 0 {
		t.Fatalf("load stdout-saved.tar.zst: %s", errOut)
	}
	var stdoutLoaded loadOutputJSON
	if err := json.Unmarshal([]byte(stdoutLoadRaw), &stdoutLoaded); err != nil {
		t.Fatal(err)
	}
	if stdoutLoaded.Digest != childBuilt.Digest || len(stdoutLoaded.Platforms) != 2 {
		t.Fatalf("stdout-saved archive reload = %+v, want digest=%s with 2 platforms", stdoutLoaded, childBuilt.Digest)
	}
}

// TestEdgeFormattingAndEnvironmentHelpers directly covers table formatting
// states (active/idle uppers, live/dead/foreign-version/unpublished/clean/N-entry
// mounts, NUL-sanitized GCResult fields), exitCodeForError classification, and
// defaultCLIEnv fallbacks.
func TestEdgeFormattingAndEnvironmentHelpers(t *testing.T) {
	// 0. exitCodeForError classification across nil, errUsage, ErrBuildSpec, and operational BuildError.
	if got := exitCodeForError(nil); got != 0 {
		t.Fatalf("exitCodeForError(nil) = %d, want 0", got)
	}
	if got := exitCodeForError(&cliUsageError{kind: usageErrFlag}); got != 2 {
		t.Fatalf("exitCodeForError(cliUsageError) = %d, want 2", got)
	}
	if got := exitCodeForError(ocifs.ErrBuildSpec); got != 2 {
		t.Fatalf("exitCodeForError(ErrBuildSpec) = %d, want 2", got)
	}
	if got := exitCodeForError(&ocifs.BuildError{Kind: ocifs.BuildInvalidConfig}); got != 2 {
		t.Fatalf("exitCodeForError(BuildInvalidConfig) = %d, want 2", got)
	}
	if got := exitCodeForError(&ocifs.BuildError{Kind: ocifs.BuildLayerWalk}); got != 1 {
		t.Fatalf("exitCodeForError(BuildLayerWalk) = %d, want 1", got)
	}

	// 1. writeGCResult & toGCOutputJSON across nil and populated GCResult with NUL bytes.
	var nilBuf bytes.Buffer
	if err := writeGCResult(&nilBuf, nil); err != nil || nilBuf.Len() != 0 {
		t.Fatalf("writeGCResult(nil) = %q, %v", nilBuf.String(), err)
	}
	nilJSON := toGCOutputJSON(nil)
	if len(nilJSON.CollectedBlobs) != 0 || nilJSON.Deferred == nil {
		t.Fatalf("toGCOutputJSON(nil) = %+v", nilJSON)
	}

	res := &ocifs.GCResult{
		CollectedBlobs:     []ocifs.Digest{{Algorithm: "sha256", Hex: strings.Repeat("a", 64)}},
		CollectedPaths:     []string{"/store/exports/sha256/aaaa"},
		ReclaimedMounts:    []string{"dead-1"},
		ForeignVersionRows: []string{"foreign-9"},
		Deferred:           []string{"export\x00/store/exports/sha256/bbbb", "mount\x00m2"},
	}
	var gcBuf bytes.Buffer
	if err := writeGCResult(&gcBuf, res); err != nil {
		t.Fatal(err)
	}
	gotGC := gcBuf.String()
	if strings.ContainsRune(gotGC, '\x00') {
		t.Fatalf("writeGCResult emitted raw NUL byte: %q", gotGC)
	}
	for _, want := range []string{
		"collected blob sha256:" + strings.Repeat("a", 64) + "\n",
		"collected path /store/exports/sha256/aaaa\n",
		"reclaimed dead mount dead-1\n",
		"live foreign-version row foreign-9 halted image-tier collection (a matching ocifs version's sweep resolves it)\n",
		"deferred export:/store/exports/sha256/bbbb\n",
		"deferred mount:m2\n",
	} {
		if !strings.Contains(gotGC, want) {
			t.Fatalf("writeGCResult missing %q in:\n%s", want, gotGC)
		}
	}
	gcJ := toGCOutputJSON(res)
	if len(gcJ.Deferred) != 2 || gcJ.Deferred[0] != "export:/store/exports/sha256/bbbb" {
		t.Fatalf("toGCOutputJSON Deferred = %v", gcJ.Deferred)
	}

	// 2. Mount & upper table formatting across all summary states.
	h1 := ocifs.Digest{Algorithm: "sha256", Hex: strings.Repeat("b", 64)}
	var tbl bytes.Buffer
	writeUppersTable(&tbl, []ocifs.UpperRecord{
		{Name: "idle-u", Base: h1, Path: "/store/uppers/idle-u", Active: false},
		{Name: "act-u", Base: h1, Path: "/store/uppers/act-u", Active: true},
	})
	writeMountsTable(&tbl, []ocifs.MountStatus{
		{ID: "m-foreign", Live: true, ForeignVersion: true},
		{ID: "m-unpub", Live: false, Image: h1, Published: false},
		{ID: "m-clean", Live: true, Image: h1, UpperName: "act-u", MountPoint: "/mnt/c", Published: true},
		{
			ID: "m-rep", Live: true, Image: h1, MountPoint: "/mnt/r", Published: true,
			Report: ocifs.Report{Entries: []ocifs.ReportEntry{{
				Path:        "dev/fifo\nforged",
				Disposition: ocifs.DispositionOmitted,
				Reason:      ocifs.ReasonFIFOUnsupported,
			}}},
		},
	})
	writeImagesTable(&tbl, []ocifs.LocalImageRecord{
		{Digest: h1, Reference: ocifs.LocalRef(h1), Created: time.Unix(0, 0).UTC()},
	})
	tblText := tbl.String()
	for _, want := range []string{"idle", "active", "foreign-version", "unpublished", "clean", "1 entries"} {
		if !strings.Contains(tblText, want) {
			t.Fatalf("table output missing %q:\n%s", want, tblText)
		}
	}

	// 3. cliEnv zero-value fallbacks (effectiveGOOS, effectiveStdin/Stdout/Stderr, effectiveCwd, defaultCLIEnv).
	defEnv := defaultCLIEnv()
	if defEnv.effectiveGOOS() != runtime.GOOS {
		t.Fatalf("defaultCLIEnv.effectiveGOOS() = %q", defEnv.effectiveGOOS())
	}

	var zeroEnv cliEnv
	if zeroEnv.effectiveGOOS() != runtime.GOOS {
		t.Fatalf("zeroEnv.effectiveGOOS() = %q", zeroEnv.effectiveGOOS())
	}
	if cwd := zeroEnv.effectiveCwd(); cwd == "" {
		t.Fatalf("zeroEnv.effectiveCwd() = %q", cwd)
	}
	if rel := zeroEnv.resolvePath("sub"); rel == "" {
		t.Fatalf("zeroEnv.resolvePath(sub) = %q", rel)
	}
	if zeroEnv.effectiveGetenv()("PATH") != os.Getenv("PATH") {
		t.Fatal("zeroEnv.effectiveGetenv mismatch")
	}
	if gotWin := resolveWindowsPath(`C:\`, "ocifs"); gotWin != `C:\ocifs` {
		t.Fatalf("resolveWindowsPath(C:\\, ocifs) = %q", gotWin)
	}
	if defPath, err := resolveDefaultWorkDir("darwin", func(string) string { return "" }, func() (string, error) { return "/Users/bob", nil }); err != nil || defPath != "/Users/bob/Library/Application Support/ocifs" {
		t.Fatalf("resolveDefaultWorkDir darwin userHome = %q, %v", defPath, err)
	}
	if ents := toPlatformEntriesJSON([]ocifs.PlatformImage{{Platform: ocifs.Platform{OS: "linux", Architecture: "riscv64"}}}); len(ents) != 1 || ents[0].Platform != "linux/riscv64" {
		t.Fatalf("toPlatformEntriesJSON = %+v", ents)
	}
	if err := writeJSON(io.Discard, make(chan int)); err == nil {
		t.Fatal("expected writeJSON on chan to fail")
	}
	var b [4]byte
	if _, err := zeroEnv.effectiveStdin().Read(b[:]); err == nil {
		t.Fatal("expected EOF from zeroEnv.effectiveStdin")
	}
	if _, err := zeroEnv.effectiveStdout().Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if _, err := zeroEnv.effectiveStderr().Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if h256, err := parseDigestFlag("sha256:"+strings.Repeat("a", 64), "--digest"); err != nil || h256.Algorithm != "sha256" {
		t.Fatalf("parseDigestFlag(sha256) = %v, %v", h256, err)
	}
	if defPath, err := resolveDefaultWorkDir("windows", nil, func() (string, error) { return `C:\Users\win`, nil }); err != nil && defPath == "" {
		_ = defPath
	}
	var envNoGet cliEnv
	envNoGet.goos = "darwin"
	_, _ = envNoGet.resolveWorkDir(false, "")
	envNoGet.userHome = func() (string, error) { return "/Users/default", nil }
	if wd, err := envNoGet.resolveWorkDir(false, ""); err != nil || wd == "" {
		t.Fatalf("envNoGet.resolveWorkDir = %q, %v", wd, err)
	}

	// Non-mocked os/user.Current() fallback when HOME/USERPROFILE/XDG_DATA_HOME/LOCALAPPDATA/OCIFS_WORKDIR
	// are unset or relative.
	if curUser, uerr := user.Current(); uerr == nil && isAbsForGOOS(runtime.GOOS, curUser.HomeDir) {
		wantFromEntry, werr := resolveDefaultWorkDir(runtime.GOOS, func(string) string { return "" }, func() (string, error) { return curUser.HomeDir, nil })
		if werr != nil {
			t.Fatalf("resolveDefaultWorkDir from user.Current() failed: %v", werr)
		}
		for _, relVal := range []string{"", "rel/home"} {
			t.Setenv("OCIFS_WORKDIR", "")
			t.Setenv("XDG_DATA_HOME", "")
			t.Setenv("LOCALAPPDATA", "")
			t.Setenv("HOME", relVal)
			t.Setenv("USERPROFILE", relVal)
			gotDef, derr := defaultCLIEnv().resolveWorkDir(false, "")
			if derr != nil || gotDef != wantFromEntry {
				t.Fatalf("defaultCLIEnv().resolveWorkDir(HOME=%q) = (%q, %v), want (%q, nil)", relVal, gotDef, derr, wantFromEntry)
			}
			gotZero, zerr := (cliEnv{}).resolveWorkDir(false, "")
			if zerr != nil || gotZero != wantFromEntry {
				t.Fatalf("(cliEnv{}).resolveWorkDir(HOME=%q) = (%q, %v), want (%q, nil)", relVal, gotZero, zerr, wantFromEntry)
			}
		}
	}
}

// TestResolveWorkDirCrossOSTable deterministically verifies every cell of the
// target-GOOS path kernel and store workdir precedence table across linux,
// freebsd, darwin, and windows independently of the host OS.
func TestResolveWorkDirCrossOSTable(t *testing.T) {
	// 1. Target-GOOS Windows path algebra boundaries.
	absCases := []struct {
		in   string
		want bool
	}{
		{`C:\`, true},
		{`A:\ocifs`, true},
		{`Z:\ocifs`, true},
		{`a:/ocifs`, true},
		{`z:/ocifs`, true},
		{`\\server\share`, true},
		{`//server/share/dir`, true},
		{`\\?\C:\`, true},
		{`\\?\UNC\srv\share`, true},
		{`\??\C:\ocifs`, true},
		{`\\.\pipe\docker_engine`, true},
		{`\??\C:`, false},
		{`\\?`, false},
		{`\\?\`, false},
		{`\\.\`, false},
		{`\??`, false},
		{`\??\`, false},
		{`\\?\.\foo`, false},
		{`\\?\..\foo`, false},
		{`\\?\UNC`, false},
		{`\\?\UNC\`, false},
		{`\\?\UNC\srv`, false},
		{`\\?\UNC\srv\`, false},
		{`\\?\UNC\..\share`, false},
		{`\\?\UNC\srv\..`, false},
		{`\\`, false},
		{`\\\share`, false},
		{`\\server`, false},
		{`\\server\`, false},
		{`\\server\\share`, false},
		{`\\server\.`, false},
		{`\\server\..`, false},
		{`\\..\share`, false},
		{`C:`, false},
		{`C:rel`, false},
		{`C;\foo`, false},
		{`@:\foo`, false},
		{`[:\foo`, false},
		{"`:" + `\foo`, false},
		{`{:\foo`, false},
		{`\rooted`, false},
		{`/posix`, false},
		{`rel\path`, false},
		{``, false},
	}
	for _, tc := range absCases {
		if got := isWindowsAbsPath(tc.in); got != tc.want {
			t.Fatalf("isWindowsAbsPath(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}

	cleanCases := []struct {
		in   string
		want string
	}{
		{``, `.`},
		{`.`, `.`},
		{`..`, `..`},
		{`..\..`, `..\..`},
		{`a/b/../c/`, `a\c`},
		{`a\..\..`, `..`},
		{`c:`, `c:.`},
		{`c:\`, `c:\`},
		{`C:\`, `C:\`},
		{`C:\Users\alice\..\bob\ocifs\`, `C:\Users\bob\ocifs`},
		{`C:/Data/Local//./`, `C:\Data\Local`},
		{`C:\..\..\ocifs`, `C:\ocifs`},
		{`\\?\C:\`, `\\?\C:\`},
		{`\\?\C:\a\..`, `\\?\C:\`},
		{`\\?\C:`, `\\?\C:`},
		{`\\?\`, `\\?\`},
		{`\\?`, `\\?`},
		{`\??`, `\??.`},
		{`\\?\UNC\srv\share\a\..`, `\\?\UNC\srv\share\`},
		{`//?/unc/srv/share/a/..`, `\\?\unc\srv\share\`},
		{`\\?\UNC\srv\share`, `\\?\UNC\srv\share`},
		{`\\server\share`, `\\server\share`},
		{`\\server\share\`, `\\server\share\`},
		{`\\server\share\a\..\b\`, `\\server\share\b`},
		{`\\server\share\..`, `\\server\share\`},
		{`\\srv\share\..`, `\\srv\share\`},
		{`\\..\share\a`, `\share\a`},
		{`\\server\`, `\\server\`},
		{`\\server`, `\\server`},
		{`\\`, `\\`},
		{`\`, `\`},
		{`\var\ocifs\`, `\var\ocifs`},
		{`a\..\c:`, `.\c:`},
		{`a\b:c`, `a\b:c`},
		{`\a\..\??\c:\x`, `\.\??\c:\x`},
	}
	for _, tc := range cleanCases {
		if got := cleanWindowsPath(tc.in); got != tc.want {
			t.Fatalf("cleanWindowsPath(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	resolveWinCases := []struct {
		base string
		rel  string
		want string
	}{
		{``, `rel/sub/`, `rel\sub`},
		{`C:\work\app`, ``, `C:\work\app`},
		{`C:\work\app`, `\winroot`, `C:\winroot`},
		{`rel\base`, `\winroot`, `\winroot`},
		{`C:\work\app`, `C:sub`, `C:\work\app\sub`},
		{`C:\work\app`, `c:sub`, `C:\work\app\sub`},
		{`C:\`, `c:sub`, `C:\sub`},
		{`C:`, `c:sub`, `C:sub`},
		{`C:`, `ocifs`, `C:ocifs`},
		{`C:\work\app`, `D:sub`, `D:sub`},
		{`C:\work\app`, `D:`, `D:.`},
		{`C:\work\app`, `\??\C:`, `\??\C:.`},
		{`C:\work\app`, `\\`, `\\`},
	}
	for _, tc := range resolveWinCases {
		if got := resolveWindowsPath(tc.base, tc.rel); got != tc.want {
			t.Fatalf("resolveWindowsPath(%q, %q) = %q, want %q", tc.base, tc.rel, got, tc.want)
		}
	}

	if got := dirForGOOS("windows", `C:\specs\sub\spec.json`); got != `C:\specs\sub` {
		t.Fatalf("dirForGOOS windows file = %q, want C:\\specs\\sub", got)
	}
	if got := dirForGOOS("windows", `\\srv\share`); got != `\\srv\share` {
		t.Fatalf("dirForGOOS windows UNC vol = %q, want \\\\srv\\share", got)
	}
	if got := dirForGOOS("windows", `\\srv\share\spec.json`); got != `\\srv\share\` {
		t.Fatalf("dirForGOOS windows UNC root file = %q, want \\\\srv\\share\\", got)
	}
	if got := dirForGOOS("linux", "/specs/sub/spec.json"); got != "/specs/sub" {
		t.Fatalf("dirForGOOS linux = %q, want /specs/sub", got)
	}
	if got := cleanPathForGOOS("windows", `C:/a/../b/`); got != `C:\b` {
		t.Fatalf("cleanPathForGOOS windows = %q, want C:\\b", got)
	}
	if got := cleanPathForGOOS("linux", "/a/../b/"); got != "/b" {
		t.Fatalf("cleanPathForGOOS linux = %q, want /b", got)
	}
	for _, p := range []string{`C:\dir`, `/abs`, `\winroot`, `./rel`, `../up`, `.\winrel`, `..\winup`, `.`, `..`} {
		if !hasExplicitPathPrefix(p) {
			t.Fatalf("hasExplicitPathPrefix(%q) = false, want true", p)
		}
	}
	if hasExplicitPathPrefix("ghcr.io/org/app:v1") {
		t.Fatal("hasExplicitPathPrefix matched OCI reference")
	}

	// 2. Exhaustive cross-OS precedence cells.
	type cell struct {
		name      string
		goos      string
		cwd       string
		flagSet   bool
		flagVal   string
		vars      map[string]string
		homeFn    func() (string, error)
		wantPath  string
		wantErrIs error
	}
	cells := []cell{
		{
			name: "linux-flag-abs-overrides-all", goos: "linux", cwd: "/work/app",
			flagSet: true, flagVal: "/opt/store/",
			vars:     map[string]string{"OCIFS_WORKDIR": "/env", "XDG_DATA_HOME": "/xdg", "HOME": "/home/u"},
			wantPath: "/opt/store",
		},
		{
			name: "freebsd-flag-rel-against-cwd", goos: "freebsd", cwd: "/work/app",
			flagSet: true, flagVal: "../my-store",
			vars:     map[string]string{"OCIFS_WORKDIR": "/env", "HOME": "/home/u"},
			wantPath: "/work/my-store",
		},
		{
			name: "linux-flag-empty-usage-err", goos: "linux", cwd: "/work",
			flagSet: true, flagVal: "",
			vars:      map[string]string{"OCIFS_WORKDIR": "/env", "HOME": "/home/u"},
			wantErrIs: errUsage,
		},
		{
			name: "linux-flag-ws-usage-err", goos: "linux", cwd: "/work",
			flagSet: true, flagVal: "  \t ",
			vars:      map[string]string{"HOME": "/home/u"},
			wantErrIs: errUsage,
		},
		{
			name: "linux-env-abs-overrides-tier3", goos: "linux", cwd: "/work/app",
			vars:     map[string]string{"OCIFS_WORKDIR": "/srv/ocifs/", "XDG_DATA_HOME": "/xdg", "HOME": "/home/u"},
			wantPath: "/srv/ocifs",
		},
		{
			name: "freebsd-env-rel-against-cwd", goos: "freebsd", cwd: "/work/app",
			vars:     map[string]string{"OCIFS_WORKDIR": "sub/store", "HOME": "/home/u"},
			wantPath: "/work/app/sub/store",
		},
		{
			name: "linux-env-ws-usage-err", goos: "linux", cwd: "/work",
			vars:      map[string]string{"OCIFS_WORKDIR": "   ", "HOME": "/home/u"},
			wantErrIs: errUsage,
		},
		{
			name: "linux-env-empty-treated-as-unset-uses-xdg-abs", goos: "linux", cwd: "/work",
			vars:     map[string]string{"OCIFS_WORKDIR": "", "XDG_DATA_HOME": "/var/lib/xdg/", "HOME": "/home/u"},
			wantPath: "/var/lib/xdg/ocifs",
		},
		{
			name: "freebsd-xdg-abs", goos: "freebsd", cwd: "/work",
			vars:     map[string]string{"XDG_DATA_HOME": "/usr/local/xdg", "HOME": "/home/u"},
			wantPath: "/usr/local/xdg/ocifs",
		},
		{
			name: "linux-xdg-rel-ignored-falls-back-to-home", goos: "linux", cwd: "/work",
			vars:     map[string]string{"XDG_DATA_HOME": "rel/xdg", "HOME": "/home/alice"},
			wantPath: "/home/alice/.local/share/ocifs",
		},
		{
			name: "linux-xdg-windows-drive-ignored-falls-back-to-home", goos: "linux", cwd: "/work",
			vars:     map[string]string{"XDG_DATA_HOME": `C:\xdg`, "HOME": "/home/alice"},
			wantPath: "/home/alice/.local/share/ocifs",
		},
		{
			name: "linux-userHome-fallback", goos: "linux", cwd: "/work",
			vars:     map[string]string{},
			homeFn:   func() (string, error) { return "/home/passwd-user", nil },
			wantPath: "/home/passwd-user/.local/share/ocifs",
		},
		{
			name: "freebsd-missing-fails-closed", goos: "freebsd", cwd: "/work",
			vars:      map[string]string{"XDG_DATA_HOME": "rel"},
			homeFn:    func() (string, error) { return "", errHomeLookup },
			wantErrIs: errNoDefaultWorkDir,
		},
		{
			name: "linux-rel-home-fails-closed", goos: "linux", cwd: "/work",
			vars:      map[string]string{"HOME": "rel/home"},
			wantErrIs: errNoDefaultWorkDir,
		},
		{
			name: "linux-rel-home-falls-through-to-abs-userHome", goos: "linux", cwd: "/work",
			vars:     map[string]string{"HOME": "rel/home"},
			homeFn:   func() (string, error) { return "/home/passwd-user", nil },
			wantPath: "/home/passwd-user/.local/share/ocifs",
		},
		{
			name: "linux-trailing-space-home-preserved", goos: "linux", cwd: "/work",
			vars:     map[string]string{"HOME": "/home/space "},
			wantPath: "/home/space /.local/share/ocifs",
		},
		{
			name: "darwin-flag-rel", goos: "darwin", cwd: "/Users/alice/proj",
			flagSet: true, flagVal: "local-store",
			vars:     map[string]string{"HOME": "/Users/alice"},
			wantPath: "/Users/alice/proj/local-store",
		},
		{
			name: "darwin-ignores-xdg-uses-application-support", goos: "darwin", cwd: "/Users/alice",
			vars:     map[string]string{"XDG_DATA_HOME": "/opt/xdg", "HOME": "/Users/alice/"},
			wantPath: "/Users/alice/Library/Application Support/ocifs",
		},
		{
			name: "darwin-missing-fails-closed", goos: "darwin", cwd: "/",
			vars:      map[string]string{"HOME": "   "},
			wantErrIs: errNoDefaultWorkDir,
		},
		{
			name: "darwin-rel-home-and-rel-userHome-fails-closed", goos: "darwin", cwd: "/",
			vars:      map[string]string{"HOME": "Users/rel"},
			homeFn:    func() (string, error) { return "Users/rel2", nil },
			wantErrIs: errNoDefaultWorkDir,
		},
		{
			name: "windows-flag-abs-forward-slashes", goos: "windows", cwd: `C:\work\app`,
			flagSet: true, flagVal: `D:/containers/ocifs/`,
			vars:     map[string]string{"LOCALAPPDATA": `C:\Users\alice\AppData\Local`},
			wantPath: `D:\containers\ocifs`,
		},
		{
			name: "windows-flag-rel-against-windows-cwd", goos: "windows", cwd: `C:\work\app`,
			flagSet: true, flagVal: `..\store\ocifs`,
			vars:     map[string]string{"LOCALAPPDATA": `C:\Users\alice\AppData\Local`},
			wantPath: `C:\work\store\ocifs`,
		},
		{
			name: "windows-flag-root-relative-against-cwd-drive", goos: "windows", cwd: `C:\work\app`,
			flagSet: true, flagVal: `\winroot`,
			vars:     map[string]string{},
			wantPath: `C:\winroot`,
		},
		{
			name: "windows-flag-same-drive-relative", goos: "windows", cwd: `C:\work\app`,
			flagSet: true, flagVal: `C:sub`,
			vars:     map[string]string{},
			wantPath: `C:\work\app\sub`,
		},
		{
			name: "windows-flag-cross-drive-relative", goos: "windows", cwd: `C:\work\app`,
			flagSet: true, flagVal: `D:sub`,
			vars:     map[string]string{},
			wantPath: `D:sub`,
		},
		{
			name: "windows-env-unc", goos: "windows", cwd: `C:\work`,
			vars:     map[string]string{"OCIFS_WORKDIR": `\\filesrv\containers\ocifs\`},
			wantPath: `\\filesrv\containers\ocifs`,
		},
		{
			name: "windows-localappdata-plain", goos: "windows", cwd: `C:\work`,
			vars:     map[string]string{"LOCALAPPDATA": `C:\Users\alice\AppData\Local`, "USERPROFILE": `C:\Users\other`},
			wantPath: `C:\Users\alice\AppData\Local\ocifs`,
		},
		{
			name: "windows-localappdata-trailing-backslashes", goos: "windows", cwd: `C:\work`,
			vars:     map[string]string{"LOCALAPPDATA": `C:\Data\Local\\\`},
			wantPath: `C:\Data\Local\ocifs`,
		},
		{
			name: "windows-localappdata-drive-root", goos: "windows", cwd: `C:\work`,
			vars:     map[string]string{"LOCALAPPDATA": `C:\`},
			wantPath: `C:\ocifs`,
		},
		{
			name: "windows-userprofile-fallback-when-localappdata-ws", goos: "windows", cwd: `C:\work`,
			vars:     map[string]string{"LOCALAPPDATA": "  ", "USERPROFILE": `C:\Users\alice\`},
			wantPath: `C:\Users\alice\AppData\Local\ocifs`,
		},
		{
			name: "windows-userprofile-fallback-when-localappdata-relative", goos: "windows", cwd: `C:\work`,
			vars:     map[string]string{"LOCALAPPDATA": `C:AppData\Local`, "USERPROFILE": `C:\Users\alice`},
			wantPath: `C:\Users\alice\AppData\Local\ocifs`,
		},
		{
			name: "windows-userprofile-fallback-when-localappdata-incomplete-unc", goos: "windows", cwd: `C:\work`,
			vars:     map[string]string{"LOCALAPPDATA": `\\filesrv`, "USERPROFILE": `C:\Users\alice`},
			wantPath: `C:\Users\alice\AppData\Local\ocifs`,
		},
		{
			name: "windows-incomplete-unc-localappdata-without-userprofile-fails-closed", goos: "windows", cwd: `C:\work`,
			vars:      map[string]string{"LOCALAPPDATA": `\\`},
			wantErrIs: errNoDefaultWorkDir,
		},
		{
			name: "windows-rel-localappdata-and-rel-userprofile-fails-closed", goos: "windows", cwd: `C:\work`,
			vars:      map[string]string{"LOCALAPPDATA": `rel\appdata`, "USERPROFILE": `\rooted-no-drive`},
			homeFn:    func() (string, error) { return `C:drive-rel`, nil },
			wantErrIs: errNoDefaultWorkDir,
		},
		{
			name: "windows-userHome-fallback", goos: "windows", cwd: `C:\work`,
			vars:     map[string]string{},
			homeFn:   func() (string, error) { return `C:\Users\svc`, nil },
			wantPath: `C:\Users\svc\AppData\Local\ocifs`,
		},
		{
			name: "windows-missing-fails-closed", goos: "windows", cwd: `C:\work`,
			vars:      map[string]string{"HOME": "/unix/home-ignored-on-win"},
			homeFn:    func() (string, error) { return "   ", nil },
			wantErrIs: errNoDefaultWorkDir,
		},
	}

	for _, tc := range cells {
		t.Run(tc.name, func(t *testing.T) {
			env := cliEnv{
				cwd:      tc.cwd,
				goos:     tc.goos,
				getenv:   func(k string) string { return tc.vars[k] },
				userHome: tc.homeFn,
			}
			got, err := env.resolveWorkDir(tc.flagSet, tc.flagVal)
			if tc.wantErrIs != nil {
				if !errors.Is(err, tc.wantErrIs) {
					t.Fatalf("err = %v, want errors.Is(%v)", err, tc.wantErrIs)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if got != tc.wantPath {
				t.Fatalf("got %q, want %q", got, tc.wantPath)
			}
		})
	}

	// 3. End-to-end Windows -f C:\specs\sub\spec.json resolving spec-relative
	// dir: "layer" to C:\specs\sub\layer (using dirForGOOS rather than host filepath.Dir).
	if runtime.GOOS != "windows" {
		winSandbox := t.TempDir()
		t.Chdir(winSandbox)
		winLayerName := `C:\specs\sub\layer`
		if err := os.Mkdir(winLayerName, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(winLayerName, "hello.txt"), []byte("win-spec-rel\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		winSpecName := `C:\specs\sub\spec.json`
		if err := os.WriteFile(winSpecName, []byte(`{"platforms":{"linux/amd64":{"layers":[{"dir":"layer"}]}}}`), 0o644); err != nil {
			t.Fatal(err)
		}
		var winOut, winErr bytes.Buffer
		winEnv := cliEnv{
			cwd:    `D:\other\cwd`,
			goos:   "windows",
			getenv: func(string) string { return "" },
			stdin:  strings.NewReader(""),
			stdout: &winOut,
			stderr: &winErr,
		}
		if code := runCLI(t.Context(), winEnv, []string{"build", "-f", winSpecName}); code != 0 {
			t.Fatalf("windows -f %s failed (code=%d): %s", winSpecName, code, winErr.String())
		}
		var refOut, refErr bytes.Buffer
		refEnv := cliEnv{
			cwd:    winSandbox,
			goos:   runtime.GOOS,
			getenv: func(string) string { return "" },
			stdin:  strings.NewReader(""),
			stdout: &refOut,
			stderr: &refErr,
		}
		if code := runCLI(t.Context(), refEnv, []string{"build", "--platform", "linux/amd64", "--layer", filepath.Join(winSandbox, winLayerName)}); code != 0 {
			t.Fatalf("reference build failed: %s", refErr.String())
		}
		if strings.TrimSpace(winOut.String()) != strings.TrimSpace(refOut.String()) {
			t.Fatalf("windows spec-relative digest %q != reference digest %q", winOut.String(), refOut.String())
		}
	}
}

// TestEdgeAutoGCReadOnlyInspectAndExplicitGCSweep verifies portably (without
// requiring FUSE, so it runs even under OCIFS_MUTATION_CAMPAIGN=1):
//  1. Read-only `ocifs ls` and `ocifs report` open the store with autoGC=false
//     and never run DebrisSweep (preserving unheld claim lock files under
//     locks/ and unowned export temporaries under exports/).
//  2. `ocifs gc` and `ocifs rm all --gc` open the store with autoGC=false so
//     NewStore's DebrisSweep (and RemoveAll's AutoCollect) never silently
//     consumes and discards CollectedPaths/CollectedBlobs before GC reports them.
//  3. `ocifs rm all` emits human `kept <digest>` lines for roots pinned by an
//     active Hold.
func TestEdgeAutoGCReadOnlyInspectAndExplicitGCSweep(t *testing.T) {
	srv, host := startLoopbackRegistry(t)
	h := newHarness(t)
	h.env.transport = srv.Client().Transport

	storeDir := filepath.Join(h.rootDir, "autogc-store")
	refStr := host + "/autogc/app:v1"
	pushSyntheticImage(t, refStr, "linux", "amd64", []tarEntrySpec{{name: "f.txt", body: "hello"}})

	code, pullOut, errOut := h.run("pull", refStr, "--platform", "linux/amd64", "-w", storeDir)
	if code != 0 {
		t.Fatalf("pull: %s", errOut)
	}
	childDigest := strings.TrimSpace(pullOut)

	orphanLock := filepath.Join(storeDir, "locks", "upper-orphan")
	orphanExportTmp := filepath.Join(storeDir, "exports", "sha256", ".orphan-export-tmp")
	if err := os.MkdirAll(filepath.Dir(orphanExportTmp), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(orphanLock, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(orphanExportTmp, 0o755); err != nil {
		t.Fatal(err)
	}

	if code, _, errOut := h.run("ls", "-w", storeDir); code != 0 {
		t.Fatalf("ls: %s", errOut)
	}
	if code, _, errOut := h.run("ls", "mounts", "-w", storeDir); code != 0 {
		t.Fatalf("ls mounts: %s", errOut)
	}
	if code, _, _ := h.run("report", "absent-mount", "-w", storeDir); code != 1 {
		t.Fatalf("report absent-mount code=%d, want 1", code)
	}
	if _, err := os.Stat(orphanLock); err != nil {
		t.Fatalf("read-only ls/report unlinked claim lock file %s: %v", orphanLock, err)
	}
	if _, err := os.Stat(orphanExportTmp); err != nil {
		t.Fatalf("read-only ls/report swept export temporary %s: %v", orphanExportTmp, err)
	}

	code, gcJSONRaw, errOut := h.run("gc", "--ignore-grace", "-w", storeDir, "--json")
	if code != 0 {
		t.Fatalf("gc --json: %s", errOut)
	}
	var gcOut gcOutputJSON
	if err := json.Unmarshal([]byte(gcJSONRaw), &gcOut); err != nil {
		t.Fatal(err)
	}
	if len(gcOut.CollectedPaths) != 1 || gcOut.CollectedPaths[0] != orphanExportTmp {
		t.Fatalf("gc CollectedPaths = %v, want [%s] (DebrisSweep on open would have swallowed it!)", gcOut.CollectedPaths, orphanExportTmp)
	}
	if _, err := os.Stat(orphanLock); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("gc did not retire unheld orphan lock %s: %v", orphanLock, err)
	}

	ofs, err := ocifs.New(ocifs.WithWorkDir(storeDir), ocifs.WithAutoGC(false), ocifs.WithTransport(srv.Client().Transport))
	if err != nil {
		t.Fatal(err)
	}
	img, err := ofs.Pull(context.Background(), refStr, ocifs.PullWithPlatform(ocifs.Platform{OS: "linux", Architecture: "amd64"}))
	if err != nil {
		_ = ofs.Close()
		t.Fatal(err)
	}
	hold, err := ofs.Hold(context.Background(), img)
	if err != nil {
		_ = ofs.Close()
		t.Fatal(err)
	}
	code, rmAllKeptHuman, errOut := h.run("rm", "all", "-w", storeDir)
	_ = hold.Release(t.Context())
	_ = ofs.Close()
	if code != 0 {
		t.Fatalf("rm all with held image: %s", errOut)
	}
	if !strings.Contains(rmAllKeptHuman, "kept "+childDigest+"\n") {
		t.Fatalf("rm all human = %q, want 'kept %s'", rmAllKeptHuman, childDigest)
	}

	if code, _, errOut := h.run("pull", refStr, "--platform", "linux/amd64", "-w", storeDir); code != 0 {
		t.Fatalf("re-pull: %s", errOut)
	}
	orphanExportTmp2 := filepath.Join(storeDir, "exports", "sha256", ".orphan-export-tmp-2")
	if err := os.MkdirAll(orphanExportTmp2, 0o755); err != nil {
		t.Fatal(err)
	}
	code, rmAllGCJSONRaw, errOut := h.run("rm", "all", "--gc", "-w", storeDir, "--json")
	if code != 0 {
		t.Fatalf("rm all --gc --json: %s", errOut)
	}
	var rmAllGC rmAllOutputJSON
	if err := json.Unmarshal([]byte(rmAllGCJSONRaw), &rmAllGC); err != nil {
		t.Fatal(err)
	}
	if rmAllGC.GC == nil || len(rmAllGC.GC.CollectedPaths) != 1 || rmAllGC.GC.CollectedPaths[0] != orphanExportTmp2 {
		t.Fatalf("rm all --gc CollectedPaths = %+v, want [%s]", rmAllGC.GC, orphanExportTmp2)
	}
	if len(rmAllGC.GC.CollectedBlobs) == 0 {
		t.Fatalf("rm all --gc CollectedBlobs = [], want collected blobs (RemoveAll AutoCollect would have swallowed them!)")
	}
}

// TestEdgePartialMultiPlatformSaveAndPushByTopDigestZeroRefsPollution verifies
// that exporting (`save --platform`) or publishing (`push --platform`) a
// partially pulled multi-platform remote index by its top-level sha256:<H>
// digest uses OCIFS.Index(..., IndexWithPlatform(...)) directly without
// synthesizing a bogus ocifs.local/commits@sha256:<H> refs entry or blocking GC.
func TestEdgePartialMultiPlatformSaveAndPushByTopDigestZeroRefsPollution(t *testing.T) {
	srv, host := startLoopbackRegistry(t)
	h := newHarness(t)
	h.env.transport = srv.Client().Transport

	layerA := filepath.Join(h.rootDir, "layer-a")
	if err := os.MkdirAll(layerA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(layerA, "hello.txt"), []byte("partial-multi\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	origTag := host + "/org/app:v1"
	code, _, errOut := h.run(
		"build",
		"--platform", "linux/amd64",
		"--platform", "linux/arm64",
		"--layer", layerA,
		"--push", origTag,
	)
	if code != 0 {
		t.Fatalf("build 2-platform index: %s", errOut)
	}

	storeDir := filepath.Join(h.rootDir, "partial-store")
	if code, _, errOut = h.run("pull", "--platform", "linux/amd64", origTag, "-w", storeDir); code != 0 {
		t.Fatalf("pull linux/amd64: %s", errOut)
	}
	code, resolvedRaw, errOut := h.run("resolve", origTag, "-w", storeDir)
	if code != 0 {
		t.Fatalf("resolve origTag: %s", errOut)
	}
	topDigest := strings.TrimSpace(resolvedRaw)

	savedDir := filepath.Join(h.rootDir, "saved-amd64")
	if code, _, errOut = h.run("save", topDigest, savedDir, "--platform", "linux/amd64", "-w", storeDir); code != 0 {
		t.Fatalf("save topDigest --platform linux/amd64: %s", errOut)
	}
	copyTag := host + "/org/copy:v1"
	if code, _, errOut = h.run("push", topDigest, copyTag, "--platform", "linux/amd64", "-w", storeDir); code != 0 {
		t.Fatalf("push topDigest --platform linux/amd64: %s", errOut)
	}

	// Verify ls refs contains ONLY origTag (zero ocifs.local/commits@... pollution!).
	code, refsRaw, errOut := h.run("ls", "refs", "-w", storeDir, "--json")
	if code != 0 {
		t.Fatalf("ls refs: %s", errOut)
	}
	var refs []refRecordJSON
	if err := json.Unmarshal([]byte(refsRaw), &refs); err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 || refs[0].Reference != origTag {
		t.Fatalf("ls refs = %+v, want strictly [%s] with zero ocifs.local pollution", refs, origTag)
	}

	// Severing origTag and running gc --ignore-grace must collect the pulled blobs cleanly.
	if code, _, errOut = h.run("rm", "ref", origTag, "-w", storeDir); code != 0 {
		t.Fatalf("rm ref origTag: %s", errOut)
	}
	code, gcRaw, errOut := h.run("gc", "--ignore-grace", "-w", storeDir, "--json")
	if code != 0 {
		t.Fatalf("gc --ignore-grace: %s", errOut)
	}
	var gcRes gcOutputJSON
	if err := json.Unmarshal([]byte(gcRaw), &gcRes); err != nil {
		t.Fatal(err)
	}
	if len(gcRes.CollectedBlobs) == 0 {
		t.Fatalf("gc --ignore-grace CollectedBlobs = [], expected pulled blobs to be collected once %s was removed", origTag)
	}
}

// TestEdgeBuildCLIBaseOverridesMissingSpecBaseAndPushTaglessStoreRef verifies:
//  1. `ocifs build -f spec.json --base-layout ./valid-layout` (and `--base ./valid-layout`)
//     succeeds (exit 0) when `spec.json` declares `"base": {"layout": "./placeholder-missing"}`
//     or `"base": "./placeholder-missing"`, without ever reading the overridden missing base,
//     and inherits `Entrypoint` from a local base when `require_entrypoint: true` is set.
//  2. `ocifs push <host>/org/tagless <host>/org/dest:v1` routes tagless `127.0.0.1:<port>/...`
//     store references cleanly to store mode (`:latest` default) across both host GOOS and
//     simulated Windows GOOS.
func TestEdgeBuildCLIBaseOverridesMissingSpecBaseAndPushTaglessStoreRef(t *testing.T) {
	srv, host := startLoopbackRegistry(t)
	h := newHarness(t)
	h.env.transport = srv.Client().Transport
	if err := os.MkdirAll(h.cwd, 0o755); err != nil {
		t.Fatal(err)
	}

	baseLayer := filepath.Join(h.rootDir, "base-layer")
	if err := os.MkdirAll(filepath.Join(baseLayer, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(baseLayer, "bin", "inherited-ep"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	validBaseLayout := filepath.Join(h.cwd, "valid-layout")
	code, _, errOut := h.run(
		"build",
		"--platform", "linux/amd64",
		"--layer", baseLayer,
		"--entrypoint", "/bin/inherited-ep",
		"--layout", validBaseLayout,
	)
	if code != 0 {
		t.Fatalf("build valid-layout failed: %s", errOut)
	}

	appLayer := filepath.Join(h.rootDir, "app-layer")
	if err := os.MkdirAll(filepath.Join(appLayer, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(appLayer, "bin", "inherited-ep"), []byte("#!/bin/sh\necho overridden\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	specObjPath := filepath.Join(h.cwd, "spec-obj.json")
	if err := os.WriteFile(specObjPath, []byte(`{"config":{"require_entrypoint":true},"platforms":{"linux/amd64":{"base":{"layout":"./placeholder-missing"}}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	code, outObj, errOut := h.run("build", "-f", specObjPath, "--base-layout", "./valid-layout", "--layer", appLayer)
	if code != 0 || !strings.HasPrefix(outObj, "sha256:") {
		t.Fatalf("build -f spec-obj.json --base-layout ./valid-layout failed: code=%d out=%q err=%q", code, outObj, errOut)
	}

	specStrPath := filepath.Join(h.cwd, "spec-str.json")
	if err := os.WriteFile(specStrPath, []byte(`{"config":{"require_entrypoint":true},"platforms":{"linux/amd64":{"base":"./placeholder-missing"}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	code, outStr, errOut := h.run("build", "-f", specStrPath, "--base", "./valid-layout", "--layer", appLayer)
	if code != 0 || strings.TrimSpace(outStr) != strings.TrimSpace(outObj) {
		t.Fatalf("build -f spec-str.json --base ./valid-layout = (%d, %q, %q), want %q", code, outStr, errOut, outObj)
	}

	// Composable -f specs with "require_entrypoint": true and "base": "scratch",
	// omitted "base", or per-platform "clear_entrypoint": true overridden on CLI
	// by --entrypoint, --base, --base-layout, or --require-entrypoint=false.
	for name, specJSON := range map[string]string{
		"global-req-scratch": `{"config":{"require_entrypoint":true},"platforms":{"linux/amd64":{"base":"scratch"}}}`,
		"plat-req-scratch":   `{"platforms":{"linux/amd64":{"base":"scratch","config":{"require_entrypoint":true}}}}`,
		"global-req-nobase":  `{"config":{"require_entrypoint":true},"platforms":{"linux/amd64":{}}}`,
		"plat-clear-ep":      `{"config":{"entrypoint":["/bin/missing-global"],"require_entrypoint":true},"platforms":{"linux/amd64":{"config":{"clear_entrypoint":true}}}}`,
	} {
		sp := filepath.Join(h.cwd, "composable-"+name+".json")
		if err := os.WriteFile(sp, []byte(specJSON), 0o644); err != nil {
			t.Fatal(err)
		}
		if code, out, errOut := h.run("build", "-f", sp, "--entrypoint", "/bin/inherited-ep", "--layer", appLayer); code != 0 || !strings.HasPrefix(out, "sha256:") {
			t.Fatalf("%s --entrypoint failed: code=%d out=%q err=%q", name, code, out, errOut)
		}
		if code, out, errOut := h.run("build", "-f", sp, "--require-entrypoint=false", "--layer", appLayer); code != 0 || !strings.HasPrefix(out, "sha256:") {
			t.Fatalf("%s --require-entrypoint=false failed: code=%d out=%q err=%q", name, code, out, errOut)
		}
		if name != "plat-clear-ep" {
			if code, out, errOut := h.run("build", "-f", sp, "--base", "./valid-layout", "--layer", appLayer); code != 0 || strings.TrimSpace(out) != strings.TrimSpace(outObj) {
				t.Fatalf("%s --base ./valid-layout = (%d, %q, %q), want %q", name, code, out, errOut, outObj)
			}
			if code, out, errOut := h.run("build", "-f", sp, "--base-layout", "./valid-layout", "--layer", appLayer); code != 0 || strings.TrimSpace(out) != strings.TrimSpace(outObj) {
				t.Fatalf("%s --base-layout ./valid-layout = (%d, %q, %q), want %q", name, code, out, errOut, outObj)
			}
		}
	}

	// Subset --platform override relaxes only the targeted scratch platform while
	// preserving RequireEntrypointInLayers and per-platform config on an already-valid untargeted platform.
	subsetSpecPath := filepath.Join(h.cwd, "composable-subset.json")
	subsetSpecJSON := `{"config":{"require_entrypoint":true},"platforms":{"linux/amd64":{"base":"scratch"},"linux/arm64":{"base":"scratch","config":{"entrypoint":["/bin/inherited-ep"],"env":["ARM_ONLY=1"]},"layers":[{"dir":` + strconv.Quote(appLayer) + `}]}}}`
	if err := os.WriteFile(subsetSpecPath, []byte(subsetSpecJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	if code, out, errOut := h.run("build", "-f", subsetSpecPath, "--platform", "linux/amd64", "--entrypoint", "/bin/inherited-ep", "--layer", appLayer); code != 0 || !strings.HasPrefix(out, "sha256:") {
		t.Fatalf("composable subset --platform override failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// Store-mode push of a tagless 127.0.0.1:<port>/org/tagless reference (resolving :latest).
	storeDir := filepath.Join(h.rootDir, "tagless-store")
	latestDigest := pushSyntheticImage(t, host+"/org/tagless:latest", "linux", "amd64", []tarEntrySpec{{name: "latest.txt", body: "v-latest"}})
	if code, _, errOut = h.run("pull", host+"/org/tagless", "-w", storeDir); code != 0 {
		t.Fatalf("pull tagless: %s", errOut)
	}
	destTag := host + "/org/dest:v1"
	code, pushRaw, errOut := h.run("push", host+"/org/tagless", destTag, "-w", storeDir, "--json")
	if code != 0 {
		t.Fatalf("push tagless store ref failed: %s", errOut)
	}
	var pushed pushOutputJSON
	if err := json.Unmarshal([]byte(pushRaw), &pushed); err != nil {
		t.Fatal(err)
	}
	if pushed.From != "store" || len(pushed.Platforms) != 1 || pushed.Platforms[0].Digest != latestDigest.String() {
		t.Fatalf("pushed tagless = %+v, want from=store child=%s", pushed, latestDigest)
	}

	// Also verify simulated Windows GOOS routes tagless 127.0.0.1:<port>/org/tagless to store mode
	// while confining relative store creation inside h.rootDir.
	t.Chdir(h.rootDir)
	winEnv := h.env
	winEnv.goos = "windows"
	winEnv.cwd = "."
	var winOut, winErr bytes.Buffer
	winEnv.stdout = &winOut
	winEnv.stderr = &winErr
	if code := runCLI(t.Context(), winEnv, []string{"push", host + "/org/tagless", host + "/org/dest-win:v1", "-w", "win-tagless-store"}); code != 0 {
		t.Fatalf("windows-goos push tagless store ref failed (code=%d): %s", code, winErr.String())
	}
}
