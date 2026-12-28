package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"pgregory.net/rapid"
)

const errHomeLookup cliError = "no passwd entry"

// TestPropertyResolveWorkDirCrossOSPrecedence verifies universal structural
// cross-OS laws of store workdir resolution without shadowing env.go:
//  1. Tier-1 (--workdir) strictly dominates Tier-2 and Tier-3 regardless of
//     environment or home-lookup mutations, and empty/whitespace --workdir
//     always fails with errUsage.
//  2. When Tier-1 is unset, non-whitespace Tier-2 (OCIFS_WORKDIR) strictly
//     dominates Tier-3 regardless of environment mutations; whitespace-only
//     OCIFS_WORKDIR fails with errUsage; empty OCIFS_WORKDIR equals unset.
//  3. On Unix (linux, freebsd), relative or Windows-drive XDG_DATA_HOME values
//     are ignored identically to empty XDG_DATA_HOME, whereas absolute POSIX
//     XDG_DATA_HOME dominates HOME.
//  4. Resolved paths on windows never contain '/' or trailing '\' (except root),
//     resolved paths on POSIX never contain '//' or trailing '/', and missing
//     Tier-3 state fails closed with errNoDefaultWorkDir rather than /tmp.
func TestPropertyResolveWorkDirCrossOSPrecedence(t *testing.T) {
	goosGen := rapid.SampledFrom([]string{"linux", "freebsd", "darwin", "windows"})
	posixCwdGen := rapid.SampledFrom([]string{"/workspace/app", "/tmp/sub/"})
	winCwdGen := rapid.SampledFrom([]string{`C:\workspace\app`, `D:\builds\sub\`, `\\nas\team\repo`})

	validOverrideFor := func(goos string) *rapid.Generator[string] {
		if goos == "windows" {
			return rapid.SampledFrom([]string{
				`C:\ocifs-store`,
				`D:/alt/store/`,
				`\\srv\share\ocifs\`,
				`\winroot\store`,
				`C:relstore`,
				`E:crossstore`,
				`local\store`,
				`../rel/store/`,
			})
		}
		return rapid.SampledFrom([]string{
			"/opt/ocifs-store",
			"/var/lib/ocifs/",
			"local/store",
			"../rel/store/",
		})
	}

	envNoiseGen := rapid.Custom(func(rt *rapid.T) map[string]string {
		return map[string]string{
			"OCIFS_WORKDIR": rapid.SampledFrom([]string{"", "/srv/env", `C:\env`, "rel-env", "   "}).Draw(rt, "noiseEnvWork"),
			"XDG_DATA_HOME": rapid.SampledFrom([]string{"", "/var/xdg", "rel/xdg", `C:\xdg`, "  "}).Draw(rt, "noiseXDG"),
			"LOCALAPPDATA":  rapid.SampledFrom([]string{"", `C:\Users\a\AppData\Local`, `C:\Data\`, `rel\lad`, `C:lad`, "  "}).Draw(rt, "noiseLAD"),
			"HOME":          rapid.SampledFrom([]string{"", "/home/alice", "/Users/alice/", "rel/home", "  "}).Draw(rt, "noiseHome"),
			"USERPROFILE":   rapid.SampledFrom([]string{"", `C:\Users\alice`, `C:\Users\bob\`, `rel\prof`, `C:prof`, "  "}).Draw(rt, "noiseProfile"),
		}
	})

	checkCleanOutput := func(rt *rapid.T, goos, got string) {
		if got == "" {
			rt.Fatalf("goos=%s: empty resolved path", goos)
		}
		if goos == "windows" {
			if strings.Contains(got, "/") {
				rt.Fatalf("windows resolved path %q contains '/'", got)
			}
			volLen := windowsVolumeLen(got)
			if len(got) > volLen+1 && strings.HasSuffix(got, `\`) {
				rt.Fatalf("windows resolved path %q has trailing backslash", got)
			}
		} else {
			if strings.Contains(got, "//") {
				rt.Fatalf("posix resolved path %q contains '//'", got)
			}
			if len(got) > 1 && strings.HasSuffix(got, "/") {
				rt.Fatalf("posix resolved path %q has trailing '/'", got)
			}
		}
	}

	rapid.Check(t, func(rt *rapid.T) {
		goos := goosGen.Draw(rt, "goos")
		cwd := posixCwdGen.Draw(rt, "posixCwd")
		if goos == "windows" {
			cwd = winCwdGen.Draw(rt, "winCwd")
		}
		noiseA := envNoiseGen.Draw(rt, "noiseA")
		noiseB := envNoiseGen.Draw(rt, "noiseB")

		makeEnv := func(vars map[string]string, homeFn func() (string, error)) cliEnv {
			return cliEnv{
				cwd:      cwd,
				goos:     goos,
				getenv:   func(k string) string { return vars[k] },
				userHome: homeFn,
			}
		}

		// Law 1: Tier-1 (--workdir) strictly dominates any env/userHome noise.
		t1Val := validOverrideFor(goos).Draw(rt, "t1Val")
		got1A, err1A := makeEnv(noiseA, nil).resolveWorkDir(true, t1Val)
		got1B, err1B := makeEnv(noiseB, func() (string, error) { return "", errHomeLookup }).resolveWorkDir(true, t1Val)
		if err1A != nil || err1B != nil || got1A != got1B {
			rt.Fatalf("Tier-1 dominance violated: (%q, %v) vs (%q, %v)", got1A, err1A, got1B, err1B)
		}
		checkCleanOutput(rt, goos, got1A)

		wsFlag := rapid.SampledFrom([]string{"", " ", "\t  "}).Draw(rt, "wsFlag")
		if _, err := makeEnv(noiseA, nil).resolveWorkDir(true, wsFlag); !errors.Is(err, errUsage) {
			rt.Fatalf("Tier-1 whitespace %q err=%v, want errUsage", wsFlag, err)
		}

		// Law 2: Tier-2 (OCIFS_WORKDIR) dominates Tier-3 when Tier-1 is unset;
		// empty OCIFS_WORKDIR is treated identically to unset.
		t2Val := validOverrideFor(goos).Draw(rt, "t2Val")
		vars2A := map[string]string{
			"OCIFS_WORKDIR": t2Val,
			"XDG_DATA_HOME": noiseA["XDG_DATA_HOME"],
			"LOCALAPPDATA":  noiseA["LOCALAPPDATA"],
			"HOME":          noiseA["HOME"],
			"USERPROFILE":   noiseA["USERPROFILE"],
		}
		vars2B := map[string]string{
			"OCIFS_WORKDIR": t2Val,
			"XDG_DATA_HOME": noiseB["XDG_DATA_HOME"],
			"LOCALAPPDATA":  noiseB["LOCALAPPDATA"],
			"HOME":          noiseB["HOME"],
			"USERPROFILE":   noiseB["USERPROFILE"],
		}
		got2A, err2A := makeEnv(vars2A, nil).resolveWorkDir(false, "")
		got2B, err2B := makeEnv(vars2B, func() (string, error) { return "", errHomeLookup }).resolveWorkDir(false, "")
		if err2A != nil || err2B != nil || got2A != got2B {
			rt.Fatalf("Tier-2 dominance violated: (%q, %v) vs (%q, %v)", got2A, err2A, got2B, err2B)
		}
		checkCleanOutput(rt, goos, got2A)

		wsEnv := rapid.SampledFrom([]string{" ", "  \t"}).Draw(rt, "wsEnv")
		if _, err := makeEnv(map[string]string{"OCIFS_WORKDIR": wsEnv}, nil).resolveWorkDir(false, ""); !errors.Is(err, errUsage) {
			rt.Fatalf("Tier-2 whitespace %q err=%v, want errUsage", wsEnv, err)
		}

		// Law 3: Non-absolute Tier-3 directories fall through or fail closed across all OSes.
		if goos == "linux" || goos == "freebsd" {
			nonAbsXDG := rapid.SampledFrom([]string{"rel/xdg", "./xdg", "../xdg", `C:\xdg`, "   "}).Draw(rt, "nonAbsXDG")
			homeDir := rapid.SampledFrom([]string{"/home/alice", "/home/bob/"}).Draw(rt, "unixHome")
			gotWithNonAbs, errA := makeEnv(map[string]string{"XDG_DATA_HOME": nonAbsXDG, "HOME": homeDir}, nil).resolveWorkDir(false, "")
			gotWithoutXDG, errB := makeEnv(map[string]string{"HOME": homeDir}, nil).resolveWorkDir(false, "")
			if errA != nil || errB != nil || gotWithNonAbs != gotWithoutXDG {
				rt.Fatalf("Unix non-abs XDG %q altered path: (%q, %v) vs (%q, %v)", nonAbsXDG, gotWithNonAbs, errA, gotWithoutXDG, errB)
			}
			checkCleanOutput(rt, goos, gotWithNonAbs)
		}
		if goos == "windows" {
			nonAbsLAD := rapid.SampledFrom([]string{`rel\lad`, `C:lad`, `\rooted`, `\\`, `\\filesrv`, `\\filesrv\`, `\\?\UNC\srv`, "   "}).Draw(rt, "nonAbsLAD")
			profDir := rapid.SampledFrom([]string{`C:\Users\alice`, `\\nas\users\bob`}).Draw(rt, "winProf")
			gotWithNonAbs, errA := makeEnv(map[string]string{"LOCALAPPDATA": nonAbsLAD, "USERPROFILE": profDir}, nil).resolveWorkDir(false, "")
			gotWithoutLAD, errB := makeEnv(map[string]string{"USERPROFILE": profDir}, nil).resolveWorkDir(false, "")
			if errA != nil || errB != nil || gotWithNonAbs != gotWithoutLAD {
				rt.Fatalf("Windows non-abs LOCALAPPDATA %q altered path: (%q, %v) vs (%q, %v)", nonAbsLAD, gotWithNonAbs, errA, gotWithoutLAD, errB)
			}
			checkCleanOutput(rt, goos, gotWithNonAbs)
		}

		// Law 4: Missing or relative Tier-3 home state fails closed with errNoDefaultWorkDir.
		relHomeVars := map[string]string{"HOME": "rel/home", "USERPROFILE": `C:rel`, "LOCALAPPDATA": `rel\lad`, "XDG_DATA_HOME": "rel/xdg"}
		if _, err := makeEnv(relHomeVars, func() (string, error) { return "", errHomeLookup }).resolveWorkDir(false, ""); !errors.Is(err, errNoDefaultWorkDir) {
			rt.Fatalf("relative Tier-3 state on %s returned err=%v, want errNoDefaultWorkDir", goos, err)
		}
	})
}

// TestPropertyEndToEndBuildPushAcquireInspectMaterializeGC builds random
// multi-platform images from both a strict JSON spec and equivalent CLI flags,
// asserts bit-identical deterministic digests, and verifies ground-truth
// equivalence across layout verify, push (layout & archive), tags, resolve
// (with cached offline re-resolution), pull, export --verify, archive (docker &
// oci), load, ls, save (layout & --archive), rm, and gc --ignore-grace.
func TestPropertyEndToEndBuildPushAcquireInspectMaterializeGC(t *testing.T) {
	srv, host := startLoopbackRegistry(t)
	var seq atomic.Int64

	type modelInput struct {
		platforms   []string
		compression string
		files       map[string][]byte
		envs        []string
		labels      []string
		annotations []string
		archiveFmt  string
	}

	filePayloadGen := rapid.OneOf(
		rapid.SliceOfN(rapid.Byte(), 0, 32),
		rapid.SliceOfN(rapid.Byte(), 512, 2048),
	)

	modelGen := rapid.Custom(func(rt *rapid.T) modelInput {
		return modelInput{
			platforms: rapid.SampledFrom([][]string{
				{"linux/amd64"},
				{"linux/arm64"},
				{"linux/amd64", "linux/arm64"},
			}).Draw(rt, "platforms"),
			compression: rapid.SampledFrom([]string{"gzip", "zstd", "none"}).Draw(rt, "compression"),
			files: rapid.MapOfN(
				rapid.SampledFrom([]string{"etc/app.conf", "share/data.bin", "var/note.txt"}),
				filePayloadGen,
				1, 3,
			).Draw(rt, "files"),
			envs:        rapid.SliceOfN(rapid.SampledFrom([]string{"APP_ENV=prod", "LOG_LEVEL=info"}), 0, 2).Draw(rt, "envs"),
			labels:      rapid.SliceOfN(rapid.SampledFrom([]string{"org.example.role=worker", "org.example.tier=edge"}), 0, 2).Draw(rt, "labels"),
			annotations: rapid.SliceOfN(rapid.SampledFrom([]string{"org.opencontainers.image.title=svc", "org.opencontainers.image.vendor=glt"}), 0, 2).Draw(rt, "annotations"),
			archiveFmt:  rapid.SampledFrom([]string{"docker", "oci"}).Draw(rt, "archiveFmt"),
		}
	})

	baseTmp := t.TempDir()
	rapid.Check(t, func(rt *rapid.T) {
		m := modelGen.Draw(rt, "model")
		iterID := strconv.FormatInt(seq.Add(1), 10)

		iterRoot, err := os.MkdirTemp(baseTmp, "iter-"+iterID+"-*")
		if err != nil {
			rt.Fatal(err)
		}
		defer os.RemoveAll(iterRoot)
		cwd := filepath.Join(iterRoot, "cwd")
		if err := os.MkdirAll(cwd, 0o755); err != nil {
			rt.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		runCmd := func(args ...string) string {
			stdout.Reset()
			stderr.Reset()
			env := cliEnv{
				cwd:       cwd,
				getenv:    func(string) string { return "" },
				stdin:     strings.NewReader(""),
				stdout:    &stdout,
				stderr:    &stderr,
				transport: srv.Client().Transport,
			}
			code := runCLI(t.Context(), env, args)
			if code != 0 {
				rt.Fatalf("ocifs %v failed (code=%d): %s", args, code, stderr.String())
			}
			return stdout.String()
		}

		// Write deterministic layer directory including /bin/entry + drawn files.
		layerDir := filepath.Join(iterRoot, "layer")
		entryBytes := []byte("#!/bin/sh\nexit 0\n")
		if err := os.MkdirAll(filepath.Join(layerDir, "bin"), 0o755); err != nil {
			rt.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(layerDir, "bin", "entry"), entryBytes, 0o644); err != nil {
			rt.Fatal(err)
		}
		for rel, data := range m.files {
			dst := filepath.Join(layerDir, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				rt.Fatal(err)
			}
			if err := os.WriteFile(dst, data, 0o644); err != nil {
				rt.Fatal(err)
			}
		}

		// 1. Build via strict JSON spec file.
		labelsMap := make(map[string]string, len(m.labels))
		for _, kv := range m.labels {
			k, v, _ := strings.Cut(kv, "=")
			labelsMap[k] = v
		}
		annMap := make(map[string]string, len(m.annotations))
		for _, kv := range m.annotations {
			k, v, _ := strings.Cut(kv, "=")
			annMap[k] = v
		}
		platsSpec := make(map[string]platformSpecJSON, len(m.platforms))
		for _, p := range m.platforms {
			platsSpec[p] = platformSpecJSON{
				Layers: []layerSourceJSON{{
					Dir:                "../layer",
					Executables:        []string{"/bin/entry"},
					RequireExecutables: true,
					ForbidSymlinks:     true,
				}},
			}
		}
		specDoc := buildSpecJSON{
			Compression: m.compression,
			Annotations: annMap,
			Config: &imageConfigJSON{
				Entrypoint:        []string{"/bin/entry"},
				RequireEntrypoint: true,
				Cmd:               []string{"--run"},
				Env:               m.envs,
				User:              "1000:1000",
				WorkingDir:        "/",
				ExposedPorts:      []string{"8080/tcp"},
				Volumes:           []string{"/data"},
				StopSignal:        "SIGTERM",
				Labels:            labelsMap,
			},
			Platforms: platsSpec,
		}
		specBytes, err := json.Marshal(specDoc)
		if err != nil {
			rt.Fatal(err)
		}
		specFile := filepath.Join(cwd, "build-spec.json")
		if err := os.WriteFile(specFile, specBytes, 0o644); err != nil {
			rt.Fatal(err)
		}

		layoutSpecDir := filepath.Join(iterRoot, "layout-from-spec")
		var buildFromSpec buildOutputJSON
		if err := json.Unmarshal([]byte(runCmd("build", "-f", "build-spec.json", "--layout", layoutSpecDir, "--json")), &buildFromSpec); err != nil {
			rt.Fatal(err)
		}

		// 2. Build via equivalent CLI flags (with --archive) and assert bit-identical index digest!
		builtArchivePath := filepath.Join(iterRoot, "built-archive.tar")
		flagArgs := []string{
			"build",
			"--layer", "../layer",
			"--executable", "/bin/entry",
			"--require-executables",
			"--forbid-symlinks",
			"--compression", m.compression,
			"--entrypoint", "/bin/entry",
			"--require-entrypoint",
			"--cmd", "--run",
			"--user", "1000:1000",
			"--working-dir", "/",
			"--expose", "8080/tcp",
			"--volume", "/data",
			"--stop-signal", "SIGTERM",
			"--archive", builtArchivePath,
			"--json",
		}
		for _, p := range m.platforms {
			flagArgs = append(flagArgs, "--platform", p)
		}
		for _, e := range m.envs {
			flagArgs = append(flagArgs, "--env", e)
		}
		for _, l := range m.labels {
			flagArgs = append(flagArgs, "--label", l)
		}
		for _, a := range m.annotations {
			flagArgs = append(flagArgs, "--annotation", a)
		}
		var buildFromFlags buildOutputJSON
		if err := json.Unmarshal([]byte(runCmd(flagArgs...)), &buildFromFlags); err != nil {
			rt.Fatal(err)
		}
		if buildFromSpec.Digest != buildFromFlags.Digest || buildFromFlags.Archive != builtArchivePath {
			rt.Fatalf("JSON spec digest %s != CLI flag digest %s (archive=%s)", buildFromSpec.Digest, buildFromFlags.Digest, buildFromFlags.Archive)
		}

		// 3. layout verify matches exact digest and sorted platforms.
		var verifiedLayout layoutOutputJSON
		if err := json.Unmarshal([]byte(runCmd("layout", "verify", layoutSpecDir, "--json")), &verifiedLayout); err != nil {
			rt.Fatal(err)
		}
		if verifiedLayout.Digest != buildFromSpec.Digest || len(verifiedLayout.Platforms) != len(m.platforms) {
			rt.Fatalf("layout verify mismatch: %+v vs %+v", verifiedLayout, buildFromSpec)
		}

		// 4. Stateless push from layout & archive (new -> unchanged on repeat) & tags listing.
		repo := host + "/prop/app-" + iterID
		tagRef := repo + ":v1"
		var pushed1, pushed2 pushOutputJSON
		if err := json.Unmarshal([]byte(runCmd("push", layoutSpecDir, tagRef, "--json")), &pushed1); err != nil {
			rt.Fatal(err)
		}
		if pushed1.Unchanged || pushed1.Digest != buildFromSpec.Digest || pushed1.From != "layout" {
			rt.Fatalf("first push unexpected: %+v", pushed1)
		}
		if err := json.Unmarshal([]byte(runCmd("push", builtArchivePath, tagRef, "--json")), &pushed2); err != nil {
			rt.Fatal(err)
		}
		if !pushed2.Unchanged || pushed2.Digest != buildFromSpec.Digest || pushed2.From != "archive" {
			rt.Fatalf("idempotent archive push unexpected: %+v", pushed2)
		}
		var tagsOut tagsOutputJSON
		if err := json.Unmarshal([]byte(runCmd("tags", repo, "--json")), &tagsOut); err != nil {
			rt.Fatal(err)
		}
		if len(tagsOut.Tags) != 1 || tagsOut.Tags[0] != "v1" {
			rt.Fatalf("tags = %v, want [v1]", tagsOut.Tags)
		}

		// 5. resolve caches refs for offline --policy never re-resolution without materializing layers,
		// then pull + export --verify matches exact file bytes!
		storeA := filepath.Join(iterRoot, "store-a")
		var resolvedOut, resolvedOffline resolveOutputJSON
		if err := json.Unmarshal([]byte(runCmd("resolve", tagRef, "-w", storeA, "--json")), &resolvedOut); err != nil {
			rt.Fatal(err)
		}
		if resolvedOut.Digest != buildFromSpec.Digest || !resolvedOut.IsIndex || resolvedOut.MediaType == "" || len(resolvedOut.Platforms) != len(m.platforms) {
			rt.Fatalf("resolve output mismatch: %+v", resolvedOut)
		}
		var refsAfterResolve []refRecordJSON
		if err := json.Unmarshal([]byte(runCmd("ls", "refs", "-w", storeA, "--json")), &refsAfterResolve); err != nil {
			rt.Fatal(err)
		}
		if len(refsAfterResolve) != 1 || refsAfterResolve[0].Digest != buildFromSpec.Digest {
			rt.Fatalf("resolve did not cache admitted refs row: %+v", refsAfterResolve)
		}
		if err := json.Unmarshal([]byte(runCmd("resolve", "--policy", "never", tagRef, "-w", storeA, "--json")), &resolvedOffline); err != nil {
			rt.Fatal(err)
		}
		if resolvedOffline.Digest != resolvedOut.Digest || len(resolvedOffline.Platforms) != len(resolvedOut.Platforms) {
			rt.Fatalf("offline resolve --policy never mismatch: %+v vs %+v", resolvedOffline, resolvedOut)
		}

		sortedPlats := append([]string(nil), m.platforms...)
		sort.Strings(sortedPlats)
		chosenPlat := sortedPlats[0]
		wantChildDigest := verifiedLayout.Platforms[0].Digest

		var pulledOut pullOutputJSON
		if err := json.Unmarshal([]byte(runCmd("pull", tagRef, "--platform", chosenPlat, "-w", storeA, "--json")), &pulledOut); err != nil {
			rt.Fatal(err)
		}
		if pulledOut.Digest != wantChildDigest || pulledOut.Platform != chosenPlat {
			rt.Fatalf("pull = %+v, want digest=%s platform=%s", pulledOut, wantChildDigest, chosenPlat)
		}

		exportTarget := filepath.Join(iterRoot, "exported")
		var exportOut exportOutputJSON
		if err := json.Unmarshal([]byte(runCmd("export", "--verify", tagRef, exportTarget, "--platform", chosenPlat, "-w", storeA, "--json")), &exportOut); err != nil {
			rt.Fatal(err)
		}
		if exportOut.Cached || !exportOut.Verified || exportOut.Path != exportTarget {
			rt.Fatalf("export output mismatch: %+v", exportOut)
		}
		gotEntry, err := os.ReadFile(filepath.Join(exportTarget, "bin", "entry"))
		if err != nil || !bytes.Equal(gotEntry, entryBytes) {
			rt.Fatalf("exported /bin/entry mismatch: err=%v", err)
		}
		if fi, err := os.Stat(filepath.Join(exportTarget, "bin", "entry")); err != nil || (runtime.GOOS != "windows" && fi.Mode()&0o111 == 0) {
			rt.Fatalf("exported /bin/entry missing executable bit: mode=%v err=%v", fi.Mode(), err)
		}
		for rel, wantBytes := range m.files {
			gotBytes, err := os.ReadFile(filepath.Join(exportTarget, filepath.FromSlash(rel)))
			if err != nil || !bytes.Equal(gotBytes, wantBytes) {
				rt.Fatalf("exported %s content mismatch (err=%v, got=%dB, want=%dB)", rel, err, len(gotBytes), len(wantBytes))
			}
		}

		// 6. archive (docker or oci) -> load into fresh storeB -> ls images -> save (layout & --archive) -> layout verify.
		archivePath := filepath.Join(iterRoot, "archive.tar")
		var archOut archiveOutputJSON
		if err := json.Unmarshal([]byte(runCmd("archive", tagRef, "--platform", chosenPlat, "--format", m.archiveFmt, "-o", archivePath, "-w", storeA, "--json")), &archOut); err != nil {
			rt.Fatal(err)
		}
		storeB := filepath.Join(iterRoot, "store-b")
		var loadedOut loadOutputJSON
		if err := json.Unmarshal([]byte(runCmd("load", archivePath, "-w", storeB, "--json")), &loadedOut); err != nil {
			rt.Fatal(err)
		}
		var imgsB []localImageJSON
		if err := json.Unmarshal([]byte(runCmd("ls", "images", "-w", storeB, "--json")), &imgsB); err != nil {
			rt.Fatal(err)
		}
		if len(imgsB) != 1 || imgsB[0].LocalRef != loadedOut.LocalRef {
			rt.Fatalf("storeB ls images = %+v, want %s", imgsB, loadedOut.LocalRef)
		}
		savedLayoutDir := filepath.Join(iterRoot, "saved-layout")
		var savedOut layoutOutputJSON
		if err := json.Unmarshal([]byte(runCmd("save", loadedOut.Digest, savedLayoutDir, "-w", storeB, "--json")), &savedOut); err != nil {
			rt.Fatal(err)
		}
		runCmd("layout", "verify", savedLayoutDir)

		savedArchivePath := filepath.Join(iterRoot, "saved-archive.tar")
		var savedArchOut layoutOutputJSON
		if err := json.Unmarshal([]byte(runCmd("save", "--archive", "--compression", m.compression, loadedOut.Digest, savedArchivePath, "-w", storeB, "--json")), &savedArchOut); err != nil {
			rt.Fatal(err)
		}
		storeC := filepath.Join(iterRoot, "store-c")
		var reloadedOut loadOutputJSON
		if err := json.Unmarshal([]byte(runCmd("load", savedArchivePath, "-w", storeC, "--json")), &reloadedOut); err != nil {
			rt.Fatal(err)
		}
		if reloadedOut.Digest != savedArchOut.Digest {
			rt.Fatalf("reloaded saved archive digest %s != %s", reloadedOut.Digest, savedArchOut.Digest)
		}

		// 7. rm ref + gc --ignore-grace reclaims unrooted storeA blobs.
		runCmd("rm", "ref", tagRef, "-w", storeA)
		var gcOut gcOutputJSON
		if err := json.Unmarshal([]byte(runCmd("gc", "--ignore-grace", "-w", storeA, "--json")), &gcOut); err != nil {
			rt.Fatal(err)
		}
		if len(gcOut.CollectedBlobs) == 0 {
			rt.Fatalf("gc --ignore-grace collected 0 blobs after rm ref: %+v", gcOut)
		}
	})
}
