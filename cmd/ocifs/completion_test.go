package main

import (
	"bytes"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/static"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/greatliontech/ocifs"
	"github.com/greatliontech/ocifs/internal/store"
	"github.com/greatliontech/pando"
	"github.com/spf13/cobra"
)

type dockerHubLoopbackTransport struct {
	base         http.RoundTripper
	loopbackHost string
}

func (d dockerHubLoopbackTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rt := d.base
	if rt == nil {
		rt = http.DefaultTransport
	}
	if req.URL.Host == "index.docker.io" || req.URL.Host == "registry-1.docker.io" || strings.EqualFold(req.URL.Host, "reg.example.test") {
		cloned := req.Clone(req.Context())
		u := *req.URL
		u.Scheme = "http"
		u.Host = d.loopbackHost
		cloned.URL = &u
		cloned.Host = d.loopbackHost
		return rt.RoundTrip(cloned)
	}
	return rt.RoundTrip(req)
}

func makeSyntheticPlatformImage(t *testing.T, osName, arch, variant, osVersion, payload string) v1.Image {
	t.Helper()
	lyr := static.NewLayer([]byte(payload), types.OCILayer)
	cfg := &v1.ConfigFile{
		OS:           osName,
		Architecture: arch,
		Variant:      variant,
		OSVersion:    osVersion,
	}
	baseImg, err := mutate.ConfigFile(empty.Image, cfg)
	if err != nil {
		t.Fatal(err)
	}
	img, err := mutate.AppendLayers(baseImg, lyr)
	if err != nil {
		t.Fatal(err)
	}
	return mutate.MediaType(img, types.OCIManifestSchema1)
}

func runComplete(t *testing.T, h *testHarness, noDesc bool, args ...string) ([]string, cobra.ShellCompDirective) {
	t.Helper()
	reqCmd := cobra.ShellCompRequestCmd
	if noDesc {
		reqCmd = cobra.ShellCompNoDescRequestCmd
	}
	full := make([]string, 0, len(args)+1)
	full = append(full, reqCmd)
	full = append(full, args...)
	code, out, errOut := h.run(full...)
	if code != 0 {
		t.Fatalf("%v: exit=%d, want 0 (stderr=%q)", full, code, errOut)
	}
	return parseAndAssertSanitizedCompletionOutput(t, strings.Join(full, " "), out, noDesc)
}

func snapshotDirState(t *testing.T, dir string) map[string]int64 {
	t.Helper()
	out := make(map[string]int64)
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, rerr := filepath.Rel(dir, p)
		if rerr != nil {
			return rerr
		}
		info, ierr := d.Info()
		if ierr != nil {
			return ierr
		}
		var sz int64 = -1
		if info.Mode().IsRegular() {
			sz = info.Size()
		}
		out[rel] = sz
		return nil
	})
	if err != nil {
		t.Fatalf("snapshotDirState(%s): %v", dir, err)
	}
	return out
}

func assertSnapshotEqual(t *testing.T, label string, before, after map[string]int64) {
	t.Helper()
	if len(before) != len(after) {
		t.Fatalf("%s: snapshot entry count changed: before=%v after=%v", label, before, after)
	}
	for k, v := range before {
		got, ok := after[k]
		if !ok || got != v {
			t.Fatalf("%s: snapshot entry %q changed: before=%d after=%d (present=%v)", label, k, v, got, ok)
		}
	}
}

// TestCompletionStoreInitializationGateAndReadOnlyInvariants verifies that
// incomplete, missing, invalid, pre-database, or corrupt store directories
// never trigger directory/file creation or errors during completion, and that
// damaged or malformed OCI blobs degrade gracefully without failing completion.
func TestCompletionStoreInitializationGateAndReadOnlyInvariants(t *testing.T) {
	h := newHarness(t).cloneWithEnv(map[string]string{})
	h.env.transport = failOnNetworkRoundTripper{t: t}

	// 1. Unresolvable default workdir (empty HOME / USERPROFILE / OCIFS_WORKDIR)
	// and whitespace-only --workdir / OCIFS_WORKDIR exit 0 with zero candidates.
	if comps, dir := runComplete(t, h, false, "pull", ""); len(comps) != 0 || dir != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("no-home pull completion = (%v, %v), want ([], NoFileComp)", comps, dir)
	}
	if comps, dir := runComplete(t, h, false, "pull", "-w", "   ", ""); len(comps) != 0 || dir != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("whitespace -w pull completion = (%v, %v), want ([], NoFileComp)", comps, dir)
	}
	wsEnv := h.cloneWithEnv(map[string]string{"OCIFS_WORKDIR": " \t "})
	wsEnv.env.transport = failOnNetworkRoundTripper{t: t}
	if comps, dir := runComplete(t, wsEnv, false, "pull", ""); len(comps) != 0 || dir != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("whitespace OCIFS_WORKDIR pull completion = (%v, %v), want ([], NoFileComp)", comps, dir)
	}

	// 2. Partial store skeletons missing any required tier directory or regular file
	// (including bookkeeping/db and bookkeeping/db.lock) must be rejected by
	// storeInitializedOnDisk without creating missing siblings or DB files.
	makeFullSkeleton := func(base string) {
		for _, d := range storeRequiredDirs {
			if err := os.MkdirAll(filepath.Join(base, d), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		for _, f := range storeRequiredFiles {
			if err := os.WriteFile(filepath.Join(base, f[0], f[1]), []byte("{}"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}

	for _, missingDir := range storeRequiredDirs {
		partDir := filepath.Join(h.rootDir, "missing-dir-"+missingDir)
		makeFullSkeleton(partDir)
		if err := os.RemoveAll(filepath.Join(partDir, missingDir)); err != nil {
			t.Fatal(err)
		}
		if storeInitializedOnDisk(partDir) {
			t.Fatalf("storeInitializedOnDisk(%s) accepted missing dir %s", partDir, missingDir)
		}
		before := snapshotDirState(t, partDir)
		comps, dir := runComplete(t, h, false, "pull", "-w", partDir, "")
		if len(comps) != 0 || dir != cobra.ShellCompDirectiveNoFileComp {
			t.Fatalf("missing %s: got (%v, %v)", missingDir, comps, dir)
		}
		assertSnapshotEqual(t, "missing-"+missingDir, before, snapshotDirState(t, partDir))
	}

	for _, missingFile := range storeRequiredFiles {
		label := missingFile[0] + "-" + missingFile[1]
		partDir := filepath.Join(h.rootDir, "missing-file-"+label)
		makeFullSkeleton(partDir)
		target := filepath.Join(partDir, missingFile[0], missingFile[1])
		if err := os.Remove(target); err != nil {
			t.Fatal(err)
		}
		if storeInitializedOnDisk(partDir) {
			t.Fatalf("storeInitializedOnDisk(%s) accepted missing file %s/%s", partDir, missingFile[0], missingFile[1])
		}
		before := snapshotDirState(t, partDir)
		comps, dir := runComplete(t, h, false, "pull", "-w", partDir, "")
		if len(comps) != 0 || dir != cobra.ShellCompDirectiveNoFileComp {
			t.Fatalf("missing %s: got (%v, %v)", label, comps, dir)
		}
		platComps, platDir := runComplete(t, h, true, "pull", "ghcr.io/x/y:v1", "-w", partDir, "--platform", "")
		if platDir != cobra.ShellCompDirectiveNoFileComp|cobra.ShellCompDirectiveKeepOrder || !slices.Equal(platComps, standardOCIPlatforms) {
			t.Fatalf("missing %s --platform: got (%v, %v)", label, platComps, platDir)
		}
		assertSnapshotEqual(t, "missing-file-"+label, before, snapshotDirState(t, partDir))

		// Directory in place of regular file must also fail storeInitializedOnDisk.
		if err := os.Mkdir(target, 0o755); err != nil {
			t.Fatal(err)
		}
		if storeInitializedOnDisk(partDir) {
			t.Fatalf("storeInitializedOnDisk(%s) accepted directory at %s/%s", partDir, missingFile[0], missingFile[1])
		}
	}

	// Real pando-initialized store missing bookkeeping/db or bookkeeping/db.lock must NOT
	// trigger pando.OpenOrCreate recreation during completion probes.
	for _, bkFile := range []string{"db", "db.lock"} {
		realBroken := filepath.Join(h.rootDir, "real-missing-"+bkFile)
		if code, _, errOut := h.run("ls", "-w", realBroken); code != 0 {
			t.Fatalf("init realBroken (%s): %s", bkFile, errOut)
		}
		if err := os.Remove(filepath.Join(realBroken, "bookkeeping", bkFile)); err != nil {
			t.Fatal(err)
		}
		if storeInitializedOnDisk(realBroken) {
			t.Fatalf("storeInitializedOnDisk(%s) accepted missing bookkeeping/%s", realBroken, bkFile)
		}
		before := snapshotDirState(t, realBroken)
		if comps, dir := runComplete(t, h, false, "pull", "-w", realBroken, ""); len(comps) != 0 || dir != cobra.ShellCompDirectiveNoFileComp {
			t.Fatalf("realBroken (%s) completion = (%v, %v)", bkFile, comps, dir)
		}
		assertSnapshotEqual(t, "real-missing-"+bkFile, before, snapshotDirState(t, realBroken))
	}

	// 3. Pre-database layout (skeleton passes storeInitializedOnDisk, but extra refs/
	// directory makes openStoreAt fail closed): completion returns ([], NoFileComp) cleanly.
	preDBDir := filepath.Join(h.rootDir, "pre-db-store")
	makeFullSkeleton(preDBDir)
	if err := os.MkdirAll(filepath.Join(preDBDir, "refs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if !storeInitializedOnDisk(preDBDir) {
		t.Fatalf("expected storeInitializedOnDisk(%s) == true", preDBDir)
	}
	if comps, dir := runComplete(t, h, false, "pull", "-w", preDBDir, ""); len(comps) != 0 || dir != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("pre-db store completion = (%v, %v), want ([], NoFileComp)", comps, dir)
	}
	if comps, dir := runComplete(t, h, false, "pull", "ghcr.io/x/y:v1", "-w", preDBDir, "--platform", "linux/amd64"); len(comps) != 1 || comps[0] != "linux/amd64" || dir != cobra.ShellCompDirectiveNoFileComp|cobra.ShellCompDirectiveKeepOrder {
		t.Fatalf("pre-db store --platform fallback = (%v, %v)", comps, dir)
	}

	// 4. Corrupt bookkeeping rows and damaged local image missing its OCI manifest blob
	// (exercising len(r.Platforms) == 0 -> "local image" description).
	damagedStore := filepath.Join(h.rootDir, "damaged-local-store")
	layerDir := filepath.Join(h.rootDir, "layer")
	if err := os.MkdirAll(layerDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(layerDir, "hello.txt"), []byte("hi"), 0o644); err != nil {
		t.Fatal(err)
	}
	code, builtDigestRaw, errOut := h.run("build", "--platform", "linux/amd64", "--layer", layerDir, "--load", "-w", damagedStore)
	if code != 0 {
		t.Fatalf("build --load: code=%d err=%q", code, errOut)
	}
	builtDigest, err := ocifs.ParseDigest(strings.TrimSpace(builtDigestRaw))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(damagedStore, "oci", "blobs", builtDigest.Algorithm, builtDigest.Hex)); err != nil {
		t.Fatal(err)
	}
	comps, dir := runComplete(t, h, false, "pull", "-w", damagedStore, "")
	wantDamaged := ocifs.LocalRef(builtDigest) + "\tlocal image"
	if len(comps) != 1 || comps[0] != wantDamaged || dir != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("damaged local image completion = (%v, %v), want ([%q], NoFileComp)", comps, dir, wantDamaged)
	}

	// Missing OCI manifest blob for a cached remote RefRecord must NOT acquire locks/ingest
	// during --platform completion and must fall back cleanly to standard platforms.
	srv, host := startLoopbackRegistry(t)
	seedDamagedRef := h.cloneWithEnv(map[string]string{})
	seedDamagedRef.env.transport = srv.Client().Transport
	missingBlobRef := host + "/damaged/ref:v1"
	missingBlobHash := pushSyntheticImage(t, missingBlobRef, "linux", "amd64", []tarEntrySpec{{name: "x.txt", body: "x"}})
	if code, _, errOut := seedDamagedRef.run("resolve", missingBlobRef, "-w", damagedStore); code != 0 {
		t.Fatalf("resolve missingBlobRef: %s", errOut)
	}
	if err := os.Remove(filepath.Join(damagedStore, "oci", "blobs", missingBlobHash.Algorithm, missingBlobHash.Hex)); err != nil {
		t.Fatal(err)
	}
	locksSnap := snapshotDirState(t, filepath.Join(damagedStore, "locks"))
	platComps, platDir := runComplete(t, h, true, "pull", missingBlobRef, "-w", damagedStore, "--platform", "")
	if platDir != cobra.ShellCompDirectiveNoFileComp|cobra.ShellCompDirectiveKeepOrder || !slices.Equal(platComps, standardOCIPlatforms) {
		t.Fatalf("missing remote blob --platform = (%v, %v)", platComps, platDir)
	}
	assertSnapshotEqual(t, "damaged-ref-locks", locksSnap, snapshotDirState(t, filepath.Join(damagedStore, "locks")))

	// 5. readVerifiedOCIBlobJSON, formatValidCLIPlatform, and readRetainedOCIPlatforms
	// boundary & fault guards (invalid digest, directory blob, exact 4 MiB vs 4 MiB + 1,
	// SHA-256 mismatch, invalid JSON with matching SHA-256, and Platform==nil child fallback).
	blobSandbox := filepath.Join(h.rootDir, "blob-sandbox")
	writeBlob := func(body []byte) ocifs.Digest {
		d := ocifs.SHA256Bytes(body)
		p := filepath.Join(blobSandbox, "oci", "blobs", d.Algorithm, d.Hex)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, body, 0o644); err != nil {
			t.Fatal(err)
		}
		return d
	}

	var dummyDoc completionManifestOrIndexJSON
	if readVerifiedOCIBlobJSON(blobSandbox, ocifs.Digest{}, &dummyDoc) {
		t.Fatal("readVerifiedOCIBlobJSON accepted invalid zero Digest")
	}
	dirDigest := ocifs.SHA256Bytes([]byte("dir-placeholder"))
	if err := os.MkdirAll(filepath.Join(blobSandbox, "oci", "blobs", dirDigest.Algorithm, dirDigest.Hex), 0o755); err != nil {
		t.Fatal(err)
	}
	if readVerifiedOCIBlobJSON(blobSandbox, dirDigest, &dummyDoc) {
		t.Fatal("readVerifiedOCIBlobJSON accepted directory at blob path")
	}
	corruptDigest := writeBlob([]byte("valid-initial"))
	if err := os.WriteFile(filepath.Join(blobSandbox, "oci", "blobs", corruptDigest.Algorithm, corruptDigest.Hex), []byte(`{"manifests":[]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if readVerifiedOCIBlobJSON(blobSandbox, corruptDigest, &dummyDoc) {
		t.Fatal("readVerifiedOCIBlobJSON accepted SHA-256 mismatch")
	}
	notJSONDigest := writeBlob([]byte("{not-json"))
	if readVerifiedOCIBlobJSON(blobSandbox, notJSONDigest, &dummyDoc) {
		t.Fatal("readVerifiedOCIBlobJSON accepted malformed JSON with matching SHA-256")
	}

	// Exact 4 MiB boundary (accepted) vs 4 MiB + 1 byte (rejected).
	prefixJSON := []byte(`{"config":{"digest":""},"pad":"`)
	suffixJSON := []byte(`"}`)
	exact4M := make([]byte, 0, maxCompletionOCIBlobBytes)
	exact4M = append(exact4M, prefixJSON...)
	exact4M = append(exact4M, bytes.Repeat([]byte("a"), maxCompletionOCIBlobBytes-len(prefixJSON)-len(suffixJSON))...)
	exact4M = append(exact4M, suffixJSON...)
	if len(exact4M) != maxCompletionOCIBlobBytes {
		t.Fatalf("len(exact4M) = %d, want %d", len(exact4M), maxCompletionOCIBlobBytes)
	}
	exact4MDigest := writeBlob(exact4M)
	if !readVerifiedOCIBlobJSON(blobSandbox, exact4MDigest, &dummyDoc) {
		t.Fatal("readVerifiedOCIBlobJSON rejected exact 4 MiB valid JSON blob")
	}
	over4M := make([]byte, 0, maxCompletionOCIBlobBytes+1)
	over4M = append(over4M, prefixJSON...)
	over4M = append(over4M, bytes.Repeat([]byte("a"), maxCompletionOCIBlobBytes+1-len(prefixJSON)-len(suffixJSON))...)
	over4M = append(over4M, suffixJSON...)
	over4MDigest := writeBlob(over4M)
	if readVerifiedOCIBlobJSON(blobSandbox, over4MDigest, &dummyDoc) {
		t.Fatal("readVerifiedOCIBlobJSON accepted 4 MiB + 1 oversized blob")
	}

	// Platform == nil, empty "platform": {}, and descriptor variant enrichment from retained child manifest -> child config blob.
	ppcCfgDigest := writeBlob([]byte(`{"os":"linux","architecture":"ppc64le"}`))
	ppcChildManifestDigest := writeBlob([]byte(`{"config":{"digest":"` + ppcCfgDigest.String() + `"}}`))
	s390xCfgDigest := writeBlob([]byte(`{"os":"linux","architecture":"s390x"}`))
	s390xChildManifestDigest := writeBlob([]byte(`{"config":{"digest":"` + s390xCfgDigest.String() + `"}}`))
	armV7CfgDigest := writeBlob([]byte(`{"os":"linux","architecture":"arm","variant":"v7"}`))
	armV7ChildManifestDigest := writeBlob([]byte(`{"config":{"digest":"` + armV7CfgDigest.String() + `"}}`))
	invalidCfgDigest := writeBlob([]byte(`{"os":"INVALID","architecture":"amd64"}`))
	invalidCfgManifestDigest := writeBlob([]byte(`{"config":{"digest":"` + invalidCfgDigest.String() + `"}}`))
	nestedIdxDigest := writeBlob([]byte(`{"manifests":[{"digest":"` + ppcChildManifestDigest.String() + `"}]}`))
	badCfgManifestDigest := writeBlob([]byte(`{"config":{"digest":"not-a-digest"}}`))
	nilPlatIndexDigest := writeBlob([]byte(`{"manifests":[` +
		`{"digest":"` + ppcChildManifestDigest.String() + `"},` +
		`{"digest":"` + s390xChildManifestDigest.String() + `","platform":{}},` +
		`{"digest":"` + armV7ChildManifestDigest.String() + `","platform":{"os":"linux","architecture":"arm"}},` +
		`{"digest":"` + armV7ChildManifestDigest.String() + `","platform":{"os":"freebsd","architecture":"arm"}},` +
		`{"digest":"bad-digest"},` +
		`{"digest":"` + nestedIdxDigest.String() + `"},` +
		`{"digest":"` + badCfgManifestDigest.String() + `"}` +
		`]}`))
	if got := readRetainedOCIPlatforms(blobSandbox, nilPlatIndexDigest); !slices.Equal(got, []string{"freebsd/arm", "linux/arm/v7", "linux/ppc64le", "linux/s390x"}) {
		t.Fatalf("readRetainedOCIPlatforms(nilPlatIndex) = %v, want [freebsd/arm linux/arm/v7 linux/ppc64le linux/s390x]", got)
	}
	if got := readRetainedOCIPlatforms(blobSandbox, badCfgManifestDigest); len(got) != 0 {
		t.Fatalf("readRetainedOCIPlatforms(badCfgManifest) = %v, want empty", got)
	}
	if got := readRetainedOCIPlatforms(blobSandbox, invalidCfgManifestDigest); len(got) != 0 {
		t.Fatalf("readRetainedOCIPlatforms(invalidCfgManifest) = %v, want empty", got)
	}
	if canon, ok := canonicalStoreRef("GHCR.IO/org/app:v1"); !ok || canon != "ghcr.io/org/app:v1" {
		t.Fatalf("canonicalStoreRef(GHCR.IO tag) = (%q, %v), want (ghcr.io/org/app:v1, true)", canon, ok)
	}
	if canon, ok := canonicalStoreRef("GHCR.IO/org/app@" + ppcCfgDigest.String()); !ok || canon != "ghcr.io/org/app@"+ppcCfgDigest.String() {
		t.Fatalf("canonicalStoreRef(GHCR.IO digest) = (%q, %v)", canon, ok)
	}

	// formatValidCLIPlatform unit checks (including unknown/unknown vs single-component unknown).
	if s, ok := formatValidCLIPlatform("unknown", "unknown", ""); ok || s != "" {
		t.Fatalf("formatValidCLIPlatform(unknown, unknown) = (%q, %v), want (\"\", false)", s, ok)
	}
	if s, ok := formatValidCLIPlatform("unknown", "amd64", ""); !ok || s != "unknown/amd64" {
		t.Fatalf("formatValidCLIPlatform(unknown, amd64) = (%q, %v), want (\"unknown/amd64\", true)", s, ok)
	}
	if s, ok := formatValidCLIPlatform("linux", "unknown", ""); !ok || s != "linux/unknown" {
		t.Fatalf("formatValidCLIPlatform(linux, unknown) = (%q, %v), want (\"linux/unknown\", true)", s, ok)
	}
	if s, ok := formatValidCLIPlatform("LINUX", "amd64", ""); ok || s != "" {
		t.Fatalf("formatValidCLIPlatform(LINUX, amd64) = (%q, %v), want (\"\", false)", s, ok)
	}
	if s, ok := formatValidCLIPlatform("linux", "arm", "v7"); !ok || s != "linux/arm/v7" {
		t.Fatalf("formatValidCLIPlatform(linux, arm, v7) = (%q, %v), want (\"linux/arm/v7\", true)", s, ok)
	}

	// 6. Corrupt pando rows in refs/uppers/mounts degrade gracefully to empty candidates without failing.
	corruptStore := filepath.Join(h.rootDir, "corrupt-pando-store")
	if code, _, errOut := h.run("ls", "-w", corruptStore); code != 0 {
		t.Fatalf("init corruptStore: %s", errOut)
	}
	db, err := pando.Open(filepath.Join(corruptStore, "bookkeeping", "db"), pando.Options{
		MaxSize:      64 << 20,
		CrossProcess: &pando.CrossProcessOptions{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(t.Context(), func(tx *pando.Tx) error {
		for _, ksName := range []string{"refs", "uppers", "mounts"} {
			ks, terr := tx.Tree(ksName)
			if terr != nil {
				return terr
			}
			val := []byte("bad-val")
			if ksName == "mounts" {
				val = []byte{1}
			}
			if perr := ks.Put([]byte("bad-key"), val); perr != nil {
				return perr
			}
		}
		return nil
	}); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	_ = db.Close()
	for _, probe := range [][]string{
		{"pull", "-w", corruptStore, ""},
		{"rm", "upper", "-w", corruptStore, ""},
		{"report", "-w", corruptStore, ""},
	} {
		gotComps, gotDir := runComplete(t, h, false, probe...)
		if len(gotComps) != 0 || gotDir != cobra.ShellCompDirectiveNoFileComp {
			t.Fatalf("corrupt pando probe %v = (%v, %v), want ([], NoFileComp)", probe, gotComps, gotDir)
		}
	}
}

// TestCompletionPopulatedStoreEntitiesWorkdirPrecedenceAndNoDesc exercises all
// store-backed dynamic completions, workdir precedence (-w vs OCIFS_WORKDIR),
// Docker Hub shorthand/uppercase normalization, variadic exclusions, commit
// bound-base prioritization, Windows :OSVersion stripping & single-platform
// pulled manifest platform retention ordering, store-open skipping on non-store
// --platform surfaces, push target repo/tag NoSpace completion, build --base
// scratch + digest ref + ./ fallback, leading/trailing whitespace & control
// candidate omission, and read-only lock/bookkeeping preservation.
func TestCompletionPopulatedStoreEntitiesWorkdirPrecedenceAndNoDesc(t *testing.T) {
	srv, host := startLoopbackRegistry(t)
	seedH := newHarness(t)
	seedH.env.transport = dockerHubLoopbackTransport{
		base:         srv.Client().Transport,
		loopbackHost: host,
	}

	envStore := filepath.Join(seedH.rootDir, "env-store")
	flagStore := filepath.Join(seedH.rootDir, "flag-store")

	layerA := filepath.Join(seedH.rootDir, "layer-a")
	layerB := filepath.Join(seedH.rootDir, "layer-b")
	for _, d := range []string{filepath.Join(layerA, "bin"), filepath.Join(layerB, "bin")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(layerA, "bin", "app"), []byte("#!/bin/sh\necho a\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(layerB, "bin", "app"), []byte("#!/bin/sh\necho b\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	// Populate flagStore with one distinct remote reference to prove -w overrides OCIFS_WORKDIR.
	flagOnlyRef := host + "/flagonly/svc:v9"
	flagOnlyHash := pushSyntheticImage(t, flagOnlyRef, "linux", "amd64", []tarEntrySpec{{name: "svc.txt", body: "flag"}})
	if code, _, errOut := seedH.run("resolve", flagOnlyRef, "-w", flagStore); code != 0 {
		t.Fatalf("resolve flagOnlyRef: %s", errOut)
	}

	appV1Ref := host + "/org/app:v1"
	appV2Ref := host + "/org/app:v2"
	orphanTagRef := host + "/org/orphan:v1"
	freebsdPulledRef := host + "/org/freebsd-single:v1"
	freebsdResolvedOnlyRef := host + "/org/freebsd-resonly:v1"

	appV1V1Hash := pushSyntheticImage(t, appV1Ref, "linux", "amd64", []tarEntrySpec{{name: "v1.txt", body: "v1"}})
	appV2V1Hash := pushSyntheticImage(t, appV2Ref, "linux", "amd64", []tarEntrySpec{{name: "v2.txt", body: "v2"}})
	digestOnlyBaseHash := pushSyntheticImage(t, host+"/org/digestonly:seed", "linux", "amd64", []tarEntrySpec{{name: "d.txt", body: "d"}})
	orphanV1Hash := pushSyntheticImage(t, orphanTagRef, "linux", "amd64", []tarEntrySpec{{name: "o.txt", body: "o"}})
	pushSyntheticImage(t, freebsdPulledRef, "freebsd", "amd64", []tarEntrySpec{{name: "fb.txt", body: "fb"}})
	pushSyntheticImage(t, freebsdResolvedOnlyRef, "freebsd", "amd64", []tarEntrySpec{{name: "fbr.txt", body: "fbr"}})

	appV1Digest, _ := ocifs.ParseDigest(appV1V1Hash.String())
	appV2Digest, _ := ocifs.ParseDigest(appV2V1Hash.String())
	digestOnlyRef := host + "/org/digestonly@" + digestOnlyBaseHash.String()
	orphanDigest, _ := ocifs.ParseDigest(orphanV1Hash.String())

	remoteMultiRef := host + "/org/remote-multi:v1"
	var remoteMultiTopDigest ocifs.Digest
	{
		code, out, errOut := seedH.run(
			"build",
			"--platform", "freebsd/amd64",
			"--platform", "linux/s390x",
			"--layer", layerA,
			"--push", remoteMultiRef,
		)
		if code != 0 {
			t.Fatalf("build --push remoteMultiRef: %s", errOut)
		}
		var err error
		remoteMultiTopDigest, err = ocifs.ParseDigest(strings.TrimSpace(out))
		if err != nil {
			t.Fatal(err)
		}
	}

	// Push library/alpine:v1 so Docker Hub shorthand ("alpine:v1") and uppercase
	// ("DOCKER.IO/library/alpine:v1") resolve into index.docker.io/library/alpine:v1.
	var alpineDigest ocifs.Digest
	{
		code, out, errOut := seedH.run(
			"build",
			"--platform", "freebsd/amd64",
			"--platform", "linux/s390x",
			"--layer", layerA,
			"--push", host+"/library/alpine:v1",
		)
		if code != 0 {
			t.Fatalf("build --push library/alpine:v1: %s", errOut)
		}
		var err error
		alpineDigest, err = ocifs.ParseDigest(strings.TrimSpace(out))
		if err != nil {
			t.Fatal(err)
		}
	}

	// Push a multi-arch remote index containing:
	// - two Windows amd64 children carrying different os.version values ("10.0.20348.2402", "10.0.17763.5576")
	// - an attestation-manifest descriptor (skipped) and an unknown/unknown descriptor (skipped)
	// - a linux/s390x child placed after windows/amd64 in wire order (verifying deterministic sorting)
	winMultiRef := host + "/org/win-multi:v1"
	{
		winImg2022 := makeSyntheticPlatformImage(t, "windows", "amd64", "", "10.0.20348.2402", "win2022")
		winImg2019 := makeSyntheticPlatformImage(t, "windows", "amd64", "", "10.0.17763.5576", "win2019")
		attestImg := makeSyntheticPlatformImage(t, "linux", "riscv64", "", "", "attest")
		unknownImg := makeSyntheticPlatformImage(t, "unknown", "unknown", "", "", "unknown")
		s390xImg := makeSyntheticPlatformImage(t, "linux", "s390x", "", "", "s390x")

		winIdx := mutate.IndexMediaType(empty.Index, types.OCIImageIndex)
		winIdx = mutate.AppendManifests(winIdx,
			mutate.IndexAddendum{
				Add: winImg2022,
				Descriptor: v1.Descriptor{
					MediaType: types.OCIManifestSchema1,
					Platform:  &v1.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.2402"},
				},
			},
			mutate.IndexAddendum{
				Add: winImg2019,
				Descriptor: v1.Descriptor{
					MediaType: types.OCIManifestSchema1,
					Platform:  &v1.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.17763.5576"},
				},
			},
			mutate.IndexAddendum{
				Add: attestImg,
				Descriptor: v1.Descriptor{
					MediaType:   types.OCIManifestSchema1,
					Platform:    &v1.Platform{OS: "linux", Architecture: "riscv64"},
					Annotations: map[string]string{"vnd.docker.reference.type": "attestation-manifest"},
				},
			},
			mutate.IndexAddendum{
				Add: unknownImg,
				Descriptor: v1.Descriptor{
					MediaType: types.OCIManifestSchema1,
					Platform:  &v1.Platform{OS: "unknown", Architecture: "unknown"},
				},
			},
			mutate.IndexAddendum{
				Add: s390xImg,
				Descriptor: v1.Descriptor{
					MediaType: types.OCIManifestSchema1,
					Platform:  &v1.Platform{OS: "linux", Architecture: "s390x"},
				},
			},
		)
		parsedWinRef, err := name.ParseReference(winMultiRef)
		if err != nil {
			t.Fatal(err)
		}
		if err := remote.WriteIndex(parsedWinRef, winIdx); err != nil {
			t.Fatal(err)
		}
	}

	localMultiArchive := filepath.Join(seedH.rootDir, "local-multi.tar.gz")
	localMultiRemoteRef := host + "/org/loaded-multi:v1"
	localMultiAliasRef := host + "/org/loaded-multi:latest"
	if code, _, errOut := seedH.run(
		"build",
		"--platform", "darwin/arm64",
		"--platform", "linux/arm64",
		"--layer", layerB,
		"--archive", localMultiArchive,
		"--push", localMultiRemoteRef,
	); code != 0 {
		t.Fatalf("build --archive localMultiArchive: %s", errOut)
	}
	if code, _, errOut := seedH.run("push", localMultiArchive, localMultiAliasRef); code != 0 {
		t.Fatalf("push localMultiAliasRef: %s", errOut)
	}

	// Build a local OCI layout containing a Windows child with OSVersion ("10.0.20348.2402")
	// AND an arm child whose index descriptor omits variant while its config blob carries "v7"
	// (exercising both localImageDesc's formatValidCLIPlatform projection and LocalImages variant enrichment).
	winArmLayoutDir := filepath.Join(seedH.rootDir, "win-arm-local-layout")
	{
		winLocalImg := makeSyntheticPlatformImage(t, "windows", "amd64", "", "10.0.20348.2402", "win-local")
		armV7LocalImg := makeSyntheticPlatformImage(t, "linux", "arm", "v7", "", "armv7-local")
		winArmIdx := mutate.IndexMediaType(empty.Index, types.OCIImageIndex)
		winArmIdx = mutate.AppendManifests(winArmIdx,
			mutate.IndexAddendum{
				Add: winLocalImg,
				Descriptor: v1.Descriptor{
					MediaType: types.OCIManifestSchema1,
					Platform:  &v1.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.2402"},
				},
			},
			mutate.IndexAddendum{
				Add: armV7LocalImg,
				Descriptor: v1.Descriptor{
					MediaType: types.OCIManifestSchema1,
					Platform:  &v1.Platform{OS: "linux", Architecture: "arm"},
				},
			},
		)
		if _, err := layout.Write(winArmLayoutDir, winArmIdx); err != nil {
			t.Fatal(err)
		}
	}

	var remoteMultiChildDigest ocifs.Digest
	{
		code, out, errOut := seedH.run("pull", remoteMultiRef, "--platform", "linux/s390x", "-w", envStore)
		if code != 0 {
			t.Fatalf("pull remoteMultiRef: %s", errOut)
		}
		var err error
		remoteMultiChildDigest, err = ocifs.ParseDigest(strings.TrimSpace(out))
		if err != nil {
			t.Fatal(err)
		}
	}

	for _, cmdArgs := range [][]string{
		{"pull", appV1Ref, "--platform", "linux/amd64", "-w", envStore},
		{"resolve", appV2Ref, "-w", envStore},
		{"resolve", digestOnlyRef, "-w", envStore},
		{"resolve", winMultiRef, "-w", envStore},
		{"resolve", "alpine:v1", "-w", envStore},
		{"pull", freebsdPulledRef, "--platform", "freebsd/amd64", "-w", envStore},
		{"resolve", freebsdResolvedOnlyRef, "-w", envStore},
		{"resolve", localMultiRemoteRef, "-w", envStore},
		{"resolve", localMultiAliasRef, "-w", envStore},
		{"pull", orphanTagRef, "--platform", "linux/amd64", "-w", envStore},
		{"load", localMultiArchive, "-w", envStore},
		{"load", winArmLayoutDir, "-w", envStore},
	} {
		if code, _, errOut := seedH.run(cmdArgs...); code != 0 {
			t.Fatalf("seed %v: %s", cmdArgs, errOut)
		}
	}

	// Build a single-platform loaded image so LocalImageRecords has 3 distinct entries.
	secondLocalLayout := filepath.Join(seedH.rootDir, "second-local-layout")
	if code, _, errOut := seedH.run(
		"build",
		"--platform", "linux/amd64",
		"--base", "scratch",
		"--layer", layerA,
		"--layout", secondLocalLayout,
		"--load",
		"-w", envStore,
	); code != 0 {
		t.Fatalf("build --base scratch --load: %s", errOut)
	}

	// Open envStore directly to inspect exact digests and seed active/idle uppers,
	// live/dead/tab-mountpoint mounts, and whitespace/control-rune entities.
	ofsSeed, err := ocifs.New(ocifs.WithWorkDir(envStore), ocifs.WithAutoGC(false), ocifs.WithPullPolicy(ocifs.PullNever))
	if err != nil {
		t.Fatal(err)
	}
	localImgs, err := ofsSeed.LocalImages(t.Context())
	if err != nil || len(localImgs) != 3 {
		_ = ofsSeed.Close()
		t.Fatalf("LocalImages = (%v, %v), want 3 images", localImgs, err)
	}
	var multiImg, winArmLocalImg, singleLocalImg ocifs.LocalImageRecord
	for _, li := range localImgs {
		switch {
		case len(li.Platforms) == 1:
			singleLocalImg = li
		case li.Platforms[0].Platform.OS == "darwin":
			multiImg = li
		default:
			winArmLocalImg = li
		}
	}
	if len(multiImg.Platforms) != 2 || len(winArmLocalImg.Platforms) != 2 || len(singleLocalImg.Platforms) != 1 {
		_ = ofsSeed.Close()
		t.Fatalf("unexpected local images classification: %+v", localImgs)
	}

	// Also pull singleLocalImg.Reference (ocifs.local/commits@...) so it exists in BOTH
	// Refs and LocalImages, verifying deduplication with LocalImages's rich description
	// and exercising carriers <ocifs.local-ref> --digest "" filtering!
	_ = ofsSeed.Close()
	if code, _, errOut := seedH.run("pull", singleLocalImg.Reference, "--platform", "linux/amd64", "-w", envStore); code != 0 {
		t.Fatalf("pull local ref: %s", errOut)
	}

	// Remove orphanTagRef BEFORE seeding uppers/dead mounts (since `rm ref` opens with
	// autoGC=true and sweeps dead mounts), so up-orphan's base digest has no RefRecord
	// and mnt-dead remains stranded to verify completion never reclaims dead mounts!
	if code, _, errOut := seedH.run("rm", "ref", orphanTagRef, "-w", envStore); code != 0 {
		t.Fatalf("rm ref orphanTagRef: %s", errOut)
	}

	ofsSeed, err = ocifs.New(ocifs.WithWorkDir(envStore), ocifs.WithAutoGC(false), ocifs.WithPullPolicy(ocifs.PullNever))
	if err != nil {
		t.Fatal(err)
	}
	st, _, _ := ofsSeed.MountState(store.Internal{})
	var cleanups []func()
	t.Cleanup(func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	})

	// Named uppers (including DEL control rune and leading/trailing/all-space names
	// omitted by formatCompletion in both __complete and __completeNoDesc).
	upperSeeds := []struct {
		name   string
		base   ocifs.Digest
		active bool
	}{
		{name: "up-idle", base: appV1Digest, active: false},
		{name: "up-active", base: multiImg.Platforms[0].Digest, active: true},
		{name: "up-remote-idx", base: remoteMultiChildDigest, active: false},
		{name: "up-orphan", base: orphanDigest, active: false},
		{name: "up-\x7f-ctrl", base: appV1Digest, active: false},
		{name: " up-lead", base: appV1Digest, active: false},
	}
	if runtime.GOOS != "windows" {
		upperSeeds = append(upperSeeds,
			struct {
				name   string
				base   ocifs.Digest
				active bool
			}{name: "up-trail ", base: appV1Digest, active: false},
			struct {
				name   string
				base   ocifs.Digest
				active bool
			}{name: "   ", base: appV1Digest, active: false},
		)
	}
	for _, u := range upperSeeds {
		if _, uerr := st.NewUpper(t.Context(), u.name, u.base); uerr != nil {
			t.Fatalf("NewUpper(%q): %v", u.name, uerr)
		}
		if u.active {
			uLock, lerr := st.ClaimUpper(u.name)
			if lerr != nil {
				t.Fatalf("ClaimUpper(%q): %v", u.name, lerr)
			}
			cleanups = append(cleanups, func() { _ = uLock.Retire() })
		}
	}

	// Mount records (including bidi Cf and leading/trailing/all-space IDs omitted by formatCompletion).
	mountSeeds := []struct {
		id         string
		mountPoint string
		live       bool
	}{
		{id: "mnt-live", mountPoint: "/mnt/live-app", live: true},
		{id: "mnt-dead", mountPoint: "", live: false},
		{id: "mnt-tab", mountPoint: "/mnt/with\ttab", live: true},
		{id: "mnt-\u202e-bidi", mountPoint: "/mnt/bidi", live: false},
		{id: " mnt-lead", mountPoint: "/mnt/lead", live: false},
	}
	if runtime.GOOS != "windows" {
		mountSeeds = append(mountSeeds,
			struct {
				id         string
				mountPoint string
				live       bool
			}{id: "mnt-trail ", mountPoint: "/mnt/trail", live: false},
			struct {
				id         string
				mountPoint string
				live       bool
			}{id: "   ", mountPoint: "/mnt/spaces", live: false},
		)
	}
	for _, m := range mountSeeds {
		resolvedID, mLock, cerr := st.ClaimMount(m.id)
		if cerr != nil {
			t.Fatalf("ClaimMount(%q): %v", m.id, cerr)
		}
		claim, rerr := st.RegisterMountRecordClaimed(t.Context(), resolvedID, appV1Digest, "", m.mountPoint, "", mLock, nil)
		if rerr != nil {
			t.Fatalf("RegisterMountRecordClaimed(%q): %v", m.id, rerr)
		}
		if m.live {
			idCopy := resolvedID
			stCopy := st
			cleanups = append(cleanups, func() {
				_ = stCopy.DeregisterMount(t.Context(), idCopy, claim)
			})
		} else {
			mLock.Close()
		}
	}
	cleanups = append(cleanups, func() { _ = ofsSeed.Close() })

	// Switch to an offline harness with OCIFS_WORKDIR=envStore and a failing RoundTripper!
	h := seedH.cloneWithEnv(map[string]string{
		"HOME":          filepath.Join(seedH.rootDir, "home"),
		"USERPROFILE":   filepath.Join(seedH.rootDir, "home"),
		"OCIFS_WORKDIR": envStore,
	})
	h.env.transport = failOnNetworkRoundTripper{t: t}

	// Snapshot locks/ and bookkeeping/ before running all completion probes to prove zero mutation!
	locksBefore := snapshotDirState(t, filepath.Join(envStore, "locks"))
	bkBefore := snapshotDirState(t, filepath.Join(envStore, "bookkeeping"))

	// 1. Workdir precedence: -w flagStore overrides OCIFS_WORKDIR=envStore.
	flagComps, flagDir := runComplete(t, h, false, "pull", "-w", flagStore, "")
	wantFlagOnly := flagOnlyRef + "\t" + flagOnlyHash.String()
	if len(flagComps) != 1 || flagComps[0] != wantFlagOnly || flagDir != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("-w override pull completion = (%v, %v), want ([%q], NoFileComp)", flagComps, flagDir, wantFlagOnly)
	}

	// 2. Store reference completions (__complete and __completeNoDesc) + deduplication + Windows OSVersion stripping in localImageDesc.
	allRefsComps, allRefsDir := runComplete(t, h, false, "pull", "")
	if allRefsDir != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("pull directive = %v, want NoFileComp", allRefsDir)
	}
	// Expected union: 10 remote refs + 3 local images (singleLocalImg deduplicated with "linux/amd64  local image").
	if len(allRefsComps) != 13 {
		t.Fatalf("pull candidates (%d) = %v, want 13 deduplicated candidates", len(allRefsComps), allRefsComps)
	}
	wantSingleLocalWithDesc := singleLocalImg.Reference + "\tlinux/amd64  local image"
	wantMultiLocalWithDesc := multiImg.Reference + "\tdarwin/arm64,linux/arm64  local image"
	wantWinArmLocalWithDesc := winArmLocalImg.Reference + "\tlinux/arm/v7,windows/amd64  local image"
	for _, wantLine := range []string{wantSingleLocalWithDesc, wantMultiLocalWithDesc, wantWinArmLocalWithDesc} {
		if !slices.Contains(allRefsComps, wantLine) {
			t.Fatalf("pull candidates missing %q in %v", wantLine, allRefsComps)
		}
	}
	noDescComps, noDescDir := runComplete(t, h, true, "resolve", "ocifs.local/")
	if noDescDir != cobra.ShellCompDirectiveNoFileComp || len(noDescComps) != 3 {
		t.Fatalf("__completeNoDesc resolve ocifs.local/ = (%v, %v), want 3 local refs", noDescComps, noDescDir)
	}

	for _, cmdName := range []string{"save", "export", "archive", "mount"} {
		c, d := runComplete(t, h, true, cmdName, host+"/org/app:")
		if d != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(c, []string{appV1Ref, appV2Ref}) {
			t.Fatalf("%s arg0 completion = (%v, %v), want ([%s %s], NoFileComp)", cmdName, c, d, appV1Ref, appV2Ref)
		}
	}

	// 3. rm ref variadic exclusion (canonical, Docker Hub shorthand "alpine:v1", uppercase "DOCKER.IO/library/alpine:v1", and invalid arg).
	rmRefs1, d := runComplete(t, h, true, "rm", "ref", appV1Ref, "bad@not-a-digest", host+"/org/app:")
	if d != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(rmRefs1, []string{appV2Ref}) {
		t.Fatalf("rm ref variadic exclusion = (%v, %v), want ([%s], NoFileComp)", rmRefs1, d, appV2Ref)
	}
	for _, alpineArg := range []string{"alpine:v1", "DOCKER.IO/library/alpine:v1"} {
		rmAlpine, dirA := runComplete(t, h, true, "rm", "ref", alpineArg, "index.docker.io/")
		if dirA != cobra.ShellCompDirectiveNoFileComp || len(rmAlpine) != 0 {
			t.Fatalf("rm ref %s index.docker.io/ = (%v, %v), want ([], NoFileComp)", alpineArg, rmAlpine, dirA)
		}
	}

	// 4. rm image default local-ref mode, sha256: bare-digest mode, and variadic exclusion across both forms.
	rmImgsDefault, d := runComplete(t, h, true, "rm", "image", singleLocalImg.Digest.String(), winArmLocalImg.Reference, "bad@not-a-digest", "")
	if d != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(rmImgsDefault, []string{multiImg.Reference}) {
		t.Fatalf("rm image after bare+local args = (%v, %v), want ([%s], NoFileComp)", rmImgsDefault, d, multiImg.Reference)
	}
	rmImgsBare, d := runComplete(t, h, true, "rm", "image", multiImg.Reference, winArmLocalImg.Digest.String(), "sha256:")
	if d != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(rmImgsBare, []string{singleLocalImg.Digest.String()}) {
		t.Fatalf("rm image sha256: prefix = (%v, %v), want ([%s], NoFileComp)", rmImgsBare, d, singleLocalImg.Digest)
	}

	// 5. Named uppers on mount --upper, commit --upper, and rm upper (omitting DEL control + leading/trailing/all-space names in both modes!).
	mountUppers, d := runComplete(t, h, false, "mount", appV1Ref, "--upper", "")
	wantUppers := []string{
		"up-active\tactive  " + multiImg.Platforms[0].Digest.String(),
		"up-idle\tidle  " + appV1Digest.String(),
		"up-orphan\tidle  " + orphanDigest.String(),
		"up-remote-idx\tidle  " + remoteMultiChildDigest.String(),
	}
	if d != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(mountUppers, wantUppers) {
		t.Fatalf("mount --upper (__complete) = (%v, %v), want (%v, NoFileComp)", mountUppers, d, wantUppers)
	}
	mountUppersNoDesc, d := runComplete(t, h, true, "mount", appV1Ref, "--upper", "")
	if d != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(mountUppersNoDesc, []string{"up-active", "up-idle", "up-orphan", "up-remote-idx"}) {
		t.Fatalf("mount --upper (__completeNoDesc) = (%v, %v)", mountUppersNoDesc, d)
	}
	rmUppers, d := runComplete(t, h, true, "rm", "upper", "up-idle", "up-orphan", "up-remote-idx", "")
	if d != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(rmUppers, []string{"up-active"}) {
		t.Fatalf("rm upper variadic = (%v, %v), want ([up-active], NoFileComp)", rmUppers, d)
	}

	// 6. commit bound-base prioritization under --upper.
	if _, commitPlainDir := runComplete(t, h, true, "commit", ""); commitPlainDir != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("commit without --upper directive = %v, want NoFileComp", commitPlainDir)
	}
	commitIdle, commitIdleDir := runComplete(t, h, true, "commit", "--upper", "up-idle", "")
	if commitIdleDir != cobra.ShellCompDirectiveNoFileComp|cobra.ShellCompDirectiveKeepOrder || len(commitIdle) == 0 || commitIdle[0] != appV1Ref {
		t.Fatalf("commit --upper up-idle = (%v, %v), want %s first with NoFileComp|KeepOrder", commitIdle, commitIdleDir, appV1Ref)
	}
	commitActive, commitActiveDir := runComplete(t, h, true, "commit", "--upper", "up-active", "")
	wantTopActive := []string{localMultiAliasRef, localMultiRemoteRef, multiImg.Reference}
	if commitActiveDir != cobra.ShellCompDirectiveNoFileComp|cobra.ShellCompDirectiveKeepOrder || len(commitActive) < 3 || !slices.Equal(commitActive[:3], wantTopActive) {
		t.Fatalf("commit --upper up-active = (%v, %v), want %v first", commitActive, commitActiveDir, wantTopActive)
	}
	// Remote-only pulled multi-platform index (in Refs -> remoteMultiTopDigest, NOT in LocalImages):
	// commit --upper up-remote-idx prioritizes remoteMultiRef at index 0 without synthesizing ocifs.local!
	commitRemoteIdx, commitRemoteIdxDir := runComplete(t, h, true, "commit", "--upper", "up-remote-idx", "")
	if commitRemoteIdxDir != cobra.ShellCompDirectiveNoFileComp|cobra.ShellCompDirectiveKeepOrder ||
		len(commitRemoteIdx) != 13 || commitRemoteIdx[0] != remoteMultiRef {
		t.Fatalf("commit --upper up-remote-idx = (%v, %v), want %s first among 13 refs", commitRemoteIdx, commitRemoteIdxDir, remoteMultiRef)
	}
	commitRemoteIdxPref, _ := runComplete(t, h, true, "commit", "--upper", "up-remote-idx", host+"/org/")
	if len(commitRemoteIdxPref) == 0 || commitRemoteIdxPref[0] != remoteMultiRef {
		t.Fatalf("commit --upper up-remote-idx prefix = %v, want %s first", commitRemoteIdxPref, remoteMultiRef)
	}
	commitOrphan, commitOrphanDir := runComplete(t, h, false, "commit", "--upper", "up-orphan", "")
	wantOrphanFirst := ocifs.LocalRef(orphanDigest) + "\tbound base  " + orphanDigest.String()
	if commitOrphanDir != cobra.ShellCompDirectiveNoFileComp|cobra.ShellCompDirectiveKeepOrder || len(commitOrphan) == 0 || commitOrphan[0] != wantOrphanFirst {
		t.Fatalf("commit --upper up-orphan = (%v, %v), want %q first", commitOrphan, commitOrphanDir, wantOrphanFirst)
	}
	if _, commitUnknownDir := runComplete(t, h, true, "commit", "--upper", "no-such-upper", ""); commitUnknownDir != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("commit --upper no-such-upper directive = %v, want NoFileComp", commitUnknownDir)
	}

	// 7. report <mount-id> completion (omitting bidi Cf and leading/trailing/all-space IDs in both __complete and __completeNoDesc).
	reportComps, reportDir := runComplete(t, h, false, "report", "")
	wantReports := []string{
		"mnt-dead\tdead  -",
		"mnt-live\tlive  /mnt/live-app",
		`mnt-tab	live  "/mnt/with\ttab"`,
	}
	if reportDir != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(reportComps, wantReports) {
		t.Fatalf("report completion (__complete) = (%v, %v), want (%v, NoFileComp)", reportComps, reportDir, wantReports)
	}
	reportNoDesc, reportNoDescDir := runComplete(t, h, true, "report", "")
	if reportNoDescDir != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(reportNoDesc, []string{"mnt-dead", "mnt-live", "mnt-tab"}) {
		t.Fatalf("report completion (__completeNoDesc) = (%v, %v)", reportNoDesc, reportNoDescDir)
	}

	// 8. tags <repository> completion (unique sorted <registry>/<repository>, skipping ocifs.local).
	tagsComps, tagsDir := runComplete(t, h, false, "tags", "")
	wantRepos := []string{
		host + "/org/app",
		host + "/org/digestonly",
		host + "/org/freebsd-resonly",
		host + "/org/freebsd-single",
		host + "/org/loaded-multi",
		host + "/org/remote-multi",
		host + "/org/win-multi",
		"index.docker.io/library/alpine",
	}
	if tagsDir != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(tagsComps, wantRepos) {
		t.Fatalf("tags completion = (%v, %v), want (%v, NoFileComp)", tagsComps, tagsDir, wantRepos)
	}

	// 9. carriers <reference> and carriers <reference> --digest completion
	// (skipping ocifs.local in both arg0 and --digest, plus Docker Hub shorthand & uppercase matching!).
	carriersComps, carriersDir := runComplete(t, h, true, "carriers", "")
	wantRemoteRefs := []string{
		appV1Ref,
		appV2Ref,
		digestOnlyRef,
		freebsdResolvedOnlyRef,
		freebsdPulledRef,
		localMultiAliasRef,
		localMultiRemoteRef,
		remoteMultiRef,
		winMultiRef,
		"index.docker.io/library/alpine:v1",
	}
	if carriersDir != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(carriersComps, wantRemoteRefs) {
		t.Fatalf("carriers completion = (%v, %v), want (%v, NoFileComp)", carriersComps, carriersDir, wantRemoteRefs)
	}
	carrierDigComps, carrierDigDir := runComplete(t, h, false, "carriers", appV2Ref, "--digest", "")
	wantCarrierDig := []string{appV2Digest.String() + "\t" + appV2Ref}
	if carrierDigDir != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(carrierDigComps, wantCarrierDig) {
		t.Fatalf("carriers --digest = (%v, %v), want (%v, NoFileComp)", carrierDigComps, carrierDigDir, wantCarrierDig)
	}
	for _, alpineArg := range []string{"alpine:v1", "DOCKER.IO/library/alpine:v1"} {
		cDig, cDir := runComplete(t, h, false, "carriers", alpineArg, "--digest", "")
		wantAlpineDig := []string{alpineDigest.String() + "\tindex.docker.io/library/alpine:v1"}
		if cDir != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(cDig, wantAlpineDig) {
			t.Fatalf("carriers %s --digest = (%v, %v), want (%v, NoFileComp)", alpineArg, cDig, cDir, wantAlpineDig)
		}
	}
	if localCarrierDig, d := runComplete(t, h, false, "carriers", singleLocalImg.Reference, "--digest", ""); len(localCarrierDig) != 0 || d != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("carriers <ocifs.local> --digest = (%v, %v), want ([], NoFileComp)", localCarrierDig, d)
	}
	if emptyDig, d := runComplete(t, h, false, "carriers", "--digest", ""); len(emptyDig) != 0 || d != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("carriers without arg0 --digest = (%v, %v), want ([], NoFileComp)", emptyDig, d)
	}
	if badRefDig, d := runComplete(t, h, false, "carriers", "bad@not-a-digest", "--digest", ""); len(badRefDig) != 0 || d != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("carriers invalid ref --digest = (%v, %v), want ([], NoFileComp)", badRefDig, d)
	}
	if missDig, d := runComplete(t, h, false, "carriers", host+"/org/uncached:v1", "--digest", ""); len(missDig) != 0 || d != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("carriers uncached --digest = (%v, %v), want ([], NoFileComp)", missDig, d)
	}

	// 10. push <source> <tag> across --from modes, ./ path prefix, and target repo: NoSpace + tag + @sha256: completion.
	pushAutoComps, pushAutoDir := runComplete(t, h, true, "push", "")
	if pushAutoDir != cobra.ShellCompDirectiveDefault || len(pushAutoComps) != 13 {
		t.Fatalf("push --from auto arg0 = (%v, %v), want 13 store refs with Default", pushAutoComps, pushAutoDir)
	}
	if pushPathComps, d := runComplete(t, h, true, "push", "./"); len(pushPathComps) != 0 || d != cobra.ShellCompDirectiveDefault {
		t.Fatalf("push ./ arg0 = (%v, %v), want ([], Default)", pushPathComps, d)
	}
	if pushStoreComps, d := runComplete(t, h, true, "push", "--from", "store", ""); len(pushStoreComps) != 13 || d != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("push --from store arg0 = (%v, %v), want 13 store refs with NoFileComp", pushStoreComps, d)
	}
	if pushLayoutComps, d := runComplete(t, h, true, "push", "--from", "layout", ""); len(pushLayoutComps) != 0 || d != cobra.ShellCompDirectiveFilterDirs {
		t.Fatalf("push --from layout arg0 = (%v, %v), want ([], FilterDirs)", pushLayoutComps, d)
	}
	if pushSrcComps, d := runComplete(t, h, true, "push", "--from", "source", ""); len(pushSrcComps) != 0 || d != cobra.ShellCompDirectiveDefault {
		t.Fatalf("push --from source arg0 = (%v, %v), want ([], Default)", pushSrcComps, d)
	}

	pushRepos, pushReposDir := runComplete(t, h, true, "push", "./img.tar", host+"/org/")
	wantRepoPrefixes := []string{
		host + "/org/app:",
		host + "/org/digestonly:",
		host + "/org/freebsd-resonly:",
		host + "/org/freebsd-single:",
		host + "/org/loaded-multi:",
		host + "/org/remote-multi:",
		host + "/org/win-multi:",
	}
	if pushReposDir != cobra.ShellCompDirectiveNoFileComp|cobra.ShellCompDirectiveNoSpace || !slices.Equal(pushRepos, wantRepoPrefixes) {
		t.Fatalf("push arg1 repo prefixes = (%v, %v), want (%v, NoFileComp|NoSpace)", pushRepos, pushReposDir, wantRepoPrefixes)
	}
	pushTags, pushTagsDir := runComplete(t, h, true, "push", "./img.tar", host+"/org/app:")
	if pushTagsDir != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(pushTags, []string{appV1Ref, appV2Ref}) {
		t.Fatalf("push arg1 cached tags = (%v, %v), want ([%s %s], NoFileComp)", pushTags, pushTagsDir, appV1Ref, appV2Ref)
	}
	pushDigestRepoColon, pushDigestRepoDir := runComplete(t, h, true, "push", "./img.tar", host+"/org/digestonly:")
	if pushDigestRepoDir != cobra.ShellCompDirectiveNoFileComp|cobra.ShellCompDirectiveNoSpace || !slices.Equal(pushDigestRepoColon, []string{host + "/org/digestonly:"}) {
		t.Fatalf("push arg1 digest-only repo: = (%v, %v), want ([%s:], NoFileComp|NoSpace)", pushDigestRepoColon, pushDigestRepoDir, host+"/org/digestonly")
	}
	if pushAtSha, d := runComplete(t, h, true, "push", "./img.tar", host+"/org/app@sha256:"); len(pushAtSha) != 0 || d != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("push arg1 @sha256: = (%v, %v), want ([], NoFileComp)", pushAtSha, d)
	}
	if pushMiss, d := runComplete(t, h, true, "push", "./img.tar", "unmatched.example.io/"); len(pushMiss) != 0 || d != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("push arg1 unmatched = (%v, %v), want ([], NoFileComp)", pushMiss, d)
	}

	// 11. --platform prioritization & valid CLI platform formatting:
	assertValidUniquePlatforms := func(label string, candidates []string) {
		t.Helper()
		if len(candidates) != len(standardOCIPlatforms) {
			t.Fatalf("%s: candidate count = %d (%v), want %d", label, len(candidates), candidates, len(standardOCIPlatforms))
		}
		seenPlats := make(map[string]bool, len(candidates))
		for _, c := range candidates {
			val, _, _ := strings.Cut(c, "\t")
			if seenPlats[val] {
				t.Fatalf("%s: duplicate platform candidate %q in %v", label, val, candidates)
			}
			seenPlats[val] = true
			if _, perr := parsePlatformValue(val, "--platform"); perr != nil {
				t.Fatalf("%s: emitted invalid CLI platform %q rejected by parsePlatformValue: %v", label, val, perr)
			}
		}
	}

	// 11a. LocalImages by bare digest & local ref (including Windows :OSVersion stripping & ARMv7 enrichment).
	platLocal, platLocalDir := runComplete(t, h, false, "save", multiImg.Digest.String(), "./out", "--platform", "")
	if platLocalDir != cobra.ShellCompDirectiveNoFileComp|cobra.ShellCompDirectiveKeepOrder {
		t.Fatalf("save --platform dir = %v, want NoFileComp|KeepOrder", platLocalDir)
	}
	assertValidUniquePlatforms("save multiImg", platLocal)
	if platLocal[0] != "darwin/arm64\tavailable in "+multiImg.Digest.String() ||
		platLocal[1] != "linux/arm64\tavailable in "+multiImg.Digest.String() {
		t.Fatalf("save --platform top 2 = %v, want darwin/arm64 & linux/arm64 first", platLocal[:2])
	}

	platWinArmLocal, _ := runComplete(t, h, false, "save", winArmLocalImg.Reference, "./out", "--platform", "")
	assertValidUniquePlatforms("save winArmLocalImg", platWinArmLocal)
	if platWinArmLocal[0] != "linux/arm/v7\tavailable in "+winArmLocalImg.Reference ||
		platWinArmLocal[1] != "windows/amd64\tavailable in "+winArmLocalImg.Reference {
		t.Fatalf("save winArmLocalImg --platform top 2 = %v, want linux/arm/v7 & windows/amd64", platWinArmLocal[:2])
	}

	// 11b. push <store-ref> --platform under default --from auto prioritizes target platforms.
	platPushStoreAuto, _ := runComplete(t, h, false, "push", multiImg.Reference, "--platform", "")
	assertValidUniquePlatforms("push --from auto store ref", platPushStoreAuto)
	if platPushStoreAuto[0] != "darwin/arm64\tavailable in "+multiImg.Reference {
		t.Fatalf("push --from auto store ref --platform[0] = %q", platPushStoreAuto[0])
	}

	// 11c. Refs -> LocalImages match.
	platViaRefToLocal, _ := runComplete(t, h, false, "pull", localMultiRemoteRef, "--platform", "")
	assertValidUniquePlatforms("pull localMultiRemoteRef", platViaRefToLocal)
	if platViaRefToLocal[0] != "darwin/arm64\tavailable in "+localMultiRemoteRef {
		t.Fatalf("pull localMultiRemoteRef --platform[0] = %v", platViaRefToLocal)
	}

	// 11d. Multi-arch remote index with Windows os.version ("10.0.20348.2402"), attestation-manifest, and unknown/unknown:
	// emits sorted "linux/s390x" and "windows/amd64" once, zero ":10.0.20348.2402", zero "linux/riscv64" from attestation!
	platWinMulti, _ := runComplete(t, h, false, "pull", winMultiRef, "--platform", "")
	assertValidUniquePlatforms("pull winMultiRef", platWinMulti)
	if platWinMulti[0] != "linux/s390x\tavailable in "+winMultiRef ||
		platWinMulti[1] != "windows/amd64\tavailable in "+winMultiRef {
		t.Fatalf("pull winMultiRef --platform top 2 = %v, want linux/s390x & windows/amd64", platWinMulti[:2])
	}

	// 11e. Pulled single-platform freebsd/amd64 remote image prioritizes "freebsd/amd64" at index 0,
	// whereas resolve-only single-platform freebsd/amd64 (without retained config blob) falls back cleanly!
	platFreeBSDPulled, _ := runComplete(t, h, false, "pull", freebsdPulledRef, "--platform", "")
	assertValidUniquePlatforms("pull freebsdPulledRef", platFreeBSDPulled)
	if platFreeBSDPulled[0] != "freebsd/amd64\tavailable in "+freebsdPulledRef {
		t.Fatalf("pull freebsdPulledRef --platform[0] = %q, want freebsd/amd64 first", platFreeBSDPulled[0])
	}
	platFreeBSDResOnly, _ := runComplete(t, h, true, "pull", freebsdResolvedOnlyRef, "--platform", "")
	if !slices.Equal(platFreeBSDResOnly, standardOCIPlatforms) {
		t.Fatalf("resolve-only single-platform --platform = %v, want standard platforms", platFreeBSDResOnly)
	}

	// 11f. Docker Hub shorthand ("alpine:v1") and uppercase ("DOCKER.IO/library/alpine:v1") on pull --platform.
	for _, alpineArg := range []string{"alpine:v1", "DOCKER.IO/library/alpine:v1"} {
		platAlpine, _ := runComplete(t, h, false, "pull", alpineArg, "--platform", "")
		assertValidUniquePlatforms("pull "+alpineArg, platAlpine)
		if platAlpine[0] != "freebsd/amd64\tavailable in "+alpineArg ||
			platAlpine[1] != "linux/s390x\tavailable in "+alpineArg {
			t.Fatalf("pull %s --platform top 2 = %v, want freebsd/amd64 & linux/s390x", alpineArg, platAlpine[:2])
		}
	}

	// 11g. Resolve-only multi-platform remote index + unknown digest/ref/invalid ref fallbacks.
	platRemoteMulti, _ := runComplete(t, h, false, "pull", remoteMultiRef, "--platform", "")
	assertValidUniquePlatforms("pull remoteMultiRef", platRemoteMulti)
	if platRemoteMulti[0] != "freebsd/amd64\tavailable in "+remoteMultiRef ||
		platRemoteMulti[1] != "linux/s390x\tavailable in "+remoteMultiRef {
		t.Fatalf("pull remoteMultiRef --platform top 2 = %v", platRemoteMulti[:2])
	}
	remoteMultiByDigestRef := host + "/org/remote-multi@" + remoteMultiTopDigest.String()
	platRemoteMultiByDigest, _ := runComplete(t, h, false, "pull", remoteMultiByDigestRef, "--platform", "")
	assertValidUniquePlatforms("pull remoteMultiByDigestRef", platRemoteMultiByDigest)
	if platRemoteMultiByDigest[0] != "freebsd/amd64\tavailable in "+remoteMultiByDigestRef ||
		platRemoteMultiByDigest[1] != "linux/s390x\tavailable in "+remoteMultiByDigestRef {
		t.Fatalf("pull remoteMultiByDigestRef --platform top 2 = %v", platRemoteMultiByDigest[:2])
	}
	if platMissingDigest, _ := runComplete(t, h, true, "save", "sha256:"+strings.Repeat("f", 64), "./out", "--platform", ""); !slices.Equal(platMissingDigest, standardOCIPlatforms) {
		t.Fatalf("unknown bare digest --platform = %v", platMissingDigest)
	}
	if platUncached, _ := runComplete(t, h, true, "pull", host+"/org/unknown:v1", "--platform", ""); !slices.Equal(platUncached, standardOCIPlatforms) {
		t.Fatalf("uncached --platform = %v", platUncached)
	}
	if platBadRef, _ := runComplete(t, h, true, "pull", "bad@not-a-digest", "--platform", ""); !slices.Equal(platBadRef, standardOCIPlatforms) {
		t.Fatalf("invalid ref --platform = %v", platBadRef)
	}

	// 12. build --base completion: "scratch" + deduplicated remote digest refs, and ./ path fallback.
	baseComps, baseDir := runComplete(t, h, false, "build", "--base", "")
	if baseDir != cobra.ShellCompDirectiveDefault || len(baseComps) != 10 {
		t.Fatalf("build --base = (%v, %v), want 10 deduplicated candidates with Default", baseComps, baseDir)
	}
	if baseComps[0] != "scratch\tEmpty scratch base image" {
		t.Fatalf("build --base[0] = %q, want scratch first", baseComps[0])
	}
	if !slices.Contains(baseComps, host+"/org/app@"+appV1Digest.String()+"\t"+appV1Ref) ||
		!slices.Contains(baseComps, digestOnlyRef+"\tcached base digest") {
		t.Fatalf("build --base missing tag-derived or digest-pinned remote base refs: %v", baseComps)
	}
	if basePathComps, d := runComplete(t, h, false, "build", "--base", "./"); len(basePathComps) != 0 || d != cobra.ShellCompDirectiveDefault {
		t.Fatalf("build --base ./ = (%v, %v), want ([], Default)", basePathComps, d)
	}

	// Verify JSON build spec `"base": "scratch"` and CLI `--base scratch` override work end-to-end!
	specWithRemoteBase := filepath.Join(seedH.rootDir, "spec-scratch-override.json")
	specBody := `{"platforms":{"linux/amd64":{"base":"scratch"},"linux/arm64":{"base":"` + digestOnlyRef + `"}}}`
	if err := os.WriteFile(specWithRemoteBase, []byte(specBody), 0o644); err != nil {
		t.Fatal(err)
	}
	if code, _, errOut := h.run("build", "-f", specWithRemoteBase, "--platform", "linux/amd64", "--platform", "linux/arm64", "--base", "scratch", "--layer", layerA); code != 0 {
		t.Fatalf("build -f spec --base scratch override failed offline: code=%d stderr=%q", code, errOut)
	}

	// Verify locks/ and bookkeeping/ entries were completely untouched across all completion probes
	// (zero locks/ingest creation and zero dead-mount reclamation!).
	assertSnapshotEqual(t, "locks-untouched", locksBefore, snapshotDirState(t, filepath.Join(envStore, "locks")))
	assertSnapshotEqual(t, "bookkeeping-untouched", bkBefore, snapshotDirState(t, filepath.Join(envStore, "bookkeeping")))

	// Verify non-Docker-Hub uppercase registry authority canonicalization end-to-end across
	// rm ref, carriers --digest, and pull --platform on an isolated store.
	upperRegStore := filepath.Join(seedH.rootDir, "upper-reg-store")
	if code, _, errOut := seedH.run("resolve", "reg.example.test/org/remote-multi:v1", "-w", upperRegStore); code != 0 {
		t.Fatalf("resolve reg.example.test: %s", errOut)
	}
	if gotRmUpperReg, d := runComplete(t, h, true, "rm", "ref", "-w", upperRegStore, "REG.EXAMPLE.TEST/org/remote-multi:v1", ""); len(gotRmUpperReg) != 0 || d != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("rm ref uppercase non-Docker-Hub authority = (%v, %v), want ([], NoFileComp)", gotRmUpperReg, d)
	}
	wantUpperCarrierDig := []string{remoteMultiTopDigest.String() + "\treg.example.test/org/remote-multi:v1"}
	upperRegH := h.cloneWithEnv(map[string]string{
		"HOME":          filepath.Join(seedH.rootDir, "home"),
		"USERPROFILE":   filepath.Join(seedH.rootDir, "home"),
		"OCIFS_WORKDIR": upperRegStore,
	})
	upperRegH.env.transport = failOnNetworkRoundTripper{t: t}
	if gotUpperCarrierDig, d := runComplete(t, upperRegH, false, "carriers", "REG.EXAMPLE.TEST/org/remote-multi:v1", "--digest", ""); d != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(gotUpperCarrierDig, wantUpperCarrierDig) {
		t.Fatalf("carriers uppercase non-Docker-Hub --digest = (%v, %v), want (%v, NoFileComp)", gotUpperCarrierDig, d, wantUpperCarrierDig)
	}
	platUpperReg, _ := runComplete(t, upperRegH, false, "pull", "REG.EXAMPLE.TEST/org/remote-multi:v1", "--platform", "")
	assertValidUniquePlatforms("pull REG.EXAMPLE.TEST", platUpperReg)
	if platUpperReg[0] != "freebsd/amd64\tavailable in REG.EXAMPLE.TEST/org/remote-multi:v1" {
		t.Fatalf("pull REG.EXAMPLE.TEST --platform[0] = %q", platUpperReg[0])
	}

	// 13. Verify --platform skips opening the store altogether on:
	// - build (even with an extra arg)
	// - push --from layout <ref>
	// - push --from source <ref>
	// - len(args) == 0 (pull --platform "")
	// - args[0] == "" (pull "" --platform "")
	// - push ./local-dir --platform "" (and carriers "://bad" --digest "")
	// Backdating locks/ directory mtime proves openExistingStoreForCompletion (and NewStore's
	// transient locks/probe-<uuid> probe) is never called!
	locksDirPath := filepath.Join(envStore, "locks")
	sentinelTime := time.Unix(1_000_000_000, 0)
	if err := os.Chtimes(locksDirPath, sentinelTime, sentinelTime); err != nil {
		t.Fatal(err)
	}
	wantLocksMtime := func() time.Time {
		fi, serr := os.Stat(locksDirPath)
		if serr != nil {
			t.Fatal(serr)
		}
		return fi.ModTime()
	}()
	for _, skipProbe := range [][]string{
		{"build", "--platform", ""},
		{"build", multiImg.Reference, "--platform", ""},
		{"push", "--from", "layout", multiImg.Reference, "--platform", ""},
		{"push", "--from", "source", multiImg.Reference, "--platform", ""},
		{"push", "./local-dir", "--platform", ""},
		{"pull", "--platform", ""},
		{"pull", "", "--platform", ""},
	} {
		gotPlats, gotDir := runComplete(t, h, true, skipProbe...)
		if gotDir != cobra.ShellCompDirectiveNoFileComp|cobra.ShellCompDirectiveKeepOrder || !slices.Equal(gotPlats, standardOCIPlatforms) {
			t.Fatalf("skip-store probe %v = (%v, %v), want standardOCIPlatforms", skipProbe, gotPlats, gotDir)
		}
		fi, serr := os.Stat(locksDirPath)
		if serr != nil {
			t.Fatal(serr)
		}
		if !fi.ModTime().Equal(wantLocksMtime) {
			t.Fatalf("skip-store probe %v unexpectedly opened store (locks/ mtime changed from %v to %v)", skipProbe, wantLocksMtime, fi.ModTime())
		}
	}
	for _, skipCarrier := range [][]string{
		{"carriers", "", "--digest", ""},
		{"carriers", "bad@not-a-digest", "--digest", ""},
	} {
		gotDig, gotDir := runComplete(t, h, true, skipCarrier...)
		if len(gotDig) != 0 || gotDir != cobra.ShellCompDirectiveNoFileComp {
			t.Fatalf("skip-store carrier %v = (%v, %v)", skipCarrier, gotDig, gotDir)
		}
		fi, serr := os.Stat(locksDirPath)
		if serr != nil {
			t.Fatal(serr)
		}
		if !fi.ModTime().Equal(wantLocksMtime) {
			t.Fatalf("skip-store carrier %v unexpectedly opened store (locks/ mtime changed)", skipCarrier)
		}
	}

	// And on Unix, verify committing the synthesized orphan ocifs.local candidate succeeds end-to-end!
	if runtime.GOOS == "linux" || runtime.GOOS == "darwin" {
		orphanRefOnly := strings.Split(commitOrphan[0], "\t")[0]
		if code, _, errOut := h.run("commit", orphanRefOnly, "--upper", "up-orphan"); code != 0 {
			t.Fatalf("commit %s --upper up-orphan failed: code=%d stderr=%q", orphanRefOnly, code, errOut)
		}
	}
}

// TestCompletionDirectivesEnumsPathsAndExcessArgsMatrix verifies root/rm/layout
// subcommand completions, help subcommand completion, closed-set enum
// completions with exact NoFileComp|KeepOrder directives, FilterDirs vs
// file-aware Default vs NoFileComp directives, save --archive target mode
// switching, excess fixed-arity positional suppression, hasTagColon, and
// formatCompletion whitespace/control boundary exclusion.
func TestCompletionDirectivesEnumsPathsAndExcessArgsMatrix(t *testing.T) {
	h := newHarness(t).cloneWithEnv(map[string]string{
		"OCIFS_WORKDIR": filepath.Join(t.TempDir(), "uninitialized"),
	})
	h.env.transport = failOnNetworkRoundTripper{t: t}

	// Unit checks on formatCompletion empty, leading/trailing/all whitespace, and control exclusion.
	for _, badVal := range []string{"", " ", "   ", " lead", "trail ", "\tlead", "trail\n", "bad\tval", "ctrl\x7f"} {
		if c, ok := formatCompletion(badVal, "desc"); ok || c != "" {
			t.Fatalf("formatCompletion(%q) = (%q, %v), want (\"\", false)", badVal, c, ok)
		}
	}
	if c, ok := formatCompletion("clean", ""); !ok || c != "clean" {
		t.Fatalf("formatCompletion empty desc = (%q, %v), want (\"clean\", true)", c, ok)
	}
	if c, ok := formatCompletion("clean", "tab\tdesc"); !ok || c != `clean	"tab\tdesc"` {
		t.Fatalf("formatCompletion tab desc = (%q, %v)", c, ok)
	}

	// Unit checks on hasTagColon (including host:port/repo@sha256:hex).
	for _, tc := range []struct {
		in   string
		want bool
	}{
		{in: "", want: false},
		{in: "host:5000", want: false},
		{in: "host:5000/repo", want: false},
		{in: "host:5000/org/repo@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", want: false},
		{in: "host:5000/org/repo@sha256:", want: false},
		{in: "host:5000/org/repo:", want: true},
		{in: "host:5000/org/repo:v1", want: true},
		{in: "ghcr.io/org/repo:latest", want: true},
	} {
		if got := hasTagColon(tc.in); got != tc.want {
			t.Fatalf("hasTagColon(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}

	// 0. Root, rm, and layout subcommand completions must be non-empty with NoFileComp.
	rootSubs, d := runComplete(t, h, true, "")
	if d != cobra.ShellCompDirectiveNoFileComp || len(rootSubs) < 15 || !slices.Contains(rootSubs, "pull") || !slices.Contains(rootSubs, "build") {
		t.Fatalf("__completeNoDesc root \"\" = (%v, %v)", rootSubs, d)
	}
	rootSubsDesc, d := runComplete(t, h, false, "")
	if d != cobra.ShellCompDirectiveNoFileComp || len(rootSubsDesc) != len(rootSubs) {
		t.Fatalf("__complete root \"\" = (%v, %v)", rootSubsDesc, d)
	}
	rmSubs, d := runComplete(t, h, true, "rm", "")
	if d != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(rmSubs, []string{"all", "image", "ref", "upper"}) {
		t.Fatalf("__completeNoDesc rm \"\" = (%v, %v), want ([all image ref upper], NoFileComp)", rmSubs, d)
	}
	rmSubsDesc, d := runComplete(t, h, false, "rm", "")
	if d != cobra.ShellCompDirectiveNoFileComp || len(rmSubsDesc) != 4 {
		t.Fatalf("__complete rm \"\" = (%v, %v)", rmSubsDesc, d)
	}
	layoutSubs, d := runComplete(t, h, true, "layout", "")
	if d != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(layoutSubs, []string{"verify"}) {
		t.Fatalf("__completeNoDesc layout \"\" = (%v, %v), want ([verify], NoFileComp)", layoutSubs, d)
	}
	layoutSubsDesc, d := runComplete(t, h, false, "layout", "")
	if d != cobra.ShellCompDirectiveNoFileComp || len(layoutSubsDesc) != 1 {
		t.Fatalf("__complete layout \"\" = (%v, %v)", layoutSubsDesc, d)
	}

	// 1. help [command...] subcommand traversal.
	helpRoot, d := runComplete(t, h, true, "help", "r")
	if d != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(helpRoot, []string{"report", "resolve", "rm"}) {
		t.Fatalf("help r = (%v, %v), want ([report resolve rm], NoFileComp)", helpRoot, d)
	}
	helpRm, d := runComplete(t, h, true, "help", "rm", "")
	if d != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(helpRm, []string{"all", "image", "ref", "upper"}) {
		t.Fatalf("help rm = (%v, %v), want ([all image ref upper], NoFileComp)", helpRm, d)
	}
	helpLayout, d := runComplete(t, h, true, "help", "layout", "")
	if d != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(helpLayout, []string{"verify"}) {
		t.Fatalf("help layout = (%v, %v), want ([verify], NoFileComp)", helpLayout, d)
	}
	if helpLeaf, d := runComplete(t, h, true, "help", "pull", ""); len(helpLeaf) != 0 || d != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("help pull = (%v, %v), want ([], NoFileComp)", helpLeaf, d)
	}
	if helpBad, d := runComplete(t, h, true, "help", "no-such-cmd", ""); len(helpBad) != 0 || d != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("help no-such-cmd = (%v, %v), want ([], NoFileComp)", helpBad, d)
	}

	// 2. Closed-set enum choices (asserting exact NoFileComp|KeepOrder directive).
	wantEnumDir := cobra.ShellCompDirectiveNoFileComp | cobra.ShellCompDirectiveKeepOrder
	for _, tc := range []struct {
		args []string
		want []string
	}{
		{args: []string{"completion", ""}, want: []string{"bash", "zsh", "fish", "powershell"}},
		{args: []string{"completion", "z"}, want: []string{"zsh"}},
		{args: []string{"ls", ""}, want: []string{"refs", "images", "uppers", "mounts"}},
		{args: []string{"pull", "--policy", ""}, want: []string{"if-not-present", "always", "never"}},
		{args: []string{"archive", "--format", ""}, want: []string{"docker", "oci"}},
		{args: []string{"save", "--compression", ""}, want: []string{"gzip", "zstd", "none"}},
		{args: []string{"build", "--compression", ""}, want: []string{"gzip", "zstd", "none"}},
		{args: []string{"push", "--from", ""}, want: []string{"auto", "source", "layout", "store"}},
	} {
		got, dir := runComplete(t, h, true, tc.args...)
		if dir != wantEnumDir || !slices.Equal(got, tc.want) {
			t.Fatalf("enum %v = (%v, %v), want (%v, %v)", tc.args, got, dir, tc.want, wantEnumDir)
		}
	}

	// 3. FilterDirs surfaces.
	for _, args := range [][]string{
		{"pull", "--workdir", ""},
		{"pull", "-w", ""},
		{"mount", "--upper-dir", ""},
		{"commit", "--upper-dir", ""},
		{"build", "--layer", ""},
		{"build", "--layout", ""},
		{"layout", "verify", ""},
		{"export", "ghcr.io/x/y:v1", ""},
		{"mount", "ghcr.io/x/y:v1", ""},
		{"push", "--from", "layout", ""},
		{"save", "ghcr.io/x/y:v1", ""},
	} {
		got, dir := runComplete(t, h, true, args...)
		if len(got) != 0 || dir != cobra.ShellCompDirectiveFilterDirs {
			t.Fatalf("FilterDirs %v = (%v, %v), want ([], FilterDirs)", args, got, dir)
		}
	}

	// 4. File-aware Default surfaces.
	for _, args := range [][]string{
		{"build", "-f", ""},
		{"build", "--archive", ""},
		{"build", "--base-layout", ""},
		{"load", ""},
		{"archive", "-o", ""},
		{"save", "--archive", "ghcr.io/x/y:v1", ""},
		{"push", "--from", "source", ""},
	} {
		got, dir := runComplete(t, h, true, args...)
		if len(got) != 0 || dir != cobra.ShellCompDirectiveDefault {
			t.Fatalf("Default file-aware %v = (%v, %v), want ([], Default)", args, got, dir)
		}
	}

	// 5. Non-path NoFileComp flags and excess fixed-arity positional arguments.
	for _, args := range [][]string{
		{"mount", "--id", ""},
		{"mount", "-e", ""},
		{"build", "--executable", ""},
		{"build", "--entrypoint", ""},
		{"build", "--cmd", ""},
		{"build", "--env", ""},
		{"build", "--user", ""},
		{"build", "--working-dir", ""},
		{"build", "--stop-signal", ""},
		{"build", "--expose", ""},
		{"build", "--volume", ""},
		{"build", "--label", ""},
		{"build", "--annotation", ""},
		{"build", "--push", ""},
		{"carriers", "--digest", ""},
		{"carriers", "ghcr.io/x/y:v1", "--digest", ""},
		{"push", "./src", ""},
		{"--version", ""},
		{"version", ""},
		{"completion", "bash", ""},
		{"pull", "ghcr.io/x/y:v1", ""},
		{"resolve", "ghcr.io/x/y:v1", ""},
		{"load", "./img.tar", ""},
		{"save", "ghcr.io/x/y:v1", "./out", ""},
		{"save", "--archive", "ghcr.io/x/y:v1", "./out.tar.gz", ""},
		{"ls", "refs", ""},
		{"rm", "all", ""},
		{"gc", ""},
		{"export", "ghcr.io/x/y:v1", "./dir", ""},
		{"archive", "ghcr.io/x/y:v1", ""},
		{"mount", "ghcr.io/x/y:v1", "./mnt", ""},
		{"report", "mnt-1", ""},
		{"commit", "ghcr.io/x/y:v1", ""},
		{"build", ""},
		{"layout", "verify", "./dir", ""},
		{"push", "./src", "ghcr.io/x/y:v1", ""},
		{"tags", "ghcr.io/x/y", ""},
		{"carriers", "ghcr.io/x/y:v1", ""},
	} {
		got, dir := runComplete(t, h, true, args...)
		if len(got) != 0 || dir != cobra.ShellCompDirectiveNoFileComp {
			t.Fatalf("NoFileComp %v = (%v, %v), want ([], NoFileComp)", args, got, dir)
		}
	}
}
