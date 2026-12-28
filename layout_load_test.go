package ocifs

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/klauspost/compress/zstd"
	"pgregory.net/rapid"

	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/scratchtest"
	"github.com/greatliontech/ocifs/internal/store"
)

func TestLayoutWriteAndReadVerification(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-layout"))

	treeAmd := filepath.Join(scratch, "tree-amd")
	treeArm := filepath.Join(scratch, "tree-arm")
	writeTree(t, treeAmd, map[string]string{"bin/tool": "amd64-bin", "etc/info": "v1"}, 0o644, time.Unix(0, 0))
	writeTree(t, treeArm, map[string]string{"bin/tool": "armv7-bin", "etc/info": "v1"}, 0o644, time.Unix(0, 0))

	built, err := BuildIndex(context.Background(), BuildSpec{
		Compression: CompressionZstd,
		Config: ImageConfig{
			Entrypoint:                []string{"/bin/tool"},
			RequireEntrypointInLayers: true,
			Env:                       []string{"LAYOUT_TEST=1"},
		},
		Annotations: map[string]string{"org.example.layout": "roundtrip"},
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}:              {Layers: []LayerSource{{Dir: treeAmd}}},
			{OS: "linux", Architecture: "arm", Variant: "v7"}: {Layers: []LayerSource{{Dir: treeArm}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	layoutDir := filepath.Join(scratch, "out-layout")
	if err := built.WriteLayout(layoutDir); err != nil {
		t.Fatalf("WriteLayout failed: %v", err)
	}

	// Refuses overwriting an existing target directory with fs.ErrExist and leaves no staging dirs.
	if err := built.WriteLayout(layoutDir); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("WriteLayout on existing target = %v, want fs.ErrExist", err)
	}
	parentEntries, err := os.ReadDir(scratch)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range parentEntries {
		if strings.HasPrefix(e.Name(), ".ocifs-layout-") {
			t.Fatalf("leftover layout staging directory %s", e.Name())
		}
	}

	// Verify 0755 directories and 0644 files on Unix.
	if runtime.GOOS != "windows" {
		if err := filepath.WalkDir(layoutDir, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			fi, err := d.Info()
			if err != nil {
				return err
			}
			wantPerm := fs.FileMode(0o644)
			if fi.IsDir() {
				wantPerm = 0o755
			}
			if fi.Mode().Perm() != wantPerm {
				t.Fatalf("%s mode = %o, want %o", p, fi.Mode().Perm(), wantPerm)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	// ReadLayout cryptographically verifies the layout and produces a self-contained *Index
	// that remains usable even after the layout directory is deleted on disk.
	readBack, err := ReadLayout(context.Background(), layoutDir)
	if err != nil {
		t.Fatalf("ReadLayout failed: %v", err)
	}
	if readBack.Digest() != built.Digest() {
		t.Fatalf("ReadLayout Digest = %s, want %s", readBack.Digest(), built.Digest())
	}
	if !slices.Equal(readBack.Platforms(), built.Platforms()) {
		t.Fatalf("ReadLayout Platforms = %+v, want %+v", readBack.Platforms(), built.Platforms())
	}

	// Test single-entry top-level wrapper index unwrapping.
	wrappedDir := filepath.Join(scratch, "wrapped-layout")
	copyDirForTest(t, layoutDir, wrappedDir)
	innerIndexRaw, err := os.ReadFile(filepath.Join(wrappedDir, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	innerHash := sha256HashOf(innerIndexRaw)
	if err := os.WriteFile(filepath.Join(wrappedDir, "blobs", "sha256", innerHash.Hex), innerIndexRaw, 0o644); err != nil {
		t.Fatal(err)
	}
	outerIdx, err := json.Marshal(v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{{
			MediaType: types.OCIImageIndex,
			Size:      int64(len(innerIndexRaw)),
			Digest:    innerHash,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wrappedDir, "index.json"), outerIdx, 0o644); err != nil {
		t.Fatal(err)
	}
	unwrapped, err := ReadLayout(context.Background(), wrappedDir)
	if err != nil {
		t.Fatalf("ReadLayout on wrapped index failed: %v", err)
	}
	if unwrapped.Digest() != built.Digest() {
		t.Fatalf("unwrapped Digest = %s, want %s", unwrapped.Digest(), built.Digest())
	}

	// Remove layoutDir on disk and verify readBack can still WriteLayout to a fresh dir!
	if err := os.RemoveAll(layoutDir); err != nil {
		t.Fatal(err)
	}
	relocatedDir := filepath.Join(scratch, "relocated-layout")
	if err := readBack.WriteLayout(relocatedDir); err != nil {
		t.Fatalf("WriteLayout after source dir removal failed: %v", err)
	}

	// Offline corruption, tampering, and symlink rejections in ReadLayout.
	// 1. Corrupted blob bytes (SHA-256 mismatch).
	corruptBlobDir := filepath.Join(scratch, "corrupt-blob")
	copyDirForTest(t, relocatedDir, corruptBlobDir)
	im, err := readBack.imageIndex().IndexManifest()
	if err != nil {
		t.Fatal(err)
	}
	firstChild, err := readBack.imageIndex().Image(im.Manifests[0].Digest)
	if err != nil {
		t.Fatal(err)
	}
	firstMan, err := firstChild.Manifest()
	if err != nil {
		t.Fatal(err)
	}
	layerPath := filepath.Join(corruptBlobDir, "blobs", "sha256", firstMan.Layers[0].Digest.Hex)
	origLayerBytes, err := os.ReadFile(layerPath)
	if err != nil {
		t.Fatal(err)
	}
	flipped := bytes.Clone(origLayerBytes)
	flipped[len(flipped)-1] ^= 0xff
	if err := os.WriteFile(layerPath, flipped, 0o644); err != nil {
		t.Fatal(err)
	}
	var corruptAE *ArtifactError
	if _, err := ReadLayout(context.Background(), corruptBlobDir); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &corruptAE) || corruptAE.Kind != ArtifactDigestMismatch {
		t.Fatalf("ReadLayout with corrupted layer blob = %v (%+v), want ArtifactDigestMismatch", err, corruptAE)
	}

	// 2. Tampered config DiffID (all compressed/manifest/index SHA-256 hashes updated consistently,
	//    so ONLY uncompressed DiffID verification catches the mismatch!).
	badDiffDir := filepath.Join(scratch, "bad-diffid")
	copyDirForTest(t, relocatedDir, badDiffDir)
	cfg, err := firstChild.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	cfg = cfg.DeepCopy()
	cfg.RootFS.DiffIDs[0] = v1.Hash{Algorithm: "sha256", Hex: strings.Repeat("f", 64)}
	badCfgRaw, _ := json.Marshal(cfg)
	badCfgHash := sha256HashOf(badCfgRaw)
	if err := os.WriteFile(filepath.Join(badDiffDir, "blobs", "sha256", badCfgHash.Hex), badCfgRaw, 0o644); err != nil {
		t.Fatal(err)
	}
	badMan := firstMan.DeepCopy()
	badMan.Config.Digest = badCfgHash
	badMan.Config.Size = int64(len(badCfgRaw))
	badManRaw, _ := json.Marshal(badMan)
	badManHash := sha256HashOf(badManRaw)
	if err := os.WriteFile(filepath.Join(badDiffDir, "blobs", "sha256", badManHash.Hex), badManRaw, 0o644); err != nil {
		t.Fatal(err)
	}
	badIM := im.DeepCopy()
	badIM.Manifests[0].Digest = badManHash
	badIM.Manifests[0].Size = int64(len(badManRaw))
	badIMRaw, _ := json.Marshal(badIM)
	if err := os.WriteFile(filepath.Join(badDiffDir, "index.json"), badIMRaw, 0o644); err != nil {
		t.Fatal(err)
	}
	var diffAE *ArtifactError
	if _, err := ReadLayout(context.Background(), badDiffDir); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &diffAE) || diffAE.Kind != ArtifactDiffIDMismatch {
		t.Fatalf("ReadLayout with forged config DiffID = %v (%+v), want ArtifactDiffIDMismatch", err, diffAE)
	}

	// 3. Duplicate platform descriptors in index.json rejected.
	dupPlatDir := filepath.Join(scratch, "dup-plat")
	copyDirForTest(t, relocatedDir, dupPlatDir)
	dupIM := im.DeepCopy()
	dupIM.Manifests = append(dupIM.Manifests, dupIM.Manifests[0])
	dupIMRaw, _ := json.Marshal(dupIM)
	if err := os.WriteFile(filepath.Join(dupPlatDir, "index.json"), dupIMRaw, 0o644); err != nil {
		t.Fatal(err)
	}
	var dupAE *ArtifactError
	if _, err := ReadLayout(context.Background(), dupPlatDir); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &dupAE) || dupAE.Kind != ArtifactDuplicatePlatform {
		t.Fatalf("ReadLayout with duplicate platform = %v (%+v), want ArtifactDuplicatePlatform", err, dupAE)
	}

	// 4. Symlinks at layout root or inside layout tree rejected.
	if runtime.GOOS != "windows" {
		symRoot := filepath.Join(scratch, "sym-root")
		if err := os.Symlink(relocatedDir, symRoot); err != nil {
			t.Fatal(err)
		}
		var symRootAE *ArtifactError
		if _, err := ReadLayout(context.Background(), symRoot); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &symRootAE) || symRootAE.Kind != ArtifactSymlink {
			t.Fatalf("ReadLayout on symlink root = %v (%+v), want ArtifactSymlink", err, symRootAE)
		}

		symInside := filepath.Join(scratch, "sym-inside")
		copyDirForTest(t, relocatedDir, symInside)
		if err := os.Symlink("oci-layout", filepath.Join(symInside, "extra-link")); err != nil {
			t.Fatal(err)
		}
		var symInsideAE *ArtifactError
		if _, err := ReadLayout(context.Background(), symInside); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &symInsideAE) || symInsideAE.Kind != ArtifactSymlink || symInsideAE.Path != "extra-link" {
			t.Fatalf("ReadLayout with inner symlink = %v (%+v), want ArtifactSymlink(extra-link)", err, symInsideAE)
		}
	}
}

func TestStoreLoadLoadIndexAndSymmetricIndexExport(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	_, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-load"))
	ctx := context.Background()

	treeAmd := filepath.Join(scratch, "amd")
	treeArm := filepath.Join(scratch, "arm")
	writeTree(t, treeAmd, map[string]string{"bin/app": "hello-amd64", "etc/ver": "1.0"}, 0o644, time.Unix(0, 0))
	writeTree(t, treeArm, map[string]string{"bin/app": "hello-arm64", "etc/ver": "1.0"}, 0o644, time.Unix(0, 0))

	built, err := BuildIndex(ctx, BuildSpec{
		Compression: CompressionGzip,
		Config: ImageConfig{
			Entrypoint:                []string{"/bin/app"},
			RequireEntrypointInLayers: true,
		},
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: treeAmd}}},
			{OS: "linux", Architecture: "arm64"}: {Layers: []LayerSource{{Dir: treeArm}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Open an strictly offline PullNever store to prove LoadIndex & Load need zero network!
	offlineStore, err := New(
		WithWorkDir(filepath.Join(scratch, "store-offline")),
		WithPullPolicy(PullNever),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
		WithVerifyCachedExports(),
		WithTransport(failOnDialTransport{t: t}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer offlineStore.Close()

	// 1. LoadIndex ingests built directly into localimages for immediate offline Pull via LocalRef.
	loadedDigest, err := offlineStore.LoadIndex(ctx, built)
	if err != nil {
		t.Fatalf("LoadIndex failed: %v", err)
	}
	if loadedDigest != built.Digest() {
		t.Fatalf("LoadIndex digest = %s, want %s", loadedDigest, built.Digest())
	}
	pulledAmd, err := offlineStore.Pull(ctx, LocalRef(loadedDigest))
	if err != nil {
		t.Fatalf("offline Pull(LocalRef) failed: %v", err)
	}
	expRoot, err := pulledAmd.ExportVerified(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gotBody, err := os.ReadFile(filepath.Join(expRoot, "bin", "app"))
	if err != nil || string(gotBody) != "hello-amd64" {
		t.Fatalf("exported bin/app = %q (%v), want hello-amd64", gotBody, err)
	}
	pulledArm, err := offlineStore.Pull(ctx, LocalRef(loadedDigest), PullWithPlatform(Platform{OS: "linux", Architecture: "arm64"}))
	if err != nil {
		t.Fatal(err)
	}
	armExpRoot, err := pulledArm.ExportVerified(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gotArmBody, err := os.ReadFile(filepath.Join(armExpRoot, "bin", "app"))
	if err != nil || string(gotArmBody) != "hello-arm64" {
		t.Fatalf("exported arm64 bin/app = %q (%v), want hello-arm64", gotArmBody, err)
	}

	// Symmetric OCIFS.Index(ctx, loadedDigest) reconstructs the multi-platform *Index.
	exportedMultiIdx, err := offlineStore.Index(ctx, loadedDigest)
	if err != nil {
		t.Fatalf("OCIFS.Index(multi) failed: %v", err)
	}
	if exportedMultiIdx.Digest() != built.Digest() || !slices.Equal(exportedMultiIdx.Platforms(), built.Platforms()) {
		t.Fatalf("exportedMultiIdx = (%s, %+v), want (%s, %+v)", exportedMultiIdx.Digest(), exportedMultiIdx.Platforms(), built.Digest(), built.Platforms())
	}

	// Symmetric Image.Index(ctx) wraps a single materialized image in a 1-entry *Index.
	singleIdx, err := pulledArm.Index(ctx)
	if err != nil {
		t.Fatalf("Image.Index() failed: %v", err)
	}
	if len(singleIdx.Platforms()) != 1 || singleIdx.Platforms()[0].Platform != (Platform{OS: "linux", Architecture: "arm64"}) || singleIdx.Platforms()[0].Digest != pulledArm.Digest() {
		t.Fatalf("singleIdx.Platforms() = %+v, want [linux/arm64 %s]", singleIdx.Platforms(), pulledArm.Digest())
	}

	// 2. Load from an OCI Image Layout directory containing a missing descriptor Platform
	//    AND an unknown/unknown buildx attestation descriptor: Load skips unknown/unknown
	//    and fills Platform from ConfigFile!
	unannotatedLayout := filepath.Join(scratch, "unannotated-layout")
	if err := built.WriteLayout(unannotatedLayout); err != nil {
		t.Fatal(err)
	}
	rawLayoutIdx, err := os.ReadFile(filepath.Join(unannotatedLayout, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	var modIM v1.IndexManifest
	if err := json.Unmarshal(rawLayoutIdx, &modIM); err != nil {
		t.Fatal(err)
	}
	modIM.Manifests[0].Platform = nil
	modIM.Manifests = append(modIM.Manifests, v1.Descriptor{
		MediaType: types.OCIManifestSchema1,
		Size:      123,
		Digest:    v1.Hash{Algorithm: "sha256", Hex: strings.Repeat("e", 64)},
		Platform:  &v1.Platform{OS: "unknown", Architecture: "unknown"},
	})
	modIMBytes, _ := json.Marshal(modIM)
	if err := os.WriteFile(filepath.Join(unannotatedLayout, "index.json"), modIMBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	// Strict ReadLayout rejects missing Platform, while OCIFS.Load normalizes it!
	if _, err := ReadLayout(ctx, unannotatedLayout); err == nil {
		t.Fatal("strict ReadLayout accepted missing descriptor platform")
	}

	store2, err := New(
		WithWorkDir(filepath.Join(scratch, "store-2")),
		WithPullPolicy(PullNever),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
		WithTransport(failOnDialTransport{t: t}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()

	normDigest, normPlatforms, err := store2.Load(ctx, unannotatedLayout)
	if err != nil {
		t.Fatalf("Load(unannotated layout dir) failed: %v", err)
	}
	if len(normPlatforms) != 2 || normPlatforms[0].Architecture != "amd64" || normPlatforms[1].Architecture != "arm64" {
		t.Fatalf("normPlatforms = %+v, want [linux/amd64 linux/arm64]", normPlatforms)
	}
	if _, err := store2.Pull(ctx, LocalRef(normDigest)); err != nil {
		t.Fatalf("Pull after normalized layout Load failed: %v", err)
	}

	// 3. Load from an OCI Image Layout .tar.gz archive!
	ociTarGzPath := filepath.Join(scratch, "oci-layout.tar.gz")
	writeTarGzFromDir(t, unannotatedLayout, ociTarGzPath)

	store3, err := New(
		WithWorkDir(filepath.Join(scratch, "store-3")),
		WithPullPolicy(PullNever),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "arm64"}),
		WithTransport(failOnDialTransport{t: t}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer store3.Close()

	tarGzDigest, tarGzPlats, err := store3.Load(ctx, ociTarGzPath)
	if err != nil {
		t.Fatalf("Load(oci-layout.tar.gz) failed: %v", err)
	}
	if tarGzDigest != normDigest || len(tarGzPlats) != 2 {
		t.Fatalf("Load(oci-layout.tar.gz) = (%s, %+v), want %s", tarGzDigest, tarGzPlats, normDigest)
	}
	if _, err := store3.Pull(ctx, LocalRef(tarGzDigest)); err != nil {
		t.Fatalf("Pull from loaded .tar.gz failed: %v", err)
	}

	// 3b. Load from an OCI Image Layout .tar.zst (zstd-compressed tar) archive!
	ociTarZstPath := filepath.Join(scratch, "oci-layout.tar.zst")
	writeTarZstFromDir(t, unannotatedLayout, ociTarZstPath)

	store3Zst, err := New(
		WithWorkDir(filepath.Join(scratch, "store-3-zst")),
		WithPullPolicy(PullNever),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
		WithTransport(failOnDialTransport{t: t}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer store3Zst.Close()

	tarZstDigest, tarZstPlats, err := store3Zst.Load(ctx, ociTarZstPath)
	if err != nil {
		t.Fatalf("Load(oci-layout.tar.zst) failed: %v", err)
	}
	if tarZstDigest != normDigest || !slices.EqualFunc(tarZstPlats, normPlatforms, func(a, b Platform) bool { return a.Equals(b) }) {
		t.Fatalf("Load(oci-layout.tar.zst) = (%s, %+v), want (%s, %+v)", tarZstDigest, tarZstPlats, normDigest, normPlatforms)
	}
	zstImg, err := store3Zst.Pull(ctx, LocalRef(tarZstDigest))
	if err != nil {
		t.Fatalf("Pull from loaded .tar.zst failed: %v", err)
	}
	zstExp, err := zstImg.ExportVerified(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if body, err := os.ReadFile(filepath.Join(zstExp, "bin", "app")); err != nil || string(body) != "hello-amd64" {
		t.Fatalf(".tar.zst loaded bin/app = %q (%v), want hello-amd64", body, err)
	}

	// 4. Load from a docker save archive produced by Image.Archive(..., DockerArchive)!
	dockerTarPath := filepath.Join(scratch, "docker-save.tar")
	dockerFile, err := os.Create(dockerTarPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pulledAmd.Archive(ctx, dockerFile, DockerArchive); err != nil {
		_ = dockerFile.Close()
		t.Fatal(err)
	}
	if err := dockerFile.Close(); err != nil {
		t.Fatal(err)
	}

	store4, err := New(
		WithWorkDir(filepath.Join(scratch, "store-4")),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
		WithGetenv(func(string) string { return "" }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer store4.Close()

	dockerDigest, dockerPlats, err := store4.Load(ctx, dockerTarPath)
	if err != nil {
		t.Fatalf("Load(docker-save.tar) failed: %v", err)
	}
	if len(dockerPlats) != 1 || dockerPlats[0].OS != "linux" || dockerPlats[0].Architecture != "amd64" {
		t.Fatalf("dockerPlats = %+v, want [linux/amd64]", dockerPlats)
	}
	fromDockerImg, err := store4.Pull(ctx, LocalRef(dockerDigest))
	if err != nil {
		t.Fatalf("Pull after docker save Load failed: %v", err)
	}
	dockerExp, err := fromDockerImg.ExportVerified(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if body, err := os.ReadFile(filepath.Join(dockerExp, "bin", "app")); err != nil || string(body) != "hello-amd64" {
		t.Fatalf("docker save loaded bin/app = %q (%v), want hello-amd64", body, err)
	}

	// Tampered docker save archive (corrupted layer.tar mismatching config DiffID) MUST be rejected!
	tamperedDockerTar := filepath.Join(scratch, "tampered-docker.tar")
	writeTamperedDockerSave(t, dockerTarPath, tamperedDockerTar)
	var dockerDiffAE *ArtifactError
	if _, _, err := store4.Load(ctx, tamperedDockerTar); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &dockerDiffAE) || dockerDiffAE.Kind != ArtifactDiffIDMismatch {
		t.Fatalf("Load(tampered docker save) = %v (%+v), want ArtifactDiffIDMismatch", err, dockerDiffAE)
	}

	// Zip-slip path traversal archive (`../evil`) MUST be rejected!
	zipSlipTar := filepath.Join(scratch, "zipslip.tar")
	writeSingleEntryTar(t, zipSlipTar, "../escaped", []byte("evil"))
	var zipAE *ArtifactError
	if _, _, err := store4.Load(ctx, zipSlipTar); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &zipAE) || zipAE.Kind != ArtifactPathTraversal {
		t.Fatalf("Load(zipslip.tar) = %v (%+v), want ArtifactPathTraversal", err, zipAE)
	}

	// 5. Live mount protection on multi-platform loaded index during RemoveImage & RemoveAll,
	//    followed by ErrGone on Index/Image.Index after unmount + RemoveAll + GCIgnoreGrace!
	st, _, _ := offlineStore.MountState(store.Internal{})
	mountClaim, err := st.RegisterMountRecordArbitrated(ctx, "live-loaded-child", pulledArm.Digest(), "", "/mnt/arm", nil)
	if err != nil {
		t.Fatal(err)
	}
	var rmIUE *InUseError
	if err := offlineStore.RemoveImage(ctx, loadedDigest); !errors.Is(err, ErrInUse) || !errors.As(err, &rmIUE) || rmIUE.Kind != InUseImage || rmIUE.Holder != "live-loaded-child" {
		t.Fatalf("RemoveImage on mounted multi-platform local index = %v (%+v), want InUseImage(live-loaded-child)", err, rmIUE)
	}
	kept, err := offlineStore.RemoveAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(kept, []Digest{pulledArm.Digest()}) {
		t.Fatalf("RemoveAll kept = %v, want [%s]", kept, pulledArm.Digest())
	}
	if err := st.DeregisterMount(ctx, "live-loaded-child", mountClaim); err != nil {
		t.Fatal(err)
	}
	if keptAfter, err := offlineStore.RemoveAll(ctx); err != nil || len(keptAfter) != 0 {
		t.Fatalf("RemoveAll after deregister = %v (%v), want empty", keptAfter, err)
	}
	if _, err := offlineStore.GC(ctx, GCIgnoreGrace()); err != nil {
		t.Fatal(err)
	}
	if _, err := offlineStore.Index(ctx, loadedDigest); !errors.Is(err, ErrGone) {
		t.Fatalf("OCIFS.Index after GC = %v, want ErrGone", err)
	}
	if _, err := pulledAmd.Index(ctx); !errors.Is(err, ErrGone) {
		t.Fatalf("Image.Index after GC = %v, want ErrGone", err)
	}
}

func copyDirForTest(t *testing.T, src, dst string) {
	t.Helper()
	if err := filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(target, raw, 0o644)
	}); err != nil {
		t.Fatal(err)
	}
}

func writeTarGzFromDir(t *testing.T, srcDir, dstFile string) {
	t.Helper()
	f, err := os.Create(dstFile)
	if err != nil {
		t.Fatal(err)
	}
	gw := gzip.NewWriter(f)
	tw := tar.NewWriter(gw)
	if err := filepath.WalkDir(srcDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p == srcDir {
			return nil
		}
		rel, err := filepath.Rel(srcDir, p)
		if err != nil {
			return err
		}
		slashRel := filepath.ToSlash(rel)
		if d.IsDir() {
			return tw.WriteHeader(&tar.Header{
				Name:     slashRel + "/",
				Typeflag: tar.TypeDir,
				Mode:     0o755,
				Format:   tar.FormatPAX,
			})
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := tw.WriteHeader(&tar.Header{
			Name:     slashRel,
			Typeflag: tar.TypeReg,
			Mode:     0o644,
			Size:     int64(len(raw)),
			Format:   tar.FormatPAX,
		}); err != nil {
			return err
		}
		_, err = tw.Write(raw)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func writeTamperedDockerSave(t *testing.T, srcTar, dstTar string) {
	t.Helper()
	in, err := os.Open(srcTar)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.Create(dstTar)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()

	tr := tar.NewReader(in)
	tw := tar.NewWriter(out)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		if _, err := buf.ReadFrom(tr); err != nil {
			t.Fatal(err)
		}
		data := buf.Bytes()
		if strings.HasSuffix(hdr.Name, "/layer.tar") {
			// Replace layer with an empty tar archive so decompression succeeds
			// while its uncompressed SHA-256 mismatches config RootFS.DiffIDs.
			var emptyTar bytes.Buffer
			etw := tar.NewWriter(&emptyTar)
			_ = etw.Close()
			data = emptyTar.Bytes()
		}
		cp := *hdr
		cp.Size = int64(len(data))
		if err := tw.WriteHeader(&cp); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
}

func writeSingleEntryTar(t *testing.T, dstTar, entryName string, body []byte) {
	t.Helper()
	f, err := os.Create(dstTar)
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(f)
	if err := tw.WriteHeader(&tar.Header{
		Name:     entryName,
		Typeflag: tar.TypeReg,
		Mode:     0o644,
		Size:     int64(len(body)),
		Format:   tar.FormatPAX,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func writeTarZstFromDir(t *testing.T, srcDir, dstFile string) {
	t.Helper()
	f, err := os.Create(dstFile)
	if err != nil {
		t.Fatal(err)
	}
	zw, err := zstd.NewWriter(f, zstd.WithEncoderConcurrency(1))
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	tw := tar.NewWriter(zw)
	if err := filepath.WalkDir(srcDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p == srcDir {
			return nil
		}
		rel, err := filepath.Rel(srcDir, p)
		if err != nil {
			return err
		}
		slashRel := filepath.ToSlash(rel)
		if d.IsDir() {
			return tw.WriteHeader(&tar.Header{
				Name:     slashRel + "/",
				Typeflag: tar.TypeDir,
				Mode:     0o755,
				Format:   tar.FormatPAX,
			})
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := tw.WriteHeader(&tar.Header{
			Name:     slashRel,
			Typeflag: tar.TypeReg,
			Mode:     0o644,
			Size:     int64(len(raw)),
			Format:   tar.FormatPAX,
		}); err != nil {
			return err
		}
		_, err = tw.Write(raw)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

type cancelAfterBytesReader struct {
	r         io.Reader
	cancel    context.CancelFunc
	threshold int64
	read      int64
	canceled  bool
}

func (c *cancelAfterBytesReader) Read(p []byte) (int, error) {
	if c.canceled {
		return 0, errors.New("underlying stream read continued after context cancellation")
	}
	if len(p) > 256 {
		p = p[:256]
	}
	n, err := c.r.Read(p)
	c.read += int64(n)
	if c.read >= c.threshold {
		c.canceled = true
		c.cancel()
	}
	return n, err
}

func TestArchiveExtractionStreamByteBudgetAndCancellation(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-archive-bounds"))
	ctx := context.Background()

	// 1. Positive exact-boundary control vs 1-byte-over stream limit refusal.
	var exactTar bytes.Buffer
	tw := tar.NewWriter(&exactTar)
	payload := []byte("hello")
	if err := tw.WriteHeader(&tar.Header{
		Name:     "hello.txt",
		Typeflag: tar.TypeReg,
		Mode:     0o644,
		Size:     int64(len(payload)),
		Format:   tar.FormatUSTAR,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	exactLen := int64(exactTar.Len())

	okDir := filepath.Join(scratch, "exact-ok")
	if err := os.MkdirAll(okDir, 0o755); err != nil {
		t.Fatal(err)
	}
	okRoot, err := os.OpenRoot(okDir)
	if err != nil {
		t.Fatal(err)
	}
	defer okRoot.Close()
	if err := store.ExtractBoundedArchiveStream(ctx, bytes.NewReader(exactTar.Bytes()), okRoot, int64(len(payload)), exactLen-int64(len(payload))); err != nil {
		t.Fatalf("exact stream byte budget failed unexpectedly: %v", err)
	}

	overDir := filepath.Join(scratch, "over-by-one")
	if err := os.MkdirAll(overDir, 0o755); err != nil {
		t.Fatal(err)
	}
	overRoot, err := os.OpenRoot(overDir)
	if err != nil {
		t.Fatal(err)
	}
	defer overRoot.Close()
	var overAE *ArtifactError
	if err := store.ExtractBoundedArchiveStream(ctx, bytes.NewReader(exactTar.Bytes()), overRoot, int64(len(payload)), exactLen-int64(len(payload))-1); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &overAE) || overAE.Kind != ArtifactSizeLimit || overAE.Limit != exactLen-1 {
		t.Fatalf("1-byte-under stream budget = %v (%+v), want ArtifactSizeLimit(%d)", err, overAE, exactLen-1)
	}

	// 2. Zstd-compressed PAX 'x' extended-header bomb inside tar.Reader.Next() is bounded
	//    before writing any files.
	var paxBomb bytes.Buffer
	zw, err := zstd.NewWriter(&paxBomb, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	ptw := tar.NewWriter(zw)
	if err := ptw.WriteHeader(&tar.Header{
		Name:       "entry.txt",
		Typeflag:   tar.TypeReg,
		Mode:       0o644,
		Size:       2,
		Format:     tar.FormatPAX,
		PAXRecords: map[string]string{"OCIFS.comment": strings.Repeat("a", 32<<10)},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := ptw.Write([]byte("ok")); err != nil {
		t.Fatal(err)
	}
	if err := ptw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}

	paxDir := filepath.Join(scratch, "pax-bomb")
	if err := os.MkdirAll(paxDir, 0o755); err != nil {
		t.Fatal(err)
	}
	paxRoot, err := os.OpenRoot(paxDir)
	if err != nil {
		t.Fatal(err)
	}
	defer paxRoot.Close()
	var paxAE *ArtifactError
	if err := store.ExtractBoundedArchiveStream(ctx, bytes.NewReader(paxBomb.Bytes()), paxRoot, 4096, 4096); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &paxAE) || paxAE.Kind != ArtifactSizeLimit || paxAE.Limit != 8192 {
		t.Fatalf("PAX header bomb = %v (%+v), want ArtifactSizeLimit(8192)", err, paxAE)
	}
	if entries, err := os.ReadDir(paxDir); err != nil || len(entries) != 0 {
		t.Fatalf("PAX header bomb extracted unexpected files: %v (%v)", entries, err)
	}

	// 3. Prompt ctx cancellation mid-stream (both mid-PAX header inside Next() and mid-file io.Copy).
	var largeTar bytes.Buffer
	ltw := tar.NewWriter(&largeTar)
	bigPayload := bytes.Repeat([]byte("x"), 64<<10)
	if err := ltw.WriteHeader(&tar.Header{
		Name:     "big.bin",
		Typeflag: tar.TypeReg,
		Mode:     0o644,
		Size:     int64(len(bigPayload)),
		Format:   tar.FormatPAX,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := ltw.Write(bigPayload); err != nil {
		t.Fatal(err)
	}
	if err := ltw.Close(); err != nil {
		t.Fatal(err)
	}

	cancelDir := filepath.Join(scratch, "cancel-mid-copy")
	if err := os.MkdirAll(cancelDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cancelRoot, err := os.OpenRoot(cancelDir)
	if err != nil {
		t.Fatal(err)
	}
	defer cancelRoot.Close()
	cctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cr := &cancelAfterBytesReader{
		r:         bytes.NewReader(largeTar.Bytes()),
		cancel:    cancel,
		threshold: 2048,
	}
	if err := store.ExtractBoundedArchiveStream(cctx, cr, cancelRoot, 1<<20, 1<<20); !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-copy cancellation = %v, want context.Canceled", err)
	}
	if fi, err := os.Stat(filepath.Join(cancelDir, "big.bin")); err == nil && fi.Size() >= int64(len(bigPayload)) {
		t.Fatalf("mid-copy cancellation wrote full %d bytes instead of stopping early", fi.Size())
	}

	// Mid-PAX header cancellation inside tar.Reader.Next() before any entry is returned.
	var paxCancelTar bytes.Buffer
	pctw := tar.NewWriter(&paxCancelTar)
	if err := pctw.WriteHeader(&tar.Header{
		Name:       "after-pax.txt",
		Typeflag:   tar.TypeReg,
		Mode:       0o644,
		Size:       2,
		Format:     tar.FormatPAX,
		PAXRecords: map[string]string{"OCIFS.large": strings.Repeat("p", 32<<10)},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := pctw.Write([]byte("ok")); err != nil {
		t.Fatal(err)
	}
	if err := pctw.Close(); err != nil {
		t.Fatal(err)
	}

	paxCancelDir := filepath.Join(scratch, "cancel-mid-pax")
	if err := os.MkdirAll(paxCancelDir, 0o755); err != nil {
		t.Fatal(err)
	}
	paxCancelRoot, err := os.OpenRoot(paxCancelDir)
	if err != nil {
		t.Fatal(err)
	}
	defer paxCancelRoot.Close()
	pctx, pcancel := context.WithCancel(context.Background())
	defer pcancel()
	pcr := &cancelAfterBytesReader{
		r:         bytes.NewReader(paxCancelTar.Bytes()),
		cancel:    pcancel,
		threshold: 2048,
	}
	if err := store.ExtractBoundedArchiveStream(pctx, pcr, paxCancelRoot, 1<<20, 1<<20); !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-PAX header cancellation = %v, want context.Canceled", err)
	}
}

func TestStoreIndexNormalizesAttestationsConfigVariantAndSingleManifest(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-index-norm"))
	ctx := context.Background()

	// Construct an arm64/v8 image with OSVersion="6.1" in ConfigFile, then publish a
	// multi-entry index that (1) omits Variant and OSVersion on the arm64 descriptor and
	// (2) lists an unknown/unknown BuildKit attestation descriptor whose blob is NEVER uploaded.
	baseArm := testPlatformImage(t, v1.Platform{OS: "linux", Architecture: "arm64"}, "bin/hello", "arm64-v8-payload")
	armCF, err := baseArm.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	armCF = armCF.DeepCopy()
	armCF.Variant = "v8"
	armCF.OSVersion = "6.1"
	armImg, err := mutate.ConfigFile(baseArm, armCF)
	if err != nil {
		t.Fatal(err)
	}

	repo, err := name.NewRepository(u.Host + "/team/attested")
	if err != nil {
		t.Fatal(err)
	}
	armDigest, err := armImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(repo.Digest(armDigest.String()), armImg); err != nil {
		t.Fatal(err)
	}
	armRawMan, err := armImg.RawManifest()
	if err != nil {
		t.Fatal(err)
	}
	armMT, err := armImg.MediaType()
	if err != nil {
		t.Fatal(err)
	}

	attImg := testPlatformImage(t, v1.Platform{OS: "unknown", Architecture: "unknown"}, "intoto.jsonl", `{"_type":"https://in-toto.io/Statement/v0.1"}`)
	attDigest, err := attImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(repo.Digest(attDigest.String()), attImg); err != nil {
		t.Fatal(err)
	}
	attRawMan, err := attImg.RawManifest()
	if err != nil {
		t.Fatal(err)
	}
	attMT, err := attImg.MediaType()
	if err != nil {
		t.Fatal(err)
	}

	rawIdx, err := json.Marshal(v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{
			{
				MediaType: armMT,
				Size:      int64(len(armRawMan)),
				Digest:    armDigest,
				Platform:  &v1.Platform{OS: "linux", Architecture: "arm64"},
			},
			{
				MediaType: attMT,
				Size:      int64(len(attRawMan)),
				Digest:    attDigest,
				Platform:  &v1.Platform{OS: "unknown", Architecture: "unknown"},
				Annotations: map[string]string{
					"vnd.docker.reference.type":   "attestation-manifest",
					"vnd.docker.reference.digest": armDigest.String(),
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rawIdxHash := sha256HashOf(rawIdx)
	if err := remote.Put(repo.Tag("v1"), &rawTestManifest{
		raw:  rawIdx,
		desc: v1.Descriptor{MediaType: types.OCIImageIndex, Size: int64(len(rawIdx)), Digest: rawIdxHash},
	}); err != nil {
		t.Fatal(err)
	}

	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "store")),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "arm64"}),
		WithGetenv(func(string) string { return "" }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()

	resolved, err := ofs.Resolve(ctx, u.Host+"/team/attested:v1")
	if err != nil {
		t.Fatal(err)
	}
	if resolved.Digest != oci.FromV1Hash(rawIdxHash) {
		t.Fatalf("resolved.Digest = %s, want %s", resolved.Digest, rawIdxHash)
	}
	pulledImg, err := ofs.Pull(ctx, u.Host+"/team/attested:v1")
	if err != nil {
		t.Fatal(err)
	}
	if pulledImg.Digest() != oci.FromV1Hash(armDigest) {
		t.Fatalf("pulledImg.Digest() = %s, want %s", pulledImg.Digest(), armDigest)
	}
	if _, statErr := os.Stat(filepath.Join(scratch, "store", "oci", "blobs", "sha256", attDigest.Hex)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected unknown/unknown attestation blob to remain unfetched in store, got stat err: %v", statErr)
	}

	// (a) ofs.Index on the store index skips the unfetched unknown/unknown attestation
	//     and normalizes Variant="v8" + OSVersion="6.1" into the reconstructed IndexManifest!
	exportedIdx, err := ofs.Index(ctx, resolved.Digest)
	if err != nil {
		t.Fatalf("ofs.Index(store index with attestation) failed: %v", err)
	}
	wantArmPlat := Platform{OS: "linux", Architecture: "arm64", Variant: "v8", OSVersion: "6.1"}
	if len(exportedIdx.Platforms()) != 1 || exportedIdx.Platforms()[0].Platform != wantArmPlat || !slices.Equal(exportedIdx.Manifests(), exportedIdx.Platforms()) {
		t.Fatalf("exportedIdx Platforms=%+v Manifests=%+v, want [%+v]", exportedIdx.Platforms(), exportedIdx.Manifests(), wantArmPlat)
	}

	// Usable directly as BaseSource{Index: exportedIdx} for linux/arm64/v8!
	derivedFromIdx, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "arm64", Variant: "v8"}: {Base: BaseSource{Index: exportedIdx}},
		},
	})
	if err != nil {
		t.Fatalf("BuildIndex over normalized store Index failed: %v", err)
	}
	if len(derivedFromIdx.Platforms()) != 1 || derivedFromIdx.Platforms()[0].Platform != wantArmPlat || !slices.Equal(derivedFromIdx.Manifests(), derivedFromIdx.Platforms()) {
		t.Fatalf("derivedFromIdx Platforms=%+v Manifests=%+v, want [%+v]", derivedFromIdx.Platforms(), derivedFromIdx.Manifests(), wantArmPlat)
	}
	derivedCF, err := derivedFromIdx.ConfigFile(derivedFromIdx.Platforms()[0].Digest)
	if err != nil {
		t.Fatal(err)
	}
	if derivedCF.Variant != "v8" || derivedCF.OSVersion != "6.1" {
		t.Fatalf("derived Variant/OSVersion = %q/%q, want v8/6.1", derivedCF.Variant, derivedCF.OSVersion)
	}

	// Usable directly with WriteLayout -> strict ReadLayout!
	layoutA := filepath.Join(scratch, "layout-from-attested-index")
	if err := exportedIdx.WriteLayout(layoutA); err != nil {
		t.Fatalf("exportedIdx.WriteLayout failed: %v", err)
	}
	strictReadA, err := ReadLayout(ctx, layoutA)
	if err != nil {
		t.Fatalf("strict ReadLayout on normalized store Index layout failed: %v", err)
	}
	if strictReadA.Digest() != exportedIdx.Digest() || !slices.Equal(strictReadA.Platforms(), exportedIdx.Platforms()) || !slices.Equal(strictReadA.Manifests(), exportedIdx.Manifests()) {
		t.Fatalf("strictReadA = (%s, %+v, %+v), want (%s, %+v, %+v)", strictReadA.Digest(), strictReadA.Platforms(), strictReadA.Manifests(), exportedIdx.Digest(), exportedIdx.Platforms(), exportedIdx.Manifests())
	}

	// Usable directly with Registry.Push!
	if _, err := ofs.Registry().Push(ctx, u.Host+"/team/republished:from-index", exportedIdx); err != nil {
		t.Fatalf("Registry.Push(exportedIdx) failed: %v", err)
	}

	// (b) Single-manifest ofs.Index(ctx, armDigest) wraps the manifest in a 1-entry Index
	//     carrying its ConfigFile platform (linux/arm64/v8, OSVersion 6.1).
	armDocDigest := oci.FromV1Hash(armDigest)
	singleIdx, err := ofs.Index(ctx, armDocDigest)
	if err != nil {
		t.Fatalf("ofs.Index(single manifest) failed: %v", err)
	}
	if len(singleIdx.Platforms()) != 1 || singleIdx.Platforms()[0].Platform != wantArmPlat || singleIdx.Platforms()[0].Digest != armDocDigest || !slices.Equal(singleIdx.Manifests(), singleIdx.Platforms()) {
		t.Fatalf("singleIdx Platforms=%+v Manifests=%+v, want [%+v %s]", singleIdx.Platforms(), singleIdx.Manifests(), wantArmPlat, armDocDigest)
	}
	if _, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "arm64", Variant: "v8"}: {Base: BaseSource{Index: singleIdx}},
		},
	}); err != nil {
		t.Fatalf("BuildIndex over single-manifest ofs.Index failed: %v", err)
	}
	layoutB := filepath.Join(scratch, "layout-from-single-manifest")
	if err := singleIdx.WriteLayout(layoutB); err != nil {
		t.Fatalf("singleIdx.WriteLayout failed: %v", err)
	}
	if _, err := ReadLayout(ctx, layoutB); err != nil {
		t.Fatalf("ReadLayout(singleIdx layout) failed: %v", err)
	}
	if _, err := ofs.Registry().Push(ctx, u.Host+"/team/republished:from-single", singleIdx); err != nil {
		t.Fatalf("Registry.Push(singleIdx) failed: %v", err)
	}
}

func TestLoadAndIndexSkipEmptyObjectPlatformUnknownAttestationsAndLoadIndexValidatesTokens(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-empty-plat-att"))
	ctx := context.Background()

	treeAmd := filepath.Join(scratch, "amd")
	treeArm := filepath.Join(scratch, "arm")
	writeTree(t, treeAmd, map[string]string{"bin/app": "amd64-ok"}, 0o644, time.Unix(0, 0))
	writeTree(t, treeArm, map[string]string{"bin/app": "arm64v8-ok"}, 0o644, time.Unix(0, 0))

	built, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}:                {Layers: []LayerSource{{Dir: treeAmd}}},
			{OS: "linux", Architecture: "arm64", Variant: "v8"}: {Layers: []LayerSource{{Dir: treeArm}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Layout directory containing:
	//    - linux/amd64 with explicit descriptor platform
	//    - linux/arm64/v8 with `"platform": {}` (filled from child ConfigFile)
	//    - TWO attestation descriptors carrying `"platform": {}` and child config
	//      `{"os":"unknown","architecture":"unknown"}` (including an in-toto raw JSONL
	//      layer with empty rootfs.diff_ids).
	layoutDir := filepath.Join(scratch, "layout-with-empty-plat-attestations")
	if err := built.WriteLayout(layoutDir); err != nil {
		t.Fatal(err)
	}

	writeAttestationBlob := func(payload string, withTarDiffID bool) v1.Descriptor {
		t.Helper()
		if withTarDiffID {
			attImg := testPlatformImage(t, v1.Platform{OS: "unknown", Architecture: "unknown"}, "att.json", payload)
			layers, err := attImg.Layers()
			if err != nil || len(layers) != 1 {
				t.Fatalf("attImg.Layers() = %d (%v)", len(layers), err)
			}
			rc, err := layers[0].Compressed()
			if err != nil {
				t.Fatal(err)
			}
			compRaw, err := io.ReadAll(rc)
			_ = rc.Close()
			if err != nil {
				t.Fatal(err)
			}
			ld, _ := layers[0].Digest()
			if err := os.WriteFile(filepath.Join(layoutDir, "blobs", "sha256", ld.Hex), compRaw, 0o644); err != nil {
				t.Fatal(err)
			}
			rawCfg, err := attImg.RawConfigFile()
			if err != nil {
				t.Fatal(err)
			}
			cd := sha256HashOf(rawCfg)
			if err := os.WriteFile(filepath.Join(layoutDir, "blobs", "sha256", cd.Hex), rawCfg, 0o644); err != nil {
				t.Fatal(err)
			}
			rawMan, err := attImg.RawManifest()
			if err != nil {
				t.Fatal(err)
			}
			attMT, err := attImg.MediaType()
			if err != nil {
				t.Fatal(err)
			}
			md := sha256HashOf(rawMan)
			if err := os.WriteFile(filepath.Join(layoutDir, "blobs", "sha256", md.Hex), rawMan, 0o644); err != nil {
				t.Fatal(err)
			}
			return v1.Descriptor{
				MediaType: attMT,
				Size:      int64(len(rawMan)),
				Digest:    md,
				Platform:  &v1.Platform{},
			}
		}

		// Real BuildKit in-toto attestation shape: raw JSONL layer + unknown/unknown config with empty diff_ids.
		stmtBytes := []byte(payload)
		stmtHash := sha256HashOf(stmtBytes)
		if err := os.WriteFile(filepath.Join(layoutDir, "blobs", "sha256", stmtHash.Hex), stmtBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		cfgBytes := []byte(`{"architecture":"unknown","os":"unknown","rootfs":{"type":"layers","diff_ids":[]}}`)
		cfgHash := sha256HashOf(cfgBytes)
		if err := os.WriteFile(filepath.Join(layoutDir, "blobs", "sha256", cfgHash.Hex), cfgBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		manBytes, err := json.Marshal(v1.Manifest{
			SchemaVersion: 2,
			MediaType:     types.OCIManifestSchema1,
			Config:        v1.Descriptor{MediaType: types.OCIConfigJSON, Size: int64(len(cfgBytes)), Digest: cfgHash},
			Layers:        []v1.Descriptor{{MediaType: "application/vnd.in-toto+json", Size: int64(len(stmtBytes)), Digest: stmtHash}},
		})
		if err != nil {
			t.Fatal(err)
		}
		manHash := sha256HashOf(manBytes)
		if err := os.WriteFile(filepath.Join(layoutDir, "blobs", "sha256", manHash.Hex), manBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		return v1.Descriptor{
			MediaType: types.OCIManifestSchema1,
			Size:      int64(len(manBytes)),
			Digest:    manHash,
			Platform:  &v1.Platform{},
		}
	}

	attDesc1 := writeAttestationBlob(`{"_type":"https://in-toto.io/Statement/v0.1","predicateType":"https://slsa.dev/provenance/v0.2"}`, false)
	attDesc2 := writeAttestationBlob(`{"_type":"https://in-toto.io/Statement/v0.1","predicateType":"https://spdx.dev/Document"}`, true)

	origIdxRaw, err := os.ReadFile(filepath.Join(layoutDir, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	var idxMan v1.IndexManifest
	if err := json.Unmarshal(origIdxRaw, &idxMan); err != nil {
		t.Fatal(err)
	}
	idxMan.Manifests[1].Platform = &v1.Platform{}
	idxMan.Manifests = append(idxMan.Manifests, attDesc1, attDesc2)
	patchedIdxRaw, err := json.Marshal(idxMan)
	if err != nil {
		t.Fatal(err)
	}
	patchedIdxRaw = bytes.ReplaceAll(patchedIdxRaw, []byte(`"platform":{"architecture":"","os":""}`), []byte(`"platform":{}`))
	if !bytes.Contains(patchedIdxRaw, []byte(`"platform":{}`)) {
		t.Fatalf("expected serialized index.json to carry \"platform\":{}, got %s", patchedIdxRaw)
	}
	if err := os.WriteFile(filepath.Join(layoutDir, "index.json"), patchedIdxRaw, 0o644); err != nil {
		t.Fatal(err)
	}

	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "store")),
		WithPullPolicy(PullNever),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
		WithTransport(failOnDialTransport{t: t}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()

	loadedDigest, loadedPlats, err := ofs.Load(ctx, layoutDir)
	if err != nil {
		t.Fatalf("ofs.Load with two \"platform\":{} unknown/unknown attestations failed: %v", err)
	}
	if len(loadedPlats) != 2 ||
		loadedPlats[0].OS != "linux" || loadedPlats[0].Architecture != "amd64" ||
		loadedPlats[1].OS != "linux" || loadedPlats[1].Architecture != "arm64" || loadedPlats[1].Variant != "v8" {
		t.Fatalf("loadedPlats = %+v, want strictly [linux/amd64 linux/arm64/v8]", loadedPlats)
	}
	pulled, err := ofs.Pull(ctx, LocalRef(loadedDigest))
	if err != nil {
		t.Fatalf("Pull after Load failed: %v", err)
	}
	expDir, err := pulled.ExportVerified(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(expDir, "bin", "app")); err != nil || string(got) != "amd64-ok" {
		t.Fatalf("exported bin/app = %q (%v), want amd64-ok", got, err)
	}

	// Paired controls: non-empty partial descriptor platforms (`{"variant":"v8"}`,
	// `{"os.version":"99.9"}`, `{"os.features":["win32k"]}`, and `{"features":["sse4"]}`
	// with empty os/arch) MUST NOT be treated as empty and must fail closed in both
	// Load and ReadLayout (whether paired with a linux/amd64 child or an unknown/unknown attestation).
	for i, partialPl := range []*v1.Platform{
		{Variant: "v8"},
		{OSVersion: "99.9"},
		{OSFeatures: []string{"win32k"}},
		{Features: []string{"sse4"}},
	} {
		for _, targetIdx := range []int{0, 2} {
			badPartialDir := filepath.Join(scratch, "bad-partial-platform-"+string(rune('a'+i))+"-"+string(rune('0'+targetIdx)))
			copyDirForTest(t, layoutDir, badPartialDir)
			badPartialIM := idxMan.DeepCopy()
			badPartialIM.Manifests[targetIdx].Platform = partialPl.DeepCopy()
			badPartialRaw, err := json.Marshal(badPartialIM)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(badPartialDir, "index.json"), badPartialRaw, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, _, err := ofs.Load(ctx, badPartialDir); err == nil {
				t.Fatalf("ofs.Load accepted partial descriptor platform %+v on manifest %d", partialPl, targetIdx)
			}
			if _, err := ReadLayout(ctx, badPartialDir); err == nil {
				t.Fatalf("ReadLayout accepted partial descriptor platform %+v on manifest %d", partialPl, targetIdx)
			}
		}
	}

	// 2. LoadIndex (both OCIFS.LoadIndex and Store.LoadIndex) validates OS, Architecture,
	//    and optional Variant tokens before ingesting into localimages.
	st, _, _ := ofs.MountState(store.Internal{})
	for _, tc := range []struct {
		name string
		os   string
		arch string
		vari string
	}{
		{name: "uppercase-os", os: "LINUX", arch: "amd64", vari: ""},
		{name: "uppercase-arch", os: "linux", arch: "AMD64", vari: ""},
		{name: "uppercase-variant", os: "linux", arch: "arm64", vari: "V8"},
		{name: "slash-variant", os: "linux", arch: "arm64", vari: "v8/extra"},
	} {
		baseImg := testPlatformImage(t, v1.Platform{OS: "linux", Architecture: "arm64"}, "bin/x", "ok")
		cf, err := baseImg.ConfigFile()
		if err != nil {
			t.Fatal(err)
		}
		cf = cf.DeepCopy()
		cf.OS = tc.os
		cf.Architecture = tc.arch
		cf.Variant = tc.vari
		badChild, err := mutate.ConfigFile(baseImg, cf)
		if err != nil {
			t.Fatal(err)
		}
		badChildDig, err := badChild.Digest()
		if err != nil {
			t.Fatal(err)
		}
		pCopy := v1.Platform{OS: tc.os, Architecture: tc.arch, Variant: tc.vari}
		badII := mutate.AppendManifests(
			mutate.IndexMediaType(v1.ImageIndex(empty.Index), types.OCIImageIndex),
			mutate.IndexAddendum{
				Add:        badChild,
				Descriptor: v1.Descriptor{Platform: &pCopy},
			},
		)
		badTopDig, err := badII.Digest()
		if err != nil {
			t.Fatal(err)
		}
		badWrapped := &Index{
			idx:    badII,
			digest: oci.FromV1Hash(badTopDig),
			platforms: []PlatformImage{{
				Platform: Platform{OS: tc.os, Architecture: tc.arch, Variant: tc.vari},
				Digest:   oci.FromV1Hash(badChildDig),
			}},
		}
		if _, err := ofs.LoadIndex(ctx, badWrapped); err == nil {
			t.Fatalf("%s: ofs.LoadIndex succeeded unexpectedly", tc.name)
		}
		if _, err := st.LoadIndex(ctx, badII); err == nil {
			t.Fatalf("%s: st.LoadIndex succeeded unexpectedly", tc.name)
		}
		if _, err := ofs.Index(ctx, oci.FromV1Hash(badTopDig)); err == nil {
			t.Fatalf("%s: invalid index was ingested into localimages", tc.name)
		}
	}

	// Also verify OCIFS.LoadIndex rejects corrupted PlatformImage tokens on *Index
	// even if the underlying ImageIndex were valid.
	corruptMetaIdx := &Index{
		idx:    built.imageIndex(),
		digest: built.Digest(),
		platforms: []PlatformImage{{
			Platform: Platform{OS: "linux", Architecture: "amd64", Variant: "V8"},
			Digest:   built.Platforms()[0].Digest,
		}},
	}
	if _, err := ofs.LoadIndex(ctx, corruptMetaIdx); err == nil {
		t.Fatal("ofs.LoadIndex accepted corrupt PlatformImage.Variant \"V8\"")
	}
}

type openTrackingLayer struct {
	v1.Layer
	opened *bool
}

func (l openTrackingLayer) Compressed() (io.ReadCloser, error) {
	if l.opened != nil {
		*l.opened = true
	}
	return l.Layer.Compressed()
}

type openTrackingImage struct {
	v1.Image
	opened *bool
}

func (img openTrackingImage) Layers() ([]v1.Layer, error) {
	ls, err := img.Image.Layers()
	if err != nil {
		return nil, err
	}
	out := make([]v1.Layer, len(ls))
	for i, l := range ls {
		out[i] = openTrackingLayer{Layer: l, opened: img.opened}
	}
	return out, nil
}

func TestWriteLayoutAndLoadIndexRejectNegativeDescriptorSizes(t *testing.T) {
	ctx := context.Background()
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-neg-desc-size"))

	tree := filepath.Join(scratch, "tree")
	writeTree(t, tree, map[string]string{"bin/app": "size-check-payload"}, 0o644, time.Unix(0, 0))
	validBuilt, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: tree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Pre-populate a clean store with validBuilt so layer blobs ALREADY exist on disk in oci/blobs,
	// exercising both pre-lease validation in LoadIndex and existing-blob size checks.
	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "store")),
		WithPullPolicy(PullNever),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
		WithTransport(failOnDialTransport{t: t}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()

	if _, err := ofs.LoadIndex(ctx, validBuilt); err != nil {
		t.Fatalf("valid LoadIndex failed: %v", err)
	}
	validChildDig := validBuilt.Platforms()[0].Digest
	validChild, err := validBuilt.imageIndex().Image(oci.ToV1Hash(validChildDig))
	if err != nil {
		t.Fatal(err)
	}
	st, _, _ := ofs.MountState(store.Internal{})

	makeTamperedIndex := func(name string, mutateChild func(*v1.Manifest), overrideDescSize *int64) *Index {
		t.Helper()
		child := tamperedManifestImage{
			Image:          validChild,
			mutateManifest: mutateChild,
		}
		cd, err := child.Digest()
		if err != nil {
			t.Fatal(err)
		}
		csz, err := child.Size()
		if err != nil {
			t.Fatal(err)
		}
		if overrideDescSize != nil {
			csz = *overrideDescSize
		}
		im := &v1.IndexManifest{
			SchemaVersion: 2,
			MediaType:     types.OCIImageIndex,
			Manifests: []v1.Descriptor{{
				MediaType: types.OCIManifestSchema1,
				Size:      csz,
				Digest:    cd,
				Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
			}},
		}
		ii := staticIndex{
			im:     im,
			images: map[v1.Hash]v1.Image{cd: child},
		}
		topDig, err := ii.Digest()
		if err != nil {
			t.Fatal(err)
		}
		return &Index{
			idx:    ii,
			digest: oci.FromV1Hash(topDig),
			platforms: []PlatformImage{{
				Platform: Platform{OS: "linux", Architecture: "amd64"},
				Digest:   oci.FromV1Hash(cd),
			}},
		}
	}

	negOne := int64(-1)
	cases := []struct {
		name string
		idx  *Index
	}{
		{
			name: "negative-child-manifest-size",
			idx:  makeTamperedIndex("neg-child", nil, &negOne),
		},
		{
			name: "negative-config-descriptor-size",
			idx:  makeTamperedIndex("neg-cfg", func(m *v1.Manifest) { m.Config.Size = -1 }, nil),
		},
		{
			name: "negative-layer-descriptor-size",
			idx:  makeTamperedIndex("neg-layer", func(m *v1.Manifest) { m.Layers[0].Size = -1 }, nil),
		},
		{
			name: "index-media-type-on-layer-descriptor",
			idx:  makeTamperedIndex("idx-layer", func(m *v1.Manifest) { m.Layers[0].MediaType = types.OCIImageIndex }, nil),
		},
	}

	// Hold the ingest lease while invoking Store.LoadIndex with a short deadline to prove
	// negative sizes and index layer mediaTypes are rejected in the pre-lease validation loop.
	heldLease, err := st.AcquireIngestLease(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.ReleaseIngestLease(ctx, heldLease) }()

	for _, tc := range cases {
		outDir := filepath.Join(scratch, "out-"+tc.name)
		if err := tc.idx.WriteLayout(outDir); err == nil {
			t.Fatalf("%s: WriteLayout accepted invalid descriptor", tc.name)
		}
		if _, statErr := os.Lstat(outDir); !errors.Is(statErr, fs.ErrNotExist) {
			t.Fatalf("%s: failed WriteLayout left target directory %s behind", tc.name, outDir)
		}
		shortCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		_, loadErr := ofs.LoadIndex(shortCtx, tc.idx)
		cancel()
		if loadErr == nil {
			t.Fatalf("%s: ofs.LoadIndex succeeded unexpectedly", tc.name)
		}
		if errors.Is(loadErr, context.DeadlineExceeded) {
			t.Fatalf("%s: LoadIndex blocked on ingest lease instead of failing pre-lease: %v", tc.name, loadErr)
		}
	}
	if err := st.ReleaseIngestLease(ctx, heldLease); err != nil {
		t.Fatal(err)
	}
	heldLease = nil
	for _, tc := range cases {
		if _, err := ofs.Index(ctx, tc.idx.Digest()); err == nil {
			t.Fatalf("%s: invalid index was ingested into store", tc.name)
		}
	}

	// Direct writeLayoutFile negative-size refusal before opening/creating target file.
	unopenedPath := filepath.Join(scratch, "must-not-be-created")
	var negLayoutAE *ArtifactError
	if err := writeLayoutFile(unopenedPath, "oci-layout", strings.NewReader("abc"), ArtifactInvalidIndex, nil, -1); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &negLayoutAE) || negLayoutAE.Kind != ArtifactSizeMismatch || negLayoutAE.Path != "oci-layout" {
		t.Fatalf("writeLayoutFile(-1) = %v (%+v), want ArtifactSizeMismatch(oci-layout)", err, negLayoutAE)
	}
	if _, statErr := os.Lstat(unopenedPath); !errors.Is(statErr, fs.ErrNotExist) {
		t.Fatalf("writeLayoutFile created %s despite negative wantSize", unopenedPath)
	}

	// WriteLayout writeBlob rejects negative layer descriptor size before opening the layer stream.
	layerOpened := false
	negStreamChild := tamperedManifestImage{
		Image:          openTrackingImage{Image: validChild, opened: &layerOpened},
		mutateManifest: func(m *v1.Manifest) { m.Layers[0].Size = -1 },
	}
	nsDig, _ := negStreamChild.Digest()
	nsSize, _ := negStreamChild.Size()
	nsII := staticIndex{
		im: &v1.IndexManifest{
			SchemaVersion: 2,
			MediaType:     types.OCIImageIndex,
			Manifests: []v1.Descriptor{{
				MediaType: types.OCIManifestSchema1,
				Size:      nsSize,
				Digest:    nsDig,
				Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
			}},
		},
		images: map[v1.Hash]v1.Image{nsDig: negStreamChild},
	}
	nsTopDig, _ := nsII.Digest()
	nsIdx := &Index{idx: nsII, digest: oci.FromV1Hash(nsTopDig)}
	if err := nsIdx.WriteLayout(filepath.Join(scratch, "out-unopened-neg-layer")); err == nil {
		t.Fatal("WriteLayout accepted negative layer size")
	}
	if layerOpened {
		t.Fatal("WriteLayout opened layer stream despite negative descriptor size")
	}
}

func TestLoadArchiveStagesInWorkDirWithoutAmbientTempDir(t *testing.T) {
	ctx := context.Background()
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-load-workdir-staging"))

	tree := filepath.Join(scratch, "tree")
	writeTree(t, tree, map[string]string{"bin/app": "workdir-staged-payload"}, 0o644, time.Unix(0, 0))
	built, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: tree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	layoutDir := filepath.Join(scratch, "src-layout")
	if err := built.WriteLayout(layoutDir); err != nil {
		t.Fatal(err)
	}
	tarGzPath := filepath.Join(scratch, "layout.tar.gz")
	writeTarGzFromDir(t, layoutDir, tarGzPath)
	corruptPath := filepath.Join(scratch, "corrupt.tar.gz")
	if err := os.WriteFile(corruptPath, []byte{0x1f, 0x8b, 0x08, 0x00, 0xff}, 0o644); err != nil {
		t.Fatal(err)
	}

	// Poison ambient TMPDIR/TMP/TEMP to a non-existent path so any ambient os.MkdirTemp("", ...) fails immediately.
	missingTmp := filepath.Join(scratch, "nonexistent-ambient-tmp", "sub")
	t.Setenv("TMPDIR", missingTmp)
	t.Setenv("TMP", missingTmp)
	t.Setenv("TEMP", missingTmp)

	storeDir := filepath.Join(scratch, "store")
	ofs, err := New(
		WithWorkDir(storeDir),
		WithPullPolicy(PullNever),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
		WithTransport(failOnDialTransport{t: t}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()

	// Failed archive load must clean up its .load-* staging directory and op lock file.
	if _, _, err := ofs.Load(ctx, corruptPath); err == nil {
		t.Fatal("expected corrupt archive Load to fail")
	}
	assertNoLoadStagingResidue := func(phase string) {
		t.Helper()
		entries, err := os.ReadDir(filepath.Join(storeDir, "oci"))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".load-") {
				t.Fatalf("%s Load leaked staging directory %s in store/oci", phase, e.Name())
			}
		}
		lockEntries, err := os.ReadDir(filepath.Join(storeDir, "locks"))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range lockEntries {
			if strings.HasPrefix(e.Name(), "op-load-") {
				t.Fatalf("%s Load leaked op lock file %s in store/locks", phase, e.Name())
			}
		}
	}
	assertNoLoadStagingResidue("failed")

	// Valid archive load succeeds purely within storeDir without consulting ambient TMPDIR/TMP/TEMP.
	gotDigest, gotPlats, err := ofs.Load(ctx, tarGzPath)
	if err != nil {
		t.Fatalf("Load with poisoned ambient TMPDIR failed: %v", err)
	}
	if gotDigest != built.Digest() || len(gotPlats) != 1 {
		t.Fatalf("Load = (%s, %v), want (%s, 1 platform)", gotDigest, gotPlats, built.Digest())
	}
	assertNoLoadStagingResidue("successful")
	if _, err := ofs.Pull(ctx, LocalRef(gotDigest)); err != nil {
		t.Fatalf("offline Pull(LocalRef) after archive Load failed: %v", err)
	}
}

type faultyCompressedLayer struct {
	v1.Layer
	openErr error
	readErr error
	rawData []byte
}

func (l faultyCompressedLayer) Compressed() (io.ReadCloser, error) {
	if l.openErr != nil {
		return nil, l.openErr
	}
	if l.readErr != nil {
		return io.NopCloser(faultyReader{err: l.readErr}), nil
	}
	if l.rawData != nil {
		return io.NopCloser(bytes.NewReader(l.rawData)), nil
	}
	return l.Layer.Compressed()
}

type faultyReader struct {
	err error
}

func (r faultyReader) Read([]byte) (int, error) { return 0, r.err }

func TestWriteLayoutSyntheticFaultyIndexAndDescriptorGuards(t *testing.T) {
	ctx := context.Background()
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-writelayout-faults"))

	tree := filepath.Join(scratch, "tree")
	writeTree(t, tree, map[string]string{"bin/app": "ok"}, 0o644, time.Unix(0, 0))
	validBuilt, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: tree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	validChildDig := validBuilt.Platforms()[0].Digest
	validChild, err := validBuilt.imageIndex().Image(oci.ToV1Hash(validChildDig))
	if err != nil {
		t.Fatal(err)
	}
	validChildSize, err := validChild.Size()
	if err != nil {
		t.Fatal(err)
	}
	validLayers, err := validChild.Layers()
	if err != nil {
		t.Fatal(err)
	}

	baseIM := &v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{{
			MediaType: types.OCIManifestSchema1,
			Size:      validChildSize,
			Digest:    oci.ToV1Hash(validChildDig),
			Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
		}},
	}

	// 1. WrapArtifactCause pass-throughs (*AuthError and *RegistryError) via WriteLayout.
	authCause := &AuthError{Kind: AuthConfigParse, Source: "DOCKER_AUTH_CONFIG", detail: "bad json"}
	regCause := &RegistryError{Method: "GET", URL: "https://reg.example.com/v2/blobs/1", StatusCode: 502}

	authII := staticIndex{im: baseIM, rawErr: authCause}
	authIdx := &Index{idx: authII, digest: validBuilt.Digest()}
	var gotAE *AuthError
	if err := authIdx.WriteLayout(filepath.Join(scratch, "out-auth")); !errors.Is(err, ErrAuth) || errors.Is(err, ErrArtifactFormat) || !errors.As(err, &gotAE) || gotAE != authCause {
		t.Fatalf("WriteLayout(*AuthError) = %T (%v), want exact *AuthError", err, err)
	}

	regLayerChild := tamperedManifestImage{
		Image:          validChild,
		layersOverride: []v1.Layer{faultyCompressedLayer{Layer: validLayers[0], openErr: regCause}},
	}
	rcd, _ := regLayerChild.Digest()
	rcs, _ := regLayerChild.Size()
	regII := staticIndex{
		im: &v1.IndexManifest{
			SchemaVersion: 2,
			MediaType:     types.OCIImageIndex,
			Manifests:     []v1.Descriptor{{MediaType: types.OCIManifestSchema1, Size: rcs, Digest: rcd}},
		},
		images: map[v1.Hash]v1.Image{rcd: regLayerChild},
	}
	regTop, _ := regII.Digest()
	regIdx := &Index{idx: regII, digest: oci.FromV1Hash(regTop)}
	var gotRE *RegistryError
	if err := regIdx.WriteLayout(filepath.Join(scratch, "out-reg")); !errors.Is(err, ErrRegistry) || errors.Is(err, ErrArtifactFormat) || !errors.As(err, &gotRE) || gotRE != regCause {
		t.Fatalf("WriteLayout(*RegistryError) = %T (%v), want exact *RegistryError", err, err)
	}

	// 2. Child error wrapping and WriteLayout descriptor validation guards.
	const errSyntheticChild Error = "synthetic child failure"

	nestedII := staticIndex{
		im: &v1.IndexManifest{
			SchemaVersion: 2,
			MediaType:     types.OCIImageIndex,
			Manifests: []v1.Descriptor{{
				MediaType: types.OCIImageIndex,
				Size:      validChildSize,
				Digest:    oci.ToV1Hash(validChildDig),
			}},
		},
	}
	nestedTop, _ := nestedII.Digest()

	emptyII := staticIndex{
		im: &v1.IndexManifest{SchemaVersion: 2, MediaType: types.OCIImageIndex},
	}
	emptyTop, _ := emptyII.Digest()

	badJSONBytes := []byte("{not-json")
	badJSONII := staticIndex{rawBytes: badJSONBytes}

	missingChildII := staticIndex{im: baseIM, imageErr: errSyntheticChild}
	missingChildTop, _ := missingChildII.Digest()

	validChildRaw, err := validChild.RawManifest()
	if err != nil {
		t.Fatal(err)
	}
	validChildMan, err := validChild.Manifest()
	if err != nil {
		t.Fatal(err)
	}
	noLayerDigRaw := bytes.ReplaceAll(validChildRaw, []byte(`,"digest":"`+validChildMan.Layers[0].Digest.String()+`"`), nil)
	if bytes.Equal(noLayerDigRaw, validChildRaw) {
		noLayerDigRaw = bytes.ReplaceAll(validChildRaw, []byte(`"digest":"`+validChildMan.Layers[0].Digest.String()+`",`), nil)
	}
	badLayerDigChild := tamperedManifestImage{
		Image:       validChild,
		rawOverride: noLayerDigRaw,
	}
	bldDig, _ := badLayerDigChild.Digest()
	bldSize, _ := badLayerDigChild.Size()
	badLayerDigII := staticIndex{
		im: &v1.IndexManifest{
			SchemaVersion: 2,
			MediaType:     types.OCIImageIndex,
			Manifests:     []v1.Descriptor{{MediaType: types.OCIManifestSchema1, Size: bldSize, Digest: bldDig}},
		},
		images: map[v1.Hash]v1.Image{bldDig: badLayerDigChild},
	}
	badLayerDigTop, _ := badLayerDigII.Digest()

	mismatchLayerChild := tamperedManifestImage{
		Image:          validChild,
		mutateManifest: func(m *v1.Manifest) { m.Layers[0].Size = 4 },
		layersOverride: []v1.Layer{faultyCompressedLayer{Layer: validLayers[0], rawData: []byte("1234")}},
	}
	mlcDig, _ := mismatchLayerChild.Digest()
	mlcSize, _ := mismatchLayerChild.Size()
	mismatchLayerII := staticIndex{
		im: &v1.IndexManifest{
			SchemaVersion: 2,
			MediaType:     types.OCIImageIndex,
			Manifests:     []v1.Descriptor{{MediaType: types.OCIManifestSchema1, Size: mlcSize, Digest: mlcDig}},
		},
		images: map[v1.Hash]v1.Image{mlcDig: mismatchLayerChild},
	}
	mismatchLayerTop, _ := mismatchLayerII.Digest()

	readErrChild := tamperedManifestImage{
		Image:          validChild,
		layersOverride: []v1.Layer{faultyCompressedLayer{Layer: validLayers[0], readErr: errSyntheticChild}},
	}
	recDig, _ := readErrChild.Digest()
	recSize, _ := readErrChild.Size()
	readErrII := staticIndex{
		im: &v1.IndexManifest{
			SchemaVersion: 2,
			MediaType:     types.OCIImageIndex,
			Manifests:     []v1.Descriptor{{MediaType: types.OCIManifestSchema1, Size: recSize, Digest: recDig}},
		},
		images: map[v1.Hash]v1.Image{recDig: readErrChild},
	}
	readErrTop, _ := readErrII.Digest()

	faultCases := []struct {
		name     string
		idx      *Index
		wantKind ArtifactErrorKind
	}{
		{
			name:     "top_index_digest_mismatch",
			idx:      &Index{idx: validBuilt.imageIndex(), digest: SHA256Bytes([]byte("wrong-top"))},
			wantKind: ArtifactDigestMismatch,
		},
		{
			name:     "top_index_invalid_json",
			idx:      &Index{idx: badJSONII, digest: SHA256Bytes(badJSONBytes)},
			wantKind: ArtifactInvalidIndex,
		},
		{
			name:     "top_index_empty_manifests",
			idx:      &Index{idx: emptyII, digest: oci.FromV1Hash(emptyTop)},
			wantKind: ArtifactInvalidIndex,
		},
		{
			name:     "nested_index_child_descriptor",
			idx:      &Index{idx: nestedII, digest: oci.FromV1Hash(nestedTop)},
			wantKind: ArtifactNestedIndex,
		},
		{
			name:     "child_image_lookup_error",
			idx:      &Index{idx: missingChildII, digest: oci.FromV1Hash(missingChildTop)},
			wantKind: ArtifactInvalidManifest,
		},
		{
			name:     "invalid_layer_blob_digest",
			idx:      &Index{idx: badLayerDigII, digest: oci.FromV1Hash(badLayerDigTop)},
			wantKind: ArtifactMissingDigest,
		},
		{
			name:     "layer_blob_digest_mismatch",
			idx:      &Index{idx: mismatchLayerII, digest: oci.FromV1Hash(mismatchLayerTop)},
			wantKind: ArtifactDigestMismatch,
		},
		{
			name:     "layer_stream_copy_error",
			idx:      &Index{idx: readErrII, digest: oci.FromV1Hash(readErrTop)},
			wantKind: ArtifactInvalidLayer,
		},
	}

	for _, tc := range faultCases {
		outDir := filepath.Join(scratch, "fault-"+tc.name)
		wErr := tc.idx.WriteLayout(outDir)
		var ae *ArtifactError
		if !errors.Is(wErr, ErrArtifactFormat) || !errors.As(wErr, &ae) || ae.Kind != tc.wantKind {
			t.Fatalf("%s: WriteLayout = %v (%+v), want ArtifactError(%v)", tc.name, wErr, ae, tc.wantKind)
		}
		if _, statErr := os.Lstat(outDir); !errors.Is(statErr, fs.ErrNotExist) {
			t.Fatalf("%s: failed WriteLayout left target %s behind", tc.name, outDir)
		}
		var abuf bytes.Buffer
		aErr := tc.idx.WriteArchive(&abuf, CompressionNone)
		if !errors.Is(aErr, ErrArtifactFormat) || !errors.As(aErr, &ae) || ae.Kind != tc.wantKind {
			t.Fatalf("%s: WriteArchive = %v (%+v), want ArtifactError(%v)", tc.name, aErr, ae, tc.wantKind)
		}
	}

	// Additional prepareIndexLayout guards: RawManifest error, invalid child JSON, RawConfigFile error,
	// Layers() error, layer count mismatch, nested index layer mediaType, and conflicting duplicate blob sizes.
	extraChildFaults := []struct {
		name     string
		child    v1.Image
		wantKind ArtifactErrorKind
	}{
		{
			name:     "child_raw_manifest_err",
			child:    tamperedManifestImage{Image: validChild, rawManErr: errSyntheticChild},
			wantKind: ArtifactInvalidManifest,
		},
		{
			name:     "child_invalid_manifest_json",
			child:    tamperedManifestImage{Image: validChild, rawOverride: []byte("{bad-manifest")},
			wantKind: ArtifactInvalidManifest,
		},
		{
			name:     "child_raw_config_err",
			child:    tamperedManifestImage{Image: validChild, rawCfgErr: errSyntheticChild},
			wantKind: ArtifactInvalidConfig,
		},
		{
			name:     "child_layers_err",
			child:    tamperedManifestImage{Image: validChild, layersErr: errSyntheticChild},
			wantKind: ArtifactInvalidLayer,
		},
		{
			name:     "child_layer_count_mismatch",
			child:    tamperedManifestImage{Image: validChild, layersOverride: []v1.Layer{}},
			wantKind: ArtifactInvalidManifest,
		},
		{
			name: "child_nested_index_layer_mediatype",
			child: tamperedManifestImage{
				Image:          validChild,
				mutateManifest: func(m *v1.Manifest) { m.Layers[0].MediaType = types.OCIImageIndex },
			},
			wantKind: ArtifactNestedIndex,
		},
		{
			name: "conflicting_duplicate_blob_size",
			child: tamperedManifestImage{
				Image: validChild,
				mutateManifest: func(m *v1.Manifest) {
					dup := m.Layers[0]
					dup.Size = m.Layers[0].Size + 1
					m.Layers = append(m.Layers, dup)
				},
				layersOverride: []v1.Layer{validLayers[0], validLayers[0]},
			},
			wantKind: ArtifactSizeMismatch,
		},
		{
			name: "conflicting_layer_and_config_blob_size",
			child: tamperedManifestImage{
				Image: validChild,
				mutateManifest: func(m *v1.Manifest) {
					m.Layers[0].Digest = m.Config.Digest
					m.Layers[0].Size = m.Config.Size + 1
				},
			},
			wantKind: ArtifactSizeMismatch,
		},
	}
	for _, ef := range extraChildFaults {
		cd, derr := ef.child.Digest()
		cs, serr := ef.child.Size()
		if derr != nil || serr != nil {
			cd = oci.ToV1Hash(validChildDig)
			cs = validChildSize
		}
		ii := staticIndex{
			im: &v1.IndexManifest{
				SchemaVersion: 2,
				MediaType:     types.OCIImageIndex,
				Manifests:     []v1.Descriptor{{MediaType: types.OCIManifestSchema1, Size: cs, Digest: cd}},
			},
			images: map[v1.Hash]v1.Image{cd: ef.child},
		}
		td, _ := ii.Digest()
		fIdx := &Index{idx: ii, digest: oci.FromV1Hash(td)}
		var abuf bytes.Buffer
		err := fIdx.WriteArchive(&abuf, CompressionNone)
		var ae *ArtifactError
		if !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != ef.wantKind || abuf.Len() != 0 {
			t.Fatalf("%s: WriteArchive = %v (%+v) len=%d, want ArtifactError(%v) with 0 bytes", ef.name, err, ae, abuf.Len(), ef.wantKind)
		}
	}

	if err := writeCompressedStream(io.Discard, Compression(99), func(io.Writer) error { return nil }); !errors.Is(err, ErrInvalidCompression) {
		t.Fatalf("writeCompressedStream(invalid) = %v, want ErrInvalidCompression", err)
	}

	// 3. Upfront rawMan/rawCfg validation in prepareIndexLayout (0 bytes written in WriteArchive,
	//    0 newly created parent dirs in WriteLayout) & logical ArtifactError coordinates in WriteLayout!
	validCfgRaw, err := validChild.RawConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	validCfgDig := SHA256Bytes(validCfgRaw)
	validLayerDigHash, err := validLayers[0].Digest()
	if err != nil {
		t.Fatal(err)
	}
	validLayerPath := "blobs/sha256/" + validLayerDigHash.Hex
	validChildPath := "blobs/sha256/" + validChildDig.Hex
	validCfgPath := "blobs/sha256/" + validCfgDig.Hex

	// Same-length flipped rawMan and rawCfg so size checks pass and SHA-256 digest checks trigger up front!
	flippedManRaw := bytes.Clone(validChildRaw)
	flippedManRaw[len(flippedManRaw)-1] ^= 0x01
	flippedCfgRaw := bytes.Clone(validCfgRaw)
	flippedCfgRaw[len(flippedCfgRaw)-1] ^= 0x01

	noCfgDigRaw := bytes.ReplaceAll(validChildRaw, []byte(`,"digest":"`+validChildMan.Config.Digest.String()+`"`), nil)
	if bytes.Equal(noCfgDigRaw, validChildRaw) {
		noCfgDigRaw = bytes.ReplaceAll(validChildRaw, []byte(`"digest":"`+validChildMan.Config.Digest.String()+`",`), nil)
	}

	mkCustomIndex := func(desc v1.Descriptor, child v1.Image) *Index {
		im := &v1.IndexManifest{
			SchemaVersion: 2,
			MediaType:     types.OCIImageIndex,
			Manifests:     []v1.Descriptor{desc},
		}
		ii := staticIndex{
			im:     im,
			images: map[v1.Hash]v1.Image{desc.Digest: child},
		}
		td, _ := ii.Digest()
		return &Index{idx: ii, digest: oci.FromV1Hash(td)}
	}

	cfgSizeMismatchChild := tamperedManifestImage{
		Image:          validChild,
		mutateManifest: func(m *v1.Manifest) { m.Config.Size = int64(len(validCfgRaw)) + 7 },
	}
	csmDig, _ := cfgSizeMismatchChild.Digest()
	csmSize, _ := cfgSizeMismatchChild.Size()

	otherValidHash := v1.Hash{Algorithm: "sha256", Hex: strings.Repeat("d", 64)}
	cfgDigMismatchChild := tamperedManifestImage{
		Image:          validChild,
		mutateManifest: func(m *v1.Manifest) { m.Config.Digest = otherValidHash },
	}
	cdmDig, _ := cfgDigMismatchChild.Digest()
	cdmSize, _ := cfgDigMismatchChild.Size()

	noCfgDigChild := tamperedManifestImage{
		Image:       validChild,
		rawOverride: noCfgDigRaw,
	}
	ncdDig, _ := noCfgDigChild.Digest()
	ncdSize, _ := noCfgDigChild.Size()

	upfrontCases := []struct {
		name       string
		idx        *Index
		wantKind   ArtifactErrorKind
		wantPath   string
		wantDigest Digest
		wantActual Digest
		wantLimit  int64
	}{
		{
			name: "manifest_missing_digest",
			idx: func() *Index {
				rawNoDigIdx := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":10}]}`)
				return &Index{
					idx:    staticIndex{rawBytes: rawNoDigIdx},
					digest: SHA256Bytes(rawNoDigIdx),
				}
			}(),
			wantKind: ArtifactMissingDigest,
		},
		{
			name: "manifest_size_mismatch",
			idx: mkCustomIndex(v1.Descriptor{
				MediaType: types.OCIManifestSchema1,
				Size:      validChildSize + 5,
				Digest:    oci.ToV1Hash(validChildDig),
			}, validChild),
			wantKind:   ArtifactSizeMismatch,
			wantPath:   validChildPath,
			wantDigest: validChildDig,
			wantLimit:  validChildSize + 5,
		},
		{
			name: "manifest_digest_mismatch",
			idx: mkCustomIndex(v1.Descriptor{
				MediaType: types.OCIManifestSchema1,
				Size:      int64(len(flippedManRaw)),
				Digest:    oci.ToV1Hash(validChildDig),
			}, tamperedManifestImage{Image: validChild, rawOverride: flippedManRaw}),
			wantKind:   ArtifactDigestMismatch,
			wantPath:   validChildPath,
			wantDigest: validChildDig,
			wantActual: SHA256Bytes(flippedManRaw),
		},
		{
			name: "config_missing_digest",
			idx: mkCustomIndex(v1.Descriptor{
				MediaType: types.OCIManifestSchema1,
				Size:      ncdSize,
				Digest:    ncdDig,
			}, noCfgDigChild),
			wantKind: ArtifactMissingDigest,
		},
		{
			name: "config_size_mismatch",
			idx: mkCustomIndex(v1.Descriptor{
				MediaType: types.OCIManifestSchema1,
				Size:      csmSize,
				Digest:    csmDig,
			}, cfgSizeMismatchChild),
			wantKind:   ArtifactSizeMismatch,
			wantPath:   validCfgPath,
			wantDigest: validCfgDig,
			wantLimit:  int64(len(validCfgRaw)) + 7,
		},
		{
			name: "config_digest_mismatch",
			idx: mkCustomIndex(v1.Descriptor{
				MediaType: types.OCIManifestSchema1,
				Size:      cdmSize,
				Digest:    cdmDig,
			}, cfgDigMismatchChild),
			wantKind:   ArtifactDigestMismatch,
			wantPath:   "blobs/sha256/" + otherValidHash.Hex,
			wantDigest: oci.FromV1Hash(otherValidHash),
			wantActual: SHA256Bytes(flippedCfgRaw[:0]), // overridden below with validCfgDig
		},
		{
			name: "conflicting_earlier_blob_and_manifest_size",
			idx: func() *Index {
				// First child declares a layer with validChild's manifest digest but wrong size;
				// second child is validChild itself, hitting addBlob(md.Digest, md.Size) conflict!
				c1 := tamperedManifestImage{
					Image: validChild,
					mutateManifest: func(m *v1.Manifest) {
						m.Layers[0].Digest = oci.ToV1Hash(validChildDig)
						m.Layers[0].Size = validChildSize + 9
					},
				}
				c1Dig, _ := c1.Digest()
				c1Size, _ := c1.Size()
				im := &v1.IndexManifest{
					SchemaVersion: 2,
					MediaType:     types.OCIImageIndex,
					Manifests: []v1.Descriptor{
						{MediaType: types.OCIManifestSchema1, Size: c1Size, Digest: c1Dig},
						{MediaType: types.OCIManifestSchema1, Size: validChildSize, Digest: oci.ToV1Hash(validChildDig)},
					},
				}
				ii := staticIndex{
					im: im,
					images: map[v1.Hash]v1.Image{
						c1Dig:                       c1,
						oci.ToV1Hash(validChildDig): validChild,
					},
				}
				td, _ := ii.Digest()
				return &Index{idx: ii, digest: oci.FromV1Hash(td)}
			}(),
			wantKind:   ArtifactSizeMismatch,
			wantPath:   validChildPath,
			wantDigest: validChildDig,
			wantLimit:  validChildSize,
		},
	}
	upfrontCases[len(upfrontCases)-2].wantActual = validCfgDig

	for _, uc := range upfrontCases {
		var abuf bytes.Buffer
		aerr := uc.idx.WriteArchive(&abuf, CompressionNone)
		var ae *ArtifactError
		if !errors.Is(aerr, ErrArtifactFormat) || !errors.As(aerr, &ae) || ae.Kind != uc.wantKind || abuf.Len() != 0 {
			t.Fatalf("%s: WriteArchive = %v (%+v) len=%d, want %v with 0 bytes", uc.name, aerr, ae, abuf.Len(), uc.wantKind)
		}
		if uc.wantPath != "" && ae.Path != uc.wantPath {
			t.Fatalf("%s: WriteArchive ae.Path = %q, want %q", uc.name, ae.Path, uc.wantPath)
		}
		if !uc.wantDigest.IsZero() && ae.Digest != uc.wantDigest {
			t.Fatalf("%s: WriteArchive ae.Digest = %s, want %s", uc.name, ae.Digest, uc.wantDigest)
		}
		if !uc.wantActual.IsZero() && ae.Actual != uc.wantActual {
			t.Fatalf("%s: WriteArchive ae.Actual = %s, want %s", uc.name, ae.Actual, uc.wantActual)
		}
		if uc.wantLimit != 0 && ae.Limit != uc.wantLimit {
			t.Fatalf("%s: WriteArchive ae.Limit = %d, want %d", uc.name, ae.Limit, uc.wantLimit)
		}

		nonExistentParent := filepath.Join(scratch, "uncreated-parent-"+uc.name)
		targetLayout := filepath.Join(nonExistentParent, "nested", "layout")
		werr := uc.idx.WriteLayout(targetLayout)
		if !errors.Is(werr, ErrArtifactFormat) || !errors.As(werr, &ae) || ae.Kind != uc.wantKind {
			t.Fatalf("%s: WriteLayout = %v (%+v), want %v", uc.name, werr, ae, uc.wantKind)
		}
		if _, statErr := os.Lstat(nonExistentParent); !errors.Is(statErr, fs.ErrNotExist) {
			t.Fatalf("%s: failed upfront WriteLayout created parent directory %s: %v", uc.name, nonExistentParent, statErr)
		}
		if uc.wantPath != "" && ae.Path != uc.wantPath {
			t.Fatalf("%s: WriteLayout ae.Path = %q, want %q", uc.name, ae.Path, uc.wantPath)
		}
	}

	// Verify WriteLayout reports logical "blobs/sha256/<hex>" paths (never deleted .ocifs-layout-* staging paths!)
	// and exact ArtifactError.Kind across streaming layer open/read/size/digest failures and writeLayoutFile!
	openErrChild := tamperedManifestImage{
		Image:          validChild,
		layersOverride: []v1.Layer{faultyCompressedLayer{Layer: validLayers[0], openErr: errSyntheticChild}},
	}
	oecDig, _ := openErrChild.Digest()
	oecSize, _ := openErrChild.Size()
	shortLayerChild := tamperedManifestImage{
		Image:          validChild,
		mutateManifest: func(m *v1.Manifest) { m.Layers[0].Size = 10 },
		layersOverride: []v1.Layer{faultyCompressedLayer{Layer: validLayers[0], rawData: []byte("1234")}},
	}
	slcDig, _ := shortLayerChild.Digest()
	slcSize, _ := shortLayerChild.Size()

	layoutCoordCases := []struct {
		name     string
		idx      *Index
		wantKind ArtifactErrorKind
		wantPath string
	}{
		{
			name:     "layer_open_err_coords",
			idx:      mkCustomIndex(v1.Descriptor{MediaType: types.OCIManifestSchema1, Size: oecSize, Digest: oecDig}, openErrChild),
			wantKind: ArtifactInvalidLayer,
			wantPath: validLayerPath,
		},
		{
			name:     "layer_read_err_coords",
			idx:      &Index{idx: readErrII, digest: oci.FromV1Hash(readErrTop)},
			wantKind: ArtifactInvalidLayer,
			wantPath: validLayerPath,
		},
		{
			name:     "layer_size_mismatch_coords",
			idx:      mkCustomIndex(v1.Descriptor{MediaType: types.OCIManifestSchema1, Size: slcSize, Digest: slcDig}, shortLayerChild),
			wantKind: ArtifactSizeMismatch,
			wantPath: validLayerPath,
		},
		{
			name:     "layer_digest_mismatch_coords",
			idx:      &Index{idx: mismatchLayerII, digest: oci.FromV1Hash(mismatchLayerTop)},
			wantKind: ArtifactDigestMismatch,
			wantPath: validLayerPath,
		},
	}
	for _, lc := range layoutCoordCases {
		err := lc.idx.WriteLayout(filepath.Join(scratch, "coords-"+lc.name))
		var ae *ArtifactError
		if !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != lc.wantKind || ae.Path != lc.wantPath || strings.Contains(ae.Path, ".ocifs-layout-") {
			t.Fatalf("%s: WriteLayout = %v (%+v), want Kind=%v Path=%q", lc.name, err, ae, lc.wantKind, lc.wantPath)
		}
	}

	// Direct writeLayoutFile reader error preserves passed errKind and logical pathLabel!
	for _, wfc := range []struct {
		name      string
		pathLabel string
		kind      ArtifactErrorKind
	}{
		{"manifest_kind", validChildPath, ArtifactInvalidManifest},
		{"config_kind", validCfgPath, ArtifactInvalidConfig},
		{"index_kind", "index.json", ArtifactInvalidIndex},
	} {
		dst := filepath.Join(scratch, "wf-"+wfc.name)
		werr := writeLayoutFile(dst, wfc.pathLabel, faultyReader{err: errSyntheticChild}, wfc.kind, &validChildDig, 16)
		var ae *ArtifactError
		if !errors.Is(werr, ErrArtifactFormat) || !errors.As(werr, &ae) || ae.Kind != wfc.kind || ae.Path != wfc.pathLabel {
			t.Fatalf("%s: writeLayoutFile = %v (%+v), want Kind=%v Path=%q", wfc.name, werr, ae, wfc.kind, wfc.pathLabel)
		}
	}

	// Direct writeLayoutFile negative size with non-nil wantHash & O_EXCL pre-existing dst failure,
	// plus mkdirMode failure over a regular file and WriteLayout filesystem parent/Lstat refusals.
	var negWithHashAE *ArtifactError
	if err := writeLayoutFile(filepath.Join(scratch, "unopened-with-hash"), validChildPath, strings.NewReader(""), ArtifactInvalidManifest, &validChildDig, -5); !errors.As(err, &negWithHashAE) || negWithHashAE.Digest != validChildDig || negWithHashAE.Limit != -5 {
		t.Fatalf("writeLayoutFile(-5, non-nil hash) = %v (%+v)", err, negWithHashAE)
	}
	existingWF := filepath.Join(scratch, "existing-wf")
	if err := os.WriteFile(existingWF, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeLayoutFile(existingWF, "oci-layout", strings.NewReader("x"), ArtifactInvalidIndex, nil, 1); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("writeLayoutFile(existing) = %v, want fs.ErrExist", err)
	}
	if err := mkdirMode(filepath.Join(existingWF, "child"), 0o755); err == nil {
		t.Fatal("mkdirMode under regular file succeeded unexpectedly")
	}
	if err := validBuilt.WriteLayout(filepath.Join(existingWF, "sub", "layout")); err == nil {
		t.Fatal("WriteLayout under regular file ancestor succeeded unexpectedly")
	}
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		roBase := filepath.Join(scratch, "ro-base")
		if err := os.MkdirAll(roBase, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(roBase, 0o755) })
		if err := validBuilt.WriteLayout(filepath.Join(roBase, "new-parent", "layout")); !errors.Is(err, fs.ErrPermission) {
			t.Fatalf("WriteLayout(uncreatable parent) = %v, want fs.ErrPermission", err)
		}
		if err := validBuilt.WriteLayout(filepath.Join(roBase, "layout")); !errors.Is(err, fs.ErrPermission) {
			t.Fatalf("WriteLayout(read-only parent MkdirTemp) = %v, want fs.ErrPermission", err)
		}
	}
}

type failAfterBytesWriter struct {
	limit   int
	written int
	err     error
}

func (w *failAfterBytesWriter) Write(p []byte) (int, error) {
	if w.written+len(p) > w.limit {
		allow := max(0, w.limit-w.written)
		w.written += allow
		return allow, w.err
	}
	w.written += len(p)
	return len(p), nil
}

type shortReportWriter struct{}

func (shortReportWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return len(p) - 1, nil
}

type errOnlyReader struct {
	err error
}

func (r errOnlyReader) Read([]byte) (int, error) { return 0, r.err }

func TestSourceKindAndDetectSourceMatrix(t *testing.T) {
	// 1. SourceKind.String() closed symbolic projection.
	if SourceNone.String() != "none" || SourceLayout.String() != "layout" || SourceArchive.String() != "archive" || SourceKind(42).String() != "source_kind(42)" {
		t.Fatalf("SourceKind.String() projections wrong: %q %q %q %q",
			SourceNone.String(), SourceLayout.String(), SourceArchive.String(), SourceKind(42).String())
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-detect-source"))
	ctx := context.Background()

	// 2. Empty/whitespace path and non-existent path.
	for _, blank := range []string{"", "   ", "\t\n"} {
		if k, err := DetectSource(blank); k != SourceNone || !errors.Is(err, ErrEmptyPath) {
			t.Fatalf("DetectSource(%q) = (%v, %v), want (SourceNone, ErrEmptyPath)", blank, k, err)
		}
	}
	if k, err := DetectSource(filepath.Join(scratch, "does-not-exist")); k != SourceNone || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("DetectSource(missing) = (%v, %v), want fs.ErrNotExist", k, err)
	}

	// Build a real multi-platform index and emit layout + .tar / .tar.gz / .tar.zst.
	tree := filepath.Join(scratch, "src-tree")
	writeTree(t, tree, map[string]string{"bin/app": "hello-source"}, 0o644, time.Unix(0, 0))
	built, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: tree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	layoutDir := filepath.Join(scratch, "valid-layout")
	if err := built.WriteLayout(layoutDir); err != nil {
		t.Fatal(err)
	}
	if k, err := DetectSource(layoutDir); err != nil || k != SourceLayout {
		t.Fatalf("DetectSource(layoutDir) = (%v, %v), want SourceLayout", k, err)
	}

	// Plain empty directory and directory where oci-layout is a subdirectory -> SourceNone, nil.
	plainDir := filepath.Join(scratch, "plain-dir")
	if err := os.MkdirAll(plainDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if k, err := DetectSource(plainDir); err != nil || k != SourceNone {
		t.Fatalf("DetectSource(plainDir) = (%v, %v), want (SourceNone, nil)", k, err)
	}
	dirMarkerDir := filepath.Join(scratch, "dir-marker")
	if err := os.MkdirAll(filepath.Join(dirMarkerDir, "oci-layout"), 0o755); err != nil {
		t.Fatal(err)
	}
	if k, err := DetectSource(dirMarkerDir); err != nil || k != SourceNone {
		t.Fatalf("DetectSource(oci-layout subdir) = (%v, %v), want (SourceNone, nil)", k, err)
	}

	// Archives: PAX .tar, classic ustar .tar, .tar.gz, .tar.zst, and zstd skippable frame.
	for _, tc := range []struct {
		ext  string
		comp Compression
	}{
		{".tar", CompressionNone},
		{".tar.gz", CompressionGzip},
		{".tar.zst", CompressionZstd},
	} {
		archPath := filepath.Join(scratch, "index"+tc.ext)
		var abuf bytes.Buffer
		if err := built.WriteArchive(&abuf, tc.comp); err != nil {
			t.Fatalf("WriteArchive(%s): %v", tc.ext, err)
		}
		if err := os.WriteFile(archPath, abuf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		if k, err := DetectSource(archPath); err != nil || k != SourceArchive {
			t.Fatalf("DetectSource(%s) = (%v, %v), want SourceArchive", tc.ext, k, err)
		}
	}

	ustarPath := filepath.Join(scratch, "ustar.tar")
	var ustarBuf bytes.Buffer
	utw := tar.NewWriter(&ustarBuf)
	if err := utw.WriteHeader(&tar.Header{Name: "a.txt", Typeflag: tar.TypeReg, Mode: 0o644, Size: 2, Format: tar.FormatUSTAR}); err != nil {
		t.Fatal(err)
	}
	_, _ = utw.Write([]byte("hi"))
	_ = utw.Close()
	if err := os.WriteFile(ustarPath, ustarBuf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	if k, err := DetectSource(ustarPath); err != nil || k != SourceArchive {
		t.Fatalf("DetectSource(ustar.tar) = (%v, %v), want SourceArchive", k, err)
	}

	skippableZstPath := filepath.Join(scratch, "skippable.tar.zst")
	if err := os.WriteFile(skippableZstPath, []byte{0x50, 0x2a, 0x4d, 0x18, 0x04, 0x00, 0x00, 0x00, 'm', 'e', 't', 'a'}, 0o644); err != nil {
		t.Fatal(err)
	}
	if k, err := DetectSource(skippableZstPath); err != nil || k != SourceArchive {
		t.Fatalf("DetectSource(skippable zstd) = (%v, %v), want SourceArchive", k, err)
	}

	// Non-archive regular files: empty, plain text, JSON, >=512-byte ELF, Mach-O, and PE binaries -> SourceNone, nil.
	pad512 := bytes.Repeat([]byte{0x90}, 600)
	nonArchives := map[string][]byte{
		"empty.bin":   nil,
		"notes.txt":   []byte("hello world\n"),
		"config.json": []byte(`{"imageLayoutVersion":"1.0.0"}`),
		"elf.bin":     append([]byte{0x7f, 'E', 'L', 'F'}, pad512...),
		"macho.bin":   append([]byte{0xcf, 0xfa, 0xed, 0xfe}, pad512...),
		"pe.exe":      append([]byte{'M', 'Z'}, pad512...),
	}
	for name, body := range nonArchives {
		p := filepath.Join(scratch, name)
		if err := os.WriteFile(p, body, 0o644); err != nil {
			t.Fatal(err)
		}
		if k, err := DetectSource(p); err != nil || k != SourceNone {
			t.Fatalf("DetectSource(%s) = (%v, %v), want (SourceNone, nil)", name, k, err)
		}
	}

	// Direct detectArchiveHeader read error propagation.
	const errDiskIO Error = "synthetic disk read fault"
	if k, err := detectArchiveHeader(errOnlyReader{err: errDiskIO}); k != SourceNone || !errors.Is(err, errDiskIO) {
		t.Fatalf("detectArchiveHeader(errOnlyReader) = (%v, %v), want errDiskIO", k, err)
	}

	// Deterministic TOCTOU SameFile / IsRegular guards on detectRegularArchiveSource.
	ustarLFI, err := os.Lstat(ustarPath)
	if err != nil {
		t.Fatal(err)
	}
	otherRegLFI, err := os.Lstat(filepath.Join(scratch, "notes.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if k, err := detectRegularArchiveSource(ustarPath, ustarPath, ustarLFI); err != nil || k != SourceArchive {
		t.Fatalf("detectRegularArchiveSource(matching wantLFI) = (%v, %v), want SourceArchive", k, err)
	}
	if k, err := detectRegularArchiveSource(filepath.Join(scratch, "no-such-file"), "missing", ustarLFI); k != SourceNone || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("detectRegularArchiveSource(missing) = (%v, %v), want fs.ErrNotExist", k, err)
	}
	var swapAE *ArtifactError
	if k, err := detectRegularArchiveSource(ustarPath, "./display-archive.tar", otherRegLFI); k != SourceNone || !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &swapAE) || swapAE.Kind != ArtifactSymlink || swapAE.Path != "./display-archive.tar" {
		t.Fatalf("detectRegularArchiveSource(mismatched wantLFI) = (%v, %v, %+v), want ArtifactSymlink(./display-archive.tar)", k, err, swapAE)
	}
	if runtime.GOOS != "windows" {
		plainDirLFI, err := os.Lstat(plainDir)
		if err != nil {
			t.Fatal(err)
		}
		if k, err := detectRegularArchiveSource(plainDir, "./display-dir", plainDirLFI); k != SourceNone || !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &swapAE) || swapAE.Kind != ArtifactSymlink || swapAE.Path != "./display-dir" {
			t.Fatalf("detectRegularArchiveSource(dir with matching wantLFI) = (%v, %v, %+v), want ArtifactSymlink(./display-dir)", k, err, swapAE)
		}
	}

	// FIFO special file returns SourceNone without blocking on open, while ReadSource rejects it with ArtifactInvalidLayout.
	fifoPath := filepath.Join(scratch, "named.fifo")
	if makeTestFIFO(t, fifoPath) {
		if k, err := DetectSource(fifoPath); err != nil || k != SourceNone {
			t.Fatalf("DetectSource(FIFO) = (%v, %v), want (SourceNone, nil)", k, err)
		}
		var ae *ArtifactError
		if _, err := ReadSource(ctx, fifoPath); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != ArtifactInvalidLayout {
			t.Fatalf("ReadSource(FIFO) = %v (%+v), want ArtifactInvalidLayout", err, ae)
		}
	}

	// Symlinks at path (to dir or file) or at path/oci-layout -> ArtifactSymlink; permission errors on Unix non-root.
	if runtime.GOOS != "windows" {
		symLayout := filepath.Join(scratch, "sym-to-layout")
		if err := os.Symlink(layoutDir, symLayout); err != nil {
			t.Fatal(err)
		}
		var ae *ArtifactError
		if k, err := DetectSource(symLayout); k != SourceNone || !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != ArtifactSymlink || ae.Path != symLayout {
			t.Fatalf("DetectSource(symLayout) = (%v, %v, %+v), want ArtifactSymlink(%s)", k, err, ae, symLayout)
		}

		symArch := filepath.Join(scratch, "sym-to-archive")
		if err := os.Symlink(ustarPath, symArch); err != nil {
			t.Fatal(err)
		}
		if k, err := DetectSource(symArch); k != SourceNone || !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != ArtifactSymlink || ae.Path != symArch {
			t.Fatalf("DetectSource(symArch) = (%v, %v, %+v), want ArtifactSymlink(%s)", k, err, ae, symArch)
		}

		symMarkerDir := filepath.Join(scratch, "sym-marker-dir")
		if err := os.MkdirAll(symMarkerDir, 0o755); err != nil {
			t.Fatal(err)
		}
		wantMarkerPath := filepath.Join(symMarkerDir, "oci-layout")
		if err := os.Symlink(filepath.Join(layoutDir, "oci-layout"), wantMarkerPath); err != nil {
			t.Fatal(err)
		}
		if k, err := DetectSource(symMarkerDir); k != SourceNone || !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != ArtifactSymlink || ae.Path != wantMarkerPath {
			t.Fatalf("DetectSource(symMarkerDir) = (%v, %v, %+v), want ArtifactSymlink(%s)", k, err, ae, wantMarkerPath)
		}

		if os.Geteuid() != 0 {
			lockedDir := filepath.Join(scratch, "locked-dir")
			if err := os.MkdirAll(lockedDir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(lockedDir, 0o000); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(lockedDir, 0o755) })
			if k, err := DetectSource(lockedDir); k != SourceNone || !errors.Is(err, fs.ErrPermission) {
				t.Fatalf("DetectSource(0000 dir) = (%v, %v), want fs.ErrPermission", k, err)
			}

			lockedFile := filepath.Join(scratch, "locked.tar")
			if err := os.WriteFile(lockedFile, ustarBuf.Bytes(), 0o000); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(lockedFile, 0o644) })
			if k, err := DetectSource(lockedFile); k != SourceNone || !errors.Is(err, fs.ErrPermission) {
				t.Fatalf("DetectSource(0000 file) = (%v, %v), want fs.ErrPermission", k, err)
			}
		}
	}
}

func TestWriteArchiveDeterminismPreconditionsAndReadSource(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-write-archive"))
	ctx := context.Background()

	treeShared := filepath.Join(scratch, "shared")
	treeAmd := filepath.Join(scratch, "amd")
	treeArm := filepath.Join(scratch, "arm")
	writeTree(t, treeShared, map[string]string{"etc/common": "shared-base-layer"}, 0o644, time.Unix(0, 0))
	writeTree(t, treeAmd, map[string]string{"bin/app": "amd64-payload"}, 0o644, time.Unix(0, 0))
	writeTree(t, treeArm, map[string]string{"bin/app": "arm64-payload"}, 0o644, time.Unix(0, 0))

	built, err := BuildIndex(ctx, BuildSpec{
		Compression: CompressionGzip,
		Config: ImageConfig{
			Entrypoint:                []string{"/bin/app"},
			RequireEntrypointInLayers: true,
			Env:                       []string{"ARCHIVE_ALGEBRA=1"},
		},
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: treeShared}, {Dir: treeAmd}}},
			{OS: "linux", Architecture: "arm64"}: {Layers: []LayerSource{{Dir: treeShared}, {Dir: treeArm}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Preconditions write 0 bytes to w!
	var zeroBuf bytes.Buffer
	var nilIdx *Index
	if err := nilIdx.WriteArchive(&zeroBuf, CompressionGzip); !errors.Is(err, ErrNilIndex) || zeroBuf.Len() != 0 {
		t.Fatalf("nilIdx.WriteArchive = %v (len=%d), want ErrNilIndex with 0 bytes", err, zeroBuf.Len())
	}
	if err := (&Index{}).WriteArchive(&zeroBuf, CompressionGzip); !errors.Is(err, ErrNilIndex) || zeroBuf.Len() != 0 {
		t.Fatalf("zero Index.WriteArchive = %v (len=%d), want ErrNilIndex with 0 bytes", err, zeroBuf.Len())
	}
	badStructIdx := &Index{idx: built.imageIndex(), digest: SHA256Bytes([]byte("mismatch"))}
	if err := badStructIdx.WriteArchive(nil, CompressionGzip); !errors.Is(err, ErrNilWriter) {
		t.Fatalf("WriteArchive(nil writer on invalid index) = %v, want ErrNilWriter first", err)
	}
	if err := badStructIdx.WriteArchive(&zeroBuf, Compression(77)); !errors.Is(err, ErrInvalidCompression) || errors.Is(err, ErrBuildSpec) || zeroBuf.Len() != 0 {
		t.Fatalf("WriteArchive(Compression(77) on invalid index) = %v (len=%d), want ErrInvalidCompression first and 0 bytes", err, zeroBuf.Len())
	}
	if err := badStructIdx.WriteArchive(&zeroBuf, CompressionNone); !errors.Is(err, ErrArtifactFormat) || zeroBuf.Len() != 0 {
		t.Fatalf("WriteArchive(structural digest mismatch) = %v (len=%d), want ErrArtifactFormat and 0 bytes", err, zeroBuf.Len())
	}

	// 2. Bit-for-bit determinism across repeated calls for None, Gzip, and Zstd + ReadSource & Load round-trips!
	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "store")),
		WithPullPolicy(PullNever),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
		WithVerifyCachedExports(),
		WithTransport(failOnDialTransport{t: t}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()

	for _, tc := range []struct {
		name string
		ext  string
		comp Compression
	}{
		{"none", ".tar", CompressionNone},
		{"gzip", ".tar.gz", CompressionGzip},
		{"zstd", ".tar.zst", CompressionZstd},
	} {
		var run1, run2 bytes.Buffer
		if err := built.WriteArchive(&run1, tc.comp); err != nil {
			t.Fatalf("WriteArchive(%s) run1: %v", tc.name, err)
		}
		if err := built.WriteArchive(&run2, tc.comp); err != nil {
			t.Fatalf("WriteArchive(%s) run2: %v", tc.name, err)
		}
		if !bytes.Equal(run1.Bytes(), run2.Bytes()) {
			t.Fatalf("WriteArchive(%s) is non-deterministic across repeated calls", tc.name)
		}
		if tc.comp == CompressionGzip {
			rawGz := run1.Bytes()
			if len(rawGz) < 10 || !bytes.Equal(rawGz[4:8], []byte{0, 0, 0, 0}) || rawGz[9] != 255 {
				t.Fatalf("WriteArchive(gzip) header = %x, want zeroed MTIME [4:8]=00000000 and OS [9]=ff", rawGz[:min(10, len(rawGz))])
			}
		}

		if tc.comp == CompressionNone {
			// Verify PAX tar entry order, modes, zeroed ownership, and Unix epoch 0 timestamps.
			tr := tar.NewReader(bytes.NewReader(run1.Bytes()))
			var entryNames []string
			for {
				hdr, herr := tr.Next()
				if errors.Is(herr, io.EOF) {
					break
				}
				if herr != nil {
					t.Fatalf("tar.Next: %v", herr)
				}
				entryNames = append(entryNames, hdr.Name)
				if hdr.Uid != 0 || hdr.Gid != 0 || hdr.Uname != "" || hdr.Gname != "" || !hdr.ModTime.Equal(time.Unix(0, 0)) {
					t.Fatalf("non-canonical tar header on %s: %+v", hdr.Name, hdr)
				}
			}
			if len(entryNames) < 5 || entryNames[0] != "oci-layout" || entryNames[1] != "blobs/" || entryNames[2] != "blobs/sha256/" || entryNames[len(entryNames)-1] != "index.json" {
				t.Fatalf("unexpected PAX entry ordering: %v", entryNames)
			}
			blobEntries := entryNames[3 : len(entryNames)-1]
			if !slices.IsSorted(blobEntries) {
				t.Fatalf("blob entries not sorted: %v", blobEntries)
			}
		}

		archPath := filepath.Join(scratch, "archive-"+tc.name+tc.ext)
		if err := os.WriteFile(archPath, run1.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}

		// ReadLayout strictly rejects archive files!
		var ae *ArtifactError
		if _, err := ReadLayout(ctx, archPath); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != ArtifactInvalidLayout {
			t.Fatalf("ReadLayout(%s) = %v (%+v), want ArtifactInvalidLayout", tc.ext, err, ae)
		}

		// Store-free ReadSource verifies and reconstructs the exact *Index!
		fromSource, err := ReadSource(ctx, archPath)
		if err != nil {
			t.Fatalf("ReadSource(%s): %v", tc.ext, err)
		}
		if fromSource.Digest() != built.Digest() || !slices.Equal(fromSource.Platforms(), built.Platforms()) {
			t.Fatalf("ReadSource(%s) = (%s, %+v), want (%s, %+v)",
				tc.ext, fromSource.Digest(), fromSource.Platforms(), built.Digest(), built.Platforms())
		}
		for _, pi := range built.Platforms() {
			gotCfg, err := fromSource.ConfigFile(pi.Digest)
			if err != nil {
				t.Fatalf("fromSource.ConfigFile(%s): %v", pi.Digest, err)
			}
			wantCfg, err := built.ConfigFile(pi.Digest)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(gotCfg.Config.Entrypoint, wantCfg.Config.Entrypoint) || !slices.Equal(gotCfg.RootFS.DiffIDs, wantCfg.RootFS.DiffIDs) {
				t.Fatalf("ConfigFile mismatch on %s: got %+v, want %+v", pi.Digest, gotCfg, wantCfg)
			}
		}

		// Store Load ingests WriteArchive output offline and exports pristine verified content!
		loadedDig, loadedPlats, err := ofs.Load(ctx, archPath)
		if err != nil {
			t.Fatalf("ofs.Load(%s): %v", tc.ext, err)
		}
		if loadedDig != built.Digest() || len(loadedPlats) != 2 {
			t.Fatalf("ofs.Load(%s) = (%s, %v), want %s", tc.ext, loadedDig, loadedPlats, built.Digest())
		}
	}

	// 3. ReadSource also reads OCI layout directories (including nil ctx) AND docker save tarballs!
	layoutDir := filepath.Join(scratch, "layout-dir")
	if err := built.WriteLayout(layoutDir); err != nil {
		t.Fatal(err)
	}
	var nilCtx context.Context
	fromLayoutSource, err := ReadSource(nilCtx, layoutDir)
	if err != nil || fromLayoutSource.Digest() != built.Digest() {
		t.Fatalf("ReadSource(layoutDir) = %v (%v), want %s", fromLayoutSource, err, built.Digest())
	}

	pulledLocal, err := ofs.Pull(ctx, LocalRef(built.Digest()))
	if err != nil {
		t.Fatal(err)
	}
	dockerSavePath := filepath.Join(scratch, "docker-save.tar")
	dsFile, err := os.Create(dockerSavePath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pulledLocal.Archive(ctx, dsFile, DockerArchive); err != nil {
		_ = dsFile.Close()
		t.Fatal(err)
	}
	if err := dsFile.Close(); err != nil {
		t.Fatal(err)
	}
	if k, err := DetectSource(dockerSavePath); err != nil || k != SourceArchive {
		t.Fatalf("DetectSource(dockerSavePath) = (%v, %v), want SourceArchive", k, err)
	}
	fromDockerSave, err := ReadSource(ctx, dockerSavePath)
	if err != nil || len(fromDockerSave.Platforms()) != 1 || fromDockerSave.Platforms()[0].Platform != (Platform{OS: "linux", Architecture: "amd64"}) {
		t.Fatalf("ReadSource(dockerSave) = %v (%v)", fromDockerSave, err)
	}

	// ReadSource error paths: empty path, canceled ctx, symlink, corrupt archive.
	if _, err := ReadSource(ctx, "  "); !errors.Is(err, ErrEmptyPath) {
		t.Fatalf("ReadSource(empty) = %v, want ErrEmptyPath", err)
	}
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := ReadSource(canceledCtx, layoutDir); !errors.Is(err, context.Canceled) {
		t.Fatalf("ReadSource(canceledCtx) = %v, want context.Canceled", err)
	}
	corruptTar := filepath.Join(scratch, "corrupt.tar.gz")
	if err := os.WriteFile(corruptTar, []byte{0x1f, 0x8b, 0x08, 0x00, 0xff}, 0o644); err != nil {
		t.Fatal(err)
	}
	var ae *ArtifactError
	if _, err := ReadSource(ctx, corruptTar); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != ArtifactInvalidArchive {
		t.Fatalf("ReadSource(corrupt.tar.gz) = %v (%+v), want ArtifactInvalidArchive", err, ae)
	}
	if runtime.GOOS != "windows" {
		symSource := filepath.Join(scratch, "sym-source")
		if err := os.Symlink(layoutDir, symSource); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadSource(ctx, symSource); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != ArtifactSymlink {
			t.Fatalf("ReadSource(symlink) = %v (%+v), want ArtifactSymlink", err, ae)
		}
	}

	// 4. WriteArchive streaming verification & writer failure paths:
	//    short blob, oversized blob, digest mismatch, open error, read error, short writer, and writer failure at every offset!
	validChildDig := built.Platforms()[0].Digest
	validChild, err := built.imageIndex().Image(oci.ToV1Hash(validChildDig))
	if err != nil {
		t.Fatal(err)
	}
	validLayers, err := validChild.Layers()
	if err != nil {
		t.Fatal(err)
	}
	mkSingleChildIdx := func(child v1.Image) *Index {
		cd, _ := child.Digest()
		cs, _ := child.Size()
		ii := staticIndex{
			im: &v1.IndexManifest{
				SchemaVersion: 2,
				MediaType:     types.OCIImageIndex,
				Manifests:     []v1.Descriptor{{MediaType: types.OCIManifestSchema1, Size: cs, Digest: cd}},
			},
			images: map[v1.Hash]v1.Image{cd: child},
		}
		td, _ := ii.Digest()
		return &Index{idx: ii, digest: oci.FromV1Hash(td)}
	}

	const errStreamFault Error = "synthetic stream fault"
	streamFaults := []struct {
		name     string
		child    v1.Image
		wantKind ArtifactErrorKind
	}{
		{
			name: "layer_open_error",
			child: tamperedManifestImage{
				Image:          validChild,
				layersOverride: []v1.Layer{faultyCompressedLayer{Layer: validLayers[0], openErr: errStreamFault}, validLayers[1]},
			},
			wantKind: ArtifactInvalidLayer,
		},
		{
			name: "layer_read_error",
			child: tamperedManifestImage{
				Image:          validChild,
				layersOverride: []v1.Layer{faultyCompressedLayer{Layer: validLayers[0], readErr: errStreamFault}, validLayers[1]},
			},
			wantKind: ArtifactInvalidLayer,
		},
		{
			name: "layer_short_size",
			child: tamperedManifestImage{
				Image:          validChild,
				mutateManifest: func(m *v1.Manifest) { m.Layers[0].Size = 10 },
				layersOverride: []v1.Layer{faultyCompressedLayer{Layer: validLayers[0], rawData: []byte("1234")}, validLayers[1]},
			},
			wantKind: ArtifactSizeMismatch,
		},
		{
			name: "layer_oversized_stream",
			child: tamperedManifestImage{
				Image:          validChild,
				mutateManifest: func(m *v1.Manifest) { m.Layers[0].Size = 4 },
				layersOverride: []v1.Layer{faultyCompressedLayer{Layer: validLayers[0], rawData: []byte("12345678")}, validLayers[1]},
			},
			wantKind: ArtifactSizeMismatch,
		},
		{
			name: "layer_digest_mismatch",
			child: tamperedManifestImage{
				Image:          validChild,
				mutateManifest: func(m *v1.Manifest) { m.Layers[0].Size = 4 },
				layersOverride: []v1.Layer{faultyCompressedLayer{Layer: validLayers[0], rawData: []byte("1234")}, validLayers[1]},
			},
			wantKind: ArtifactDigestMismatch,
		},
	}
	for _, sf := range streamFaults {
		badIdx := mkSingleChildIdx(sf.child)
		err := badIdx.WriteArchive(io.Discard, CompressionNone)
		if !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != sf.wantKind {
			t.Fatalf("%s: WriteArchive = %v (%+v), want ArtifactError(%v)", sf.name, err, ae, sf.wantKind)
		}
	}

	if err := built.WriteArchive(shortReportWriter{}, CompressionNone); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("WriteArchive(shortReportWriter) = %v, want io.ErrShortWrite", err)
	}
	if err := copyVerifiedStream(shortReportWriter{}, "blobs/sha256/x", strings.NewReader("abcd"), ArtifactInvalidLayer, nil, 4); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("copyVerifiedStream(shortReportWriter) = %v, want io.ErrShortWrite", err)
	}
	var fullPlain bytes.Buffer
	if err := built.WriteArchive(&fullPlain, CompressionNone); err != nil {
		t.Fatal(err)
	}
	const errSinkBroken Error = "sink writer broken"
	for limit := 0; limit < fullPlain.Len(); limit += 512 {
		fw := &failAfterBytesWriter{limit: limit, err: errSinkBroken}
		if err := built.WriteArchive(fw, CompressionNone); !errors.Is(err, errSinkBroken) {
			t.Fatalf("WriteArchive(failAfter %d) = %v, want errSinkBroken", limit, err)
		}
	}
	for _, limit := range []int{10, fullPlain.Len() - 10} {
		if limit < 0 {
			continue
		}
		fw := &failAfterBytesWriter{limit: limit, err: errSinkBroken}
		if err := built.WriteArchive(fw, CompressionNone); !errors.Is(err, errSinkBroken) {
			t.Fatalf("WriteArchive(failAfter %d) = %v, want errSinkBroken", limit, err)
		}
	}
	// Failing writer during gzip/zstd Close flush!
	for _, comp := range []Compression{CompressionGzip, CompressionZstd} {
		fw := &failAfterBytesWriter{limit: 0, err: errSinkBroken}
		if err := built.WriteArchive(fw, comp); !errors.Is(err, errSinkBroken) {
			t.Fatalf("WriteArchive(comp=%v, limit=0) = %v, want errSinkBroken", comp, err)
		}
	}
}

func TestPropertySourceAlgebraRoundTripAndDeterminism(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-prop-source"))
	allPlats := []Platform{
		{OS: "linux", Architecture: "amd64"},
		{OS: "linux", Architecture: "arm64"},
		{OS: "linux", Architecture: "arm", Variant: "v7"},
	}
	shortPayloadGen := rapid.SliceOfN(rapid.Byte(), 0, 128)
	// Pair short payloads with >32 KiB crossover payloads across copyVerifiedStream's 32 KiB buffer!
	crossoverPayloadGen := rapid.Map(rapid.IntRange(33<<10, 40<<10), func(n int) []byte {
		out := make([]byte, n)
		for i := range out {
			out[i] = byte((i*31 + 7) & 0xff)
		}
		return out
	})
	payloadGen := rapid.OneOf(shortPayloadGen, crossoverPayloadGen)

	rapid.Check(t, func(rt *rapid.T) {
		comp := rapid.SampledFrom([]Compression{CompressionNone, CompressionGzip, CompressionZstd}).Draw(rt, "comp")
		archiveComp := rapid.SampledFrom([]Compression{CompressionNone, CompressionGzip, CompressionZstd}).Draw(rt, "archiveComp")
		plats := rapid.SliceOfNDistinct(rapid.SampledFrom(allPlats), 1, 2, func(p Platform) string {
			return p.String()
		}).Draw(rt, "plats")
		body := payloadGen.Draw(rt, "body")

		runRoot, err := os.MkdirTemp(scratch, "prop-*")
		if err != nil {
			rt.Fatal(err)
		}
		defer os.RemoveAll(runRoot)

		spec := BuildSpec{
			Compression: comp,
			Platforms:   make(map[Platform]PlatformSpec, len(plats)),
		}
		for idx, pl := range plats {
			pdir := filepath.Join(runRoot, "src", pl.OS+"-"+pl.Architecture+"-"+pl.Variant)
			if err := os.MkdirAll(filepath.Join(pdir, "data"), 0o755); err != nil {
				rt.Fatal(err)
			}
			fileBytes := append(bytes.Clone(body), byte(idx))
			if err := os.WriteFile(filepath.Join(pdir, "data", "payload.bin"), fileBytes, 0o644); err != nil {
				rt.Fatal(err)
			}
			spec.Platforms[pl] = PlatformSpec{
				Layers: []LayerSource{{Dir: pdir}},
			}
		}

		built, err := BuildIndex(context.Background(), spec)
		if err != nil {
			rt.Fatalf("BuildIndex: %v", err)
		}

		if !slices.Equal(built.Manifests(), built.Platforms()) {
			rt.Fatalf("BuildIndex Manifests=%+v != Platforms=%+v", built.Manifests(), built.Platforms())
		}

		var a1, a2 bytes.Buffer
		if err := built.WriteArchive(&a1, archiveComp); err != nil {
			rt.Fatalf("WriteArchive a1: %v", err)
		}
		if err := built.WriteArchive(&a2, archiveComp); err != nil {
			rt.Fatalf("WriteArchive a2: %v", err)
		}
		if !bytes.Equal(a1.Bytes(), a2.Bytes()) {
			rt.Fatalf("WriteArchive non-deterministic for comp=%v archiveComp=%v", comp, archiveComp)
		}

		archFile := filepath.Join(runRoot, "out.archive")
		if err := os.WriteFile(archFile, a1.Bytes(), 0o644); err != nil {
			rt.Fatal(err)
		}
		if kind, err := DetectSource(archFile); err != nil || kind != SourceArchive {
			rt.Fatalf("DetectSource(archive) = (%v, %v), want SourceArchive", kind, err)
		}
		readArch, err := ReadSource(context.Background(), archFile)
		if err != nil {
			rt.Fatalf("ReadSource(archive): %v", err)
		}
		if readArch.Digest() != built.Digest() || !slices.Equal(readArch.Platforms(), built.Platforms()) || !slices.Equal(readArch.Manifests(), built.Manifests()) {
			rt.Fatalf("ReadSource(archive) mismatch: got (%s, %+v, %+v), want (%s, %+v, %+v)",
				readArch.Digest(), readArch.Platforms(), readArch.Manifests(), built.Digest(), built.Platforms(), built.Manifests())
		}

		layoutDir := filepath.Join(runRoot, "out-layout")
		if err := built.WriteLayout(layoutDir); err != nil {
			rt.Fatalf("WriteLayout: %v", err)
		}
		if kind, err := DetectSource(layoutDir); err != nil || kind != SourceLayout {
			rt.Fatalf("DetectSource(layout) = (%v, %v), want SourceLayout", kind, err)
		}
		readLay, err := ReadSource(context.Background(), layoutDir)
		if err != nil {
			rt.Fatalf("ReadSource(layout): %v", err)
		}
		if readLay.Digest() != built.Digest() || !slices.Equal(readLay.Platforms(), built.Platforms()) || !slices.Equal(readLay.Manifests(), built.Manifests()) {
			rt.Fatalf("ReadSource(layout) mismatch: got (%s, %+v, %+v), want (%s, %+v, %+v)",
				readLay.Digest(), readLay.Platforms(), readLay.Manifests(), built.Digest(), built.Platforms(), built.Manifests())
		}
	})
}

func TestStoreIndexWithPlatformPartialPullAndStrictPlatformErrors(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-index-with-platform"))
	ctx := context.Background()

	treeAmd := filepath.Join(scratch, "amd64")
	treeArmV6 := filepath.Join(scratch, "armv6")
	treeArmV7 := filepath.Join(scratch, "armv7")
	treeSingle := filepath.Join(scratch, "single")
	writeTree(t, treeAmd, map[string]string{"bin/app": "amd64-body"}, 0o644, time.Unix(0, 0))
	writeTree(t, treeArmV6, map[string]string{"bin/app": "armv6-body"}, 0o644, time.Unix(0, 0))
	writeTree(t, treeArmV7, map[string]string{"bin/app": "armv7-body"}, 0o644, time.Unix(0, 0))
	writeTree(t, treeSingle, map[string]string{"bin/app": "single-body"}, 0o644, time.Unix(0, 0))

	multiBuilt, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}:              {Layers: []LayerSource{{Dir: treeAmd}}},
			{OS: "linux", Architecture: "arm", Variant: "v6"}: {Layers: []LayerSource{{Dir: treeArmV6}}},
			{OS: "linux", Architecture: "arm", Variant: "v7"}: {Layers: []LayerSource{{Dir: treeArmV7}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry(WithGetenv(func(string) string { return "" }))
	multiTag := u.Host + "/team/partial-multi:v1"
	if _, err := reg.Push(ctx, multiTag, multiBuilt); err != nil {
		t.Fatal(err)
	}

	singleImg := testPlatformImage(t, v1.Platform{OS: "linux", Architecture: "amd64"}, "bin/single", "single-body")
	singleRef, err := name.ParseReference(u.Host + "/team/single:v1")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(singleRef, singleImg); err != nil {
		t.Fatal(err)
	}
	singleHash, err := singleImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	singleDigest := oci.FromV1Hash(singleHash)

	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "store")),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
		WithGetenv(func(string) string { return "" }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()

	// Pull ONLY linux/amd64 from the 3-platform remote index so arm/v6 and arm/v7 blobs remain unpulled.
	pulledAmd, err := ofs.Pull(ctx, multiTag, PullWithPlatform(Platform{OS: "linux", Architecture: "amd64"}))
	if err != nil {
		t.Fatal(err)
	}
	resolvedMulti, err := ofs.Resolve(ctx, multiTag)
	if err != nil {
		t.Fatal(err)
	}
	if resolvedMulti.Digest != multiBuilt.Digest() {
		t.Fatalf("resolvedMulti.Digest = %s, want %s", resolvedMulti.Digest, multiBuilt.Digest())
	}
	if _, err := ofs.Pull(ctx, u.Host+"/team/single:v1"); err != nil {
		t.Fatal(err)
	}

	refsBefore, err := ofs.Refs(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Exporting the full multi-platform index without IndexWithPlatform fails with ErrGone
	// because arm/v6 and arm/v7 child manifests were never pulled.
	if _, err := ofs.Index(ctx, resolvedMulti.Digest); !errors.Is(err, ErrGone) {
		t.Fatalf("ofs.Index(partially pulled multi-platform index) = %v, want ErrGone", err)
	}

	// Exporting with IndexWithPlatform(linux/amd64) verifies and wraps ONLY linux/amd64
	// with zero new refs rows!
	amdWrapped, err := ofs.Index(ctx, resolvedMulti.Digest, nil, IndexWithPlatform(Platform{OS: "linux", Architecture: "amd64"}))
	if err != nil {
		t.Fatalf("ofs.Index(resolvedMulti, IndexWithPlatform(linux/amd64)) failed: %v", err)
	}
	if len(amdWrapped.Platforms()) != 1 ||
		amdWrapped.Platforms()[0].Platform != (Platform{OS: "linux", Architecture: "amd64"}) ||
		amdWrapped.Platforms()[0].Digest != pulledAmd.Digest() {
		t.Fatalf("amdWrapped.Platforms() = %+v, want [{linux/amd64 %s}]", amdWrapped.Platforms(), pulledAmd.Digest())
	}

	refsAfter, err := ofs.Refs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(refsBefore, refsAfter) {
		t.Fatalf("IndexWithPlatform mutated refs: before=%+v after=%+v", refsBefore, refsAfter)
	}

	// Wrapped single-platform Index works with WriteLayout -> ReadLayout, Registry.Push, and BaseSource.
	outLayout := filepath.Join(scratch, "partial-exported-layout")
	if err := amdWrapped.WriteLayout(outLayout); err != nil {
		t.Fatalf("amdWrapped.WriteLayout: %v", err)
	}
	if _, err := ReadLayout(ctx, outLayout); err != nil {
		t.Fatalf("ReadLayout(partial-exported-layout): %v", err)
	}
	if _, err := ofs.Registry().Push(ctx, u.Host+"/team/republished-partial:v1", amdWrapped); err != nil {
		t.Fatalf("Push(amdWrapped): %v", err)
	}
	if _, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {Base: BaseSource{Index: amdWrapped}},
		},
	}); err != nil {
		t.Fatalf("BuildIndex over amdWrapped: %v", err)
	}

	// Strict platform refusals on multi-platform index: PlatformNotFound and PlatformAmbiguous.
	_, notFoundErr := ofs.Index(ctx, resolvedMulti.Digest, IndexWithPlatform(Platform{OS: "linux", Architecture: "riscv64"}))
	var nfPE *PlatformError
	if !errors.Is(notFoundErr, ErrPlatformMismatch) || !errors.As(notFoundErr, &nfPE) || nfPE.Kind != PlatformNotFound || nfPE.Digest != resolvedMulti.Digest {
		t.Fatalf("IndexWithPlatform(riscv64) = %v (%+v), want PlatformNotFound", notFoundErr, nfPE)
	}

	_, ambigErr := ofs.Index(ctx, resolvedMulti.Digest, IndexWithPlatform(Platform{OS: "linux", Architecture: "arm"}))
	var ambPE *PlatformError
	if !errors.Is(ambigErr, ErrPlatformMismatch) || !errors.As(ambigErr, &ambPE) || ambPE.Kind != PlatformAmbiguous || ambPE.Digest != resolvedMulti.Digest {
		t.Fatalf("IndexWithPlatform(linux/arm) = %v (%+v), want PlatformAmbiguous", ambigErr, ambPE)
	}

	// Unpulled matching platform fails as ErrGone (never hits network).
	if _, err := ofs.Index(ctx, resolvedMulti.Digest, IndexWithPlatform(Platform{OS: "linux", Architecture: "arm", Variant: "v7"})); !errors.Is(err, ErrGone) {
		t.Fatalf("IndexWithPlatform(unpulled arm/v7) = %v, want ErrGone", err)
	}

	// Standalone manifest with matching vs mismatching IndexWithPlatform.
	singleOK, err := ofs.Index(ctx, singleDigest, IndexWithPlatform(Platform{OS: "linux", Architecture: "amd64"}))
	if err != nil || len(singleOK.Platforms()) != 1 || singleOK.Platforms()[0].Digest != singleDigest {
		t.Fatalf("IndexWithPlatform(single matching) = (%+v, %v)", singleOK, err)
	}
	_, mismatchErr := ofs.Index(ctx, singleDigest, IndexWithPlatform(Platform{OS: "linux", Architecture: "arm64"}))
	var mmPE *PlatformError
	if !errors.Is(mismatchErr, ErrPlatformMismatch) || !errors.As(mismatchErr, &mmPE) ||
		mmPE.Kind != PlatformMismatch || mmPE.Digest != singleDigest ||
		mmPE.Requested != "linux/arm64" || !slices.Equal(mmPE.Available, []string{"linux/amd64"}) {
		t.Fatalf("IndexWithPlatform(single mismatch) = %v (%+v), want PlatformMismatch", mismatchErr, mmPE)
	}

	// Corrupt child descriptor guards inside ReadIndexForPlatform (missing digest, nested index mediaType,
	// negative child size, and disguised nested index blob).
	writeRawOCI := func(raw []byte) Digest {
		t.Helper()
		d := SHA256Bytes(raw)
		p := filepath.Join(scratch, "store", "oci", "blobs", d.Algorithm, d.Hex)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		return d
	}
	innerIdxRaw := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[]}`)
	innerIdxDig := writeRawOCI(innerIdxRaw)
	singleRawMan, err := singleImg.RawManifest()
	if err != nil {
		t.Fatal(err)
	}

	// Build a retained linux/arm64 child manifest (with layer + config blobs stored in oci/blobs)
	// and a retained windows/amd64 child manifest whose ConfigFile leaves OSVersion == "".
	storeImageBlobs := func(img v1.Image) (Digest, []byte) {
		t.Helper()
		layers, err := img.Layers()
		if err != nil {
			t.Fatal(err)
		}
		for _, l := range layers {
			rc, err := l.Compressed()
			if err != nil {
				t.Fatal(err)
			}
			comp, err := io.ReadAll(rc)
			_ = rc.Close()
			if err != nil {
				t.Fatal(err)
			}
			_ = writeRawOCI(comp)
		}
		rawCfg, err := img.RawConfigFile()
		if err != nil {
			t.Fatal(err)
		}
		_ = writeRawOCI(rawCfg)
		rawMan, err := img.RawManifest()
		if err != nil {
			t.Fatal(err)
		}
		return writeRawOCI(rawMan), rawMan
	}

	arm64ChildImg := mutate.MediaType(testPlatformImage(t, v1.Platform{OS: "linux", Architecture: "arm64"}, "bin/arm", "arm64-body"), types.OCIManifestSchema1)
	arm64ChildDig, arm64ChildRaw := storeImageBlobs(arm64ChildImg)

	winChildImg := mutate.MediaType(testPlatformImage(t, v1.Platform{OS: "windows", Architecture: "amd64"}, "bin/win.exe", "win-body"), types.OCIManifestSchema1)
	winChildDig, winChildRaw := storeImageBlobs(winChildImg)

	badIndexCases := []struct {
		name       string
		rawIdx     []byte
		wantKind   ArtifactErrorKind
		wantDigest Digest
	}{
		{
			name:     "missing-child-digest",
			rawIdx:   []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":10,"platform":{"os":"linux","architecture":"amd64"}}]}`),
			wantKind: ArtifactMissingDigest,
		},
		{
			name:     "nested-index-descriptor-mediatype",
			rawIdx:   []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.index.v1+json","size":` + strconv.Itoa(len(innerIdxRaw)) + `,"digest":"` + innerIdxDig.String() + `","platform":{"os":"linux","architecture":"amd64"}}]}`),
			wantKind: ArtifactNestedIndex,
		},
		{
			name:     "negative-child-descriptor-size",
			rawIdx:   []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":-1,"digest":"` + singleDigest.String() + `","platform":{"os":"linux","architecture":"amd64"}}]}`),
			wantKind: ArtifactSizeMismatch,
		},
		{
			name:       "disguised-nested-index-payload",
			rawIdx:     []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":` + strconv.Itoa(len(innerIdxRaw)) + `,"digest":"` + innerIdxDig.String() + `","platform":{"os":"linux","architecture":"amd64"}}]}`),
			wantKind:   ArtifactNestedIndex,
			wantDigest: innerIdxDig,
		},
		{
			name:       "descriptor-platform-mismatches-child-config",
			rawIdx:     []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":` + strconv.Itoa(len(arm64ChildRaw)) + `,"digest":"` + arm64ChildDig.String() + `","platform":{"os":"linux","architecture":"amd64"}}]}`),
			wantKind:   ArtifactInvalidConfig,
			wantDigest: arm64ChildDig,
		},
		{
			name:       "descriptor-mediatype-mismatches-child-manifest-mediatype",
			rawIdx:     []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":` + strconv.Itoa(len(singleRawMan)) + `,"digest":"` + singleDigest.String() + `","platform":{"os":"linux","architecture":"amd64"}}]}`),
			wantKind:   ArtifactUnsupportedMediaType,
			wantDigest: singleDigest,
		},
		{
			name:       "non-image-descriptor-mediatype",
			rawIdx:     []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.in-toto+json","size":` + strconv.Itoa(len(arm64ChildRaw)) + `,"digest":"` + arm64ChildDig.String() + `","platform":{"os":"linux","architecture":"amd64"}}]}`),
			wantKind:   ArtifactUnsupportedMediaType,
			wantDigest: arm64ChildDig,
		},
	}
	for _, tc := range badIndexCases {
		t.Run(tc.name, func(t *testing.T) {
			d := writeRawOCI(tc.rawIdx)
			_, err := ofs.Index(ctx, d, IndexWithPlatform(Platform{OS: "linux", Architecture: "amd64"}))
			var ae *ArtifactError
			if !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != tc.wantKind {
				t.Fatalf("IndexWithPlatform(%s) = %v (%+v), want %v", tc.name, err, ae, tc.wantKind)
			}
			if !tc.wantDigest.IsZero() && ae.Digest != tc.wantDigest {
				t.Fatalf("IndexWithPlatform(%s) Digest = %s, want %s", tc.name, ae.Digest, tc.wantDigest)
			}
		})
	}

	// Descriptor OSVersion ("10.0.20348.1") is preserved when child ConfigFile.OSVersion == "".
	winIdxRaw := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":` + strconv.Itoa(len(winChildRaw)) + `,"digest":"` + winChildDig.String() + `","platform":{"os":"windows","architecture":"amd64","os.version":"10.0.20348.1"}}]}`)
	winIdxDig := writeRawOCI(winIdxRaw)
	winExported, err := ofs.Index(ctx, winIdxDig, IndexWithPlatform(Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"}))
	if err != nil {
		t.Fatalf("IndexWithPlatform(windows/amd64:10.0.20348.1) failed: %v", err)
	}
	winLayoutDir := filepath.Join(scratch, "win-osver-layout")
	if err := winExported.WriteLayout(winLayoutDir); err != nil {
		t.Fatalf("winExported.WriteLayout failed: %v", err)
	}
	writtenWinIdxBytes, err := os.ReadFile(filepath.Join(winLayoutDir, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	var writtenWinIM v1.IndexManifest
	if err := json.Unmarshal(writtenWinIdxBytes, &writtenWinIM); err != nil {
		t.Fatal(err)
	}
	if len(writtenWinIM.Manifests) != 1 || writtenWinIM.Manifests[0].Platform == nil ||
		writtenWinIM.Manifests[0].Platform.OSVersion != "10.0.20348.1" {
		t.Fatalf("written index.json platform = %+v, want os.version=10.0.20348.1", writtenWinIM.Manifests)
	}
	derivedWin, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "windows", Architecture: "amd64"}: {Base: BaseSource{Index: winExported}},
		},
	})
	if err != nil {
		t.Fatalf("BuildIndex over winExported failed: %v", err)
	}
	derivedWinCF, err := derivedWin.ConfigFile(derivedWin.Platforms()[0].Digest)
	if err != nil {
		t.Fatal(err)
	}
	if derivedWinCF.OSVersion != "10.0.20348.1" {
		t.Fatalf("derivedWin ConfigFile.OSVersion = %q, want 10.0.20348.1", derivedWinCF.OSVersion)
	}
}

func TestIndexManifestsWireOrderVsCanonicalPlatformsAcrossSourcesAndStore(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-index-manifests-wire-order"))
	ctx := context.Background()

	var nilIdx *Index
	if nilIdx.Manifests() != nil {
		t.Fatalf("(*Index)(nil).Manifests() = %+v, want nil", nilIdx.Manifests())
	}

	treeDarwin := filepath.Join(scratch, "tree-darwin")
	treeLinux := filepath.Join(scratch, "tree-linux")
	writeTree(t, treeDarwin, map[string]string{"bin/app": "darwin-arm64"}, 0o644, time.Unix(0, 0))
	writeTree(t, treeLinux, map[string]string{"bin/app": "linux-amd64"}, 0o644, time.Unix(0, 0))

	// Construct a windows/amd64 base carrying OSVersion="10.0.20348.1" so we simultaneously
	// verify lossless OSVersion preservation across BuildIndex, ReadLayout, ReadSource,
	// OCIFS.LoadIndex, and OCIFS.Index.
	winBaseImg := testPlatformImage(t, v1.Platform{OS: "windows", Architecture: "amd64"}, "bin/app.exe", "win-amd64")
	winCF, err := winBaseImg.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	winCF = winCF.DeepCopy()
	winCF.OSVersion = "10.0.20348.1"
	winBaseImg, err = mutate.ConfigFile(winBaseImg, winCF)
	if err != nil {
		t.Fatal(err)
	}
	winPl := v1.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"}
	winBaseII := mutate.AppendManifests(
		mutate.IndexMediaType(v1.ImageIndex(empty.Index), types.OCIImageIndex),
		mutate.IndexAddendum{
			Add:        winBaseImg,
			Descriptor: v1.Descriptor{Platform: &winPl},
		},
	)
	winBaseLayout := filepath.Join(scratch, "win-base-layout")
	ofsSeed, err := New(WithWorkDir(filepath.Join(scratch, "seed-store")), WithPullPolicy(PullNever))
	if err != nil {
		t.Fatal(err)
	}
	defer ofsSeed.Close()
	stSeed, _, _ := ofsSeed.MountState(store.Internal{})
	winBaseDig, err := stSeed.LoadIndex(ctx, winBaseII)
	if err != nil {
		t.Fatal(err)
	}
	winBaseIdx, err := ofsSeed.Index(ctx, winBaseDig)
	if err != nil {
		t.Fatal(err)
	}
	if err := winBaseIdx.WriteLayout(winBaseLayout); err != nil {
		t.Fatal(err)
	}
	winBaseRead, err := ReadLayout(ctx, winBaseLayout)
	if err != nil {
		t.Fatal(err)
	}

	built, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}:   {Layers: []LayerSource{{Dir: treeLinux}}},
			{OS: "darwin", Architecture: "arm64"}:  {Layers: []LayerSource{{Dir: treeDarwin}}},
			{OS: "windows", Architecture: "amd64"}: {Base: BaseSource{Index: winBaseRead}},
		},
	})
	if err != nil {
		t.Fatalf("BuildIndex failed: %v", err)
	}

	darwinEntry := built.Platforms()[0]
	linuxEntry := built.Platforms()[1]
	windowsEntry := built.Platforms()[2]
	wantSorted3 := []PlatformImage{darwinEntry, linuxEntry, windowsEntry}
	if darwinEntry.Platform != (Platform{OS: "darwin", Architecture: "arm64"}) ||
		linuxEntry.Platform != (Platform{OS: "linux", Architecture: "amd64"}) ||
		windowsEntry.Platform != (Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"}) {
		t.Fatalf("unexpected BuildIndex Platforms() = %+v", built.Platforms())
	}
	if !slices.Equal(built.Manifests(), wantSorted3) {
		t.Fatalf("BuildIndex Manifests() = %+v, want %+v", built.Manifests(), wantSorted3)
	}

	// 1. Write an on-disk OCI Image Layout whose index.json lists
	//    [windows/amd64:10.0.20348.1, linux/amd64, darwin/arm64] in reverse lexical order.
	canonLayoutDir := filepath.Join(scratch, "canon-layout")
	if err := built.WriteLayout(canonLayoutDir); err != nil {
		t.Fatal(err)
	}
	var canonIM v1.IndexManifest
	rawCanonIdx, err := os.ReadFile(filepath.Join(canonLayoutDir, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(rawCanonIdx, &canonIM); err != nil {
		t.Fatal(err)
	}
	reorderedDir := filepath.Join(scratch, "reordered-layout")
	copyDirForTest(t, canonLayoutDir, reorderedDir)
	reorderedIM := v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{
			canonIM.Manifests[2], // windows/amd64:10.0.20348.1
			canonIM.Manifests[1], // linux/amd64
			canonIM.Manifests[0], // darwin/arm64
		},
	}
	reorderedIdxBytes, err := json.Marshal(reorderedIM)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(reorderedDir, "index.json"), reorderedIdxBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	wantWire3 := []PlatformImage{windowsEntry, linuxEntry, darwinEntry}

	checkIdxOrderAndClone := func(label string, idx *Index, wantPlats, wantMans []PlatformImage) {
		t.Helper()
		if !slices.Equal(idx.Platforms(), wantPlats) {
			t.Fatalf("%s: Platforms() = %+v, want %+v", label, idx.Platforms(), wantPlats)
		}
		gotMans := idx.Manifests()
		if !slices.Equal(gotMans, wantMans) {
			t.Fatalf("%s: Manifests() = %+v, want %+v", label, gotMans, wantMans)
		}
		gotMans[0] = PlatformImage{Platform: Platform{OS: "mutated", Architecture: "mutated"}}
		if !slices.Equal(idx.Manifests(), wantMans) {
			t.Fatalf("%s: mutating returned Manifests() slice mutated Index state", label)
		}
	}

	fromReadLayout, err := ReadLayout(ctx, reorderedDir)
	if err != nil {
		t.Fatalf("ReadLayout(reorderedDir): %v", err)
	}
	checkIdxOrderAndClone("ReadLayout(reorderedDir)", fromReadLayout, wantSorted3, wantWire3)

	fromReadSourceDir, err := ReadSource(ctx, reorderedDir)
	if err != nil {
		t.Fatalf("ReadSource(reorderedDir): %v", err)
	}
	checkIdxOrderAndClone("ReadSource(reorderedDir)", fromReadSourceDir, wantSorted3, wantWire3)

	// Stream reordered index to an OCI layout tar.gz archive and read back via ReadSource.
	reorderedArchPath := filepath.Join(scratch, "reordered.tar.gz")
	var archBuf bytes.Buffer
	if err := fromReadLayout.WriteArchive(&archBuf, CompressionGzip); err != nil {
		t.Fatalf("WriteArchive(reordered): %v", err)
	}
	if err := os.WriteFile(reorderedArchPath, archBuf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	fromReadSourceArch, err := ReadSource(ctx, reorderedArchPath)
	if err != nil {
		t.Fatalf("ReadSource(reorderedArchPath): %v", err)
	}
	checkIdxOrderAndClone("ReadSource(reorderedArchPath)", fromReadSourceArch, wantSorted3, wantWire3)

	// 2. OCIFS.LoadIndex (carrying OSVersion != "") + OCIFS.Index preserves wire Manifests() vs sorted Platforms().
	ofs, err := New(WithWorkDir(filepath.Join(scratch, "store")), WithPullPolicy(PullNever))
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()

	loadedTop3, err := ofs.LoadIndex(ctx, fromReadLayout)
	if err != nil {
		t.Fatalf("ofs.LoadIndex(fromReadLayout with OSVersion): %v", err)
	}
	fromStore3, err := ofs.Index(ctx, loadedTop3)
	if err != nil {
		t.Fatalf("ofs.Index(loadedTop3): %v", err)
	}
	checkIdxOrderAndClone("OCIFS.Index(loadedTop3)", fromStore3, wantSorted3, wantWire3)

	// 3. Layout directory and tar.gz archive with [linux/amd64, unknown/unknown, darwin/arm64]
	//    in ReadSource and OCIFS.Load -> OCIFS.Index: skips unknown/unknown while preserving
	//    [linux/amd64, darwin/arm64] wire Manifests() order and [darwin/arm64, linux/amd64] sorted Platforms().
	attImg := testPlatformImage(t, v1.Platform{OS: "unknown", Architecture: "unknown"}, "att.json", `{"predicateType":"test"}`)
	attRawMan, err := attImg.RawManifest()
	if err != nil {
		t.Fatal(err)
	}
	attMT, err := attImg.MediaType()
	if err != nil {
		t.Fatal(err)
	}
	attHash := sha256HashOf(attRawMan)

	attestedDir := filepath.Join(scratch, "attested-out-of-order-layout")
	copyDirForTest(t, canonLayoutDir, attestedDir)
	attestedIM := v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{
			canonIM.Manifests[1], // linux/amd64
			{
				MediaType: attMT,
				Size:      int64(len(attRawMan)),
				Digest:    attHash,
				Platform:  &v1.Platform{OS: "unknown", Architecture: "unknown"},
			},
			canonIM.Manifests[0], // darwin/arm64
		},
	}
	attestedIdxBytes, err := json.Marshal(attestedIM)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(attestedDir, "index.json"), attestedIdxBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	wantSorted2 := []PlatformImage{darwinEntry, linuxEntry}
	wantWire2 := []PlatformImage{linuxEntry, darwinEntry}

	fromAttestedDir, err := ReadSource(ctx, attestedDir)
	if err != nil {
		t.Fatalf("ReadSource(attestedDir): %v", err)
	}
	checkIdxOrderAndClone("ReadSource(attestedDir)", fromAttestedDir, wantSorted2, wantWire2)

	// Pack attestedDir (with unrewritten index.json still containing unknown/unknown!) into a tar.gz archive.
	attestedTarGz := filepath.Join(scratch, "attested-out-of-order.tar.gz")
	var rawTarGz bytes.Buffer
	gzw := gzip.NewWriter(&rawTarGz)
	tw := tar.NewWriter(gzw)
	if err := filepath.WalkDir(attestedDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || p == attestedDir {
			return walkErr
		}
		rel, err := filepath.Rel(attestedDir, p)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		if d.IsDir() {
			return tw.WriteHeader(&tar.Header{Name: relSlash + "/", Typeflag: tar.TypeDir, Mode: 0o755})
		}
		body, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := tw.WriteHeader(&tar.Header{Name: relSlash, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(body))}); err != nil {
			return err
		}
		_, err = tw.Write(body)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gzw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(attestedTarGz, rawTarGz.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}

	fromAttestedArch, err := ReadSource(ctx, attestedTarGz)
	if err != nil {
		t.Fatalf("ReadSource(attestedTarGz): %v", err)
	}
	checkIdxOrderAndClone("ReadSource(attestedTarGz)", fromAttestedArch, wantSorted2, wantWire2)

	loadedAttTop, loadedPlats, err := ofs.Load(ctx, attestedTarGz)
	if err != nil {
		t.Fatalf("ofs.Load(attestedTarGz): %v", err)
	}
	if !slices.Equal(loadedPlats, []Platform{darwinEntry.Platform, linuxEntry.Platform}) {
		t.Fatalf("ofs.Load platforms = %+v, want [darwin/arm64 linux/amd64]", loadedPlats)
	}
	fromStoreAtt, err := ofs.Index(ctx, loadedAttTop)
	if err != nil {
		t.Fatalf("ofs.Index(loadedAttTop): %v", err)
	}
	checkIdxOrderAndClone("OCIFS.Index(loadedAttTop)", fromStoreAtt, wantSorted2, wantWire2)

	// 4. Single-child IndexWithPlatform and ReadSource on docker save archive populate Manifests().
	singleSelected, err := ofs.Index(ctx, loadedTop3, IndexWithPlatform(Platform{OS: "linux", Architecture: "amd64"}))
	if err != nil {
		t.Fatalf("ofs.Index(IndexWithPlatform linux/amd64): %v", err)
	}
	checkIdxOrderAndClone("IndexWithPlatform(linux/amd64)", singleSelected, []PlatformImage{linuxEntry}, []PlatformImage{linuxEntry})

	pulledLinux, err := ofs.Pull(ctx, LocalRef(loadedTop3), PullWithPlatform(Platform{OS: "linux", Architecture: "amd64"}))
	if err != nil {
		t.Fatal(err)
	}
	dockerSaveTar := filepath.Join(scratch, "linux-docker-save.tar")
	dsf, err := os.Create(dockerSaveTar)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pulledLinux.Archive(ctx, dsf, DockerArchive); err != nil {
		_ = dsf.Close()
		t.Fatal(err)
	}
	if err := dsf.Close(); err != nil {
		t.Fatal(err)
	}
	fromDockerSave, err := ReadSource(ctx, dockerSaveTar)
	if err != nil {
		t.Fatalf("ReadSource(dockerSaveTar): %v", err)
	}
	if len(fromDockerSave.Manifests()) != 1 || !slices.Equal(fromDockerSave.Manifests(), fromDockerSave.Platforms()) ||
		fromDockerSave.Manifests()[0].Platform != (Platform{OS: "linux", Architecture: "amd64"}) {
		t.Fatalf("ReadSource(dockerSaveTar) Manifests=%+v Platforms=%+v", fromDockerSave.Manifests(), fromDockerSave.Platforms())
	}
}
