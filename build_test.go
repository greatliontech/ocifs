package ocifs

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	ggcr_transport "github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"pgregory.net/rapid"

	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/scratchtest"
)

func sha256HashOf(b []byte) v1.Hash {
	sum := sha256.Sum256(b)
	return v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(sum[:])}
}

func writeTree(t *testing.T, dir string, files map[string]string, mode os.FileMode, mtime time.Time) {
	t.Helper()
	for rel, body := range files {
		full := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(body), mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(full, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
}

func assertValidOCIIndex(t *testing.T, idx v1.ImageIndex, wantLayersPerImage int, wantIndexAnns, wantManifestAnns, wantLabels map[string]string) {
	t.Helper()
	mt, err := idx.MediaType()
	if err != nil || mt != types.OCIImageIndex {
		t.Fatalf("index MediaType = %q (%v), want %q", mt, err, types.OCIImageIndex)
	}
	rawIdx, err := idx.RawManifest()
	if err != nil {
		t.Fatal(err)
	}
	idxDig, err := idx.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if got := sha256HashOf(rawIdx); got != idxDig {
		t.Fatalf("index raw digest = %s, want %s", got, idxDig)
	}
	im, err := idx.IndexManifest()
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(im.Annotations, wantIndexAnns) {
		t.Fatalf("index Annotations = %v, want %v", im.Annotations, wantIndexAnns)
	}
	for _, md := range im.Manifests {
		if md.Platform == nil {
			t.Fatalf("index child %s missing Platform descriptor", md.Digest)
		}
		img, err := idx.Image(md.Digest)
		if err != nil {
			t.Fatal(err)
		}
		imt, err := img.MediaType()
		if err != nil || imt != types.OCIManifestSchema1 {
			t.Fatalf("child %s MediaType = %q (%v), want %q", md.Digest, imt, err, types.OCIManifestSchema1)
		}
		rawMan, err := img.RawManifest()
		if err != nil {
			t.Fatal(err)
		}
		if got := sha256HashOf(rawMan); got != md.Digest || int64(len(rawMan)) != md.Size {
			t.Fatalf("child manifest %s raw hash/size = %s/%d, want %s/%d", md.Digest, got, len(rawMan), md.Digest, md.Size)
		}
		var topMan map[string]json.RawMessage
		if err := json.Unmarshal(rawMan, &topMan); err != nil {
			t.Fatal(err)
		}
		if _, hasLayers := topMan["layers"]; !hasLayers {
			t.Fatalf("child %s raw manifest missing layers array: %s", md.Digest, rawMan)
		}
		for _, forbidden := range []string{"subject", "artifactType"} {
			if _, present := topMan[forbidden]; present {
				t.Fatalf("child %s raw manifest JSON contains forbidden key %q: %s", md.Digest, forbidden, rawMan)
			}
		}
		if len(wantManifestAnns) == 0 {
			if _, present := topMan["annotations"]; present {
				t.Fatalf("child %s raw manifest JSON unexpectedly contains annotations: %s", md.Digest, rawMan)
			}
		}
		m, err := img.Manifest()
		if err != nil {
			t.Fatal(err)
		}
		if m.Config.MediaType != types.OCIConfigJSON {
			t.Fatalf("child %s config MediaType = %q, want %q", md.Digest, m.Config.MediaType, types.OCIConfigJSON)
		}
		if len(m.Config.Annotations) != 0 || len(m.Config.URLs) != 0 || m.Config.ArtifactType != "" || m.Config.Platform != nil || len(m.Config.Data) != 0 {
			t.Fatalf("child %s config descriptor leaked extras: %+v", md.Digest, m.Config)
		}
		if !maps.Equal(m.Annotations, wantManifestAnns) {
			t.Fatalf("child %s manifest Annotations = %v, want %v", md.Digest, m.Annotations, wantManifestAnns)
		}
		if m.Subject != nil || m.ArtifactType != "" {
			t.Fatalf("child %s manifest leaked Subject=%+v ArtifactType=%q", md.Digest, m.Subject, m.ArtifactType)
		}

		rawCfg, err := img.RawConfigFile()
		if err != nil {
			t.Fatal(err)
		}
		if got := sha256HashOf(rawCfg); got != m.Config.Digest || int64(len(rawCfg)) != m.Config.Size {
			t.Fatalf("child %s config hash/size = %s/%d, want %s/%d", md.Digest, got, len(rawCfg), m.Config.Digest, m.Config.Size)
		}
		if bytes.Contains(rawCfg, []byte(`"diff_ids":null`)) {
			t.Fatalf("child %s raw config serialized null diff_ids: %s", md.Digest, rawCfg)
		}
		var topCfg map[string]json.RawMessage
		if err := json.Unmarshal(rawCfg, &topCfg); err != nil {
			t.Fatal(err)
		}
		for _, forbidden := range []string{"author", "container", "docker_version", "history"} {
			if _, present := topCfg[forbidden]; present {
				t.Fatalf("child %s raw config JSON contains forbidden key %q: %s", md.Digest, forbidden, rawCfg)
			}
		}
		cfg, err := img.ConfigFile()
		if err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(cfg.Config.Labels, wantLabels) {
			t.Fatalf("child %s Labels = %v, want %v", md.Digest, cfg.Config.Labels, wantLabels)
		}
		if cfg.Author != "" || cfg.Container != "" || cfg.DockerVersion != "" || cfg.Config.Hostname != "" || cfg.Config.Domainname != "" || cfg.Config.Image != "" || len(cfg.History) != 0 || !cfg.Created.IsZero() {
			t.Fatalf("child %s config leaked build-origin fields: %+v", md.Digest, cfg)
		}
		if cfg.OS != md.Platform.OS || cfg.Architecture != md.Platform.Architecture || cfg.Variant != md.Platform.Variant || cfg.OSVersion != md.Platform.OSVersion {
			t.Fatalf("child %s config platform (%s/%s/%s/%s) != descriptor (%+v)", md.Digest, cfg.OS, cfg.Architecture, cfg.Variant, cfg.OSVersion, md.Platform)
		}
		if cfg.RootFS.Type != "layers" {
			t.Fatalf("child %s RootFS.Type = %q, want \"layers\"", md.Digest, cfg.RootFS.Type)
		}
		layers, err := img.Layers()
		if err != nil {
			t.Fatal(err)
		}
		if len(m.Layers) != wantLayersPerImage || len(layers) != wantLayersPerImage || len(cfg.RootFS.DiffIDs) != wantLayersPerImage {
			t.Fatalf("child %s layer counts: manifest=%d img=%d diffIDs=%d, want %d", md.Digest, len(m.Layers), len(layers), len(cfg.RootFS.DiffIDs), wantLayersPerImage)
		}
		for i, l := range layers {
			compRC, err := l.Compressed()
			if err != nil {
				t.Fatal(err)
			}
			compBytes, err := io.ReadAll(compRC)
			_ = compRC.Close()
			if err != nil {
				t.Fatal(err)
			}
			if got := sha256HashOf(compBytes); got != m.Layers[i].Digest || int64(len(compBytes)) != m.Layers[i].Size {
				t.Fatalf("child %s layer %d compressed hash/size = %s/%d, want %s/%d", md.Digest, i, got, len(compBytes), m.Layers[i].Digest, m.Layers[i].Size)
			}
			uncompRC, err := l.Uncompressed()
			if err != nil {
				t.Fatal(err)
			}
			uncompBytes, err := io.ReadAll(uncompRC)
			_ = uncompRC.Close()
			if err != nil {
				t.Fatal(err)
			}
			if got := sha256HashOf(uncompBytes); got != cfg.RootFS.DiffIDs[i] {
				t.Fatalf("child %s layer %d uncompressed DiffID = %s, want %s", md.Digest, i, got, cfg.RootFS.DiffIDs[i])
			}
		}
	}
}

func TestBuildIndexDeterminismCompressionAndLayerCaching(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-build"))

	shared1 := filepath.Join(scratch, "shared1")
	shared2 := filepath.Join(scratch, "shared2")
	amd1 := filepath.Join(scratch, "amd1")
	amd2 := filepath.Join(scratch, "amd2")
	armv71 := filepath.Join(scratch, "armv7-1")
	armv72 := filepath.Join(scratch, "armv7-2")

	sharedFiles := map[string]string{
		"etc/ca-bundle.crt": "COMMON_CA_BUNDLE",
		"usr/share/data":    strings.Repeat("compressible-shared-payload-", 32),
	}
	amdFiles := map[string]string{"bin/app": "elf-amd64", "bin/helper": "sh-helper"}
	armFiles := map[string]string{"bin/app": "elf-armv7", "bin/helper": "sh-helper"}

	writeTree(t, shared1, sharedFiles, 0o600, time.Date(2020, 2, 3, 4, 5, 6, 0, time.UTC))
	writeTree(t, amd1, amdFiles, 0o600, time.Date(2020, 2, 3, 4, 5, 6, 0, time.UTC))
	writeTree(t, armv71, armFiles, 0o600, time.Date(2020, 2, 3, 4, 5, 6, 0, time.UTC))

	writeTree(t, shared2, sharedFiles, 0o777, time.Date(2026, 11, 10, 9, 8, 7, 0, time.UTC))
	writeTree(t, amd2, amdFiles, 0o777, time.Date(2026, 11, 10, 9, 8, 7, 0, time.UTC))
	writeTree(t, armv72, armFiles, 0o777, time.Date(2026, 11, 10, 9, 8, 7, 0, time.UTC))

	for _, tc := range []struct {
		name        string
		comp        Compression
		wantMedia   types.MediaType
		checkHeader func(t *testing.T, compBytes []byte)
	}{
		{
			name:      "gzip-default",
			comp:      CompressionGzip,
			wantMedia: types.OCILayer,
			checkHeader: func(t *testing.T, compBytes []byte) {
				gr, err := gzip.NewReader(bytes.NewReader(compBytes))
				if err != nil {
					t.Fatal(err)
				}
				defer gr.Close()
				if !gr.ModTime.IsZero() || gr.OS != 255 {
					t.Fatalf("gzip header ModTime=%v OS=%d, want zero and 255", gr.ModTime, gr.OS)
				}
			},
		},
		{
			name:      "zstd",
			comp:      CompressionZstd,
			wantMedia: types.OCILayerZStd,
			checkHeader: func(t *testing.T, compBytes []byte) {
				if len(compBytes) < 4 || compBytes[0] != 0x28 || compBytes[1] != 0xb5 || compBytes[2] != 0x2f || compBytes[3] != 0xfd {
					t.Fatalf("missing zstd frame magic: %x", compBytes[:min(4, len(compBytes))])
				}
			},
		},
		{
			name:        "uncompressed",
			comp:        CompressionNone,
			wantMedia:   types.OCIUncompressedLayer,
			checkHeader: func(t *testing.T, _ []byte) {},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec1 := BuildSpec{
				Compression: tc.comp,
				Config: ImageConfig{
					Entrypoint:                []string{"/bin/app", "--run"},
					RequireEntrypointInLayers: true,
				},
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "arm", Variant: "v7"}: {
						Layers: []LayerSource{
							{Dir: shared1},
							{Dir: armv71, Executables: []string{"/bin/helper"}, RequireExecutables: true},
						},
					},
					{OS: "linux", Architecture: "amd64"}: {
						Layers: []LayerSource{
							{Dir: shared1},
							{Dir: amd1, Executables: []string{"/bin/helper"}, RequireExecutables: true},
						},
					},
				},
			}
			spec2 := BuildSpec{
				Compression: tc.comp,
				Config: ImageConfig{
					Entrypoint:                []string{"/bin/app", "--run"},
					RequireEntrypointInLayers: true,
				},
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "amd64"}: {
						Layers: []LayerSource{
							{Dir: shared2},
							{Dir: amd2, Executables: []string{"/bin/helper"}, RequireExecutables: true},
						},
					},
					{OS: "linux", Architecture: "arm", Variant: "v7"}: {
						Layers: []LayerSource{
							{Dir: shared2},
							{Dir: armv72, Executables: []string{"/bin/helper"}, RequireExecutables: true},
						},
					},
				},
			}

			b1, err := BuildIndex(context.Background(), spec1)
			if err != nil {
				t.Fatal(err)
			}
			b2, err := BuildIndex(context.Background(), spec2)
			if err != nil {
				t.Fatal(err)
			}
			if b1.Digest() != b2.Digest() {
				t.Fatalf("non-deterministic index digest (%s): %s vs %s", tc.name, b1.Digest(), b2.Digest())
			}
			p1 := b1.Platforms()
			p2 := b2.Platforms()
			if !slices.Equal(p1, p2) || len(p1) != 2 {
				t.Fatalf("Platforms mismatch: %+v vs %+v", p1, p2)
			}
			if p1[0].Platform != (Platform{OS: "linux", Architecture: "amd64"}) || p1[1].Platform != (Platform{OS: "linux", Architecture: "arm", Variant: "v7"}) {
				t.Fatalf("unexpected canonical platform order/variant: %+v", p1)
			}
			assertValidOCIIndex(t, b1.imageIndex(), 2, nil, nil, nil)

			// Verify shared layer 0 has identical digest across both platforms and expected mediaType.
			img0, err := b1.imageIndex().Image(oci.ToV1Hash(p1[0].Digest))
			if err != nil {
				t.Fatal(err)
			}
			img1, err := b1.imageIndex().Image(oci.ToV1Hash(p1[1].Digest))
			if err != nil {
				t.Fatal(err)
			}
			m0, _ := img0.Manifest()
			m1, _ := img1.Manifest()
			if m0.Layers[0].Digest != m1.Layers[0].Digest || m0.Layers[0].MediaType != tc.wantMedia {
				t.Fatalf("shared layer 0 mismatch: %+v vs %+v (want mediaType %s)", m0.Layers[0], m1.Layers[0], tc.wantMedia)
			}
			ls0, _ := img0.Layers()
			rc, err := ls0[0].Compressed()
			if err != nil {
				t.Fatal(err)
			}
			compBytes, err := io.ReadAll(rc)
			_ = rc.Close()
			if err != nil {
				t.Fatal(err)
			}
			tc.checkHeader(t, compBytes)

			cfg0, _ := img0.ConfigFile()
			if tc.comp != CompressionNone && m0.Layers[0].Digest == cfg0.RootFS.DiffIDs[0] {
				t.Fatalf("%s compressed digest unexpectedly equaled uncompressed DiffID %s", tc.name, m0.Layers[0].Digest)
			}
		})
	}

	// Zero-layer scratch build produces valid empty JSON arrays for layers and diff_ids.
	zeroIdx, err := BuildIndex(context.Background(), BuildSpec{
		Config: ImageConfig{
			Cmd:         []string{"/ko-app"},
			Env:         []string{"MODE=data-only"},
			Labels:      map[string]string{"org.example.role": "config"},
			Annotations: map[string]string{"org.example.manifest": "zero-layer"},
		},
		Annotations: map[string]string{"org.example.index": "top"},
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {},
		},
	})
	if err != nil {
		t.Fatalf("zero-layer BuildIndex failed: %v", err)
	}
	assertValidOCIIndex(
		t,
		zeroIdx.imageIndex(),
		0,
		map[string]string{"org.example.index": "top"},
		map[string]string{"org.example.manifest": "zero-layer"},
		map[string]string{"org.example.role": "config"},
	)
}

func TestBuildIndexFullConfigOverridesSymlinksAndBaseInheritance(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-build-full"))

	// 1. Build a dirty remote base index carrying upstream history, author, labels,
	//    annotations, subject, artifactType, env, user, workdir, cmd, ports, volumes.
	dirtyBaseCfg := &v1.ConfigFile{
		OS:            "linux",
		Architecture:  "arm64",
		Variant:       "v8",
		Author:        "Upstream Author",
		Container:     "container-123",
		DockerVersion: "27.0.0",
		Created:       v1.Time{Time: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)},
		History:       []v1.History{{CreatedBy: "RUN apk add musl"}},
		RootFS:        v1.RootFS{Type: "layers"},
		Config: v1.Config{
			Hostname:     "upstream-host",
			Domainname:   "upstream.invalid",
			Image:        "sha256:" + strings.Repeat("11", 32),
			User:         "1001:1001",
			WorkingDir:   "/srv/base",
			Entrypoint:   []string{"/sbin/tini", "--"},
			Cmd:          []string{"/bin/base-default"},
			Env:          []string{"PATH=/usr/local/bin:/usr/bin", "BASE_ONLY=keep", "OVERRIDE_ME=from-base"},
			ExposedPorts: map[string]struct{}{"8080/tcp": {}},
			Volumes:      map[string]struct{}{"/var/lib/base": {}},
			StopSignal:   "SIGINT",
			Labels:       map[string]string{"org.upstream.base": "must-strip"},
		},
	}
	baseArm, err := mutate.ConfigFile(empty.Image, dirtyBaseCfg)
	if err != nil {
		t.Fatal(err)
	}
	baseArm = appendSingleFileLayer(t, baseArm, "lib/ld-musl-aarch64.so.1", "musl-v1")
	baseArm = extraManifestMetaImage{
		Image:        baseArm,
		annotations:  map[string]string{"org.upstream.manifest": "must-strip"},
		subject:      &v1.Descriptor{MediaType: types.OCIManifestSchema1, Size: 10, Digest: v1.Hash{Algorithm: "sha256", Hex: strings.Repeat("ab", 32)}},
		artifactType: "application/vnd.upstream.base+json",
		cfgAnns:      map[string]string{"org.upstream.cfg": "must-strip"},
		cfgURLs:      []string{"https://upstream.invalid/cfg"},
	}
	armPl := v1.Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}
	remoteBaseIdx := mutate.AppendManifests(empty.Index, mutate.IndexAddendum{
		Add:        baseArm,
		Descriptor: v1.Descriptor{Platform: &armPl},
	})
	remoteBaseDigest, err := remoteBaseIdx.Digest()
	if err != nil {
		t.Fatal(err)
	}
	baseTagRef, err := name.ParseReference(u.Host + "/bases/runtime:v1")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.WriteIndex(baseTagRef, remoteBaseIdx); err != nil {
		t.Fatal(err)
	}
	remoteBaseRef := u.Host + "/bases/runtime@" + remoteBaseDigest.String()

	// 2. Build a local *Index base for linux/amd64 to test BaseSource{Index: localBase}.
	localBaseDir := filepath.Join(scratch, "local-base")
	writeTree(t, localBaseDir, map[string]string{"etc/os-release": "ID=ocifs-local-base\n"}, 0o644, time.Unix(0, 0))
	localBaseIdx, err := BuildIndex(context.Background(), BuildSpec{
		Config: ImageConfig{
			User:       "2000:2000",
			WorkingDir: "/opt/service",
			Env:        []string{"LOCAL_BASE=1", "SHARED=base"},
		},
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: localBaseDir}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 3. Prepare layer tree with safe relative/absolute symlinks (including a dangling
	//    in-root symlink so we prove host symlinks are never dereferenced!), per-layer
	//    default UID/GID, EntryOverride modes/UID/GID, and case-collision opt-out.
	appLayerDir := filepath.Join(scratch, "app-layer")
	writeTree(t, appLayerDir, map[string]string{
		"opt/service/bin/server": "server-binary",
		"etc/secret.key":         "top-secret-key",
		"var/cache/placeholder":  "cache",
	}, 0o644, time.Unix(0, 0))
	if runtime.GOOS != "windows" {
		// Safe relative symlink inside root, safe ../../ symlink reaching root without
		// escaping, and safe absolute container symlink (dangling on host!).
		if err := os.Symlink("server", filepath.Join(appLayerDir, "opt", "service", "bin", "current")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("../../../etc/secret.key", filepath.Join(appLayerDir, "opt", "service", "bin", "key-ref")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("/lib/ld-musl-aarch64.so.1", filepath.Join(appLayerDir, "opt", "service", "loader")); err != nil {
			t.Fatal(err)
		}
	}

	secretMode := fs.FileMode(0o400)
	setuidMode := fs.FileMode(0o755) | fs.ModeSetuid
	cacheDirMode := fs.FileMode(0o750)
	rootUID := 0
	secretGID := 42

	overrides := map[string]EntryOverride{
		"/etc/secret.key":         {Mode: &secretMode, UID: &rootUID, GID: &secretGID},
		"/opt/service/bin/server": {Mode: &setuidMode},
		"/var/cache":              {Mode: &cacheDirMode},
	}
	if runtime.GOOS != "windows" {
		overrides["/opt/service/bin/current"] = EntryOverride{UID: &rootUID, GID: &secretGID}
	}

	derived, err := BuildIndex(context.Background(), BuildSpec{
		Compression: CompressionZstd,
		Annotations: map[string]string{"org.opencontainers.image.version": "2.0.0"},
		Config: ImageConfig{
			Entrypoint:                []string{"/opt/service/bin/server"},
			RequireEntrypointInLayers: true,
			Cmd:                       []string{"--port=9090"},
			Env:                       []string{"OVERRIDE_ME=from-global", "GLOBAL_VAR=yes", "SHARED=global"},
			ExposedPorts:              []string{"9090/tcp"},
			Volumes:                   []string{"/var/cache"},
			StopSignal:                "SIGTERM",
			Labels:                    map[string]string{"app.tier": "backend", "app.override": "global"},
			Annotations:               map[string]string{"manifest.scope": "global", "manifest.override": "global"},
		},
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "arm64"}: {
				Base: BaseSource{Ref: remoteBaseRef},
				Layers: []LayerSource{{
					Dir:       appLayerDir,
					UID:       500,
					GID:       500,
					Overrides: overrides,
				}},
				Config: &ImageConfig{
					Env:         []string{"PLAT=arm64"},
					Labels:      map[string]string{"app.override": "arm64"},
					Annotations: map[string]string{"manifest.override": "arm64"},
				},
			},
			{OS: "linux", Architecture: "amd64"}: {
				Base: BaseSource{Index: localBaseIdx},
				Layers: []LayerSource{{
					Dir:       appLayerDir,
					UID:       500,
					GID:       500,
					Overrides: overrides,
				}},
				Config: &ImageConfig{
					ClearBaseEnv: true,
					User:         "3000:3000",
					WorkingDir:   "/var/cache",
					Env:          []string{"PLAT=amd64"},
					Labels:       map[string]string{"app.override": "amd64"},
					Annotations:  map[string]string{"manifest.override": "amd64"},
				},
			},
		},
	}, BuildWithRegistry(NewRegistry(WithGetenv(func(string) string { return "" }))))
	if err != nil {
		t.Fatalf("derived BuildIndex failed: %v", err)
	}

	// Verify arm64 child inherited base User, WorkingDir, BASE_ONLY env, 8080/tcp port,
	// /var/lib/base volume, and Variant="v8" while stripping all upstream base labels/annotations/history.
	plats := derived.Platforms()
	if len(plats) != 2 || plats[0].Platform != (Platform{OS: "linux", Architecture: "amd64"}) || plats[1].Platform != (Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}) {
		t.Fatalf("derived Platforms = %+v", plats)
	}

	armImg, err := derived.imageIndex().Image(oci.ToV1Hash(plats[1].Digest))
	if err != nil {
		t.Fatal(err)
	}
	armCfg, err := armImg.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	if armCfg.Config.User != "1001:1001" || armCfg.Config.WorkingDir != "/srv/base" || armCfg.Config.StopSignal != "SIGTERM" {
		t.Fatalf("arm64 inherited/overridden config unexpected: %+v", armCfg.Config)
	}
	wantArmEnv := []string{
		"PATH=/usr/local/bin:/usr/bin",
		"BASE_ONLY=keep",
		"OVERRIDE_ME=from-global",
		"GLOBAL_VAR=yes",
		"SHARED=global",
		"PLAT=arm64",
	}
	if !slices.Equal(armCfg.Config.Env, wantArmEnv) {
		t.Fatalf("arm64 Env = %v, want %v", armCfg.Config.Env, wantArmEnv)
	}
	if _, ok := armCfg.Config.ExposedPorts["8080/tcp"]; !ok {
		t.Fatalf("arm64 lost base ExposedPorts: %v", armCfg.Config.ExposedPorts)
	}
	if _, ok := armCfg.Config.ExposedPorts["9090/tcp"]; !ok {
		t.Fatalf("arm64 missing added ExposedPort 9090/tcp: %v", armCfg.Config.ExposedPorts)
	}
	if _, ok := armCfg.Config.Volumes["/var/lib/base"]; !ok {
		t.Fatalf("arm64 lost base Volume /var/lib/base: %v", armCfg.Config.Volumes)
	}
	if _, ok := armCfg.Config.Volumes["/var/cache"]; !ok {
		t.Fatalf("arm64 missing added Volume /var/cache: %v", armCfg.Config.Volumes)
	}
	if !maps.Equal(armCfg.Config.Labels, map[string]string{"app.tier": "backend", "app.override": "arm64"}) {
		t.Fatalf("arm64 Labels = %v", armCfg.Config.Labels)
	}
	armMan, err := armImg.Manifest()
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(armMan.Annotations, map[string]string{"manifest.scope": "global", "manifest.override": "arm64"}) {
		t.Fatalf("arm64 manifest Annotations = %v", armMan.Annotations)
	}
	if armMan.Subject != nil || armMan.ArtifactType != "" {
		t.Fatalf("arm64 manifest leaked base Subject=%+v ArtifactType=%q", armMan.Subject, armMan.ArtifactType)
	}
	if len(armMan.Config.Annotations) != 0 || len(armMan.Config.URLs) != 0 {
		t.Fatalf("arm64 config descriptor leaked base extras: %+v", armMan.Config)
	}
	if armCfg.Author != "" || armCfg.Container != "" || armCfg.DockerVersion != "" || len(armCfg.History) != 0 || !armCfg.Created.IsZero() || armCfg.Config.Hostname != "" || armCfg.Config.Domainname != "" || armCfg.Config.Image != "" {
		t.Fatalf("arm64 config leaked base origin fields: %+v", armCfg)
	}

	// Verify amd64 child cleared base env via ClearBaseEnv and applied User/WorkingDir overrides.
	amdImg, err := derived.imageIndex().Image(oci.ToV1Hash(plats[0].Digest))
	if err != nil {
		t.Fatal(err)
	}
	amdCfg, err := amdImg.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	if amdCfg.Config.User != "3000:3000" || amdCfg.Config.WorkingDir != "/var/cache" {
		t.Fatalf("amd64 User/WorkingDir = %q / %q", amdCfg.Config.User, amdCfg.Config.WorkingDir)
	}
	wantAmdEnv := []string{"OVERRIDE_ME=from-global", "GLOBAL_VAR=yes", "SHARED=global", "PLAT=amd64"}
	if !slices.Equal(amdCfg.Config.Env, wantAmdEnv) {
		t.Fatalf("amd64 Env with ClearBaseEnv = %v, want %v", amdCfg.Config.Env, wantAmdEnv)
	}

	// Inspect the added PAX tar layer headers directly to verify default UID/GID (500:500),
	// EntryOverride Mode/UID/GID, setuid bit 04755, and TypeSymlink targets!
	amdLayers, err := amdImg.Layers()
	if err != nil || len(amdLayers) != 2 {
		t.Fatalf("amd64 layers = %d (%v), want 2", len(amdLayers), err)
	}
	uncompRC, err := amdLayers[1].Uncompressed()
	if err != nil {
		t.Fatal(err)
	}
	defer uncompRC.Close()
	tr := tar.NewReader(uncompRC)
	headers := make(map[string]*tar.Header)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		cp := *hdr
		headers[hdr.Name] = &cp
	}
	if h := headers["etc/secret.key"]; h == nil || h.Mode != 0o400 || h.Uid != 0 || h.Gid != 42 {
		t.Fatalf("etc/secret.key header = %+v, want mode=0400 uid=0 gid=42", h)
	}
	if h := headers["opt/service/bin/server"]; h == nil || h.Mode != 0o4755 || h.Uid != 500 || h.Gid != 500 {
		t.Fatalf("opt/service/bin/server header = %+v, want mode=04755 uid=500 gid=500", h)
	}
	if h := headers["var/cache/"]; h == nil || h.Mode != 0o750 || h.Uid != 500 || h.Gid != 500 {
		t.Fatalf("var/cache/ header = %+v, want mode=0750 uid=500 gid=500", h)
	}
	if runtime.GOOS != "windows" {
		if h := headers["opt/service/bin/current"]; h == nil || h.Typeflag != tar.TypeSymlink || h.Linkname != "server" || h.Uid != 0 || h.Gid != 42 {
			t.Fatalf("symlink current header = %+v", h)
		}
		if h := headers["opt/service/loader"]; h == nil || h.Typeflag != tar.TypeSymlink || h.Linkname != "/lib/ld-musl-aarch64.so.1" {
			t.Fatalf("symlink loader header = %+v", h)
		}

		// ForbidSymlinks=true rejects even safe in-rootfs symlinks.
		var forbidBE *BuildError
		if _, err := BuildIndex(context.Background(), BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: appLayerDir, ForbidSymlinks: true}}},
			},
		}); errors.Is(err, ErrBuildSpec) || !errors.As(err, &forbidBE) || forbidBE.Kind != BuildSymlink || forbidBE.LayerIndex != 0 {
			t.Fatalf("ForbidSymlinks=true = %v (%+v), want operational BuildSymlink", err, forbidBE)
		}

		// Root-escaping symlinks (both relative and absolute /../) are rejected!
		for name, badTarget := range map[string]string{
			"rel-root-escape":    "../etc/passwd",
			"nested-root-escape": "../../etc/passwd",
			"abs-dotdot-escape":  "/../etc/passwd",
			"abs-deep-escape":    "/usr/../../etc/passwd",
		} {
			badSymDir := filepath.Join(scratch, "badsym-"+name)
			if err := os.MkdirAll(filepath.Join(badSymDir, "a"), 0o755); err != nil {
				t.Fatal(err)
			}
			linkLoc := filepath.Join(badSymDir, "link")
			if name == "nested-root-escape" {
				linkLoc = filepath.Join(badSymDir, "a", "link")
			}
			if err := os.Symlink(badTarget, linkLoc); err != nil {
				t.Fatal(err)
			}
			var escBE *BuildError
			var escAE *ArtifactError
			if _, err := BuildIndex(context.Background(), BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: badSymDir}}},
				},
			}); errors.Is(err, ErrBuildSpec) || !errors.As(err, &escBE) || escBE.Kind != BuildSymlink || !errors.As(err, &escAE) || escAE.Kind != ArtifactPathTraversal {
				t.Fatalf("case %s (%q) = %v (%+v), want operational BuildSymlink wrapping ArtifactPathTraversal", name, badTarget, err, escBE)
			}
		}
	}

	// ClearEntrypoint and ClearCmd clear inherited base Entrypoint and Cmd.
	clearedIdx, err := BuildIndex(context.Background(), BuildSpec{
		Config: ImageConfig{
			ClearEntrypoint: true,
			ClearCmd:        true,
		},
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "arm64", Variant: "v8"}: {Base: BaseSource{Ref: remoteBaseRef}},
		},
	})
	if err != nil {
		t.Fatalf("ClearEntrypoint/ClearCmd BuildIndex failed: %v", err)
	}
	clearedCF, err := clearedIdx.ConfigFile(clearedIdx.Platforms()[0].Digest)
	if err != nil {
		t.Fatal(err)
	}
	if len(clearedCF.Config.Entrypoint) != 0 || len(clearedCF.Config.Cmd) != 0 {
		t.Fatalf("ClearEntrypoint/ClearCmd left Entrypoint=%v Cmd=%v", clearedCF.Config.Entrypoint, clearedCF.Config.Cmd)
	}

	// Case-colliding paths are rejected by default and permitted when AllowCaseCollisions=true.
	caseDir := filepath.Join(scratch, "case-collision")
	writeTree(t, caseDir, map[string]string{"app/ReadMe": "A", "app/readme": "B"}, 0o644, time.Unix(0, 0))
	if entries, err := os.ReadDir(filepath.Join(caseDir, "app")); err == nil && len(entries) == 2 {
		var caseBE *BuildError
		if _, err := BuildIndex(context.Background(), BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: caseDir}}},
			},
		}); errors.Is(err, ErrBuildSpec) || !errors.As(err, &caseBE) || caseBE.Kind != BuildCaseCollision || caseBE.LayerIndex != 0 {
			t.Fatalf("default case collision = %v (%+v), want operational BuildCaseCollision", err, caseBE)
		}
		if _, err := BuildIndex(context.Background(), BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: caseDir, AllowCaseCollisions: true}}},
			},
		}); err != nil {
			t.Fatalf("AllowCaseCollisions=true failed: %v", err)
		}
	}
}

func appendSingleFileLayer(t *testing.T, base v1.Image, file, content string) v1.Image {
	t.Helper()
	tmp := testPlatformImage(t, v1.Platform{OS: "linux", Architecture: "arm64"}, file, content)
	layers, err := tmp.Layers()
	if err != nil {
		t.Fatal(err)
	}
	out, err := mutate.AppendLayers(base, layers[0])
	if err != nil {
		t.Fatal(err)
	}
	return out
}

type extraManifestMetaImage struct {
	v1.Image
	annotations  map[string]string
	subject      *v1.Descriptor
	artifactType string
	cfgAnns      map[string]string
	cfgURLs      []string
}

func (e extraManifestMetaImage) Manifest() (*v1.Manifest, error) {
	m, err := e.Image.Manifest()
	if err != nil {
		return nil, err
	}
	cp := m.DeepCopy()
	cp.Annotations = e.annotations
	cp.Subject = e.subject
	cp.ArtifactType = e.artifactType
	cp.Config.Annotations = e.cfgAnns
	cp.Config.URLs = e.cfgURLs
	return cp, nil
}

func (e extraManifestMetaImage) RawManifest() ([]byte, error) {
	m, err := e.Manifest()
	if err != nil {
		return nil, err
	}
	return json.Marshal(m)
}

func (e extraManifestMetaImage) Digest() (v1.Hash, error) {
	raw, err := e.RawManifest()
	if err != nil {
		return v1.Hash{}, err
	}
	return sha256HashOf(raw), nil
}

func (e extraManifestMetaImage) Size() (int64, error) {
	raw, err := e.RawManifest()
	if err != nil {
		return 0, err
	}
	return int64(len(raw)), nil
}

func TestBuildIndexValidationRejections(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, map[string]string{"bin/app": "ok"}, 0o644, time.Unix(0, 0))
	amdPlat := Platform{OS: "linux", Architecture: "amd64"}
	baseIdx, err := BuildIndex(context.Background(), BuildSpec{
		Platforms: map[Platform]PlatformSpec{amdPlat: {}},
	})
	if err != nil {
		t.Fatal(err)
	}
	neg := -1
	badTypeMode := fs.ModeDir | 0o755

	cases := map[string]BuildSpec{
		"bad-compression": {
			Compression: Compression(99),
			Platforms:   map[Platform]PlatformSpec{amdPlat: {}},
		},
		"no-platforms": {},
		"uppercase-platform": {
			Platforms: map[Platform]PlatformSpec{{OS: "LINUX", Architecture: "amd64"}: {}},
		},
		"slash-variant-platform": {
			Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "arm", Variant: "v7/extra"}: {}},
		},
		"empty-arch-platform": {
			Platforms: map[Platform]PlatformSpec{{OS: "linux"}: {}},
		},
		"osversion-on-platform-key": {
			Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64", OSVersion: "6.1"}: {}},
		},
		"mutually-exclusive-base": {
			Platforms: map[Platform]PlatformSpec{
				amdPlat: {
					Base: BaseSource{
						Ref:   "ghcr.io/org/base@sha256:" + strings.Repeat("a", 64),
						Index: baseIdx,
					},
				},
			},
		},
		"unpinned-base-ref": {
			Platforms: map[Platform]PlatformSpec{
				amdPlat: {Base: BaseSource{Ref: "ghcr.io/org/base:v1"}},
			},
		},
		"local-namespace-base-ref": {
			Platforms: map[Platform]PlatformSpec{
				amdPlat: {Base: BaseSource{Ref: "ocifs.local/org/base@sha256:" + strings.Repeat("a", 64)}},
			},
		},
		"mismatched-local-base-platform": {
			Platforms: map[Platform]PlatformSpec{
				{OS: "linux", Architecture: "arm64"}: {Base: BaseSource{Index: baseIdx}},
			},
		},
		"dotdot-entrypoint": {
			Config:    ImageConfig{Entrypoint: []string{"/bin/../bin/app"}},
			Platforms: map[Platform]PlatformSpec{amdPlat: {}},
		},
		"clear-and-set-entrypoint": {
			Config:    ImageConfig{Entrypoint: []string{"/bin/app"}, ClearEntrypoint: true},
			Platforms: map[Platform]PlatformSpec{amdPlat: {}},
		},
		"clear-and-set-cmd": {
			Config:    ImageConfig{Cmd: []string{"--help"}, ClearCmd: true},
			Platforms: map[Platform]PlatformSpec{amdPlat: {}},
		},
		"missing-required-entrypoint": {
			Config:    ImageConfig{Entrypoint: []string{"/bin/missing"}, RequireEntrypointInLayers: true},
			Platforms: map[Platform]PlatformSpec{amdPlat: {Layers: []LayerSource{{Dir: dir}}}},
		},
		"relative-required-entrypoint": {
			Config:    ImageConfig{Entrypoint: []string{"app"}, RequireEntrypointInLayers: true},
			Platforms: map[Platform]PlatformSpec{amdPlat: {Layers: []LayerSource{{Dir: dir}}}},
		},
		"missing-required-executable": {
			Platforms: map[Platform]PlatformSpec{
				amdPlat: {
					Layers: []LayerSource{{
						Dir:                dir,
						Executables:        []string{"/bin/missing-helper"},
						RequireExecutables: true,
					}},
				},
			},
		},
		"env-missing-equals": {
			Config:    ImageConfig{Env: []string{"NO_EQUALS"}},
			Platforms: map[Platform]PlatformSpec{amdPlat: {}},
		},
		"env-empty-key": {
			Config:    ImageConfig{Env: []string{"=val"}},
			Platforms: map[Platform]PlatformSpec{amdPlat: {}},
		},
		"env-newline": {
			Config:    ImageConfig{Env: []string{"K=line1\nline2"}},
			Platforms: map[Platform]PlatformSpec{amdPlat: {}},
		},
		"env-nul": {
			Config:    ImageConfig{Env: []string{"K=a\x00b"}},
			Platforms: map[Platform]PlatformSpec{amdPlat: {}},
		},
		"bad-exposed-port": {
			Config:    ImageConfig{ExposedPorts: []string{"99999/tcp"}},
			Platforms: map[Platform]PlatformSpec{amdPlat: {}},
		},
		"unmatched-override": {
			Platforms: map[Platform]PlatformSpec{
				amdPlat: {
					Layers: []LayerSource{{
						Dir:       dir,
						Overrides: map[string]EntryOverride{"/bin/nonexistent": {UID: &neg}},
					}},
				},
			},
		},
		"negative-layer-uid": {
			Platforms: map[Platform]PlatformSpec{
				amdPlat: {Layers: []LayerSource{{Dir: dir, UID: -1}}},
			},
		},
		"invalid-override-mode-bits": {
			Platforms: map[Platform]PlatformSpec{
				amdPlat: {
					Layers: []LayerSource{{
						Dir:       dir,
						Overrides: map[string]EntryOverride{"/bin/app": {Mode: &badTypeMode}},
					}},
				},
			},
		},
	}

	for name, spec := range cases {
		if _, err := BuildIndex(context.Background(), spec); err == nil {
			t.Fatalf("case %s succeeded unexpectedly", name)
		}
	}
}

func TestPropertyBuildIndexEnvMergeAndDeterminism(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		keyPool := rapid.SampledFrom([]string{"A", "B", "C", "D", "PATH"})
		valPool := rapid.StringMatching(`[a-z0-9]{0,6}`)
		drawEnv := func(label string) []string {
			pairs := rapid.SliceOfN(rapid.Custom(func(rt *rapid.T) string {
				return keyPool.Draw(rt, "k") + "=" + valPool.Draw(rt, "v")
			}), 0, 5).Draw(rt, label)
			return pairs
		}

		baseEnv := drawEnv("baseEnv")
		globalEnv := drawEnv("globalEnv")
		platEnv := drawEnv("platEnv")
		clearBase := rapid.Bool().Draw(rt, "clearBase")

		baseIdx, err := BuildIndex(context.Background(), BuildSpec{
			Compression: CompressionNone,
			Config:      ImageConfig{Env: baseEnv},
			Platforms:   map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {}},
		})
		if err != nil {
			rt.Fatal(err)
		}

		built1, err := BuildIndex(context.Background(), BuildSpec{
			Compression: CompressionNone,
			Config:      ImageConfig{Env: globalEnv},
			Platforms: map[Platform]PlatformSpec{
				{OS: "linux", Architecture: "amd64"}: {
					Base: BaseSource{Index: baseIdx},
					Config: &ImageConfig{
						ClearBaseEnv: clearBase,
						Env:          platEnv,
					},
				},
			},
		})
		if err != nil {
			rt.Fatal(err)
		}
		built2, err := BuildIndex(context.Background(), BuildSpec{
			Compression: CompressionNone,
			Config:      ImageConfig{Env: slices.Clone(globalEnv)},
			Platforms: map[Platform]PlatformSpec{
				{OS: "linux", Architecture: "amd64"}: {
					Base: BaseSource{Index: baseIdx},
					Config: &ImageConfig{
						ClearBaseEnv: clearBase,
						Env:          slices.Clone(platEnv),
					},
				},
			},
		})
		if err != nil {
			rt.Fatal(err)
		}
		if built1.Digest() != built2.Digest() {
			rt.Fatalf("non-deterministic BuildIndex digest: %s != %s", built1.Digest(), built2.Digest())
		}

		// Order-preserving reference oracle: first-occurrence key position is
		// preserved and its value is updated by the last occurrence.
		var wantOrder []string
		wantVal := map[string]string{}
		record := func(entries []string) {
			for _, e := range entries {
				k, v, _ := strings.Cut(e, "=")
				if _, seen := wantVal[k]; !seen {
					wantOrder = append(wantOrder, k)
				}
				wantVal[k] = v
			}
		}
		if !clearBase {
			record(baseEnv)
		}
		record(globalEnv)
		record(platEnv)
		var wantEnv []string
		for _, k := range wantOrder {
			wantEnv = append(wantEnv, k+"="+wantVal[k])
		}

		cf, err := built1.ConfigFile(built1.Platforms()[0].Digest)
		if err != nil {
			rt.Fatal(err)
		}
		if !slices.Equal(cf.Config.Env, wantEnv) {
			rt.Fatalf("merged Env = %v, want %v", cf.Config.Env, wantEnv)
		}
	})
}

func TestBuildIndexEntrypointMutationResetsInheritedBaseCmd(t *testing.T) {
	ctx := context.Background()
	baseIdx, err := BuildIndex(ctx, BuildSpec{
		Config: ImageConfig{
			Entrypoint: []string{"/sbin/tini", "--"},
			Cmd:        []string{"/bin/base-default", "--base-arg"},
		},
		Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {}},
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name           string
		globalCfg      ImageConfig
		platCfg        *ImageConfig
		wantEntrypoint []string
		wantCmd        []string
	}{
		{
			name:           "override-entrypoint-only-resets-base-cmd",
			globalCfg:      ImageConfig{Entrypoint: []string{"/bin/app"}},
			wantEntrypoint: []string{"/bin/app"},
			wantCmd:        nil,
		},
		{
			name:           "clear-entrypoint-only-resets-base-cmd",
			globalCfg:      ImageConfig{ClearEntrypoint: true},
			wantEntrypoint: nil,
			wantCmd:        nil,
		},
		{
			name:           "global-cmd-preserved-when-platform-overrides-entrypoint",
			globalCfg:      ImageConfig{Cmd: []string{"--flag"}},
			platCfg:        &ImageConfig{Entrypoint: []string{"/bin/app"}},
			wantEntrypoint: []string{"/bin/app"},
			wantCmd:        []string{"--flag"},
		},
		{
			name:           "neither-touched-inherits-both",
			wantEntrypoint: []string{"/sbin/tini", "--"},
			wantCmd:        []string{"/bin/base-default", "--base-arg"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			built, err := BuildIndex(ctx, BuildSpec{
				Config: tc.globalCfg,
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "amd64"}: {
						Base:   BaseSource{Index: baseIdx},
						Config: tc.platCfg,
					},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			cf, err := built.ConfigFile(built.Platforms()[0].Digest)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(cf.Config.Entrypoint, tc.wantEntrypoint) {
				t.Fatalf("Entrypoint = %v, want %v", cf.Config.Entrypoint, tc.wantEntrypoint)
			}
			if !slices.Equal(cf.Config.Cmd, tc.wantCmd) {
				t.Fatalf("Cmd = %v, want %v", cf.Config.Cmd, tc.wantCmd)
			}
		})
	}
}

func TestBuildIndexRemoteBaseChildManifestSanitizesRegistryErrors(t *testing.T) {
	childDigest := v1.Hash{Algorithm: "sha256", Hex: strings.Repeat("c", 64)}
	rawIdx, err := json.Marshal(v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{{
			MediaType: types.OCIManifestSchema1,
			Size:      256,
			Digest:    childDigest,
			Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	idxDigest := sha256HashOf(rawIdx)

	const secretAuth = "super-secret-child-fetch-token"

	for _, tc := range []struct {
		name         string
		childStatus  int
		childBody    string
		wantNotFound bool
		secretBody   string
	}{
		{
			name:         "child-manifest-404-manifest-unknown",
			childStatus:  http.StatusNotFound,
			childBody:    `{"errors":[{"code":"MANIFEST_UNKNOWN","message":"secret-404-body-detail"}]}`,
			wantNotFound: true,
			secretBody:   "secret-404-body-detail",
		},
		{
			name:         "child-manifest-500-secret-html",
			childStatus:  http.StatusInternalServerError,
			childBody:    `<html><body>secret-500-upstream-html-trace</body></html>`,
			wantNotFound: false,
			secretBody:   "secret-500-upstream-html-trace",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v2/":
					w.WriteHeader(http.StatusOK)
				case "/v2/team/base/manifests/" + idxDigest.String():
					w.Header().Set("Content-Type", string(types.OCIImageIndex))
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(rawIdx)
				case "/v2/team/base/manifests/" + childDigest.String():
					w.WriteHeader(tc.childStatus)
					_, _ = w.Write([]byte(tc.childBody))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(srv.Close)

			u, err := url.Parse(srv.URL)
			if err != nil {
				t.Fatal(err)
			}
			reg := NewRegistry(
				WithAuthSource(u.Host, AuthConfig{RegistryToken: secretAuth}),
				WithGetenv(func(string) string { return "" }),
			)
			baseRef := u.Host + "/team/base@" + idxDigest.String()

			_, buildErr := BuildIndex(context.Background(), BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "amd64"}: {Base: BaseSource{Ref: baseRef}},
				},
			}, BuildWithRegistry(reg))
			if buildErr == nil {
				t.Fatal("BuildIndex succeeded unexpectedly on failing child manifest fetch")
			}
			if !errors.Is(buildErr, ErrRegistry) {
				t.Fatalf("errors.Is(err, ErrRegistry) = false: %v", buildErr)
			}
			if got := errors.Is(buildErr, ErrNotFound); got != tc.wantNotFound {
				t.Fatalf("errors.Is(err, ErrNotFound) = %v, want %v (%v)", got, tc.wantNotFound, buildErr)
			}
			var rawGGCRErr *ggcr_transport.Error
			if errors.As(buildErr, &rawGGCRErr) {
				t.Fatalf("leaked raw *ggcr_transport.Error: %v", rawGGCRErr)
			}
			var re *RegistryError
			if !errors.As(buildErr, &re) || re.StatusCode != tc.childStatus {
				t.Fatalf("RegistryError = %+v, want StatusCode %d", re, tc.childStatus)
			}
			for _, secret := range []string{secretAuth, tc.secretBody} {
				if strings.Contains(buildErr.Error(), secret) {
					t.Fatalf("BuildIndex error leaked %q in %q", secret, buildErr.Error())
				}
			}

			// Paired negative control: requesting a platform absent from the remote index
			// fails locally without classifying as ErrRegistry.
			_, mismatchErr := BuildIndex(context.Background(), BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "arm64"}: {Base: BaseSource{Ref: baseRef}},
				},
			}, BuildWithRegistry(reg))
			if mismatchErr == nil {
				t.Fatal("expected platform mismatch error")
			}
			if errors.Is(mismatchErr, ErrRegistry) {
				t.Fatalf("local platform-count mismatch falsely classified as ErrRegistry: %v", mismatchErr)
			}
		})
	}
}

func TestBuildIndexRejectsInvalidInheritedBaseVariant(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry(WithGetenv(func(string) string { return "" }))
	repo, err := name.NewRepository(u.Host + "/team/base-variant")
	if err != nil {
		t.Fatal(err)
	}

	makeBaseImageWithVariant := func(cfgVariant string) v1.Image {
		t.Helper()
		img := testPlatformImage(t, v1.Platform{OS: "linux", Architecture: "arm64"}, "bin/base", "ok")
		cf, err := img.ConfigFile()
		if err != nil {
			t.Fatal(err)
		}
		cf = cf.DeepCopy()
		cf.Variant = cfgVariant
		out, err := mutate.ConfigFile(img, cf)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	// 1. Remote single-image base carrying non-canonical ConfigFile.Variant ("V8" and "v8/extra")
	//    must fail closed when inherited by a "linux/arm64" target.
	for _, badVar := range []string{"V8", "v8/extra"} {
		badImg := makeBaseImageWithVariant(badVar)
		badDig, err := badImg.Digest()
		if err != nil {
			t.Fatal(err)
		}
		if err := remote.Write(repo.Digest(badDig.String()), badImg); err != nil {
			t.Fatal(err)
		}
		if _, err := BuildIndex(ctx, BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				{OS: "linux", Architecture: "arm64"}: {Base: BaseSource{Ref: repo.Name() + "@" + badDig.String()}},
			},
		}, BuildWithRegistry(reg)); err == nil {
			t.Fatalf("BuildIndex accepted remote base with invalid ConfigFile.Variant %q", badVar)
		}

		// Local *Index base carrying non-canonical Variant in ConfigFile/descriptor must also fail closed.
		pCopy := v1.Platform{OS: "linux", Architecture: "arm64", Variant: badVar}
		forgedII := mutate.AppendManifests(
			mutate.IndexMediaType(v1.ImageIndex(empty.Index), types.OCIImageIndex),
			mutate.IndexAddendum{
				Add:        badImg,
				Descriptor: v1.Descriptor{Platform: &pCopy},
			},
		)
		forgedDigest, err := forgedII.Digest()
		if err != nil {
			t.Fatal(err)
		}
		forgedLocal := &Index{
			idx:    forgedII,
			digest: oci.FromV1Hash(forgedDigest),
			platforms: []PlatformImage{{
				Platform: Platform{OS: "linux", Architecture: "arm64", Variant: badVar},
				Digest:   oci.FromV1Hash(badDig),
			}},
		}
		if _, err := BuildIndex(ctx, BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				{OS: "linux", Architecture: "arm64"}: {Base: BaseSource{Index: forgedLocal}},
			},
		}); err == nil {
			t.Fatalf("BuildIndex accepted local base Index with invalid Variant %q", badVar)
		}
	}

	// 2. Remote index base whose ConfigFile.Variant is empty while index descriptor Platform.Variant
	//    carries non-canonical "V8" must also fail closed.
	cleanArmImg := makeBaseImageWithVariant("")
	cleanArmDig, err := cleanArmImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(repo.Digest(cleanArmDig.String()), cleanArmImg); err != nil {
		t.Fatal(err)
	}
	badDescPl := v1.Platform{OS: "linux", Architecture: "arm64", Variant: "V8"}
	badDescII := mutate.AppendManifests(
		mutate.IndexMediaType(v1.ImageIndex(empty.Index), types.OCIImageIndex),
		mutate.IndexAddendum{
			Add:        cleanArmImg,
			Descriptor: v1.Descriptor{Platform: &badDescPl},
		},
	)
	badDescDig, err := badDescII.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.WriteIndex(repo.Digest(badDescDig.String()), badDescII); err != nil {
		t.Fatal(err)
	}
	if _, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "arm64"}: {Base: BaseSource{Ref: repo.Name() + "@" + badDescDig.String()}},
		},
	}, BuildWithRegistry(reg)); err == nil {
		t.Fatal("BuildIndex accepted remote index base with invalid descriptor Platform.Variant \"V8\"")
	}

	// 3. Paired positive control: canonical lowercase "v8" base variant is inherited cleanly
	//    and round-trips through WriteLayout -> ReadLayout.
	goodImg := makeBaseImageWithVariant("v8")
	goodDig, err := goodImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(repo.Digest(goodDig.String()), goodImg); err != nil {
		t.Fatal(err)
	}
	builtGood, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "arm64"}: {Base: BaseSource{Ref: repo.Name() + "@" + goodDig.String()}},
		},
	}, BuildWithRegistry(reg))
	if err != nil {
		t.Fatalf("BuildIndex over valid v8 base failed: %v", err)
	}
	if len(builtGood.Platforms()) != 1 || builtGood.Platforms()[0].Platform != (Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}) {
		t.Fatalf("builtGood.Platforms() = %+v, want [linux/arm64/v8]", builtGood.Platforms())
	}
	outLayout := filepath.Join(t.TempDir(), "good-v8-layout")
	if err := builtGood.WriteLayout(outLayout); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadLayout(ctx, outLayout); err != nil {
		t.Fatalf("ReadLayout rejected BuildIndex output: %v", err)
	}
}

type tamperedManifestImage struct {
	v1.Image
	mutateManifest func(*v1.Manifest)
	rawOverride    []byte
	rawManErr      error
	rawCfgErr      error
	layersOverride []v1.Layer
	layersErr      error
}

func (t tamperedManifestImage) Manifest() (*v1.Manifest, error) {
	m, err := t.Image.Manifest()
	if err != nil {
		return nil, err
	}
	cp := m.DeepCopy()
	if t.mutateManifest != nil {
		t.mutateManifest(cp)
	}
	return cp, nil
}

func (t tamperedManifestImage) RawManifest() ([]byte, error) {
	if t.rawManErr != nil {
		return nil, t.rawManErr
	}
	if t.rawOverride != nil {
		return t.rawOverride, nil
	}
	m, err := t.Manifest()
	if err != nil {
		return nil, err
	}
	return json.Marshal(m)
}

func (t tamperedManifestImage) RawConfigFile() ([]byte, error) {
	if t.rawCfgErr != nil {
		return nil, t.rawCfgErr
	}
	return t.Image.RawConfigFile()
}

func (t tamperedManifestImage) Layers() ([]v1.Layer, error) {
	if t.layersErr != nil {
		return nil, t.layersErr
	}
	if t.layersOverride != nil {
		return t.layersOverride, nil
	}
	return t.Image.Layers()
}

func (t tamperedManifestImage) Digest() (v1.Hash, error) {
	raw, err := t.RawManifest()
	if err != nil {
		return v1.Hash{}, err
	}
	return sha256HashOf(raw), nil
}

func (t tamperedManifestImage) Size() (int64, error) {
	raw, err := t.RawManifest()
	if err != nil {
		return 0, err
	}
	return int64(len(raw)), nil
}

type staticIndex struct {
	im       *v1.IndexManifest
	images   map[v1.Hash]v1.Image
	rawBytes []byte
	rawErr   error
	imageErr error
}

func (s staticIndex) MediaType() (types.MediaType, error) {
	if s.im != nil && s.im.MediaType != "" {
		return s.im.MediaType, nil
	}
	return types.OCIImageIndex, nil
}
func (s staticIndex) IndexManifest() (*v1.IndexManifest, error) { return s.im, nil }
func (s staticIndex) RawManifest() ([]byte, error) {
	if s.rawErr != nil {
		return nil, s.rawErr
	}
	if s.rawBytes != nil {
		return s.rawBytes, nil
	}
	return json.Marshal(s.im)
}
func (s staticIndex) Size() (int64, error) {
	raw, err := s.RawManifest()
	if err != nil {
		return 0, err
	}
	return int64(len(raw)), nil
}
func (s staticIndex) Digest() (v1.Hash, error) {
	raw, err := s.RawManifest()
	if err != nil {
		return v1.Hash{}, err
	}
	return sha256HashOf(raw), nil
}
func (s staticIndex) Image(h v1.Hash) (v1.Image, error) {
	if s.imageErr != nil {
		return nil, s.imageErr
	}
	if img, ok := s.images[h]; ok {
		return img, nil
	}
	return nil, errors.New("missing child image")
}
func (s staticIndex) ImageIndex(v1.Hash) (v1.ImageIndex, error) {
	return nil, errors.New("missing nested index")
}

func TestBuildIndexRejectsNegativeBaseSizesAndNestedBaseIndexes(t *testing.T) {
	ctx := context.Background()
	validImg := testPlatformImage(t, v1.Platform{OS: "linux", Architecture: "amd64"}, "bin/base", "base-ok")
	rawCfg, err := validImg.RawConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	validMan, err := validImg.Manifest()
	if err != nil {
		t.Fatal(err)
	}
	layers, err := validImg.Layers()
	if err != nil || len(layers) != 1 {
		t.Fatalf("validImg.Layers() = %d (%v)", len(layers), err)
	}
	lrc, err := layers[0].Compressed()
	if err != nil {
		t.Fatal(err)
	}
	layerBytes, err := io.ReadAll(lrc)
	_ = lrc.Close()
	if err != nil {
		t.Fatal(err)
	}
	validManRaw, err := validImg.RawManifest()
	if err != nil {
		t.Fatal(err)
	}
	validManDig := sha256HashOf(validManRaw)

	nestedInnerRaw, err := json.Marshal(v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{{
			MediaType: types.OCIManifestSchema1,
			Size:      int64(len(validManRaw)),
			Digest:    validManDig,
			Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	nestedInnerDig := sha256HashOf(nestedInnerRaw)

	nestedOuterRaw, err := json.Marshal(v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{{
			MediaType: types.OCIImageIndex,
			Size:      int64(len(nestedInnerRaw)),
			Digest:    nestedInnerDig,
			Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	nestedOuterDig := sha256HashOf(nestedOuterRaw)

	// Disguised nested index: parent descriptor claims OCIManifestSchema1 while child payload is an index
	// (even when the index JSON also embeds a dummy valid 0-layer config descriptor).
	zeroLayerCfgBytes := []byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[]}}`)
	zeroLayerCfgDig := sha256HashOf(zeroLayerCfgBytes)
	hybridIndexRaw := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":78,"digest":"` + zeroLayerCfgDig.String() + `"},"manifests":[]}`)
	if len(zeroLayerCfgBytes) != 78 {
		t.Fatalf("unexpected zeroLayerCfgBytes len %d", len(zeroLayerCfgBytes))
	}
	hybridIndexDig := sha256HashOf(hybridIndexRaw)
	disguisedOuterRaw, err := json.Marshal(v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{{
			MediaType: types.OCIManifestSchema1,
			Size:      int64(len(hybridIndexRaw)),
			Digest:    hybridIndexDig,
			Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	disguisedOuterDig := sha256HashOf(disguisedOuterRaw)

	// Base index whose platform descriptor carries Size: -1.
	negEntryIdxRaw, err := json.Marshal(v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{{
			MediaType: types.OCIManifestSchema1,
			Size:      -1,
			Digest:    validManDig,
			Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	negEntryIdxDig := sha256HashOf(negEntryIdxRaw)

	// Remote base manifests with negative descriptor sizes, index layer mediaType, or mismatched layer/diff_id count.
	negLayerMan := validMan.DeepCopy()
	negLayerMan.Layers[0].Size = -1
	negLayerRaw, _ := json.Marshal(negLayerMan)
	negLayerDig := sha256HashOf(negLayerRaw)

	negCfgMan := validMan.DeepCopy()
	negCfgMan.Config.Size = -1
	negCfgRaw, _ := json.Marshal(negCfgMan)
	negCfgDig := sha256HashOf(negCfgRaw)

	idxLayerMan := validMan.DeepCopy()
	idxLayerMan.Layers[0].MediaType = types.OCIImageIndex
	idxLayerRaw, _ := json.Marshal(idxLayerMan)
	idxLayerDig := sha256HashOf(idxLayerRaw)

	mismatchLayersMan := validMan.DeepCopy()
	mismatchLayersMan.Layers = append(mismatchLayersMan.Layers, mismatchLayersMan.Layers[0])
	mismatchLayersRaw, _ := json.Marshal(mismatchLayersMan)
	mismatchLayersDig := sha256HashOf(mismatchLayersRaw)

	// Valid remote index base for paired positive control.
	goodIdxRaw, err := json.Marshal(v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{{
			MediaType: types.OCIManifestSchema1,
			Size:      int64(len(validManRaw)),
			Digest:    validManDig,
			Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	goodIdxDig := sha256HashOf(goodIdxRaw)

	manifestsByDigest := map[string]struct {
		ct  types.MediaType
		raw []byte
	}{
		validManDig.String():       {ct: types.OCIManifestSchema1, raw: validManRaw},
		nestedInnerDig.String():    {ct: types.OCIImageIndex, raw: nestedInnerRaw},
		hybridIndexDig.String():    {ct: types.OCIManifestSchema1, raw: hybridIndexRaw},
		nestedOuterDig.String():    {ct: types.OCIImageIndex, raw: nestedOuterRaw},
		disguisedOuterDig.String(): {ct: types.OCIImageIndex, raw: disguisedOuterRaw},
		negEntryIdxDig.String():    {ct: types.OCIImageIndex, raw: negEntryIdxRaw},
		negLayerDig.String():       {ct: types.OCIManifestSchema1, raw: negLayerRaw},
		negCfgDig.String():         {ct: types.OCIManifestSchema1, raw: negCfgRaw},
		idxLayerDig.String():       {ct: types.OCIManifestSchema1, raw: idxLayerRaw},
		mismatchLayersDig.String(): {ct: types.OCIManifestSchema1, raw: mismatchLayersRaw},
		goodIdxDig.String():        {ct: types.OCIImageIndex, raw: goodIdxRaw},
	}
	blobsByDigest := map[string][]byte{
		validMan.Config.Digest.String():    rawCfg,
		validMan.Layers[0].Digest.String(): layerBytes,
		zeroLayerCfgDig.String():           zeroLayerCfgBytes,
	}

	var nestedChildFetches int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v2/":
			w.WriteHeader(http.StatusOK)
		case strings.HasPrefix(r.URL.Path, "/v2/team/base/manifests/"):
			d := strings.TrimPrefix(r.URL.Path, "/v2/team/base/manifests/")
			if d == nestedInnerDig.String() && r.URL.Query().Get("probe") == "" {
				nestedChildFetches++
			}
			entry, ok := manifestsByDigest[d]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", string(entry.ct))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(entry.raw)
		case strings.HasPrefix(r.URL.Path, "/v2/team/base/blobs/"):
			d := strings.TrimPrefix(r.URL.Path, "/v2/team/base/blobs/")
			raw, ok := blobsByDigest[d]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(raw)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry(WithGetenv(func(string) string { return "" }))

	// Explicit nested index descriptor in remote base index must fail BEFORE fetching child manifest.
	if _, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {Base: BaseSource{Ref: u.Host + "/team/base@" + nestedOuterDig.String()}},
		},
	}, BuildWithRegistry(reg)); err == nil {
		t.Fatal("BuildIndex accepted nested index descriptor in remote base index")
	}
	if nestedChildFetches != 0 {
		t.Fatalf("nested index descriptor still fetched child manifest %d times", nestedChildFetches)
	}

	for _, badDig := range []v1.Hash{
		disguisedOuterDig,
		negEntryIdxDig,
		negLayerDig,
		negCfgDig,
		idxLayerDig,
		mismatchLayersDig,
	} {
		if _, err := BuildIndex(ctx, BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				{OS: "linux", Architecture: "amd64"}: {Base: BaseSource{Ref: u.Host + "/team/base@" + badDig.String()}},
			},
		}, BuildWithRegistry(reg)); err == nil {
			t.Fatalf("BuildIndex accepted invalid remote base %s", badDig)
		}
	}

	// Local BaseSource{Index: ...} must enforce identical base manifest and nested-index checks.
	for _, tc := range []struct {
		name string
		idx  v1.ImageIndex
	}{
		{
			name: "local-nested-index-descriptor",
			idx: staticIndex{
				im: &v1.IndexManifest{
					SchemaVersion: 2,
					MediaType:     types.OCIImageIndex,
					Manifests: []v1.Descriptor{{
						MediaType: types.OCIImageIndex,
						Size:      int64(len(nestedInnerRaw)),
						Digest:    nestedInnerDig,
						Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
					}},
				},
			},
		},
		{
			name: "local-negative-layer-size",
			idx: func() v1.ImageIndex {
				bad := tamperedManifestImage{
					Image:          validImg,
					mutateManifest: func(m *v1.Manifest) { m.Layers[0].Size = -1 },
				}
				d, _ := bad.Digest()
				sz, _ := bad.Size()
				return staticIndex{
					im: &v1.IndexManifest{
						SchemaVersion: 2,
						MediaType:     types.OCIImageIndex,
						Manifests: []v1.Descriptor{{
							MediaType: types.OCIManifestSchema1,
							Size:      sz,
							Digest:    d,
							Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
						}},
					},
					images: map[v1.Hash]v1.Image{d: bad},
				}
			}(),
		},
		{
			name: "local-negative-config-size",
			idx: func() v1.ImageIndex {
				bad := tamperedManifestImage{
					Image:          validImg,
					mutateManifest: func(m *v1.Manifest) { m.Config.Size = -1 },
				}
				d, _ := bad.Digest()
				sz, _ := bad.Size()
				return staticIndex{
					im: &v1.IndexManifest{
						SchemaVersion: 2,
						MediaType:     types.OCIImageIndex,
						Manifests: []v1.Descriptor{{
							MediaType: types.OCIManifestSchema1,
							Size:      sz,
							Digest:    d,
							Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
						}},
					},
					images: map[v1.Hash]v1.Image{d: bad},
				}
			}(),
		},
	} {
		topDig, _ := tc.idx.Digest()
		localWrapped := &Index{idx: tc.idx, digest: oci.FromV1Hash(topDig)}
		if _, err := BuildIndex(ctx, BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				{OS: "linux", Architecture: "amd64"}: {Base: BaseSource{Index: localWrapped}},
			},
		}); err == nil {
			t.Fatalf("%s: BuildIndex accepted invalid local base", tc.name)
		}
	}

	// Paired positive control: valid remote index base builds and writes a clean layout.
	builtOK, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {Base: BaseSource{Ref: u.Host + "/team/base@" + goodIdxDig.String()}},
		},
	}, BuildWithRegistry(reg))
	if err != nil {
		t.Fatalf("BuildIndex over valid remote index base failed: %v", err)
	}
	okLayout := filepath.Join(t.TempDir(), "ok-base-layout")
	if err := builtOK.WriteLayout(okLayout); err != nil {
		t.Fatalf("WriteLayout on valid base output failed: %v", err)
	}
	if _, err := ReadLayout(ctx, okLayout); err != nil {
		t.Fatalf("ReadLayout on valid base output failed: %v", err)
	}
}

func TestIndexConfigFileLookupDeepCopyAndRejections(t *testing.T) {
	ctx := context.Background()
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-index-configfile"))

	treeAmd := filepath.Join(scratch, "amd")
	treeArm := filepath.Join(scratch, "arm")
	writeTree(t, treeAmd, map[string]string{"bin/app": "amd-bin"}, 0o644, time.Unix(0, 0))
	writeTree(t, treeArm, map[string]string{"bin/app": "arm-bin"}, 0o644, time.Unix(0, 0))

	built, err := BuildIndex(ctx, BuildSpec{
		Config: ImageConfig{
			Entrypoint:   []string{"/bin/app"},
			Env:          []string{"COMMON=1"},
			ExposedPorts: []string{"8080/tcp"},
			Labels:       map[string]string{"tier": "edge"},
		},
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {
				Layers: []LayerSource{{Dir: treeAmd}},
				Config: &ImageConfig{Env: []string{"ARCH=amd64"}},
			},
			{OS: "linux", Architecture: "arm64", Variant: "v8"}: {
				Layers: []LayerSource{{Dir: treeArm}},
				Config: &ImageConfig{Env: []string{"ARCH=arm64"}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	layoutDir := filepath.Join(scratch, "layout")
	if err := built.WriteLayout(layoutDir); err != nil {
		t.Fatal(err)
	}
	readBack, err := ReadLayout(ctx, layoutDir)
	if err != nil {
		t.Fatal(err)
	}

	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "store")),
		WithPullPolicy(PullNever),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()
	loadedDig, err := ofs.LoadIndex(ctx, built)
	if err != nil {
		t.Fatal(err)
	}
	fromStore, err := ofs.Index(ctx, loadedDig)
	if err != nil {
		t.Fatal(err)
	}

	// Nil and zero *Index handles reject cleanly.
	validSampleDig := built.Platforms()[0].Digest
	var nilIdx *Index
	if _, err := nilIdx.ConfigFile(validSampleDig); err == nil {
		t.Fatal("(*Index)(nil).ConfigFile succeeded")
	}
	if _, err := (&Index{}).ConfigFile(validSampleDig); err == nil {
		t.Fatal("(&Index{}).ConfigFile succeeded")
	}
	if nilIdx.Digest() != (Digest{}) || nilIdx.Platforms() != nil || nilIdx.Manifests() != nil || nilIdx.imageIndex() != nil {
		t.Fatal("nil *Index accessors returned non-zero values")
	}

	for label, idx := range map[string]*Index{
		"built":      built,
		"readLayout": readBack,
		"storeIndex": fromStore,
	} {
		// Invalid digests fail with ErrInvalidDigest.
		for _, badDig := range []Digest{
			{},
			{Algorithm: "sha256", Hex: "short"},
			{Algorithm: "sha512", Hex: strings.Repeat("a", 128)},
		} {
			if _, err := idx.ConfigFile(badDig); !errors.Is(err, ErrInvalidDigest) {
				t.Fatalf("%s: ConfigFile(%q) = %v, want ErrInvalidDigest", label, badDig, err)
			}
		}

		// Unknown child digest and top-level index digest itself are rejected.
		unknownDig := Digest{Algorithm: "sha256", Hex: strings.Repeat("9", 64)}
		if _, err := idx.ConfigFile(unknownDig); err == nil {
			t.Fatalf("%s: ConfigFile(unknown) succeeded", label)
		}
		if _, err := idx.ConfigFile(idx.Digest()); err == nil {
			t.Fatalf("%s: ConfigFile(top-level index digest) succeeded", label)
		}

		// Multi-platform child lookup, wire-order Manifests() vs canonical Platforms(),
		// and defensive-clone isolation on both slices.
		plats := idx.Platforms()
		mans := idx.Manifests()
		if len(plats) != 2 || !slices.Equal(mans, plats) {
			t.Fatalf("%s: Platforms=%+v Manifests=%+v, want 2 matching entries", label, plats, mans)
		}
		mans[0] = PlatformImage{}
		if !slices.Equal(idx.Manifests(), plats) {
			t.Fatalf("%s: mutating returned Manifests() slice mutated Index state", label)
		}
		amdCF, err := idx.ConfigFile(plats[0].Digest)
		if err != nil {
			t.Fatalf("%s: ConfigFile(amd64): %v", label, err)
		}
		armCF, err := idx.ConfigFile(plats[1].Digest)
		if err != nil {
			t.Fatalf("%s: ConfigFile(arm64/v8): %v", label, err)
		}
		if amdCF.OS != "linux" || amdCF.Architecture != "amd64" || amdCF.Variant != "" ||
			!slices.Equal(amdCF.Config.Env, []string{"COMMON=1", "ARCH=amd64"}) ||
			len(amdCF.RootFS.DiffIDs) != 1 || !amdCF.RootFS.DiffIDs[0].Valid() {
			t.Fatalf("%s: unexpected amd64 ConfigFile: %+v", label, amdCF)
		}
		if armCF.OS != "linux" || armCF.Architecture != "arm64" || armCF.Variant != "v8" ||
			!slices.Equal(armCF.Config.Env, []string{"COMMON=1", "ARCH=arm64"}) ||
			len(armCF.RootFS.DiffIDs) != 1 || armCF.RootFS.DiffIDs[0] == amdCF.RootFS.DiffIDs[0] {
			t.Fatalf("%s: unexpected arm64/v8 ConfigFile: %+v", label, armCF)
		}

		// Mutate every slice/map/field of amdCF and verify a fresh lookup is untouched.
		origDiff := amdCF.RootFS.DiffIDs[0]
		amdCF.OS = "plan9"
		amdCF.Config.Entrypoint[0] = "/mutated"
		amdCF.Config.Env[0] = "MUTATED=1"
		amdCF.Config.Labels["tier"] = "mutated"
		delete(amdCF.Config.ExposedPorts, "8080/tcp")
		amdCF.RootFS.DiffIDs[0] = Digest{}

		amdAgain, err := idx.ConfigFile(plats[0].Digest)
		if err != nil {
			t.Fatal(err)
		}
		if amdAgain.OS != "linux" ||
			amdAgain.Config.Entrypoint[0] != "/bin/app" ||
			amdAgain.Config.Env[0] != "COMMON=1" ||
			amdAgain.Config.Labels["tier"] != "edge" ||
			len(amdAgain.Config.ExposedPorts) != 1 ||
			amdAgain.RootFS.DiffIDs[0] != origDiff {
			t.Fatalf("%s: ConfigFile aliased internal state: %+v", label, amdAgain)
		}
	}
}

func TestDomainParserAndErrorReexports(t *testing.T) {
	dig := SHA256Bytes([]byte("reexport-probe"))
	parsedDig, err := ParseDigest(dig.String())
	if err != nil || parsedDig != dig {
		t.Fatalf("ParseDigest(%s) = %s, %v", dig, parsedDig, err)
	}
	if _, err := ParseDigest("bad"); !errors.Is(err, ErrInvalidDigest) {
		t.Fatalf("ParseDigest(bad) = %v, want ErrInvalidDigest", err)
	}

	plat, err := ParsePlatform("linux/arm64/v8")
	if err != nil || FormatPlatform(plat.OS, plat.Architecture, plat.Variant) != "linux/arm64/v8" || !ValidPlatformToken(plat.Variant) {
		t.Fatalf("ParsePlatform = %+v, %v", plat, err)
	}
	if _, err := ParsePlatform("BAD"); !errors.Is(err, ErrInvalidPlatform) {
		t.Fatalf("ParsePlatform(BAD) = %v, want ErrInvalidPlatform", err)
	}

	if r, err := ParseReference("ghcr.io/org/app:v1"); err != nil || r.Tag() != "v1" {
		t.Fatalf("ParseReference = %+v, %v", r, err)
	}
	if r, err := ParseRemoteReference("ghcr.io/org/app:v1"); err != nil || r.RepositoryName() != "ghcr.io/org/app" {
		t.Fatalf("ParseRemoteReference = %+v, %v", r, err)
	}
	if r, err := ParseStoreReference("alpine"); err != nil || r.String() != "index.docker.io/library/alpine:latest" {
		t.Fatalf("ParseStoreReference = %+v, %v", r, err)
	}
	if r, err := ParseTag("ghcr.io/org/app:v1"); err != nil || !r.IsTag() {
		t.Fatalf("ParseTag = %+v, %v", r, err)
	}
	if r, err := ParseDigestReference(LocalRef(dig)); err != nil || !r.IsLocal() || r.Digest() != dig {
		t.Fatalf("ParseDigestReference = %+v, %v", r, err)
	}
	if r, err := ParseRemoteDigestReference("ghcr.io/org/app@" + dig.String()); err != nil || r.Digest() != dig {
		t.Fatalf("ParseRemoteDigestReference = %+v, %v", r, err)
	}
	if _, err := ParseRemoteDigestReference(LocalRef(dig)); !errors.Is(err, ErrLocalNamespace) {
		t.Fatalf("ParseRemoteDigestReference(local) = %v, want ErrLocalNamespace", err)
	}
	if r, err := ParseRepository("ghcr.io/org/app"); err != nil || r.Repository() != "org/app" {
		t.Fatalf("ParseRepository = %+v, %v", r, err)
	}
	if !IsLocalRegistry("OCIFS.LOCAL:5000") || IsLocalRegistry("ghcr.io") {
		t.Fatal("IsLocalRegistry reexport mismatch")
	}
}

func TestBuildIndexDeterministicPlatformKeyValidation(t *testing.T) {
	ordered := []Platform{
		{OS: "linux", Architecture: "arm64", Variant: "v8"},
		{OS: "linux", Architecture: "arm64", Variant: "v8", OSVersion: "1"},
		{OS: "linux", Architecture: "arm64/v8"},
		{OS: "linux/arm64", Architecture: "v8"},
		{OS: "zzz", Architecture: "BAD!"},
	}
	for i := range ordered {
		if comparePlatform(ordered[i], ordered[i]) != 0 {
			t.Fatalf("comparePlatform(%+v, self) != 0", ordered[i])
		}
		for j := i + 1; j < len(ordered); j++ {
			if comparePlatform(ordered[i], ordered[j]) >= 0 || comparePlatform(ordered[j], ordered[i]) <= 0 {
				t.Fatalf("comparePlatform strict order violated for [%d]=%+v vs [%d]=%+v", i, ordered[i], j, ordered[j])
			}
		}
	}

	// Multiple invalid keys in Platforms map (including FormatPlatform collisions)
	// must fail deterministically on the smallest invalid key under comparePlatform.
	for iter := range 32 {
		spec := BuildSpec{
			Config: ImageConfig{Entrypoint: []string{"/bin/app"}},
			Platforms: map[Platform]PlatformSpec{
				{OS: "zzz", Architecture: "BAD!"}:                                   {},
				{OS: "linux/arm64", Architecture: "v8"}:                             {},
				{OS: "linux", Architecture: "arm64/v8"}:                             {},
				{OS: "linux", Architecture: "arm64", Variant: "v8", OSVersion: "1"}: {},
			},
		}
		_, err := BuildIndex(context.Background(), spec)
		var pe *PlatformError
		if !errors.Is(err, ErrInvalidPlatform) || !errors.As(err, &pe) || pe.Kind != PlatformInvalid || pe.Requested != "linux/arm64/v8:1" {
			t.Fatalf("iter %d: BuildIndex = %v (%+v), want PlatformInvalid(Requested=linux/arm64/v8:1)", iter, err, pe)
		}
	}
}

func TestBuildIndexRemainingSchemaAndLayerEmitters(t *testing.T) {
	ctx := context.Background()
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-build-remaining-emitters"))
	plat := Platform{OS: "linux", Architecture: "amd64"}

	tree := filepath.Join(scratch, "tree")
	if err := os.MkdirAll(filepath.Join(tree, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tree, "a"), []byte("payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tree, "bin", "app"), []byte("ok"), 0o755); err != nil {
		t.Fatal(err)
	}

	validBase, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			plat: {Layers: []LayerSource{{Dir: tree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	baseImg := testPlatformImage(t, v1.Platform{OS: "linux", Architecture: "amd64"}, "bin/base", "ok")
	baseCF, err := baseImg.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	baseCF = baseCF.DeepCopy()
	baseCF.Config.Entrypoint = []string{"/bin/\x00bad"}
	badEntryImg, err := mutate.ConfigFile(baseImg, baseCF)
	if err != nil {
		t.Fatal(err)
	}
	badEntryChildDig, err := badEntryImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	badEntryChildSize, err := badEntryImg.Size()
	if err != nil {
		t.Fatal(err)
	}
	badEntryII := staticIndex{
		im: &v1.IndexManifest{
			SchemaVersion: 2,
			MediaType:     types.OCIImageIndex,
			Manifests: []v1.Descriptor{{
				MediaType: types.OCIManifestSchema1,
				Size:      badEntryChildSize,
				Digest:    badEntryChildDig,
				Platform:  &v1.Platform{OS: "linux", Architecture: "amd64"},
			}},
		},
		images: map[v1.Hash]v1.Image{badEntryChildDig: badEntryImg},
	}
	badEntryTop, _ := badEntryII.Digest()
	badEntryBaseIdx := &Index{idx: badEntryII, digest: oci.FromV1Hash(badEntryTop)}

	posUID := 1000
	negGID := -1
	permMode := fs.FileMode(0o755)

	schemaCases := []struct {
		name     string
		spec     BuildSpec
		wantKind BuildErrorKind
		wantSpec bool
	}{
		{
			name: "mutually_exclusive_base_ref_and_base_index",
			spec: BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					plat: {
						Base: BaseSource{
							Ref:   "ghcr.io/org/base@" + validBase.Digest().String(),
							Index: validBase,
						},
					},
				},
			},
			wantKind: BuildInvalidBaseSpec,
			wantSpec: true,
		},
		{
			name: "invalid_inherited_base_entrypoint",
			spec: BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					plat: {
						Base:   BaseSource{Index: badEntryBaseIdx},
						Layers: []LayerSource{{Dir: tree}},
					},
				},
			},
			wantKind: BuildBaseArtifactInvalid,
			wantSpec: false,
		},
		{
			name: "require_entrypoint_in_layers_with_relative_entrypoint",
			spec: BuildSpec{
				Config: ImageConfig{
					Entrypoint:                []string{"bin/app"},
					RequireEntrypointInLayers: true,
				},
				Platforms: map[Platform]PlatformSpec{
					plat: {Layers: []LayerSource{{Dir: tree}}},
				},
			},
			wantKind: BuildInvalidConfig,
			wantSpec: true,
		},
		{
			name: "negative_default_uid",
			spec: BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					plat: {Layers: []LayerSource{{Dir: tree, UID: -1}}},
				},
			},
			wantKind: BuildInvalidLayerSpec,
			wantSpec: true,
		},
		{
			name: "negative_default_gid",
			spec: BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					plat: {Layers: []LayerSource{{Dir: tree, GID: -1}}},
				},
			},
			wantKind: BuildInvalidLayerSpec,
			wantSpec: true,
		},
		{
			name: "duplicate_override_path",
			spec: BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					plat: {
						Layers: []LayerSource{{
							Dir: tree,
							Overrides: map[string]EntryOverride{
								"/a": {UID: &posUID},
								"a":  {UID: &posUID},
							},
						}},
					},
				},
			},
			wantKind: BuildInvalidLayerSpec,
			wantSpec: true,
		},
		{
			name: "negative_override_gid",
			spec: BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					plat: {
						Layers: []LayerSource{{
							Dir: tree,
							Overrides: map[string]EntryOverride{
								"/a": {GID: &negGID},
							},
						}},
					},
				},
			},
			wantKind: BuildInvalidLayerSpec,
			wantSpec: true,
		},
	}

	for _, tc := range schemaCases {
		_, bErr := BuildIndex(ctx, tc.spec)
		var be *BuildError
		if !errors.As(bErr, &be) || be.Kind != tc.wantKind {
			t.Fatalf("%s: BuildIndex = %v (%+v), want Kind=%v", tc.name, bErr, be, tc.wantKind)
		}
		if got := errors.Is(bErr, ErrBuildSpec); got != tc.wantSpec {
			t.Fatalf("%s: Is(ErrBuildSpec) = %v, want %v (%v)", tc.name, got, tc.wantSpec, bErr)
		}
	}

	if runtime.GOOS != "windows" {
		symTree := filepath.Join(scratch, "sym-tree")
		if err := os.MkdirAll(symTree, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(symTree, "target"), []byte("ok"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("target", filepath.Join(symTree, "link")); err != nil {
			t.Fatal(err)
		}
		_, symErr := BuildIndex(ctx, BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				plat: {
					Layers: []LayerSource{{
						Dir: symTree,
						Overrides: map[string]EntryOverride{
							"/link": {Mode: &permMode},
						},
					}},
				},
			},
		})
		var symBE *BuildError
		if !errors.As(symErr, &symBE) || symBE.Kind != BuildSymlink || symBE.Path != "/link" || errors.Is(symErr, ErrBuildSpec) {
			t.Fatalf("mode override on symlink = %v (%+v), want BuildSymlink(/link)", symErr, symBE)
		}
	}

	fifoTree := filepath.Join(scratch, "fifo-tree")
	if err := os.MkdirAll(fifoTree, 0o755); err != nil {
		t.Fatal(err)
	}
	if makeTestFIFO(t, filepath.Join(fifoTree, "named.pipe")) {
		_, fifoErr := BuildIndex(ctx, BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				plat: {Layers: []LayerSource{{Dir: fifoTree}}},
			},
		})
		var fifoBE *BuildError
		if !errors.As(fifoErr, &fifoBE) || fifoBE.Kind != BuildLayerWalk || fifoBE.Path != "named.pipe" || errors.Is(fifoErr, ErrBuildSpec) {
			t.Fatalf("FIFO in layer dir = %v (%+v), want BuildLayerWalk(named.pipe)", fifoErr, fifoBE)
		}
	}
}

func TestBuildSpecValidateConfig(t *testing.T) {
	// 1. Valid global-only and multi-platform BuildSpecs pass ValidateConfig
	// without requiring non-empty Platforms or existing base/layer paths.
	if err := (BuildSpec{}).ValidateConfig(); err != nil {
		t.Fatalf("empty BuildSpec.ValidateConfig() = %v, want nil", err)
	}
	globalOnly := BuildSpec{
		Compression: CompressionZstd,
		Annotations: map[string]string{"org.opencontainers.image.title": "demo"},
		Config: ImageConfig{
			Entrypoint:                []string{"/bin/demo"},
			RequireEntrypointInLayers: true,
			Cmd:                       []string{"--serve"},
			Env:                       []string{"PORT=8080"},
			User:                      "1000:1000",
			WorkingDir:                "/app",
			ExposedPorts:              []string{"8080/tcp"},
			Volumes:                   []string{"/data"},
			StopSignal:                "SIGTERM",
			Labels:                    map[string]string{"tier": "app"},
			Annotations:               map[string]string{"org.example.manifest": "1"},
		},
	}
	if err := globalOnly.ValidateConfig(); err != nil {
		t.Fatalf("globalOnly.ValidateConfig() = %v, want nil", err)
	}
	if _, err := BuildIndex(context.Background(), globalOnly); !errors.Is(err, ErrBuildSpec) {
		t.Fatalf("BuildIndex(globalOnly) = %v, want BuildEmptyPlatforms", err)
	}

	multiValid := globalOnly
	multiValid.Platforms = map[Platform]PlatformSpec{
		{OS: "linux", Architecture: "amd64"}: {
			Layers: []LayerSource{{Dir: "/nonexistent/pure-config-check"}},
			Config: &ImageConfig{Env: []string{"ARCH=amd64"}},
		},
		{OS: "linux", Architecture: "arm64", Variant: "v8"}: {
			Base:   BaseSource{Ref: "ghcr.io/org/base@sha256:" + strings.Repeat("a", 64)},
			Config: &ImageConfig{ClearCmd: true},
		},
	}
	if err := multiValid.ValidateConfig(); err != nil {
		t.Fatalf("multiValid.ValidateConfig() = %v, want nil", err)
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-validate-config"))
	tree := filepath.Join(scratch, "tree")
	writeTree(t, tree, map[string]string{"bin/app": "ok"}, 0o755, time.Unix(0, 0))
	validIdx, err := BuildIndex(context.Background(), BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: tree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 2. Paired negative controls and deterministic sorted-platform ordering.
	negCases := []struct {
		name     string
		spec     BuildSpec
		wantKind BuildErrorKind
		wantPlat Platform
		wantPath string
	}{
		{
			name:     "invalid-compression",
			spec:     BuildSpec{Compression: Compression(99)},
			wantKind: BuildInvalidCompression,
		},
		{
			name:     "invalid-top-annotation-empty-key",
			spec:     BuildSpec{Annotations: map[string]string{"": "v"}},
			wantKind: BuildInvalidConfig,
		},
		{
			name:     "invalid-global-config-env",
			spec:     BuildSpec{Config: ImageConfig{Env: []string{"NOEQUALS"}}},
			wantKind: BuildInvalidConfig,
		},
		{
			name: "invalid-platform-key-before-platform-config",
			spec: BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "amd64"}: {
						Config: &ImageConfig{Env: []string{"NOEQUALS"}},
					},
					{OS: "LINUX", Architecture: "arm64"}: {},
				},
			},
			wantKind: BuildInvalidPlatform,
			wantPlat: Platform{OS: "LINUX", Architecture: "arm64"},
		},
		{
			name: "sorted-platform-config-error-order",
			spec: BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "arm64"}: {
						Config: &ImageConfig{User: "bad\narm"},
					},
					{OS: "linux", Architecture: "amd64"}: {
						Config: &ImageConfig{User: "bad\namd"},
					},
				},
			},
			wantKind: BuildInvalidConfig,
			wantPlat: Platform{OS: "linux", Architecture: "amd64"},
		},
		{
			name: "mutually-exclusive-base-ref-and-index",
			spec: BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "amd64"}: {
						Base: BaseSource{
							Ref:   "ghcr.io/org/base@sha256:" + strings.Repeat("a", 64),
							Index: validIdx,
						},
					},
				},
			},
			wantKind: BuildInvalidBaseSpec,
			wantPlat: Platform{OS: "linux", Architecture: "amd64"},
		},
		{
			name: "nil-internal-base-index",
			spec: BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "amd64"}: {
						Base: BaseSource{Index: &Index{}},
					},
				},
			},
			wantKind: BuildInvalidBaseSpec,
			wantPlat: Platform{OS: "linux", Architecture: "amd64"},
		},
		{
			name: "invalid-base-ref-syntax",
			spec: BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "amd64"}: {
						Base: BaseSource{Ref: "ghcr.io/org/base:latest"},
					},
				},
			},
			wantKind: BuildInvalidBaseSpec,
			wantPlat: Platform{OS: "linux", Architecture: "amd64"},
			wantPath: "ghcr.io/org/base:latest",
		},
		{
			name: "scratch-require-entrypoint-cleared-by-platform",
			spec: BuildSpec{
				Config: ImageConfig{
					Entrypoint:                []string{"/bin/demo"},
					RequireEntrypointInLayers: true,
				},
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "amd64"}: {
						Config: &ImageConfig{ClearEntrypoint: true},
					},
				},
			},
			wantKind: BuildInvalidConfig,
			wantPlat: Platform{OS: "linux", Architecture: "amd64"},
		},
		{
			name: "non-scratch-require-entrypoint-cleared-by-platform",
			spec: BuildSpec{
				Config: ImageConfig{
					Entrypoint:                []string{"/bin/demo"},
					RequireEntrypointInLayers: true,
				},
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "amd64"}: {
						Base:   BaseSource{Ref: "127.0.0.1:1/org/base@sha256:" + strings.Repeat("a", 64)},
						Config: &ImageConfig{ClearEntrypoint: true},
					},
				},
			},
			wantKind: BuildInvalidConfig,
			wantPlat: Platform{OS: "linux", Architecture: "amd64"},
		},
		{
			name: "invalid-layer-source-relative-executable",
			spec: BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "amd64"}: {
						Layers: []LayerSource{{
							Dir:         "/nonexistent/layer",
							Executables: []string{"relative/path"},
						}},
					},
				},
			},
			wantKind: BuildInvalidLayerSpec,
			wantPlat: Platform{OS: "linux", Architecture: "amd64"},
			wantPath: "relative/path",
		},
	}

	for _, tc := range negCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.spec.ValidateConfig()
			if !errors.Is(err, ErrBuildSpec) {
				t.Fatalf("ValidateConfig() = %v, want errors.Is(ErrBuildSpec)", err)
			}
			var berr *BuildError
			if !errors.As(err, &berr) {
				t.Fatalf("ValidateConfig() = %T, want *BuildError", err)
			}
			if berr.Kind != tc.wantKind || berr.Platform != tc.wantPlat {
				t.Fatalf("ValidateConfig() = (%v, %+v), want (%v, %+v)", berr.Kind, berr.Platform, tc.wantKind, tc.wantPlat)
			}
			if tc.wantPath != "" && berr.Path != tc.wantPath {
				t.Fatalf("ValidateConfig() Path = %q, want %q", berr.Path, tc.wantPath)
			}
		})
	}
}

func TestBuildIndexUpfrontSchemaValidationBeforeNetworkOrFilesystemIO(t *testing.T) {
	ctx := context.Background()
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-build-upfront-schema"))
	existingDir := filepath.Join(scratch, "existing-layer")
	writeTree(t, existingDir, map[string]string{"bin/app": "ok"}, 0o755, time.Unix(0, 0))

	noDialReg := NewRegistry(WithTransport(failOnDialTransport{t: t}))
	unreachableRef := "127.0.0.1:1/org/base@sha256:" + strings.Repeat("b", 64)

	// 1. Unreachable remote Base.Ref + invalid LayerSource fails immediately with BuildInvalidLayerSpec
	//    (ErrBuildSpec) and performs 0 network requests!
	for _, tc := range []struct {
		name     string
		layer    LayerSource
		wantPath string
	}{
		{
			name:     "relative-executable",
			layer:    LayerSource{Dir: existingDir, Executables: []string{"relative/path"}},
			wantPath: "relative/path",
		},
		{
			name:     "negative-uid",
			layer:    LayerSource{Dir: existingDir, UID: -1},
			wantPath: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := BuildIndex(ctx, BuildSpec{
				Platforms: map[Platform]PlatformSpec{
					{OS: "linux", Architecture: "amd64"}: {
						Base:   BaseSource{Ref: unreachableRef},
						Layers: []LayerSource{tc.layer},
					},
				},
			}, BuildWithRegistry(noDialReg))
			var berr *BuildError
			if !errors.Is(err, ErrBuildSpec) || !errors.As(err, &berr) ||
				berr.Kind != BuildInvalidLayerSpec || berr.LayerIndex != 0 || berr.Path != tc.wantPath {
				t.Fatalf("BuildIndex = %v (%+v), want BuildInvalidLayerSpec(path=%q)", err, berr, tc.wantPath)
			}
		})
	}

	// 2. Multi-platform BuildIndex where linux/amd64 has a missing layer directory and linux/arm64 has
	//    an invalid LayerSource schema (Dir: "" or UID: -1) fails upfront with BuildInvalidLayerSpec
	//    (ErrBuildSpec) on linux/arm64 before walking linux/amd64's missing directory!
	for _, badLayer := range []LayerSource{
		{Dir: "   "},
		{Dir: filepath.Join(scratch, "unwalked"), UID: -1},
	} {
		_, err := BuildIndex(ctx, BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				{OS: "linux", Architecture: "amd64"}: {
					Layers: []LayerSource{{Dir: filepath.Join(scratch, "missing-amd64-dir")}},
				},
				{OS: "linux", Architecture: "arm64"}: {
					Layers: []LayerSource{badLayer},
				},
			},
		}, BuildWithRegistry(noDialReg))
		var berr *BuildError
		if !errors.Is(err, ErrBuildSpec) || !errors.As(err, &berr) ||
			berr.Kind != BuildInvalidLayerSpec ||
			berr.Platform != (Platform{OS: "linux", Architecture: "arm64"}) ||
			berr.LayerIndex != 0 {
			t.Fatalf("multi-platform BuildIndex = %v (%+v), want BuildInvalidLayerSpec on linux/arm64", err, berr)
		}
	}

	// 3. Colliding normalized override keys {"/a": ..., "a": ...} and multiple invalid override keys
	//    {"../z": ..., "../a": ...} report a deterministic BuildError.Path across repeated runs.
	uid := 1000
	for iter := range 64 {
		_, dupErr := BuildIndex(ctx, BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				{OS: "linux", Architecture: "amd64"}: {
					Layers: []LayerSource{{
						Dir: existingDir,
						Overrides: map[string]EntryOverride{
							"/a": {UID: &uid},
							"a":  {UID: &uid},
						},
					}},
				},
			},
		})
		var dupBE *BuildError
		if !errors.Is(dupErr, ErrBuildSpec) || !errors.As(dupErr, &dupBE) ||
			dupBE.Kind != BuildInvalidLayerSpec || dupBE.Path != "a" {
			t.Fatalf("iter %d: colliding override keys = %v (%+v), want BuildInvalidLayerSpec(Path=\"a\")", iter, dupErr, dupBE)
		}

		_, multiBadErr := BuildIndex(ctx, BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				{OS: "linux", Architecture: "amd64"}: {
					Layers: []LayerSource{{
						Dir: existingDir,
						Overrides: map[string]EntryOverride{
							"../z": {UID: &uid},
							"../a": {UID: &uid},
						},
					}},
				},
			},
		})
		var multiBadBE *BuildError
		if !errors.Is(multiBadErr, ErrBuildSpec) || !errors.As(multiBadErr, &multiBadBE) ||
			multiBadBE.Kind != BuildInvalidLayerSpec || multiBadBE.Path != "../a" {
			t.Fatalf("iter %d: multi-invalid override keys = %v (%+v), want BuildInvalidLayerSpec(Path=\"../a\")", iter, multiBadErr, multiBadBE)
		}
	}
}
