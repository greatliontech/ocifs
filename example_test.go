package ocifs_test

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"

	"github.com/greatliontech/ocifs"
)

func ExampleOCIFS_Export() {
	// Serve an in-process OCI registry with a single-file image.
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	defer srv.Close()
	u, err := url.Parse(srv.URL)
	if err != nil {
		panic(err)
	}

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	const body = "hello ocifs"
	if err := tw.WriteHeader(&tar.Header{
		Name:     "greeting.txt",
		Typeflag: tar.TypeReg,
		Mode:     0o644,
		Size:     int64(len(body)),
	}); err != nil {
		panic(err)
	}
	if _, err := io.WriteString(tw, body); err != nil {
		panic(err)
	}
	if err := tw.Close(); err != nil {
		panic(err)
	}
	raw := buf.Bytes()

	lyr, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(raw)), nil
	})
	if err != nil {
		panic(err)
	}
	img, err := mutate.AppendLayers(empty.Image, lyr)
	if err != nil {
		panic(err)
	}
	cf, err := img.ConfigFile()
	if err != nil {
		panic(err)
	}
	cf = cf.DeepCopy()
	cf.OS, cf.Architecture = "linux", "amd64"
	img, err = mutate.ConfigFile(img, cf)
	if err != nil {
		panic(err)
	}

	refStr := u.Host + "/example/hello:v1"
	ref, err := name.ParseReference(refStr)
	if err != nil {
		panic(err)
	}
	if err := remote.Write(ref, img, remote.WithTransport(srv.Client().Transport)); err != nil {
		panic(err)
	}

	workDir, err := os.MkdirTemp("", "ocifs-example-export-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(workDir)

	verified := false
	ofs, err := ocifs.New(
		ocifs.WithWorkDir(workDir),
		ocifs.WithTransport(srv.Client().Transport),
		ocifs.WithDefaultPlatform(v1.Platform{OS: "linux", Architecture: "amd64"}),
		ocifs.WithVerifier(func(ctx context.Context, id ocifs.ResolvedIdentity) error {
			verified = id.Digest.Algorithm == "sha256"
			return nil
		}),
	)
	if err != nil {
		panic(err)
	}
	defer ofs.Close()

	root, err := ofs.Export(context.Background(), refStr, ocifs.ExportWithVerify())
	if err != nil {
		panic(err)
	}
	data, err := os.ReadFile(filepath.Join(root, "greeting.txt"))
	if err != nil {
		panic(err)
	}
	fmt.Printf("verified=%v content=%q\n", verified, string(data))
	// Output:
	// verified=true content="hello ocifs"
}

func ExampleOCIFS_Hold() {
	// Serve an in-process OCI registry with a single-file image.
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	defer srv.Close()
	u, err := url.Parse(srv.URL)
	if err != nil {
		panic(err)
	}

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	const payload = "pinned"
	if err := tw.WriteHeader(&tar.Header{
		Name:     "note.txt",
		Typeflag: tar.TypeReg,
		Mode:     0o644,
		Size:     int64(len(payload)),
	}); err != nil {
		panic(err)
	}
	if _, err := io.WriteString(tw, payload); err != nil {
		panic(err)
	}
	if err := tw.Close(); err != nil {
		panic(err)
	}
	raw := buf.Bytes()

	lyr, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(raw)), nil
	})
	if err != nil {
		panic(err)
	}
	img, err := mutate.AppendLayers(empty.Image, lyr)
	if err != nil {
		panic(err)
	}
	cf, err := img.ConfigFile()
	if err != nil {
		panic(err)
	}
	cf = cf.DeepCopy()
	cf.OS, cf.Architecture = "linux", "amd64"
	img, err = mutate.ConfigFile(img, cf)
	if err != nil {
		panic(err)
	}

	refStr := u.Host + "/example/held:v1"
	ref, err := name.ParseReference(refStr)
	if err != nil {
		panic(err)
	}
	if err := remote.Write(ref, img, remote.WithTransport(srv.Client().Transport)); err != nil {
		panic(err)
	}

	workDir, err := os.MkdirTemp("", "ocifs-example-hold-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(workDir)

	ofs, err := ocifs.New(
		ocifs.WithWorkDir(workDir),
		ocifs.WithTransport(srv.Client().Transport),
		ocifs.WithDefaultPlatform(v1.Platform{OS: "linux", Architecture: "amd64"}),
	)
	if err != nil {
		panic(err)
	}
	defer ofs.Close()

	ctx := context.Background()
	pulled, err := ofs.Pull(ctx, refStr)
	if err != nil {
		panic(err)
	}
	hold, err := ofs.Hold(ctx, pulled)
	if err != nil {
		panic(err)
	}
	defer hold.Release(ctx)

	// Removing the tag and running GC with zero grace preserves the held image.
	if err := ofs.RemoveRef(ctx, refStr); err != nil {
		panic(err)
	}
	if _, err := ofs.GC(ctx, ocifs.GCIgnoreGrace()); err != nil {
		panic(err)
	}
	root, err := pulled.Export(ctx)
	if err != nil {
		panic(err)
	}
	body, err := os.ReadFile(filepath.Join(root, "note.txt"))
	if err != nil {
		panic(err)
	}

	// Releasing the hold allows the next collection pass to reclaim the image.
	if err := hold.Release(ctx); err != nil {
		panic(err)
	}
	res, err := ofs.GC(ctx, ocifs.GCIgnoreGrace())
	if err != nil {
		panic(err)
	}
	_, holdAfterGC := ofs.Hold(ctx, pulled)
	fmt.Printf("content=%q collected=%v gone=%v\n", string(body), len(res.CollectedBlobs) > 0, errors.Is(holdAfterGC, ocifs.ErrGone))
	// Output:
	// content="pinned" collected=true gone=true
}

func ExampleBuildIndex() {
	tmp, err := os.MkdirTemp("", "ocifs-example-build-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmp)

	for _, arch := range []string{"amd64", "arm64"} {
		binDir := filepath.Join(tmp, arch, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			panic(err)
		}
		if err := os.WriteFile(filepath.Join(binDir, "app"), []byte("bin-"+arch), 0o644); err != nil {
			panic(err)
		}
	}

	built, err := ocifs.BuildIndex(context.Background(), ocifs.BuildSpec{
		Config: ocifs.ImageConfig{
			Entrypoint:                []string{"/bin/app"},
			RequireEntrypointInLayers: true,
		},
		Platforms: map[string]ocifs.PlatformSpec{
			"linux/amd64": {Layers: []ocifs.LayerSource{{Dir: filepath.Join(tmp, "amd64")}}},
			"linux/arm64": {Layers: []ocifs.LayerSource{{Dir: filepath.Join(tmp, "arm64")}}},
		},
	})
	if err != nil {
		panic(err)
	}
	for _, img := range built.Platforms() {
		fmt.Printf("%s valid=%v\n", img.Platform, img.Digest.Algorithm == "sha256")
	}
	// Output:
	// linux/amd64 valid=true
	// linux/arm64 valid=true
}

func ExampleNewKeychain() {
	kc := ocifs.NewKeychain(
		ocifs.WithAuthSource("ghcr.io/myorg", authn.AuthConfig{
			Username: "bot",
			Password: "secret",
		}),
		ocifs.WithGetenv(func(string) string { return "" }),
	)

	repo, err := name.NewRepository("ghcr.io/myorg/service")
	if err != nil {
		panic(err)
	}
	auth, err := kc.Resolve(repo)
	if err != nil {
		panic(err)
	}
	cfg, err := auth.Authorization()
	if err != nil {
		panic(err)
	}

	other, err := name.NewRepository("ghcr.io/otherorg/service")
	if err != nil {
		panic(err)
	}
	anon, err := kc.Resolve(other)
	if err != nil {
		panic(err)
	}
	fmt.Printf("matched=%s anonymous=%v\n", cfg.Username, anon == authn.Anonymous)
	// Output:
	// matched=bot anonymous=true
}
