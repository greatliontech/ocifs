//go:build linux || darwin

package ocifs

import (
	"context"
	"io"
	"log"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/greatliontech/ocifs/internal/scratchtest"
	"github.com/greatliontech/ocifs/internal/upper"
)

func TestCommitImageIndexPushRoundTrip(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-commit-push"))
	ctx := context.Background()

	baseTree := filepath.Join(scratch, "base-tree")
	writeTree(t, baseTree, map[string]string{"bin/app": "hello-amd64"}, 0o644, time.Unix(0, 0))
	baseIdx, err := BuildIndex(ctx, BuildSpec{
		Config: ImageConfig{Entrypoint: []string{"/bin/app"}, RequireEntrypointInLayers: true},
		Platforms: map[string]PlatformSpec{
			"linux/amd64": {Layers: []LayerSource{{Dir: baseTree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "store-src")),
		WithDefaultPlatform(v1.Platform{OS: "linux", Architecture: "amd64"}),
		WithGetenv(func(string) string { return "" }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()

	baseDigest, err := ofs.LoadIndex(ctx, baseIdx)
	if err != nil {
		t.Fatal(err)
	}

	upperDir := filepath.Join(scratch, "upper")
	if err := os.MkdirAll(upperDir, 0o755); err != nil {
		t.Fatal(err)
	}
	uw := upper.NewWriter(upperDir)
	if err := uw.PublishDir("etc", 0o755, 0, 0, time.Unix(0, 0).UTC(), nil); err != nil {
		t.Fatal(err)
	}
	if err := uw.PublishFile("etc/committed.txt", strings.NewReader("from-upper-commit"), 0o644, time.Unix(0, 0).UTC(), nil); err != nil {
		t.Fatal(err)
	}

	committedImg, err := ofs.Commit(ctx, LocalRef(baseDigest), CommitWithUpperDir(upperDir))
	if err != nil {
		t.Fatalf("Commit over loaded local image failed: %v", err)
	}
	committedIdx, err := committedImg.Index(ctx)
	if err != nil {
		t.Fatalf("committedImg.Index failed: %v", err)
	}

	pushedTag := u.Host + "/committed/service:v1.0.0"
	pushed, err := ofs.Registry().Push(ctx, pushedTag, committedIdx)
	if err != nil {
		t.Fatalf("Push of committed image index failed: %v", err)
	}
	if pushed.Digest != committedIdx.Digest() || pushed.Unchanged {
		t.Fatalf("pushed committed = %+v", pushed)
	}

	dstStore, err := New(
		WithWorkDir(filepath.Join(scratch, "store-dst")),
		WithDefaultPlatform(v1.Platform{OS: "linux", Architecture: "amd64"}),
		WithGetenv(func(string) string { return "" }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer dstStore.Close()

	pulledCommitted, err := dstStore.Pull(ctx, pushedTag)
	if err != nil {
		t.Fatalf("Pull of pushed committed image failed: %v", err)
	}
	committedRoot, err := pulledCommitted.ExportVerified(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(committedRoot, "etc", "committed.txt")); err != nil || string(b) != "from-upper-commit" {
		t.Fatalf("etc/committed.txt = %q (%v), want from-upper-commit", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(committedRoot, "bin", "app")); err != nil || string(b) != "hello-amd64" {
		t.Fatalf("bin/app = %q (%v), want hello-amd64", b, err)
	}
}
