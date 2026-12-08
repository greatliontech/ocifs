package main

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"

	"github.com/greatliontech/ocifs"
	"github.com/greatliontech/ocifs/internal/scratchtest"
)

// TestWriteGCResultFormatsAllFieldsAndSanitizesNUL pins the CLI output
// formatting for every GCResult field, including replacing raw NUL
// separators in Deferred entries with ':'.
func TestWriteGCResultFormatsAllFieldsAndSanitizesNUL(t *testing.T) {
	var buf bytes.Buffer
	writeGCResult(&buf, &ocifs.GCResult{
		CollectedBlobs:     []v1.Hash{{Algorithm: "sha256", Hex: "abcd"}},
		CollectedPaths:     []string{"/store/exports/sha256/abcd"},
		ReclaimedMounts:    []string{"dead-mnt"},
		ForeignVersionRows: []string{"foreign-op"},
		Deferred:           []string{"export\x00/store/exports/sha256/ef01", "mount\x00m1"},
	})
	got := buf.String()
	if strings.ContainsRune(got, '\x00') {
		t.Fatalf("writeGCResult emitted raw NUL byte: %q", got)
	}
	for _, want := range []string{
		"collected blob sha256:abcd\n",
		"collected path /store/exports/sha256/abcd\n",
		"reclaimed dead mount dead-mnt\n",
		"live foreign-version row foreign-op halted image-tier collection",
		"deferred export:/store/exports/sha256/ef01\n",
		"deferred mount:m1\n",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("writeGCResult output missing %q:\n%s", want, got)
		}
	}
}

// TestCLIGC exercises the `ocifs gc` CLI verb end-to-end across default
// grace preservation, --ignore-grace collection of unreachable blobs and
// cached exports, and invalid flag rejection.
func TestCLIGC(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	hdr := tar.Header{Name: "payload", Typeflag: tar.TypeReg, Mode: 0o644, Size: 7}
	if err := tw.WriteHeader(&hdr); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(tw, "gc-test"); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	tarData := buf.Bytes()
	l, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(tarData)), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	img, err := mutate.AppendLayers(empty.Image, l)
	if err != nil {
		t.Fatal(err)
	}
	refStr := u.Host + "/test/gccli:v1"
	ref, err := name.ParseReference(refStr)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(ref, img); err != nil {
		t.Fatal(err)
	}

	scratch := scratchtest.In(t, filepath.Join("..", "..", "..", ".scratch", "cli-gc"))
	bin := filepath.Join(scratch, "ocifs-gc-bin")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}

	work := filepath.Join(scratch, "work")
	ofs, err := ocifs.New(ocifs.WithWorkDir(work))
	if err != nil {
		t.Fatal(err)
	}
	exportedPath, err := ofs.Export(context.Background(), refStr)
	if err != nil {
		ofs.Close()
		t.Fatal(err)
	}
	if err := ofs.RemoveRef(context.Background(), refStr); err != nil {
		ofs.Close()
		t.Fatal(err)
	}
	if err := ofs.Close(); err != nil {
		t.Fatal(err)
	}

	// Default grace (24h) preserves freshly unrooted content.
	outDefault, err := exec.Command(bin, "gc", "-w", work).CombinedOutput()
	if err != nil {
		t.Fatalf("ocifs gc (default grace): %v\n%s", err, outDefault)
	}
	if _, err := os.Stat(exportedPath); err != nil {
		t.Fatalf("default grace removed freshly unrooted export: %v", err)
	}
	if strings.Contains(string(outDefault), "collected blob") {
		t.Fatalf("default grace unexpectedly collected fresh blobs:\n%s", outDefault)
	}

	// --ignore-grace reclaims the unreachable blobs and cached export and prints
	// human-readable lines to stdout.
	outCollect, err := exec.Command(bin, "gc", "-w", work, "--ignore-grace").CombinedOutput()
	if err != nil {
		t.Fatalf("ocifs gc --ignore-grace: %v\n%s", err, outCollect)
	}
	text := string(outCollect)
	if !strings.Contains(text, "collected blob ") {
		t.Fatalf("ocifs gc --ignore-grace reported no collected blobs:\n%s", text)
	}
	if !strings.Contains(text, "collected path ") {
		t.Fatalf("ocifs gc --ignore-grace reported no collected export path:\n%s", text)
	}
	if _, err := os.Stat(exportedPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("exported path survived ocifs gc --ignore-grace: %v", err)
	}

	// Empty workdir flag fails cleanly with non-zero exit status.
	if out, err := exec.Command(bin, "gc", "-w", "").CombinedOutput(); err == nil {
		t.Fatalf("ocifs gc -w '' succeeded unexpectedly:\n%s", out)
	}
}
