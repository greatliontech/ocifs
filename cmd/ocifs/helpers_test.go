package main

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"maps"
	"net/http/httptest"
	"net/url"
	"os"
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
)

type testHarness struct {
	t       *testing.T
	rootDir string
	cwd     string
	envVars map[string]string
	env     cliEnv
	stdout  bytes.Buffer
	stderr  bytes.Buffer
}

func newHarness(t *testing.T) *testHarness {
	t.Helper()
	rootDir := t.TempDir()
	cwd := filepath.Join(rootDir, "cwd")
	homeDir := filepath.Join(rootDir, "home")
	envVars := map[string]string{
		"HOME":        homeDir,
		"USERPROFILE": homeDir,
	}
	h := &testHarness{
		t:       t,
		rootDir: rootDir,
		cwd:     cwd,
		envVars: envVars,
	}
	h.env = cliEnv{
		cwd:  cwd,
		goos: runtime.GOOS,
		getenv: func(k string) string {
			return h.envVars[k]
		},
		stdin:  strings.NewReader(""),
		stdout: &h.stdout,
		stderr: &h.stderr,
	}
	return h
}

func (h *testHarness) run(args ...string) (int, string, string) {
	h.t.Helper()
	return h.runCtx(h.t.Context(), args...)
}

func (h *testHarness) runCtx(ctx context.Context, args ...string) (int, string, string) {
	h.t.Helper()
	h.stdout.Reset()
	h.stderr.Reset()
	env := h.env
	env.stdout = &h.stdout
	env.stderr = &h.stderr
	code := runCLI(ctx, env, args)
	return code, h.stdout.String(), h.stderr.String()
}

func (h *testHarness) cloneWithEnv(vars map[string]string) *testHarness {
	clonedVars := maps.Clone(vars)
	sub := &testHarness{
		t:       h.t,
		rootDir: h.rootDir,
		cwd:     h.cwd,
		envVars: clonedVars,
	}
	sub.env = h.env
	sub.env.getenv = func(k string) string {
		return sub.envVars[k]
	}
	sub.env.stdout = &sub.stdout
	sub.env.stderr = &sub.stderr
	return sub
}

func startLoopbackRegistry(t *testing.T) (*httptest.Server, string) {
	t.Helper()
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	return srv, u.Host
}

type tarEntrySpec struct {
	name     string
	typeflag byte
	mode     int64
	body     string
	linkname string
}

func pushSyntheticImage(t *testing.T, refStr string, osName, arch string, entries []tarEntrySpec) v1.Hash {
	t.Helper()
	uid := os.Getuid()
	gid := os.Getgid()
	if uid < 0 {
		uid = 0
	}
	if gid < 0 {
		gid = 0
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{
		Name:     "./",
		Typeflag: tar.TypeDir,
		Mode:     0o755,
		Uid:      uid,
		Gid:      gid,
	}); err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		tf := e.typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		mode := e.mode
		if mode == 0 {
			mode = 0o644
		}
		hdr := &tar.Header{
			Name:     e.name,
			Typeflag: tf,
			Mode:     mode,
			Uid:      uid,
			Gid:      gid,
			Size:     int64(len(e.body)),
			Linkname: e.linkname,
		}
		if tf != tar.TypeReg {
			hdr.Size = 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if tf == tar.TypeReg && len(e.body) > 0 {
			if _, err := io.WriteString(tw, e.body); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	lyr, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(raw)), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &v1.ConfigFile{OS: osName, Architecture: arch}
	baseImg, err := mutate.ConfigFile(empty.Image, cfg)
	if err != nil {
		t.Fatal(err)
	}
	img, err := mutate.AppendLayers(baseImg, lyr)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := name.ParseReference(refStr)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(ref, img); err != nil {
		t.Fatal(err)
	}
	d, err := img.Digest()
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func assertValidJSONWithoutNulls(t *testing.T, label, raw string) any {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(raw))
	var v any
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("%s: invalid JSON: %v\nraw:\n%s", label, err, raw)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		t.Fatalf("%s: trailing JSON tokens (%v)\nraw:\n%s", label, err, raw)
	}
	checkNoJSONNull(t, label, "$", v)
	return v
}

func checkNoJSONNull(t *testing.T, label, jsonPath string, v any) {
	t.Helper()
	if v == nil {
		t.Fatalf("%s: JSON path %s serialized as null", label, jsonPath)
	}
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			checkNoJSONNull(t, label, jsonPath+"."+k, val)
		}
	case []any:
		for i, val := range x {
			checkNoJSONNull(t, label, jsonPath+"[]", val)
			_ = i
		}
	}
}
