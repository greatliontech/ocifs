package ocifs

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/google/go-containerregistry/pkg/v1/types"

	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/scratchtest"
	"github.com/greatliontech/ocifs/internal/store"
)

func testPlatformImage(t *testing.T, p v1.Platform, file, content string) v1.Image {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	hdr := tar.Header{Name: file, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(content))}
	if err := tw.WriteHeader(&hdr); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(tw, content); err != nil {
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
	cf, err := img.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	cf = cf.DeepCopy()
	cf.OS = p.OS
	cf.Architecture = p.Architecture
	cf.Variant = p.Variant
	img, err = mutate.ConfigFile(img, cf)
	if err != nil {
		t.Fatal(err)
	}
	return img
}

// TestPullSurface pins REQ-api-acquire and the construction options
// of REQ-api-construction: acquisition by reference string under the
// configured default platform, acquisition by digest with explicit
// platform, an accessible config file on both, and the configured
// pull policy governing.
func TestPullSurface(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	amd64 := v1.Platform{OS: "linux", Architecture: "amd64"}
	arm64v8 := v1.Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}
	amdImg := testPlatformImage(t, amd64, "plat", "amd64")
	armImg := testPlatformImage(t, arm64v8, "plat", "arm64")
	idx := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{Add: amdImg, Descriptor: v1.Descriptor{Platform: &amd64}},
		mutate.IndexAddendum{Add: armImg, Descriptor: v1.Descriptor{Platform: &arm64v8}},
	)
	refStr := u.Host + "/test/pullapi:v1"
	ref, err := name.ParseReference(refStr)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.WriteIndex(ref, idx); err != nil {
		t.Fatal(err)
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-pull"))

	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "work")),
		WithPullPolicy(PullIfNotPresent),
		WithDefaultPlatform(oci.FromV1Platform(amd64)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ofs.Close() })

	img, err := ofs.Pull(context.Background(), refStr)
	if err != nil {
		t.Fatal(err)
	}
	amdDigest, err := amdImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if img.Digest() != oci.FromV1Hash(amdDigest) {
		t.Fatalf("default-platform pull digest = %s, want %s", img.Digest(), amdDigest)
	}
	cf := img.ConfigFile()
	if cf == nil || cf.Architecture != "amd64" {
		t.Fatalf("config file not accessible or wrong: %+v", cf)
	}

	idxDigest, err := idx.Digest()
	if err != nil {
		t.Fatal(err)
	}
	img2, err := ofs.Pull(context.Background(), u.Host+"/test/pullapi@"+idxDigest.String(),
		PullWithPlatform(Platform{OS: "linux", Architecture: "arm64"}))
	if err != nil {
		t.Fatal(err)
	}
	armDigest, err := armImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if img2.Digest() != oci.FromV1Hash(armDigest) {
		t.Fatalf("digest+platform pull digest = %s, want %s", img2.Digest(), armDigest)
	}
	if cf := img2.ConfigFile(); cf == nil || cf.Architecture != "arm64" {
		t.Fatalf("config file not accessible or wrong: %+v", cf)
	}

	// The configured pull policy governs acquisition.
	never, err := New(
		WithWorkDir(filepath.Join(scratch, "never-work")),
		WithPullPolicy(PullNever),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { never.Close() })
	var pe *PolicyError
	if _, err := never.Pull(context.Background(), refStr); !errors.Is(err, ErrPolicyNever) || !errors.As(err, &pe) || pe.Kind != PolicyUncached || pe.Policy != PullNever {
		t.Fatalf("uncached pull under PullNever = %v (%+v), want PolicyUncached", err, pe)
	}
}

// TestConstructionFailsOnUninitializableStore pins the construction
// clause of REQ-api-construction: New fails when the store cannot be
// initialized (here: a pre-layout work directory).
func TestConstructionFailsOnUninitializableStore(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-badstore"))
	if err := os.MkdirAll(filepath.Join(scratch, "oci"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(scratch, "oci", "index.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := New(WithWorkDir(scratch)); err == nil {
		t.Fatal("construction succeeded over an unrecognized store layout")
	}
}

// TestVerifierSeamOnAcquisition pins REQ-api-acquire's seam clause on
// the public surface: with WithVerifier configured, both acquisition
// arms — by reference string and by digest with explicit platform —
// run the verification seam, a rejection surfaces as a
// VerificationError carrying the resolved identity, and an accepting
// verifier leaves acquisition unchanged.
func TestVerifierSeamOnAcquisition(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	amd64 := v1.Platform{OS: "linux", Architecture: "amd64"}
	arm64v8 := v1.Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}
	idx := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{Add: testPlatformImage(t, amd64, "seam", "amd64"), Descriptor: v1.Descriptor{Platform: &amd64}},
		mutate.IndexAddendum{Add: testPlatformImage(t, arm64v8, "seam", "arm64"), Descriptor: v1.Descriptor{Platform: &arm64v8}},
	)
	refStr := u.Host + "/test/seam:v1"
	ref, err := name.ParseReference(refStr)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.WriteIndex(ref, idx); err != nil {
		t.Fatal(err)
	}
	idxDigest, err := idx.Digest()
	if err != nil {
		t.Fatal(err)
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-seam"))

	rejected := errors.New("untrusted")
	var seen []ResolvedIdentity
	admit := false
	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "work")),
		WithDefaultPlatform(oci.FromV1Platform(amd64)),
		WithVerifier(func(ctx context.Context, id ResolvedIdentity) error {
			seen = append(seen, id)
			if !admit {
				return rejected
			}
			return nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ofs.Close() })

	_, err = ofs.Pull(context.Background(), refStr)
	var verr *VerificationError
	if !errors.As(err, &verr) || !errors.Is(err, rejected) {
		t.Fatalf("rejected tag pull returned %v, want VerificationError wrapping the verifier's error", err)
	}
	if verr.Reference != refStr || verr.Digest != oci.FromV1Hash(idxDigest) {
		t.Fatalf("VerificationError identity = (%q, %s), want (%q, %s)", verr.Reference, verr.Digest, refStr, idxDigest)
	}

	digestRef := u.Host + "/test/seam@" + idxDigest.String()
	if _, err := ofs.Pull(context.Background(), digestRef, PullWithPlatform(Platform{OS: "linux", Architecture: "arm64"})); !errors.As(err, &verr) {
		t.Fatalf("rejected digest pull returned %v, want VerificationError", err)
	}
	if len(seen) != 2 {
		t.Fatalf("verifier ran %d times for two acquisitions", len(seen))
	}
	if seen[1].Reference != digestRef || seen[1].Digest != oci.FromV1Hash(idxDigest) {
		t.Fatalf("digest-arm identity = (%q, %s), want (%q, %s)", seen[1].Reference, seen[1].Digest, digestRef, idxDigest)
	}

	admit = true
	img, err := ofs.Pull(context.Background(), refStr)
	if err != nil {
		t.Fatalf("admitted pull failed: %v", err)
	}
	if cf := img.ConfigFile(); cf == nil || cf.Architecture != "amd64" {
		t.Fatalf("admitted pull served wrong image: %+v", cf)
	}
}

// Resolution runs the seam, caches the admitted top-level reference
// resolution, and yields rich top-level metadata without materializing
// child manifests, configs, or layers: an offline Resolve afterwards
// succeeds from the cached refs row and retained top-level artifact,
// while an offline Pull afterwards still fails with
// PolicyMissingArtifact because zero child/layer content was fetched
// (api.md REQ-api-resolve).
func TestResolveRunsSeamWithoutMaterializing(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	amd64 := v1.Platform{OS: "linux", Architecture: "amd64"}
	childImg := testPlatformImage(t, amd64, "resolve", "amd64")
	childDigest, err := childImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	idx := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{Add: childImg, Descriptor: v1.Descriptor{Platform: &amd64}},
	)
	refStr := u.Host + "/test/resolve:v1"
	ref, err := name.ParseReference(refStr)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.WriteIndex(ref, idx); err != nil {
		t.Fatal(err)
	}
	idxDigest, err := idx.Digest()
	if err != nil {
		t.Fatal(err)
	}
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-resolve"))
	rejected := errors.New("untrusted")
	admit := false
	var seen []ResolvedIdentity
	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "work")),
		WithDefaultPlatform(oci.FromV1Platform(amd64)),
		WithVerifier(func(ctx context.Context, id ResolvedIdentity) error {
			seen = append(seen, id)
			if !admit {
				return rejected
			}
			return nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ofs.Close() })
	var verr *VerificationError
	if _, err := ofs.Resolve(context.Background(), refStr); !errors.As(err, &verr) || verr.Digest != oci.FromV1Hash(idxDigest) {
		t.Fatalf("rejected resolution returned %v, want VerificationError at %s", err, idxDigest)
	}
	admit = true
	res, err := ofs.Resolve(context.Background(), refStr)
	if err != nil {
		t.Fatal(err)
	}
	if res.Digest != oci.FromV1Hash(idxDigest) || res.Reference != refStr || !res.IsIndex || res.MediaType == "" || len(res.Platforms) != 1 || res.Platforms[0].Digest != oci.FromV1Hash(childDigest) {
		t.Fatalf("resolved %+v, want index %s with child %s", res, idxDigest, childDigest)
	}
	if len(seen) != 2 || seen[1].Digest != oci.FromV1Hash(idxDigest) || len(seen[1].Artifact) == 0 || !seen[1].IsIndex || len(seen[1].Platforms) != 1 {
		t.Fatalf("the seam saw %d identities, last %+v", len(seen), seen[len(seen)-1])
	}
	// Cached refs row + retained top-level artifact serve offline Resolve,
	// while zero child/layer content was materialized so offline Pull fails
	// with PolicyMissingArtifact.
	never, err := New(WithWorkDir(filepath.Join(scratch, "work")), WithDefaultPlatform(oci.FromV1Platform(amd64)), WithPullPolicy(PullNever))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { never.Close() })
	if offRes, err := never.Resolve(context.Background(), refStr); err != nil || offRes.Digest != oci.FromV1Hash(idxDigest) {
		t.Fatalf("offline Resolve after admitted Resolve = %+v %v, want %s", offRes, err, idxDigest)
	}
	var pe *PolicyError
	if _, err := never.Pull(context.Background(), refStr); !errors.Is(err, ErrPolicyNever) || !errors.As(err, &pe) || pe.Kind != PolicyMissingArtifact {
		t.Fatalf("offline Pull after Resolve = %v (%+v), want PolicyMissingArtifact", err, pe)
	}
	digestRef := u.Host + "/test/resolve@" + idxDigest.String()
	if _, err := never.Pull(context.Background(), digestRef); !errors.Is(err, ErrPolicyNever) || !errors.As(err, &pe) || pe.Kind != PolicyMissingArtifact {
		t.Fatalf("offline digest Pull after Resolve = %v (%+v), want PolicyMissingArtifact", err, pe)
	}
	// The digest form resolves to itself, runs the seam, and dials no
	// network: the retained top-level artifact is the seam's input
	// after the registry is gone.
	srv.Close()
	before := len(seen)
	if res, err := ofs.Resolve(context.Background(), digestRef); err != nil || res.Digest != oci.FromV1Hash(idxDigest) || len(seen) != before+1 {
		t.Fatalf("digest-form resolution without a registry: %+v %v, seam runs %d", res, err, len(seen)-before)
	}
}

// handlerRoundTripper serves a registry handler as the transport:
// every registry round trip is an in-process call, no socket. It
// keeps the RoundTripper contract — the caller's request is not
// mutated, and its body is closed.
type handlerRoundTripper struct{ h http.Handler }

func (t handlerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	served := req.Clone(req.Context())
	if served.Body == nil {
		served.Body = http.NoBody
	}
	rec := httptest.NewRecorder()
	t.h.ServeHTTP(rec, served)
	if req.Body != nil {
		req.Body.Close()
	}
	resp := rec.Result()
	resp.Request = req
	return resp, nil
}

// bearerGate fronts a registry handler with a token challenge: every
// request but the token endpoint's needs a bearer the endpoint minted
// for the fixture's one user — the round trips a consumer's
// credentials ride, all through the same transport.
func bearerGate(inner http.Handler, host, user, pass string) http.Handler {
	const token = "fixture-bearer"
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			u, p, ok := r.BasicAuth()
			if !ok || u != user || p != pass {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"token":"`+token+`"}`)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.Header().Set("WWW-Authenticate", `Bearer realm="https://`+host+`/token",service="fixture"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		inner.ServeHTTP(w, r)
	})
}

// The transport a consumer hands at construction carries every
// registry round trip: an image is pulled from a registry that is a
// handler in this process, no socket bound, through the token
// challenge and exchange the consumer's credentials answer; without
// the transport the same host is a dial that resolves nowhere
// (REQ-api-construction).
func TestTransportServesRegistryInProcess(t *testing.T) {
	const host = "inprocess.invalid"
	amd64 := v1.Platform{OS: "linux", Architecture: "amd64"}
	img := testPlatformImage(t, amd64, "hello", "through the transport")
	want, err := img.Digest()
	if err != nil {
		t.Fatal(err)
	}
	ref, err := name.ParseReference(host + "/test/transport:v1")
	if err != nil {
		t.Fatal(err)
	}
	inner := registry.New(registry.Logger(log.New(io.Discard, "", 0)))
	open := handlerRoundTripper{h: inner}
	if err := remote.Write(ref, img, remote.WithTransport(open)); err != nil {
		t.Fatal(err)
	}
	gated := handlerRoundTripper{h: bearerGate(inner, host, "user", "pass")}
	ofs, err := New(WithWorkDir(filepath.Join(t.TempDir(), "work")), WithDefaultPlatform(oci.FromV1Platform(amd64)), WithTransport(gated), WithAuthSource(host, AuthConfig{Username: "user", Password: "pass"}))
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()
	pulled, err := ofs.Pull(context.Background(), ref.String())
	if err != nil {
		t.Fatalf("pull through the in-process transport: %v", err)
	}
	if pulled.Digest() != oci.FromV1Hash(want) {
		t.Fatalf("pulled %s, want %s", pulled.Digest(), want)
	}
	// The wrong credentials are refused by the same challenge, through
	// the same transport.
	wrong, err := New(WithWorkDir(filepath.Join(t.TempDir(), "wrong")), WithDefaultPlatform(oci.FromV1Platform(amd64)), WithTransport(gated), WithAuthSource(host, AuthConfig{Username: "user", Password: "nope"}))
	if err != nil {
		t.Fatal(err)
	}
	defer wrong.Close()
	if _, err := wrong.Pull(context.Background(), ref.String()); err == nil {
		t.Fatal("a pull with the wrong credentials was served")
	}
	// Without the transport the same host is a dial, and there is
	// nothing to dial; the attempt is bounded so a proxy in the
	// environment cannot stretch it.
	bare, err := New(WithWorkDir(filepath.Join(t.TempDir(), "bare")), WithDefaultPlatform(oci.FromV1Platform(amd64)))
	if err != nil {
		t.Fatal(err)
	}
	defer bare.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := bare.Pull(ctx, ref.String()); err == nil {
		t.Fatal("a pull with no transport reached an in-process handler")
	}
}

// A resolution under a policy the call states — Always over a store
// held at IfNotPresent — re-resolves the reference it holds cached
// and updates the cached refs row on admission while materializing
// nothing (REQ-api-resolve, REQ-store-pull-policy); a policy the store
// does not know or one stronger than a store held at Never is refused.
func TestResolveWithPolicy(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	amd64 := v1.Platform{OS: "linux", Architecture: "amd64"}
	refStr := u.Host + "/test/moving:v1"
	ref, err := name.ParseReference(refStr)
	if err != nil {
		t.Fatal(err)
	}
	push := func(marker string) Digest {
		idx := mutate.AppendManifests(empty.Index,
			mutate.IndexAddendum{Add: testPlatformImage(t, amd64, marker, "amd64"), Descriptor: v1.Descriptor{Platform: &amd64}},
		)
		if err := remote.WriteIndex(ref, idx); err != nil {
			t.Fatal(err)
		}
		h, err := idx.Digest()
		if err != nil {
			t.Fatal(err)
		}
		return oci.FromV1Hash(h)
	}
	first := push("first")
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-resolve-under"))
	ofs, err := New(WithWorkDir(filepath.Join(scratch, "work")), WithDefaultPlatform(oci.FromV1Platform(amd64)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ofs.Close() })
	if _, err := ofs.Pull(context.Background(), refStr); err != nil {
		t.Fatal(err)
	}
	second := push("second")
	if res, err := ofs.Resolve(context.Background(), refStr); err != nil || res.Digest != first {
		t.Fatalf("the store's policy re-resolved a cached tag: %+v %v", res, err)
	}
	if res, err := ofs.Resolve(context.Background(), refStr, ResolveWithPolicy(PullAlways)); err != nil || res.Digest != second {
		t.Fatalf("Always for the call alone: %+v %v, want %s", res, err, second)
	}
	// Admitted ResolveWithPolicy(PullAlways) updated refs[refStr] = second,
	// so subsequent IfNotPresent Resolve returns second without dialing.
	if res, err := ofs.Resolve(context.Background(), refStr); err != nil || res.Digest != second {
		t.Fatalf("the store's policy after admitted Always resolution: %+v %v, want %s", res, err, second)
	}
	if _, err := ofs.Resolve(context.Background(), u.Host+"/test/unknown:v1", ResolveWithPolicy(PullNever)); err == nil {
		t.Fatal("Never resolved an uncached reference")
	}
	for _, p := range []PullPolicy{PullPolicy(42), PullPolicy(0)} {
		if _, err := ofs.Resolve(context.Background(), refStr, ResolveWithPolicy(p)); err == nil {
			t.Fatalf("policy %d resolved", p)
		}
	}
	// The call's Always materialized nothing: a store that may not dial
	// resolves second offline but finds no materialized child/layer blobs.
	never, err := New(WithWorkDir(filepath.Join(scratch, "work")), WithDefaultPlatform(oci.FromV1Platform(amd64)), WithPullPolicy(PullNever))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { never.Close() })
	if _, err := never.Pull(context.Background(), u.Host+"/test/moving@"+second.String()); err == nil {
		t.Fatal("a resolution under Always materialized the image")
	}
	// A store held at Never grants no call a policy past it.
	var heldPE *PolicyError
	if _, err := never.Resolve(context.Background(), refStr, ResolveWithPolicy(PullAlways)); !errors.Is(err, ErrPolicyNever) || !errors.As(err, &heldPE) || heldPE.Kind != PolicyHeldAtNever || heldPE.Policy != PullAlways {
		t.Fatalf("Always asked of a store held at Never: %v (%+v)", err, heldPE)
	}
	if res, err := never.Resolve(context.Background(), refStr, ResolveWithPolicy(PullNever)); err != nil || res.Digest != second {
		t.Fatalf("Never asked of a store held at Never: %+v %v, want %s", res, err, second)
	}
}

func TestConstructionClonesSettingsAndIgnoresNilOptions(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-settings-clone"))
	extras := []string{"mnt/a", "mnt/b"}
	extraOpt := WithExtraDirs(extras)
	// Mutating the caller's slice BEFORE New(extraOpt) must not reach the store.
	extras[0] = "mutated-before-new"

	ofs, err := New(
		nil,
		WithWorkDir(filepath.Join(scratch, "work")),
		extraOpt,
		WithAuthSource("r.example.io/team", AuthConfig{Username: "u1", Password: "p1"}),
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ofs.Close() })

	// Mutating the caller's slice AFTER construction must not reach the store.
	extras[1] = "mutated-after-new"
	_, _, gotFirst := ofs.MountState(store.Internal{})
	if len(gotFirst) != 2 || gotFirst[0] != "mnt/a" || gotFirst[1] != "mnt/b" {
		t.Fatalf("extraDirs after caller mutation = %v, want [mnt/a mnt/b]", gotFirst)
	}

	// Mutating the slice returned by MountState must also leave the store intact.
	gotFirst[0] = "tampered"
	_, _, gotSecond := ofs.MountState(store.Internal{})
	if len(gotSecond) != 2 || gotSecond[0] != "mnt/a" || gotSecond[1] != "mnt/b" {
		t.Fatalf("extraDirs after MountState mutation = %v, want [mnt/a mnt/b]", gotSecond)
	}

	// Nil variadic options on operational methods must be ignored cleanly.
	if _, err := ofs.GC(context.Background(), nil); err != nil {
		t.Fatalf("GC with nil option: %v", err)
	}

	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	amd64 := v1.Platform{OS: "linux", Architecture: "amd64"}
	refStr := u.Host + "/test/nilopts:v1"
	ref, err := name.ParseReference(refStr)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(ref, testPlatformImage(t, amd64, "k", "v")); err != nil {
		t.Fatal(err)
	}
	if _, err := ofs.Resolve(context.Background(), refStr, nil); err != nil {
		t.Fatalf("Resolve with nil option: %v", err)
	}
	img, err := ofs.Pull(context.Background(), refStr, nil, PullWithPlatform(oci.FromV1Platform(amd64)))
	if err != nil {
		t.Fatalf("Pull with nil option: %v", err)
	}
	cfg := img.ConfigFile()
	cfg.OS = "plan9"
	if img.ConfigFile().OS != "linux" {
		t.Fatalf("Image.ConfigFile() aliased internal config: got %q", img.ConfigFile().OS)
	}
	if _, err := ofs.Export(context.Background(), refStr, nil, ExportWithPlatform(oci.FromV1Platform(amd64))); err != nil {
		t.Fatalf("Export with nil option: %v", err)
	}

	// Defensive validation: empty/whitespace workDir refused, nil Hold.Release
	// is a no-op, and zero-value OCIFS refuses BuildIndex, Registry, Load,
	// LoadIndex, Index, and DiscoverCarriers.
	for _, badDir := range []string{"", "   "} {
		if _, err := New(WithWorkDir(badDir)); !errors.Is(err, ErrEmptyWorkDir) {
			t.Fatalf("New(WithWorkDir(%q)) = %v, want ErrEmptyWorkDir", badDir, err)
		}
	}
	var nilHold *Hold
	if err := nilHold.Release(context.Background()); err != nil {
		t.Fatalf("(*Hold)(nil).Release = %v, want nil", err)
	}
	var zeroOCIFS OCIFS
	if _, err := zeroOCIFS.BuildIndex(context.Background(), BuildSpec{}); err == nil {
		t.Fatal("zeroOCIFS.BuildIndex succeeded")
	}
	if zeroOCIFS.Registry() != nil {
		t.Fatal("zeroOCIFS.Registry returned non-nil")
	}
	if _, _, err := zeroOCIFS.Load(context.Background(), "layout"); err == nil {
		t.Fatal("zeroOCIFS.Load succeeded")
	}
	if _, err := zeroOCIFS.LoadIndex(context.Background(), nil); err == nil {
		t.Fatal("zeroOCIFS.LoadIndex succeeded")
	}
	if _, err := zeroOCIFS.Index(context.Background(), Digest{Algorithm: "sha256", Hex: strings.Repeat("a", 64)}); err == nil {
		t.Fatal("zeroOCIFS.Index succeeded")
	}
	for _, err := range zeroOCIFS.DiscoverCarriers(context.Background(), "example.com/a/b", Digest{Algorithm: "sha256", Hex: strings.Repeat("a", 64)}) {
		if err == nil {
			t.Fatal("zeroOCIFS.DiscoverCarriers yielded nil error")
		}
	}

	var nilImg *Image
	if got := nilImg.Digest(); !got.IsZero() {
		t.Fatalf("(*Image)(nil).Digest() = %v, want zero", got)
	}
	if got := nilImg.ConfigFile(); got != nil {
		t.Fatalf("(*Image)(nil).ConfigFile() = %+v, want nil", got)
	}
	var zeroImg Image
	if got := zeroImg.Digest(); !got.IsZero() {
		t.Fatalf("(Image{}).Digest() = %v, want zero", got)
	}
	if got := zeroImg.ConfigFile(); got != nil {
		t.Fatalf("(Image{}).ConfigFile() = %+v, want nil", got)
	}
}

func TestPerCallPolicyVerifierMetadataAndConcurrency(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	amd64 := v1.Platform{OS: "linux", Architecture: "amd64"}
	arm64 := v1.Platform{OS: "linux", Architecture: "arm64"}
	attPl := v1.Platform{OS: "unknown", Architecture: "unknown"}

	amdV1 := testPlatformImage(t, amd64, "ver.txt", "v1-amd64")
	armV1 := testPlatformImage(t, arm64, "ver.txt", "v1-arm64")
	attV1 := testPlatformImage(t, amd64, "att.json", "{}")
	amdV1Dig, _ := amdV1.Digest()
	armV1Dig, _ := armV1.Digest()

	idxV1 := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{Add: armV1, Descriptor: v1.Descriptor{Platform: &arm64}},
		mutate.IndexAddendum{Add: attV1, Descriptor: v1.Descriptor{Platform: &attPl}},
		mutate.IndexAddendum{Add: amdV1, Descriptor: v1.Descriptor{Platform: &amd64}},
	)
	idxV1Dig, _ := idxV1.Digest()
	idxV1MT, _ := idxV1.MediaType()

	tagRef := u.Host + "/test/percall:v1"
	parsedTag, err := name.ParseReference(tagRef)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.WriteIndex(parsedTag, idxV1); err != nil {
		t.Fatal(err)
	}

	soloImg := testPlatformImage(t, amd64, "solo.txt", "solo")
	soloDig, _ := soloImg.Digest()
	soloMT, _ := soloImg.MediaType()
	soloRef := u.Host + "/test/percall-solo:v1"
	parsedSolo, err := name.ParseReference(soloRef)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(parsedSolo, soloImg); err != nil {
		t.Fatal(err)
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-percall"))
	ctx := context.Background()

	var storeCalls atomic.Int32
	const (
		errStoreBlock Error = "store-wide block"
		errCallBlock  Error = "per-call block"
	)
	var blockAtStore atomic.Bool

	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "work")),
		WithDefaultPlatform(oci.FromV1Platform(amd64)),
		WithVerifier(func(_ context.Context, id ResolvedIdentity) error {
			storeCalls.Add(1)
			if len(id.Platforms) > 0 {
				id.Platforms[0].Platform.OS = "mutated-by-store-verifier"
			}
			if len(id.Artifact) > 0 {
				id.Artifact[0] ^= 0xff
			}
			if blockAtStore.Load() {
				return errStoreBlock
			}
			return nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ofs.Close() })

	// 1. Rich Resolved metadata for multi-platform index with attestation vs standalone manifest,
	//    plus slice mutation isolation across store verifier -> call verifier -> Resolved!
	wantPlats := []PlatformImage{
		{Platform: Platform{OS: "linux", Architecture: "amd64"}, Digest: oci.FromV1Hash(amdV1Dig)},
		{Platform: Platform{OS: "linux", Architecture: "arm64"}, Digest: oci.FromV1Hash(armV1Dig)},
	}
	var callSeenIdx ResolvedIdentity
	resIdx, err := ofs.Resolve(ctx, tagRef, ResolveWithVerifier(func(_ context.Context, id ResolvedIdentity) error {
		callSeenIdx = id
		return nil
	}))
	if err != nil {
		t.Fatalf("Resolve(index): %v", err)
	}
	if resIdx.Reference != tagRef || resIdx.Digest != oci.FromV1Hash(idxV1Dig) || resIdx.MediaType != string(idxV1MT) || !resIdx.IsIndex || !slices.Equal(resIdx.Platforms, wantPlats) {
		t.Fatalf("Resolve(index) = %+v, want plats=%+v", resIdx, wantPlats)
	}
	if !slices.Equal(callSeenIdx.Platforms, wantPlats) || callSeenIdx.Artifact[0] != '{' {
		t.Fatalf("call verifier saw tampered ResolvedIdentity: %+v", callSeenIdx)
	}

	resSolo, err := ofs.Resolve(ctx, soloRef)
	if err != nil {
		t.Fatalf("Resolve(solo): %v", err)
	}
	if resSolo.Reference != soloRef || resSolo.Digest != oci.FromV1Hash(soloDig) || resSolo.MediaType != string(soloMT) || resSolo.IsIndex || resSolo.Platforms == nil || len(resSolo.Platforms) != 0 {
		t.Fatalf("Resolve(solo) = %+v", resSolo)
	}

	// 2. Monotonic ordering: store rejection short-circuits call verifier,
	//    and *WithVerifier(nil) never disables store verifier!
	blockAtStore.Store(true)
	callInvoked := false
	var ve *VerificationError
	if _, err := ofs.Pull(ctx, tagRef, PullWithVerifier(func(context.Context, ResolvedIdentity) error {
		callInvoked = true
		return nil
	})); !errors.Is(err, errStoreBlock) || !errors.As(err, &ve) || callInvoked {
		t.Fatalf("store rejection did not short-circuit PullWithVerifier: err=%v callInvoked=%v", err, callInvoked)
	}
	if _, err := ofs.Pull(ctx, tagRef, PullWithVerifier(nil)); !errors.Is(err, errStoreBlock) {
		t.Fatalf("PullWithVerifier(nil) disabled store verifier: %v", err)
	}
	if _, err := ofs.Resolve(ctx, tagRef, ResolveWithVerifier(nil)); !errors.Is(err, errStoreBlock) {
		t.Fatalf("ResolveWithVerifier(nil) disabled store verifier: %v", err)
	}
	if _, err := ofs.Export(ctx, tagRef, ExportWithVerifier(nil)); !errors.Is(err, errStoreBlock) {
		t.Fatalf("ExportWithVerifier(nil) disabled store verifier: %v", err)
	}
	blockAtStore.Store(false)

	// Per-call rejection aborts Pull and Export cleanly after store verifier admits.
	if _, err := ofs.Pull(ctx, tagRef, PullWithVerifier(func(context.Context, ResolvedIdentity) error {
		return errCallBlock
	})); !errors.Is(err, errCallBlock) || !errors.As(err, &ve) {
		t.Fatalf("PullWithVerifier rejection = %v, want errCallBlock", err)
	}
	if _, err := ofs.Export(ctx, tagRef, ExportWithVerifier(func(context.Context, ResolvedIdentity) error {
		return errCallBlock
	})); !errors.Is(err, errCallBlock) || !errors.As(err, &ve) {
		t.Fatalf("ExportWithVerifier rejection = %v, want errCallBlock", err)
	}

	// 3. Per-call PullWithPolicy and ExportWithPolicy:
	//    First materialize v1 via Pull, then move tagRef to v2!
	pulledV1, err := ofs.Pull(ctx, tagRef)
	if err != nil || pulledV1.Digest() != oci.FromV1Hash(amdV1Dig) {
		t.Fatalf("Pull v1 = %v (%v), want %s", pulledV1, err, amdV1Dig)
	}

	amdV2 := testPlatformImage(t, amd64, "ver.txt", "v2-amd64")
	amdV2Dig, _ := amdV2.Digest()
	idxV2 := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{Add: amdV2, Descriptor: v1.Descriptor{Platform: &amd64}},
	)
	if err := remote.WriteIndex(parsedTag, idxV2); err != nil {
		t.Fatal(err)
	}

	// Store default IfNotPresent serves cached v1; PullWithPolicy(PullAlways) pulls v2!
	stillV1, err := ofs.Pull(ctx, tagRef)
	if err != nil || stillV1.Digest() != oci.FromV1Hash(amdV1Dig) {
		t.Fatalf("Pull(IfNotPresent) after move = %v (%v), want cached v1", stillV1, err)
	}
	pulledV2, err := ofs.Pull(ctx, tagRef, PullWithPolicy(PullAlways))
	if err != nil || pulledV2.Digest() != oci.FromV1Hash(amdV2Dig) {
		t.Fatalf("PullWithPolicy(PullAlways) = %v (%v), want v2 %s", pulledV2, err, amdV2Dig)
	}

	amdV3 := testPlatformImage(t, amd64, "ver.txt", "v3-amd64")
	idxV3 := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{Add: amdV3, Descriptor: v1.Descriptor{Platform: &amd64}},
	)
	if err := remote.WriteIndex(parsedTag, idxV3); err != nil {
		t.Fatal(err)
	}
	expV3, err := ofs.Export(ctx, tagRef, ExportWithPolicy(PullAlways))
	if err != nil {
		t.Fatalf("ExportWithPolicy(PullAlways): %v", err)
	}
	if b, err := os.ReadFile(filepath.Join(expV3, "ver.txt")); err != nil || string(b) != "v3-amd64" {
		t.Fatalf("exported ver.txt = %q (%v), want v3-amd64", b, err)
	}

	// Uncached tag refused under per-call PullNever on an IfNotPresent store.
	var pe *PolicyError
	if _, err := ofs.Pull(ctx, u.Host+"/test/uncached:v1", PullWithPolicy(PullNever)); !errors.Is(err, ErrPolicyNever) || !errors.As(err, &pe) || pe.Kind != PolicyUncached {
		t.Fatalf("PullWithPolicy(PullNever) on uncached = %v (%+v), want PolicyUncached", err, pe)
	}
	if _, err := ofs.Export(ctx, u.Host+"/test/uncached:v1", ExportWithPolicy(PullNever)); !errors.Is(err, ErrPolicyNever) || !errors.As(err, &pe) || pe.Kind != PolicyUncached {
		t.Fatalf("ExportWithPolicy(PullNever) on uncached = %v (%+v), want PolicyUncached", err, pe)
	}

	// Invalid policy and PullNever store ceiling across Resolve, Pull, and Export.
	if _, err := ofs.Pull(ctx, tagRef, PullWithPolicy(PullPolicy(88))); !errors.Is(err, ErrInvalidPullPolicy) {
		t.Fatalf("PullWithPolicy(88) = %v, want ErrInvalidPullPolicy", err)
	}
	if _, err := ofs.Export(ctx, tagRef, ExportWithPolicy(PullPolicy(88))); !errors.Is(err, ErrInvalidPullPolicy) {
		t.Fatalf("ExportWithPolicy(88) = %v, want ErrInvalidPullPolicy", err)
	}
	neverStore, err := New(WithWorkDir(filepath.Join(scratch, "work")), WithPullPolicy(PullNever))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { neverStore.Close() })
	if _, err := neverStore.Pull(ctx, tagRef, PullWithPolicy(PullIfNotPresent)); !errors.Is(err, ErrPolicyNever) || !errors.As(err, &pe) || pe.Kind != PolicyHeldAtNever {
		t.Fatalf("PullWithPolicy(IfNotPresent) on PullNever store = %v (%+v)", err, pe)
	}
	if _, err := neverStore.Export(ctx, tagRef, ExportWithPolicy(PullAlways)); !errors.Is(err, ErrPolicyNever) || !errors.As(err, &pe) || pe.Kind != PolicyHeldAtNever {
		t.Fatalf("ExportWithPolicy(Always) on PullNever store = %v (%+v)", err, pe)
	}

	// 4. 16-goroutine -race concurrency test: simultaneous distinct per-call verifiers on
	//    one shared *OCIFS handle never leak or interfere across concurrent calls!
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := range 16 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			wantReject := worker%2 == 1
			workerErr := Error("worker-reject-" + strconv.Itoa(worker))
			var localHits atomic.Int32
			v := func(_ context.Context, id ResolvedIdentity) error {
				localHits.Add(1)
				if id.Reference != tagRef {
					return Error("unexpected ref in worker")
				}
				if wantReject {
					return workerErr
				}
				return nil
			}
			var cerr error
			switch worker % 3 {
			case 0:
				_, cerr = ofs.Resolve(ctx, tagRef, ResolveWithVerifier(v))
			case 1:
				_, cerr = ofs.Pull(ctx, tagRef, PullWithVerifier(v))
			default:
				_, cerr = ofs.Export(ctx, tagRef, ExportWithVerifier(v))
			}
			if localHits.Load() != 1 {
				errCh <- Error("per-call verifier hit count != 1")
				return
			}
			if wantReject {
				if !errors.Is(cerr, workerErr) {
					errCh <- Error("missing worker rejection error")
					return
				}
			} else if cerr != nil {
				errCh <- cerr
				return
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent per-call verifier race failure: %v", e)
	}
}

func TestPullAndResolveRunnablePlatformEligibilityAndStructuralDescriptors(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-runnable-plat"))
	ctx := context.Background()

	amd64 := v1.Platform{OS: "linux", Architecture: "amd64"}
	amdImg := testPlatformImage(t, amd64, "app.txt", "runnable-amd64")
	amdDig, err := amdImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	amdRaw, err := amdImg.RawManifest()
	if err != nil {
		t.Fatal(err)
	}
	amdMT, err := amdImg.MediaType()
	if err != nil {
		t.Fatal(err)
	}

	attImg := testPlatformImage(t, v1.Platform{OS: "unknown", Architecture: "unknown"}, "att.json", "{}")
	attDig, err := attImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	attRaw, err := attImg.RawManifest()
	if err != nil {
		t.Fatal(err)
	}
	attMT, err := attImg.MediaType()
	if err != nil {
		t.Fatal(err)
	}

	repo, err := name.NewRepository(u.Host + "/test/eligibility")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(repo.Digest(amdDig.String()), amdImg); err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(repo.Digest(attDig.String()), attImg); err != nil {
		t.Fatal(err)
	}

	// Publish an index containing:
	//   1. runnable linux/amd64
	//   2. unknown/unknown attestation
	//   3. partial {"os":"linux"} (missing architecture)
	//   4. platformless descriptor
	mixedIdxRaw, err := json.Marshal(v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{
			{
				MediaType: amdMT,
				Size:      int64(len(amdRaw)),
				Digest:    amdDig,
				Platform:  &amd64,
			},
			{
				MediaType: attMT,
				Size:      int64(len(attRaw)),
				Digest:    attDig,
				Platform:  &v1.Platform{OS: "unknown", Architecture: "unknown"},
			},
			{
				MediaType: attMT,
				Size:      int64(len(attRaw)),
				Digest:    attDig,
				Platform:  &v1.Platform{OS: "linux"},
			},
			{
				MediaType: attMT,
				Size:      int64(len(attRaw)),
				Digest:    attDig,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	mixedIdxHash := sha256HashOf(mixedIdxRaw)
	mixedRef := u.Host + "/test/eligibility:mixed"
	if err := remote.Put(repo.Tag("mixed"), &rawTestManifest{
		raw:  mixedIdxRaw,
		desc: v1.Descriptor{MediaType: types.OCIImageIndex, Size: int64(len(mixedIdxRaw)), Digest: mixedIdxHash},
	}); err != nil {
		t.Fatal(err)
	}

	// Also publish attImg directly as a standalone manifest tag.
	directAttRef := u.Host + "/test/eligibility:direct-att"
	if err := remote.Write(repo.Tag("direct-att"), attImg); err != nil {
		t.Fatal(err)
	}

	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "work")),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ofs.Close() })

	// 1. PullWithPlatform(unknown/unknown) and absent platform both fail with PlatformNotFound
	//    listing ONLY runnable ["linux/amd64"] in Available!
	for _, badReq := range []Platform{
		{OS: "unknown", Architecture: "unknown"},
		{OS: "unknown"},
		{Architecture: "unknown"},
		{OS: "windows", Architecture: "amd64"},
	} {
		var pe *PlatformError
		_, perr := ofs.Pull(ctx, mixedRef, PullWithPlatform(badReq))
		if !errors.Is(perr, ErrPlatformMismatch) || !errors.As(perr, &pe) || pe.Kind != PlatformNotFound || !slices.Equal(pe.Available, []string{"linux/amd64"}) {
			t.Fatalf("Pull(%+v) = %v (%+v), want PlatformNotFound(Available=[linux/amd64])", badReq, perr, pe)
		}
	}

	// 2. PullWithPlatform(Platform{}) and PullWithPlatform(Platform{OS: "linux"}) uniquely select
	//    the sole runnable linux/amd64 child without matching unknown/unknown or partial {"os":"linux"}!
	for _, okReq := range []Platform{
		{},
		{OS: "linux"},
		{OS: "linux", Architecture: "amd64"},
	} {
		gotImg, perr := ofs.Pull(ctx, mixedRef, PullWithPlatform(okReq))
		if perr != nil || gotImg.Digest() != oci.FromV1Hash(amdDig) {
			t.Fatalf("Pull(%+v) = (%v, %v), want %s", okReq, gotImg, perr, amdDig)
		}
	}

	// 3. Direct standalone unknown/unknown manifest rejects explicit PullWithPlatform requests.
	for _, explicitReq := range []Platform{
		{},
		{OS: "unknown", Architecture: "unknown"},
	} {
		var pe *PlatformError
		if _, perr := ofs.Pull(ctx, directAttRef, PullWithPlatform(explicitReq)); !errors.Is(perr, ErrPlatformMismatch) || !errors.As(perr, &pe) || pe.Kind != PlatformMismatch {
			t.Fatalf("Pull(direct-att, %+v) = %v (%+v), want PlatformMismatch", explicitReq, perr, pe)
		}
	}

	// 4. Digestless and nested-index top-level descriptors fail closed with ArtifactMissingDigest /
	//    ArtifactNestedIndex across Resolve and Pull with 0 refs rows recorded!
	badDescriptors := []struct {
		tag      string
		ct       types.MediaType
		raw      []byte
		wantKind ArtifactErrorKind
	}{
		{
			tag:      "digestless-idx",
			ct:       types.OCIImageIndex,
			raw:      []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":10,"platform":{"os":"linux","architecture":"amd64"}}]}`),
			wantKind: ArtifactMissingDigest,
		},
		{
			tag:      "nested-idx",
			ct:       types.OCIImageIndex,
			raw:      []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.index.v1+json","size":10,"digest":"` + mixedIdxHash.String() + `"}]}`),
			wantKind: ArtifactNestedIndex,
		},
		{
			tag:      "digestless-man-cfg",
			ct:       types.OCIManifestSchema1,
			raw:      []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":2},"layers":[]}`),
			wantKind: ArtifactMissingDigest,
		},
		{
			tag:      "nested-man-layer",
			ct:       types.OCIManifestSchema1,
			raw:      []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":2,"digest":"` + amdDig.String() + `"},"layers":[{"mediaType":"application/vnd.oci.image.index.v1+json","size":10,"digest":"` + mixedIdxHash.String() + `"}]}`),
			wantKind: ArtifactNestedIndex,
		},
	}

	rawSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/" {
			w.WriteHeader(http.StatusOK)
			return
		}
		for _, bd := range badDescriptors {
			if strings.HasSuffix(r.URL.Path, "/manifests/"+bd.tag) || strings.HasSuffix(r.URL.Path, "/manifests/"+oci.SHA256Bytes(bd.raw).String()) {
				w.Header().Set("Content-Type", string(bd.ct))
				w.Header().Set("Docker-Content-Digest", oci.SHA256Bytes(bd.raw).String())
				_, _ = w.Write(bd.raw)
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(rawSrv.Close)
	rawU, err := url.Parse(rawSrv.URL)
	if err != nil {
		t.Fatal(err)
	}

	cleanOFS, err := New(
		WithWorkDir(filepath.Join(scratch, "work-clean")),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanOFS.Close() })

	for _, bd := range badDescriptors {
		ref := rawU.Host + "/bad/repo:" + bd.tag
		var ae *ArtifactError
		if _, rerr := cleanOFS.Resolve(ctx, ref); !errors.Is(rerr, ErrArtifactFormat) || !errors.As(rerr, &ae) || ae.Kind != bd.wantKind {
			t.Fatalf("%s Resolve = %v (%+v), want ArtifactError(%v)", bd.tag, rerr, ae, bd.wantKind)
		}
		if _, perr := cleanOFS.Pull(ctx, ref); !errors.Is(perr, ErrArtifactFormat) || !errors.As(perr, &ae) || ae.Kind != bd.wantKind {
			t.Fatalf("%s Pull = %v (%+v), want ArtifactError(%v)", bd.tag, perr, ae, bd.wantKind)
		}
		refs, err := cleanOFS.Refs(ctx)
		if err != nil || len(refs) != 0 {
			t.Fatalf("%s left %d refs rows (%v), want 0", bd.tag, len(refs), err)
		}
	}
}
