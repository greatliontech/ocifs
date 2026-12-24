package ocifs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"pgregory.net/rapid"

	"github.com/greatliontech/ocifs/internal/scratchtest"
	"github.com/greatliontech/ocifs/internal/store"
)

func TestRegistryStandaloneAndStoreLifecycle(t *testing.T) {
	// Defensive nil *Registry handling.
	var nilReg *Registry
	if nilReg.Keychain() != nil {
		t.Fatal("nilReg.Keychain() != nil")
	}
	if nilReg.Transport() != nil {
		t.Fatal("nilReg.Transport() != nil")
	}
	if _, err := nilReg.Resolve(context.Background(), "ghcr.io/org/app:v1"); err == nil {
		t.Fatal("nilReg.Resolve succeeded")
	}
	if _, err := nilReg.ListTags(context.Background(), "ghcr.io/org/app"); err == nil {
		t.Fatal("nilReg.ListTags succeeded")
	}
	if _, err := nilReg.Push(context.Background(), "ghcr.io/org/app:v1", nil); err == nil {
		t.Fatal("nilReg.Push succeeded")
	}
	var nilCarrierErr error
	for _, cerr := range nilReg.DiscoverCarriers(context.Background(), "ghcr.io/org/app", v1.Hash{Algorithm: "sha256", Hex: strings.Repeat("a", 64)}) {
		nilCarrierErr = cerr
	}
	if nilCarrierErr == nil {
		t.Fatal("nilReg.DiscoverCarriers yielded nil error")
	}

	// Serve an in-process registry behind a bearer gate + paginated tags endpoint +
	// 500 secret-body endpoint to verify standalone NewRegistry and OCIFS.Registry.
	const regHost = "registry.test.invalid"
	var putManifestCount atomic.Int64
	baseReg := registry.New(registry.Logger(log.New(io.Discard, "", 0)))
	customHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/manifests/") {
			putManifestCount.Add(1)
		}
		if r.URL.Path == "/v2/team/paginated/tags/list" && r.Method == http.MethodGet {
			switch r.URL.Query().Get("last") {
			case "":
				w.Header().Set("Link", `</v2/team/paginated/tags/list?last=v2&n=2>; rel="next"`)
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"name":"team/paginated","tags":["v1","v2"]}`)
				return
			case "v2":
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"name":"team/paginated","tags":["v3"]}`)
				return
			}
		}
		if strings.HasPrefix(r.URL.Path, "/v2/team/broken/") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{
					"code":    "UNKNOWN",
					"message": "SECRET_UPSTREAM_SERVER_BODY_DUMP",
				}},
			})
			return
		}
		baseReg.ServeHTTP(w, r)
	})
	gatedRT := handlerRoundTripper{h: bearerGate(customHandler, regHost, "ci-bot", "ci-secret")}

	// Standalone NewRegistry works without opening any store directory on disk.
	reg := NewRegistry(
		WithTransport(gatedRT),
		WithAuthSource(regHost+"/team", authn.AuthConfig{Username: "ci-bot", Password: "ci-secret"}),
		WithGetenv(func(string) string { return "" }),
	)
	if reg.Keychain() == nil || reg.Transport() == nil {
		t.Fatal("reg.Keychain() or reg.Transport() is nil")
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-registry"))
	treeA := filepath.Join(scratch, "tree-a")
	writeTree(t, treeA, map[string]string{"bin/app": "v1-payload"}, 0o644, time.Unix(0, 0))
	idx1, err := BuildIndex(context.Background(), BuildSpec{
		Config: ImageConfig{Entrypoint: []string{"/bin/app"}, RequireEntrypointInLayers: true},
		Platforms: map[string]PlatformSpec{
			"linux/amd64": {Layers: []LayerSource{{Dir: treeA}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	tagRef := regHost + "/team/app:v1.0.0"

	// Resolve before push returns ErrNotFound + *RegistryError.
	_, err = reg.Resolve(ctx, tagRef)
	var re *RegistryError
	if !errors.Is(err, ErrRegistry) || !errors.Is(err, ErrNotFound) || !errors.As(err, &re) {
		t.Fatalf("Resolve missing tag = %v, want ErrRegistry + ErrNotFound + *RegistryError", err)
	}
	if re.StatusCode != http.StatusNotFound || re.Method != http.MethodHead {
		t.Fatalf("RegistryError = %+v, want HEAD 404", re)
	}

	// First Push uploads the index with Unchanged=false.
	pushed1, err := reg.Push(ctx, tagRef, idx1, nil)
	if err != nil {
		t.Fatalf("first Push failed: %v", err)
	}
	if pushed1.Unchanged || pushed1.Digest != idx1.Digest() || len(pushed1.Platforms) != 1 {
		t.Fatalf("pushed1 = %+v, want Unchanged=false Digest=%s", pushed1, idx1.Digest())
	}
	putsAfterFirst := putManifestCount.Load()
	if putsAfterFirst == 0 {
		t.Fatal("expected manifest PUTs on first Push")
	}

	// Second Push of identical digest returns Unchanged=true with zero additional PUTs.
	pushed2, err := reg.Push(ctx, tagRef, idx1)
	if err != nil {
		t.Fatalf("idempotent Push failed: %v", err)
	}
	if !pushed2.Unchanged || pushed2.Digest != idx1.Digest() {
		t.Fatalf("pushed2 = %+v, want Unchanged=true", pushed2)
	}
	if putManifestCount.Load() != putsAfterFirst {
		t.Fatalf("idempotent Push performed %d extra manifest PUTs", putManifestCount.Load()-putsAfterFirst)
	}

	// Resolve by tag and by digest both succeed via HEAD.
	gotDigest, err := reg.Resolve(ctx, tagRef)
	if err != nil || gotDigest != idx1.Digest() {
		t.Fatalf("Resolve(%s) = %s (%v), want %s", tagRef, gotDigest, err, idx1.Digest())
	}
	digestRef := regHost + "/team/app@" + idx1.Digest().String()
	gotByDigest, err := reg.Resolve(ctx, digestRef)
	if err != nil || gotByDigest != idx1.Digest() {
		t.Fatalf("Resolve(%s) = %s (%v), want %s", digestRef, gotByDigest, err, idx1.Digest())
	}

	// Push of a different index to the same tag fails with ErrTagTaken unless PushWithForce is passed.
	treeB := filepath.Join(scratch, "tree-b")
	writeTree(t, treeB, map[string]string{"bin/app": "v2-payload"}, 0o644, time.Unix(0, 0))
	idx2, err := BuildIndex(ctx, BuildSpec{
		Config: ImageConfig{Entrypoint: []string{"/bin/app"}, RequireEntrypointInLayers: true},
		Platforms: map[string]PlatformSpec{
			"linux/amd64": {Layers: []LayerSource{{Dir: treeB}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Push(ctx, tagRef, idx2); !errors.Is(err, ErrTagTaken) {
		t.Fatalf("conflicting Push without PushWithForce = %v, want ErrTagTaken", err)
	}
	pushedForced, err := reg.Push(ctx, tagRef, idx2, PushWithForce())
	if err != nil {
		t.Fatalf("Push with PushWithForce failed: %v", err)
	}
	if pushedForced.Unchanged || pushedForced.Digest != idx2.Digest() {
		t.Fatalf("pushedForced = %+v, want Unchanged=false Digest=%s", pushedForced, idx2.Digest())
	}

	// ListTags enumerates both the pushed repository and the multi-page paginated repository.
	appTags, err := reg.ListTags(ctx, regHost+"/team/app")
	if err != nil || !slices.Equal(appTags, []string{"v1.0.0"}) {
		t.Fatalf("ListTags(app) = %v (%v), want [v1.0.0]", appTags, err)
	}
	pagedTags, err := reg.ListTags(ctx, regHost+"/team/paginated")
	if err != nil || !slices.Equal(pagedTags, []string{"v1", "v2", "v3"}) {
		t.Fatalf("ListTags(paginated) = %v (%v), want [v1 v2 v3]", pagedTags, err)
	}

	// Strict validation rejections on Resolve, ListTags, and Push.
	for _, badResolve := range []string{
		"",
		"team/app:v1",
		regHost + "/team/app",
		"ocifs.local/team/app:v1",
		"ocifs.local/commits@" + idx1.Digest().String(),
	} {
		if _, err := reg.Resolve(ctx, badResolve); err == nil {
			t.Fatalf("Resolve(%q) succeeded unexpectedly", badResolve)
		}
	}
	for _, badRepo := range []string{
		"",
		"team/app",
		regHost + "/team/app:v1",
		regHost + "/team/app@" + idx1.Digest().String(),
		"ocifs.local/team/app",
	} {
		if _, err := reg.ListTags(ctx, badRepo); err == nil {
			t.Fatalf("ListTags(%q) succeeded unexpectedly", badRepo)
		}
	}
	for _, badPush := range []string{
		"",
		"team/app:v1",
		regHost + "/team/app",
		digestRef,
		"ocifs.local/team/app:v1",
	} {
		if _, err := reg.Push(ctx, badPush, idx1); err == nil {
			t.Fatalf("Push(%q) succeeded unexpectedly", badPush)
		}
	}
	if _, err := reg.Push(ctx, tagRef, nil); err == nil {
		t.Fatal("Push with nil Index succeeded")
	}

	// Constructed OCIFS store shares its Registry() configuration and wraps remote
	// store Pull/Resolve errors into *RegistryError without leaking upstream bodies.
	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "store")),
		WithTransport(gatedRT),
		WithAuthSource(regHost+"/team", authn.AuthConfig{Username: "ci-bot", Password: "ci-secret"}),
		WithDefaultPlatform(v1.Platform{OS: "linux", Architecture: "amd64"}),
		WithGetenv(func(string) string { return "" }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()

	storeReg := ofs.Registry()
	if storeReg == nil {
		t.Fatal("ofs.Registry() == nil")
	}
	resolvedViaStoreReg, err := storeReg.Resolve(ctx, tagRef)
	if err != nil || resolvedViaStoreReg != idx2.Digest() {
		t.Fatalf("ofs.Registry().Resolve = %s (%v), want %s", resolvedViaStoreReg, err, idx2.Digest())
	}

	for _, fn := range []func() error{
		func() error {
			_, err := ofs.Pull(ctx, regHost+"/team/broken:v1")
			return err
		},
		func() error {
			_, err := ofs.Resolve(ctx, regHost+"/team/broken:v1")
			return err
		},
		func() error {
			_, err := storeReg.ListTags(ctx, regHost+"/team/broken")
			return err
		},
	} {
		rerr := fn()
		var gotRE *RegistryError
		if !errors.Is(rerr, ErrRegistry) || !errors.As(rerr, &gotRE) {
			t.Fatalf("remote failure = %v, want ErrRegistry + *RegistryError", rerr)
		}
		if gotRE.StatusCode != http.StatusInternalServerError || !slices.Equal(gotRE.Codes, []string{"UNKNOWN"}) {
			t.Fatalf("gotRE = %+v, want HTTP 500 (UNKNOWN)", gotRE)
		}
		if strings.Contains(rerr.Error(), "SECRET_UPSTREAM_SERVER_BODY_DUMP") || strings.Contains(rerr.Error(), "ci-secret") {
			t.Fatalf("remote error leaked secret body or credential: %q", rerr.Error())
		}
	}

	// Missing remote artifact through store Pull also matches ErrNotFound.
	_, missingPullErr := ofs.Pull(ctx, fmt.Sprintf("%s/team/app:does-not-exist", regHost))
	if !errors.Is(missingPullErr, ErrRegistry) || !errors.Is(missingPullErr, ErrNotFound) {
		t.Fatalf("missing Pull error = %v, want ErrRegistry + ErrNotFound", missingPullErr)
	}
}

const errTripwireDialed Error = "tripwire transport dialed network"

func TestLocalNamespaceCasePortAndTrailingDotIsolation(t *testing.T) {
	ctx := context.Background()
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-local-ns-isolation"))
	tree := filepath.Join(scratch, "tree")
	writeTree(t, tree, map[string]string{"bin/app": "offline-local-payload"}, 0o644, time.Unix(0, 0))

	idx, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[string]PlatformSpec{
			"linux/amd64": {Layers: []LayerSource{{Dir: tree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	tripwire := failOnDialTransport{t: t}
	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "store")),
		WithPullPolicy(PullAlways),
		WithDefaultPlatform(v1.Platform{OS: "linux", Architecture: "amd64"}),
		WithTransport(tripwire),
		WithGetenv(func(string) string { return "" }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()

	loadedDigest, err := ofs.LoadIndex(ctx, idx)
	if err != nil {
		t.Fatal(err)
	}
	childDigest := idx.Platforms()[0].Digest

	// 1. Positive offline control: uppercase OCIFS.LOCAL/commits@sha256:... acquires and resolves
	//    under PullAlways without touching the tripwire transport.
	upperDigestRef := "OCIFS.LOCAL/commits@" + loadedDigest.String()
	resolved, err := ofs.Resolve(ctx, upperDigestRef)
	if err != nil || resolved.Digest != loadedDigest {
		t.Fatalf("ofs.Resolve(%q) = %+v (%v), want %s", upperDigestRef, resolved, err, loadedDigest)
	}
	pulled, err := ofs.Pull(ctx, upperDigestRef)
	if err != nil || pulled.Digest() != childDigest {
		t.Fatalf("ofs.Pull(%q) = %v (%v), want %s", upperDigestRef, pulled, err, childDigest)
	}

	// 2. Negative controls: uppercase tag OCIFS.LOCAL/commits:v1, port variants ocifs.local:5000/...,
	//    and trailing-dot variants ocifs.local./... are refused across OCIFS.{Pull,Resolve},
	//    Registry.{Resolve,ListTags,Push,DiscoverCarriers}, and BuildIndex with zero network dials.
	reg := ofs.Registry()
	for _, host := range []string{
		"ocifs.local",
		"OCIFS.LOCAL",
		"ocifs.local:5000",
		"OCIFS.LOCAL:5000",
		"ocifs.local.",
		"OCIFS.LOCAL.",
		"ocifs.local.:5000",
	} {
		tagRef := host + "/commits:v1"
		digRef := host + "/commits@" + loadedDigest.String()
		repoRef := host + "/commits"

		if _, err := ofs.Pull(ctx, tagRef); err == nil {
			t.Fatalf("ofs.Pull(%q) succeeded unexpectedly", tagRef)
		}
		if _, err := ofs.Resolve(ctx, tagRef); err == nil {
			t.Fatalf("ofs.Resolve(%q) succeeded unexpectedly", tagRef)
		}
		if !strings.EqualFold(host, store.LocalRegistry) {
			if _, err := ofs.Pull(ctx, digRef); err == nil {
				t.Fatalf("ofs.Pull(%q) accepted port or trailing dot on reserved local namespace", digRef)
			}
			if _, err := ofs.Resolve(ctx, digRef); err == nil {
				t.Fatalf("ofs.Resolve(%q) accepted port or trailing dot on reserved local namespace", digRef)
			}
		}

		for _, rRef := range []string{tagRef, digRef} {
			if _, err := reg.Resolve(ctx, rRef); err == nil {
				t.Fatalf("reg.Resolve(%q) succeeded unexpectedly", rRef)
			}
		}
		if _, err := reg.ListTags(ctx, repoRef); err == nil {
			t.Fatalf("reg.ListTags(%q) succeeded unexpectedly", repoRef)
		}
		if _, err := reg.Push(ctx, tagRef, idx); err == nil {
			t.Fatalf("reg.Push(%q) succeeded unexpectedly", tagRef)
		}
		var carrierErr error
		for _, cerr := range ofs.DiscoverCarriers(ctx, repoRef, loadedDigest) {
			carrierErr = cerr
		}
		if carrierErr == nil {
			t.Fatalf("ofs.DiscoverCarriers(%q) yielded nil error", repoRef)
		}
		if _, err := BuildIndex(ctx, BuildSpec{
			Platforms: map[string]PlatformSpec{
				"linux/amd64": {Base: BaseSource{Ref: digRef}},
			},
		}, BuildWithRegistry(reg)); err == nil {
			t.Fatalf("BuildIndex accepted reserved local base %q", digRef)
		}
	}

	// RemoveImage severs both localimages and the refs row recorded by OCIFS.LOCAL/commits@sha256:...,
	// so immediate GC ignoring grace collects the loaded index cleanly.
	if err := ofs.RemoveImage(ctx, loadedDigest.String()); err != nil {
		t.Fatalf("ofs.RemoveImage(%s) failed: %v", loadedDigest, err)
	}
	if _, err := ofs.GC(ctx, GCIgnoreGrace()); err != nil {
		t.Fatalf("ofs.GC failed: %v", err)
	}
	if _, err := ofs.Index(ctx, loadedDigest); !errors.Is(err, ErrGone) {
		t.Fatalf("ofs.Index after RemoveImage+GC = %v, want ErrGone", err)
	}
}

func TestPropertyLocalRegistryVariantsNeverDial(t *testing.T) {
	ctx := context.Background()
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-prop-local-ns"))
	tree := filepath.Join(scratch, "tree")
	writeTree(t, tree, map[string]string{"bin/app": "prop-local"}, 0o644, time.Unix(0, 0))
	idx, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[string]PlatformSpec{
			"linux/amd64": {Layers: []LayerSource{{Dir: tree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var dials atomic.Int64
	tripwireRT := roundTripperFuncProp(func(*http.Request) (*http.Response, error) {
		dials.Add(1)
		return nil, errTripwireDialed
	})

	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "store")),
		WithPullPolicy(PullAlways),
		WithDefaultPlatform(v1.Platform{OS: "linux", Architecture: "amd64"}),
		WithTransport(tripwireRT),
		WithGetenv(func(string) string { return "" }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()
	loadedDigest, err := ofs.LoadIndex(ctx, idx)
	if err != nil {
		t.Fatal(err)
	}
	reg := ofs.Registry()

	rapid.Check(t, func(rt *rapid.T) {
		// Draw mixed-case spelling of "ocifs.local", trailing dots, and optional port.
		hostSpelling := rapid.SampledFrom([]string{
			"ocifs.local",
			"OCIFS.LOCAL",
			"Ocifs.Local",
			"oCiFs.LoCaL",
		}).Draw(rt, "hostSpelling")
		dots := rapid.SampledFrom([]string{"", ".", ".."}).Draw(rt, "dots")
		port := rapid.SampledFrom([]string{"", ":5000", ":443", ":80"}).Draw(rt, "port")

		host := hostSpelling + dots + port
		if !store.IsLocalRegistry(host) {
			rt.Fatalf("IsLocalRegistry(%q) = false, want true", host)
		}

		tagRef := host + "/team/app:v1"
		digRef := host + "/commits@" + loadedDigest.String()
		repoRef := host + "/team/app"

		if _, err := reg.Resolve(ctx, tagRef); err == nil {
			rt.Fatalf("reg.Resolve(%q) succeeded", tagRef)
		}
		if _, err := reg.ListTags(ctx, repoRef); err == nil {
			rt.Fatalf("reg.ListTags(%q) succeeded", repoRef)
		}
		if _, err := reg.Push(ctx, tagRef, idx); err == nil {
			rt.Fatalf("reg.Push(%q) succeeded", tagRef)
		}
		var cErr error
		for _, err := range reg.DiscoverCarriers(ctx, repoRef, loadedDigest) {
			cErr = err
		}
		if cErr == nil {
			rt.Fatalf("reg.DiscoverCarriers(%q) yielded nil error", repoRef)
		}
		if _, err := BuildIndex(ctx, BuildSpec{
			Platforms: map[string]PlatformSpec{
				"linux/amd64": {Base: BaseSource{Ref: digRef}},
			},
		}, BuildWithRegistry(reg)); err == nil {
			rt.Fatalf("BuildIndex(%q) succeeded", digRef)
		}
		if _, err := ofs.Resolve(ctx, tagRef); err == nil {
			rt.Fatalf("ofs.Resolve(%q) succeeded on tag", tagRef)
		}

		if dots == "" && port == "" {
			if res, err := ofs.Resolve(ctx, digRef); err != nil || res.Digest != loadedDigest {
				rt.Fatalf("ofs.Resolve(%q) = %+v (%v), want %s", digRef, res, err, loadedDigest)
			}
		} else {
			if _, err := ofs.Resolve(ctx, digRef); err == nil {
				rt.Fatalf("ofs.Resolve(%q) accepted trailing dot or port", digRef)
			}
		}

		if got := dials.Load(); got != 0 {
			rt.Fatalf("tripwire transport observed %d network dials for %q", got, host)
		}
	})
}

type roundTripperFuncProp func(*http.Request) (*http.Response, error)

func (fn roundTripperFuncProp) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}
