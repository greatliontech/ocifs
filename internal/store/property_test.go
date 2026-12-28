package store

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"pgregory.net/rapid"

	"github.com/greatliontech/ocifs/internal/oci"
)

// TestPropertyTamperRejected pins REQ-store-ingest-verified as a
// for-all over corruption position: however the network flips one
// byte of a layer blob, ingest fails and neither the blob nor a ref
// is persisted.
func TestPropertyTamperRejected(t *testing.T) {
	l := newRawLayer(t, tarBytes(t, tfile("x", "trustworthy")))
	ld, err := l.Digest()
	if err != nil {
		t.Fatal(err)
	}
	img := makeImage(t, l)

	rapid.Check(t, func(rt *rapid.T) {
		pos := rapid.IntRange(0, len(l.compressed)-1).Draw(rt, "pos")

		transport := tamperTransport(newTestRegistry(), ld, pos, l.compressed)
		refStr := testHost + "/test/tampered:v1"
		push(t, transport, refStr, img)

		s, dir := newTestStore(t, PullIfNotPresent, transport)
		defer s.Close()
		if _, err := s.Image(context.Background(), refStr, nil); err == nil {
			rt.Fatalf("ingest succeeded with byte %d flipped", pos)
		}
		if _, err := os.Stat(filepath.Join(dir, "oci", "blobs", ld.Algorithm, ld.Hex)); !errors.Is(err, os.ErrNotExist) {
			rt.Fatalf("tampered blob persisted (flip at %d): %v", pos, err)
		}
		if files := refFiles(t, dir); len(files) != 0 {
			rt.Fatalf("ref written despite failed verification: %v", files)
		}
	})
}

// failAfterTransport serves n round trips, then answers everything
// 404 (a terminal registry error — no client retries): the fault
// injection for crash-shaped interrupted ingests.
type failAfterTransport struct {
	inner     http.RoundTripper
	mu        sync.Mutex
	remaining int
}

func (ft *failAfterTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ft.mu.Lock()
	ok := ft.remaining > 0
	if ok {
		ft.remaining--
	}
	ft.mu.Unlock()
	if !ok {
		rec := httptest.NewRecorder()
		rec.WriteHeader(http.StatusNotFound)
		resp := rec.Result()
		resp.Request = req
		return resp, nil
	}
	return ft.inner.RoundTrip(req)
}

// TestPropertyRefImpliesOfflineComplete pins REQ-store-ref-complete
// as a for-all over ingest interruption points: however many round
// trips an ingest survives before the registry vanishes, a recorded
// reference-cache entry implies the requested platform materializes
// fully offline — and a pull that never recorded a ref must have
// failed.
func TestPropertyRefImpliesOfflineComplete(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		reg := newTestRegistry()
		refStr := testHost + "/prop/complete:v1"

		nLayers := rapid.IntRange(1, 2).Draw(rt, "layers")
		imgLayers := make([]v1.Layer, nLayers)
		for i := range imgLayers {
			content := rapid.StringMatching(`[a-z]{1,8}`).Draw(rt, "content"+strconv.Itoa(i))
			imgLayers[i] = newRawLayer(t, tarBytes(t, tfile("f"+strconv.Itoa(i), content)))
		}
		img := imageWithPlatform(t, linuxAMD64, imgLayers...)
		if rapid.Bool().Draw(rt, "index") {
			armImg := imageWithPlatform(t, linuxARM64v8, newRawLayer(t, tarBytes(t, tfile("arm", "arm"))))
			pushIndex(t, reg, refStr, makeIndex(t,
				platformImage{linuxAMD64, img},
				platformImage{linuxARM64v8, armImg},
			))
		} else {
			push(t, reg, refStr, img)
		}

		dir := scratchDir(t)
		budget := rapid.IntRange(0, 14).Draw(rt, "budget")
		s := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, &failAfterTransport{inner: reg, remaining: budget})
		defer s.Close()
		_, pullErr := s.Image(context.Background(), refStr, nil)

		// Whatever the interruption point, no oci/index.json
		// descriptor dangles: blobs are durable before the descriptor
		// that names them (REQ-store-ingest-order).
		idxData, err := os.ReadFile(filepath.Join(dir, "oci", "index.json"))
		if err != nil {
			rt.Fatalf("oci/index.json unreadable: %v", err)
		}
		var oidx v1.IndexManifest
		if err := json.Unmarshal(idxData, &oidx); err != nil {
			rt.Fatalf("oci/index.json corrupt: %v", err)
		}
		for _, d := range oidx.Manifests {
			if _, err := os.Stat(filepath.Join(dir, "oci", "blobs", d.Digest.Algorithm, d.Digest.Hex)); err != nil {
				rt.Fatalf("descriptor %s dangles (budget %d): %v", d.Digest, budget, err)
			}
		}

		if len(refFiles(t, dir)) == 0 {
			if pullErr == nil {
				rt.Fatalf("pull succeeded without recording a ref (budget %d)", budget)
			}
			return
		}
		offline := newStoreAt(t, dir, PullNever, linuxAMD64, offlineTransport())
		defer offline.Close()
		if _, err := offline.Image(context.Background(), refStr, nil); err != nil {
			rt.Fatalf("ref recorded (pull err: %v, budget %d) but offline materialization failed: %v", pullErr, budget, err)
		}
	})
}

// TestPropertySelectChildExactlyOneMatch pins the
// REQ-store-platform-strict match rule as a for-all over index
// platform sets (including unknown/unknown attestations and
// nil/empty/partial non-runnable descriptors) and requests: selection
// succeeds iff exactly one runnable child satisfies every
// request-specified field, and zero or several matches fail with
// exact PlatformError coordinates listing only runnable entries.
func TestPropertySelectChildExactlyOneMatch(t *testing.T) {
	osGen := rapid.SampledFrom([]string{"linux", "windows", "plan9"})
	archGen := rapid.SampledFrom([]string{"amd64", "arm64", "arm"})
	variantGen := rapid.SampledFrom([]string{"", "v7", "v8"})
	osvGen := rapid.SampledFrom([]string{"", "10.0.20348"})
	runnablePlatGen := rapid.Custom(func(rt *rapid.T) *v1.Platform {
		return &v1.Platform{
			OS:           osGen.Draw(rt, "os"),
			Architecture: archGen.Draw(rt, "arch"),
			Variant:      variantGen.Draw(rt, "variant"),
			OSVersion:    osvGen.Draw(rt, "osversion"),
		}
	})
	nonRunnablePlatGen := rapid.SampledFrom([]*v1.Platform{
		nil,
		{},
		{OS: "linux"},
		{Architecture: "amd64"},
		{Variant: "v8"},
		{OSVersion: "10.0.20348"},
		{OS: "unknown"},
		{Architecture: "unknown"},
		{OS: "unknown", Architecture: "unknown"},
		{OS: "unknown", Architecture: "unknown", Variant: "v8"},
	})
	candPlatGen := rapid.OneOf(runnablePlatGen, nonRunnablePlatGen)
	reqOSGen := rapid.SampledFrom([]string{"", "linux", "windows", "plan9", "unknown"})
	reqArchGen := rapid.SampledFrom([]string{"", "amd64", "arm64", "arm", "unknown"})
	reqGen := rapid.Custom(func(rt *rapid.T) oci.Platform {
		return oci.Platform{
			OS:           reqOSGen.Draw(rt, "reqOS"),
			Architecture: reqArchGen.Draw(rt, "reqArch"),
			Variant:      variantGen.Draw(rt, "reqVariant"),
			OSVersion:    osvGen.Draw(rt, "reqOSV"),
		}
	})
	topDigest := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("a", 64)}

	rapid.Check(t, func(rt *rapid.T) {
		candPlats := rapid.SliceOfN(candPlatGen, 0, 6).Draw(rt, "children")
		idx := &v1.IndexManifest{
			Manifests: make([]v1.Descriptor, len(candPlats)),
		}
		for i, p := range candPlats {
			var pCopy *v1.Platform
			if p != nil {
				cp := *p
				pCopy = &cp
			}
			idx.Manifests[i] = v1.Descriptor{
				Digest:   v1.Hash{Algorithm: "sha256", Hex: strings.Repeat(strconv.Itoa(i%10), 64)},
				Platform: pCopy,
			}
		}
		req := reqGen.Draw(rt, "request")

		// Independent ground-truth oracle: only runnable children
		// (non-nil, non-empty os and arch, not unknown/unknown) are
		// eligible for either matching or PlatformNotFound.Available.
		var want []v1.Descriptor
		var wantAvailable []string
		var wantAmbiguous []string
		eq := func(wantField, gotField string) bool { return wantField == "" || wantField == gotField }
		for _, d := range idx.Manifests {
			p := d.Platform
			if p == nil || p.OS == "" || p.Architecture == "" || (p.OS == "unknown" && p.Architecture == "unknown") {
				continue
			}
			pStr := p.String()
			wantAvailable = append(wantAvailable, pStr)
			if eq(req.OS, p.OS) && eq(req.Architecture, p.Architecture) &&
				eq(req.Variant, p.Variant) && eq(req.OSVersion, p.OSVersion) {
				want = append(want, d)
				wantAmbiguous = append(wantAmbiguous, pStr)
			}
		}

		got, err := selectChild(topDigest, idx, req)
		switch len(want) {
		case 1:
			if err != nil {
				rt.Fatalf("unique match rejected: %v", err)
			}
			if got.Digest != want[0].Digest {
				rt.Fatalf("selected %s, want %s", got.Digest, want[0].Digest)
			}
		case 0:
			var pe *oci.PlatformError
			if !errors.Is(err, oci.ErrPlatformMismatch) || !errors.As(err, &pe) ||
				pe.Kind != oci.PlatformNotFound || pe.Digest != topDigest ||
				pe.Requested != req.String() || !slices.Equal(pe.Available, wantAvailable) {
				rt.Fatalf("0 matches returned (%v, %+v), want PlatformNotFound(avail=%v)", err, pe, wantAvailable)
			}
		default:
			var pe *oci.PlatformError
			if !errors.Is(err, oci.ErrPlatformMismatch) || !errors.As(err, &pe) ||
				pe.Kind != oci.PlatformAmbiguous || pe.Digest != topDigest ||
				pe.Requested != req.String() || !slices.Equal(pe.Available, wantAmbiguous) {
				rt.Fatalf("%d matches returned (%v, %+v), want PlatformAmbiguous(avail=%v)", len(want), err, pe, wantAmbiguous)
			}
		}
	})
}
