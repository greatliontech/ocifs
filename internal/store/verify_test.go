package store

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"pgregory.net/rapid"

	"github.com/greatliontech/ocifs/internal/oci"
)

const errRejected Error = "policy says no"

func rejectAll(ctx context.Context, id ResolvedIdentity) error { return errRejected }

// treeFiles snapshots one store tier as relative path -> size; the
// no-trace property compares snapshots around a rejected request.
func treeFiles(t testing.TB, root string) map[string]int64 {
	t.Helper()
	files := map[string]int64{}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		files[rel] = info.Size()
		return nil
	})
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return files
}

func sameContent(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

func sameTree(a, b map[string]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

// TestPropertyVerifierRejectionLeavesNoTrace pins REQ-seam-position
// and REQ-seam-abort as a for-all over request shapes: whether the
// content was already cached or not, whether the reference is tag- or
// digest-form, and whether the artifact is an index or a direct
// manifest, a rejecting verifier aborts with a VerificationError and
// the request materializes nothing — no layer unpacked into the CAS
// or layer-index tier, no descriptor appended, no reference-cache
// entry recorded. An admitted resolution likewise unpacks no layers
// and appends no oci/index.json descriptor while recording the
// top-level refs row (REQ-api-resolve, REQ-store-ingest-order). The
// one file write resolution itself performs — retaining the top-level
// artifact in oci/blobs, the seam's own input — is the only new
// object tolerated.
func TestPropertyVerifierRejectionLeavesNoTrace(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		cached := rapid.Bool().Draw(rt, "cached")
		digestForm := rapid.Bool().Draw(rt, "digestForm")
		indexed := rapid.Bool().Draw(rt, "indexed")
		resolve := rapid.Bool().Draw(rt, "resolve")
		admitted := resolve && rapid.Bool().Draw(rt, "admitted")

		reg := newTestRegistry()
		refStr := testHost + "/seam/notrace:v1"
		var top oci.Digest
		if indexed {
			idx := makeIndex(t,
				platformImage{plat: linuxAMD64, img: imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("a", "amd"))))},
				platformImage{plat: linuxARM64, img: imageWithPlatform(t, linuxARM64, newRawLayer(t, tarBytes(t, tfile("a", "arm"))))},
			)
			pushIndex(t, reg, refStr, idx)
			top = mustDigest(t, idx)
		} else {
			img := imageWithPlatform(t, linuxAMD64,
				newRawLayer(t, tarBytes(t, tfile("a", "solo"))))
			push(t, reg, refStr, img)
			top = mustDigest(t, img)
		}
		reqRef := refStr
		if digestForm {
			reqRef = testHost + "/seam/notrace@" + top.String()
		}

		dir := scratchDir(t)
		linux := linuxAMD64
		if cached {
			// Populate through a verifier-less store over the same
			// root: the rejected request below then judges fully
			// cached content (REQ-seam-position's cached clause).
			pre := newStoreAt(t, dir, PullIfNotPresent, linux, reg)
			defer pre.Close()
			if _, err := pre.Image(context.Background(), reqRef, nil); err != nil {
				rt.Fatalf("pre-populate: %v", err)
			}
			pre.Close()
		}
		// Snapshot after construction: NewStore itself lays down the
		// oci-layout marker and empty index — initialization, not the
		// request under test.
		s := newStoreAt(t, dir, PullIfNotPresent, linux, reg)
		defer s.Close()
		s.verifier = rejectAll
		if admitted {
			s.verifier = func(context.Context, ResolvedIdentity) error { return nil }
		}
		before := map[string]map[string]int64{}
		for _, tier := range []string{"blobs", "oci"} {
			before[tier] = treeFiles(t, filepath.Join(dir, tier))
		}
		beforeRefs := refRows(t, dir)
		var err error
		if resolve {
			var got oci.Digest
			got, err = s.Resolve(context.Background(), reqRef)
			if admitted && (err != nil || got != top) {
				rt.Fatalf("admitted resolution: %v %v, want %v", got, err, top)
			}
		} else {
			_, err = s.Image(context.Background(), reqRef, nil)
		}
		if !admitted {
			var verr *VerificationError
			if !errors.As(err, &verr) {
				rt.Fatalf("rejected request returned %v, want VerificationError", err)
			}
			if !errors.Is(err, errRejected) {
				rt.Fatalf("VerificationError does not wrap the verifier's error: %v", err)
			}
		}

		for _, tier := range []string{"blobs"} {
			after := treeFiles(t, filepath.Join(dir, tier))
			if !sameTree(before[tier], after) {
				rt.Fatalf("rejected request mutated %s/: before %v, after %v", tier, before[tier], after)
			}
		}
		// Size equality is too coarse for the reference cache — an
		// overwritten digest is digest-sized — so refs rows are
		// compared by content.
		wantRefs := beforeRefs
		if admitted {
			parsed, perr := oci.ParseStoreReference(reqRef)
			if perr != nil {
				rt.Fatalf("ParseStoreReference(%q): %v", reqRef, perr)
			}
			ggcrRef, gerr := oci.ToGGCRReference(parsed)
			if gerr != nil {
				rt.Fatalf("ToGGCRReference(%q): %v", reqRef, gerr)
			}
			wantRefs = maps.Clone(beforeRefs)
			wantRefs[string(refKey(ggcrRef))] = top.String()
		}
		if afterRefs := refRows(t, dir); !sameContent(wantRefs, afterRefs) {
			rt.Fatalf("unexpected refs rows (admitted=%v): want %v, got %v", admitted, wantRefs, afterRefs)
		}
		// oci/ may gain exactly the retained top-level artifact — the
		// seam's input — and nothing else; index.json never lists it.
		afterOCI := treeFiles(t, filepath.Join(dir, "oci"))
		topRel := filepath.Join("blobs", top.Algorithm, top.Hex)
		for rel, size := range afterOCI {
			if prev, ok := before["oci"][rel]; ok {
				if prev != size {
					rt.Fatalf("rejected request rewrote oci/%s", rel)
				}
				continue
			}
			if rel != topRel {
				rt.Fatalf("rejected request wrote oci/%s (only the top-level artifact %s is resolution's own retention)", rel, topRel)
			}
		}
		listed, lerr := s.descriptorListed(top)
		if lerr != nil {
			rt.Fatal(lerr)
		}
		if !cached && listed {
			rt.Fatalf("rejected request appended the top-level descriptor")
		}
	})
}

// TestVerifierReceivesResolvedIdentity pins REQ-seam-input: the hook
// receives the reference exactly as requested, the resolved top-level
// digest, and artifact bytes hashing to that digest — for a
// multi-platform image the index bytes, judged before platform
// selection ever picks a child.
func TestVerifierReceivesResolvedIdentity(t *testing.T) {
	reg := newTestRegistry()
	// Tagless on purpose: parsing normalizes it to :latest, so the
	// pin distinguishes the reference as requested from its
	// normalized form.
	refStr := testHost + "/seam/input"
	idx := makeIndex(t,
		platformImage{plat: linuxAMD64, img: imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("a", "amd"))))},
		platformImage{plat: linuxARM64, img: imageWithPlatform(t, linuxARM64, newRawLayer(t, tarBytes(t, tfile("a", "arm"))))},
	)
	pushIndex(t, reg, refStr, idx)
	indexDigest := mustDigest(t, idx)

	var got []ResolvedIdentity
	s := newStoreAt(t, scratchDir(t), PullIfNotPresent, linuxAMD64, reg)
	s.verifier = func(ctx context.Context, id ResolvedIdentity) error {
		got = append(got, id)
		return nil
	}

	img, err := s.Image(context.Background(), refStr, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("verifier called %d times for one request", len(got))
	}
	id := got[0]
	if id.Reference != refStr {
		t.Fatalf("verifier saw reference %q, want the request's own %q", id.Reference, refStr)
	}
	if id.Digest != indexDigest {
		t.Fatalf("verifier saw digest %s, want the index digest %s (signatures are made over the index)", id.Digest, indexDigest)
	}
	sum := sha256.Sum256(id.Artifact)
	if hex.EncodeToString(sum[:]) != indexDigest.Hex {
		t.Fatalf("artifact bytes do not hash to the resolved digest")
	}
	// Platform selection happened only after the seam: the served
	// child is a manifest the index names, not the index itself.
	if img.Hash() == indexDigest {
		t.Fatalf("served image is the index itself")
	}
}

// TestVerifierRunsPerRequestCachedIncluded pins REQ-seam-position's
// cached clause: the seam runs on every acquisition request — repeat
// requests over fully-materialized content included, offline
// included — and a store whose verifier rejects serves nothing even
// when everything is cached.
func TestVerifierRunsPerRequestCachedIncluded(t *testing.T) {
	reg := newTestRegistry()
	refStr := testHost + "/seam/percall:v1"
	push(t, reg, refStr, makeImage(t, newRawLayer(t, tarBytes(t, tfile("f", "content")))))

	dir := scratchDir(t)
	calls := 0
	s := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, reg)
	s.verifier = func(ctx context.Context, id ResolvedIdentity) error {
		calls++
		return nil
	}
	for i := 1; i <= 3; i++ {
		if _, err := s.Image(context.Background(), refStr, nil); err != nil {
			t.Fatal(err)
		}
		if calls != i {
			t.Fatalf("after %d requests the verifier ran %d times", i, calls)
		}
	}

	// Offline over the same root: cached content is not exempt, and
	// the retained top-level artifact feeds the seam with no network
	// (REQ-seam-position's availability clause).
	off := newStoreAt(t, dir, PullNever, linuxAMD64, offlineTransport())
	offCalls := 0
	off.verifier = func(ctx context.Context, id ResolvedIdentity) error {
		offCalls++
		return nil
	}
	if _, err := off.Image(context.Background(), refStr, nil); err != nil {
		t.Fatal(err)
	}
	if offCalls != 1 {
		t.Fatalf("offline cached request ran the verifier %d times", offCalls)
	}

	rej := newStoreAt(t, dir, PullNever, linuxAMD64, offlineTransport())
	rej.verifier = rejectAll
	var verr *VerificationError
	if _, err := rej.Image(context.Background(), refStr, nil); !errors.As(err, &verr) {
		t.Fatalf("fully-cached rejected request returned %v, want VerificationError", err)
	}
	if verr.Reference != refStr || verr.Digest.IsZero() || !errors.Is(verr, errRejected) {
		t.Fatalf("VerificationError = %+v, want Reference=%q and errRejected", verr, refStr)
	}
}

// TestResolutionFailureIsNotVerificationError pins REQ-seam-abort's
// distinguishability clause from the other side: a request that fails
// to resolve — even with a verifier configured — never reports a
// VerificationError, and the verifier never runs.
func TestResolutionFailureIsNotVerificationError(t *testing.T) {
	s := newStoreAt(t, scratchDir(t), PullNever, linuxAMD64, offlineTransport())
	calls := 0
	s.verifier = func(ctx context.Context, id ResolvedIdentity) error {
		calls++
		return nil
	}
	_, err := s.Image(context.Background(), testHost+"/seam/absent:v1", nil)
	if err == nil {
		t.Fatal("absent image resolved offline")
	}
	var verr *VerificationError
	if errors.As(err, &verr) {
		t.Fatalf("resolution failure reported as verification failure: %v", err)
	}
	if calls != 0 {
		t.Fatalf("verifier ran %d times for a request that never resolved", calls)
	}
}

// TestVerifierSelfHealsDamagedRetention pins REQ-seam-position's
// availability clause against a damaged store: with the retained
// top-level artifact deleted, a pull-permitted request re-fetches it
// by digest and the seam still runs on bytes hashing to the resolved
// digest, while a PullNever request fails naming the artifact — a
// resolution-side failure, not a VerificationError — without the
// verifier ever running on absent bytes. The second PullNever
// request pins the self-heal branch's lock hygiene: a held ingest
// lock would deadlock it.
func TestVerifierSelfHealsDamagedRetention(t *testing.T) {
	reg := newTestRegistry()
	refStr := testHost + "/seam/heal:v1"
	img := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("f", "content"))))
	push(t, reg, refStr, img)
	top := mustDigest(t, img)

	dir := scratchDir(t)
	pre := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, reg)
	if _, err := pre.Image(context.Background(), refStr, nil); err != nil {
		t.Fatal(err)
	}
	topPath := filepath.Join(dir, "oci", "blobs", top.Algorithm, top.Hex)

	// PullNever with the retention damaged: the seam's input cannot
	// be self-healed, the request fails as resolution/materialization
	// failure, and the verifier never sees the request.
	if err := os.Remove(topPath); err != nil {
		t.Fatal(err)
	}
	never := newStoreAt(t, dir, PullNever, linuxAMD64, offlineTransport())
	neverCalls := 0
	never.verifier = func(ctx context.Context, id ResolvedIdentity) error {
		neverCalls++
		return nil
	}
	_, err := never.Image(context.Background(), refStr, nil)
	if err == nil {
		t.Fatal("damaged retention served under PullNever")
	}
	var verr *VerificationError
	if errors.As(err, &verr) {
		t.Fatalf("availability failure reported as verification failure: %v", err)
	}
	if neverCalls != 0 {
		t.Fatalf("verifier ran %d times without its input available", neverCalls)
	}
	// A second failing request must behave identically — in
	// particular the self-heal branch must have released the ingest
	// lock (a held lock deadlocks here).
	if _, err := never.Image(context.Background(), refStr, nil); err == nil {
		t.Fatal("damaged retention served on retry under PullNever")
	}

	// Pull-permitted: the artifact self-heals by digest and the seam
	// judges bytes hashing to the resolved digest.
	heal := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, reg)
	var healed []ResolvedIdentity
	heal.verifier = func(ctx context.Context, id ResolvedIdentity) error {
		healed = append(healed, id)
		return nil
	}
	if _, err := heal.Image(context.Background(), refStr, nil); err != nil {
		t.Fatalf("self-heal request failed: %v", err)
	}
	if len(healed) != 1 {
		t.Fatalf("verifier ran %d times", len(healed))
	}
	sum := sha256.Sum256(healed[0].Artifact)
	if hex.EncodeToString(sum[:]) != top.Hex {
		t.Fatalf("self-healed artifact does not hash to the resolved digest")
	}
	if _, err := os.Stat(topPath); err != nil {
		t.Fatalf("self-healed artifact not retained: %v", err)
	}
}

// TestRejectionPreservesPriorReferenceRecord pins REQ-seam-abort
// against the stale-entry arm: a tag's reference-cache record from an
// earlier successful resolution survives a later rejected resolution
// unchanged — the rejection records nothing, not even by overwriting
// the same-sized prior entry.
func TestRejectionPreservesPriorReferenceRecord(t *testing.T) {
	reg := newTestRegistry()
	refStr := testHost + "/seam/stale:v1"
	v1img := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("f", "one"))))
	push(t, reg, refStr, v1img)

	dir := scratchDir(t)
	pre := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, reg)
	if _, err := pre.Image(context.Background(), refStr, nil); err != nil {
		t.Fatal(err)
	}
	recorded := refRows(t, dir)

	// The tag moves; PullAlways revalidates, resolves the new top,
	// and the verifier rejects it.
	v2img := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("f", "two"))))
	push(t, reg, refStr, v2img)
	s := newStoreAt(t, dir, PullAlways, linuxAMD64, reg)
	s.verifier = rejectAll
	var verr *VerificationError
	if _, err := s.Image(context.Background(), refStr, nil); !errors.As(err, &verr) {
		t.Fatalf("rejected moved-tag request returned %v, want VerificationError", err)
	}
	if verr.Digest != mustDigest(t, v2img) {
		t.Fatalf("rejection judged %s, want the moved tag's new top %s", verr.Digest, mustDigest(t, v2img))
	}
	if after := refRows(t, dir); !sameContent(recorded, after) {
		t.Fatalf("rejected resolution touched the reference cache: before %v, after %v", recorded, after)
	}

	// The surviving record still serves the old image — through the
	// seam, which now admits it.
	admit := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, offlineTransport())
	var seen []ResolvedIdentity
	admit.verifier = func(ctx context.Context, id ResolvedIdentity) error {
		seen = append(seen, id)
		return nil
	}
	img, err := admit.Image(context.Background(), refStr, nil)
	if err != nil {
		t.Fatal(err)
	}
	if img.Hash() != mustDigest(t, v1img) {
		t.Fatalf("surviving record served %s, want the previously admitted %s", img.Hash(), mustDigest(t, v1img))
	}
	if len(seen) != 1 || seen[0].Digest != mustDigest(t, v1img) {
		t.Fatalf("serve through the surviving record did not re-run the seam on the old identity: %v", seen)
	}
}

// TestResolveFollowsPullPolicy pins REQ-api-resolve's "resolved per
// the pull policy": Always validates an unmoved tag by HEAD alone and
// re-resolves a moved one to its new digest (updating the refs cache
// on admission without fetching child or layer blobs); IfNotPresent
// and Never serve that recorded digest offline without a dial; Never
// refuses a tag it has no record of.
func TestResolveFollowsPullPolicy(t *testing.T) {
	reg := newTestRegistry()
	refStr := testHost + "/seam/policy:v1"
	img1 := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("v", "one"))))
	push(t, reg, refStr, img1)
	dir := scratchDir(t)
	if _, err := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, reg).Image(context.Background(), refStr, nil); err != nil {
		t.Fatal(err)
	}

	// Unmoved tag: Always validates the recorded digest by HEAD and
	// fetches no content.
	rec := &recordingTransport{inner: reg}
	always := newStoreAt(t, dir, PullAlways, linuxAMD64, rec)
	always.verifier = func(context.Context, ResolvedIdentity) error { return nil }
	got, err := always.Resolve(context.Background(), refStr)
	if err != nil || got != mustDigest(t, img1) {
		t.Fatalf("Always resolved %v %v, want the recorded %v", got, err, mustDigest(t, img1))
	}
	for _, r := range rec.requests() {
		if strings.HasPrefix(r, "GET ") && (strings.Contains(r, "/manifests/") || strings.Contains(r, "/blobs/")) {
			t.Fatalf("content fetched despite a matching HEAD: %s", r)
		}
	}

	img2 := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("v", "two"))))
	push(t, reg, refStr, img2)
	got, err = always.Resolve(context.Background(), refStr)
	if err != nil || got != mustDigest(t, img2) {
		t.Fatalf("Always resolved %v %v, want the moved tag's %v", got, err, mustDigest(t, img2))
	}

	for _, policy := range []PullPolicy{PullIfNotPresent, PullNever} {
		s := newStoreAt(t, dir, policy, linuxAMD64, cutTransport(t))
		s.verifier = func(context.Context, ResolvedIdentity) error { return nil }
		if got, err := s.Resolve(context.Background(), refStr); err != nil || got != mustDigest(t, img2) {
			t.Fatalf("%v resolved %v %v, want the newly cached %v", policy, got, err, mustDigest(t, img2))
		}
	}
	never := newStoreAt(t, dir, PullNever, linuxAMD64, cutTransport(t))
	if _, err := never.Resolve(context.Background(), testHost+"/seam/policy:unseen"); err == nil {
		t.Fatal("Never resolved a tag it has no record of")
	}
}

// The seam's heal of an absent digest-form artifact runs under the
// call's policy: Never forbids the fetch and names itself, the
// store's IfNotPresent heals from the registry (REQ-api-resolve,
// REQ-store-pull-policy).
func TestResolveWithOptionsHealsPerCall(t *testing.T) {
	reg := newTestRegistry()
	refStr := testHost + "/seam/heal:v1"
	img := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("v", "one"))))
	push(t, reg, refStr, img)
	dir := scratchDir(t)
	if _, err := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, reg).Image(context.Background(), refStr, nil); err != nil {
		t.Fatal(err)
	}
	digest := mustDigest(t, img)
	if err := os.Remove(filepath.Join(dir, "oci", "blobs", "sha256", digest.Hex)); err != nil {
		t.Fatal(err)
	}
	digestRef := testHost + "/seam/heal@" + digest.String()
	cut := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, cutTransport(t))
	cut.verifier = func(context.Context, ResolvedIdentity) error { return nil }
	neverPol := PullNever
	var pe *PolicyError
	if _, err := cut.ResolveWithOptions(context.Background(), digestRef, RequestOptions{Policy: &neverPol}); !errors.Is(err, ErrPolicyNever) || !errors.As(err, &pe) || pe.Kind != PolicyMissingArtifact || pe.Digest != digest || pe.Policy != PullNever {
		t.Fatalf("Never for the call over an absent artifact: %v (%+v)", err, pe)
	}
	healing := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, reg)
	healing.verifier = func(context.Context, ResolvedIdentity) error { return nil }
	ifNotPres := PullIfNotPresent
	if got, err := healing.ResolveWithOptions(context.Background(), digestRef, RequestOptions{Policy: &ifNotPres}); err != nil || got.Digest != digest {
		t.Fatalf("the store's policy healing: %+v %v", got, err)
	}
}

func TestResolveCachesRefsAndSubsequentPullFetchesByDigest(t *testing.T) {
	reg := newTestRegistry()
	refStr := testHost + "/seam/cache:v1"
	amd1 := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("ver", "v1-amd"))))
	arm1 := imageWithPlatform(t, linuxARM64, newRawLayer(t, tarBytes(t, tfile("ver", "v1-arm"))))
	idx1 := makeIndex(t,
		platformImage{plat: linuxAMD64, img: amd1},
		platformImage{plat: linuxARM64, img: arm1},
	)
	pushIndex(t, reg, refStr, idx1)
	top1 := mustDigest(t, idx1)
	amd1Dig := mustDigest(t, amd1)
	arm1Dig := mustDigest(t, arm1)

	dir := scratchDir(t)
	s := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, reg)
	s.autoGC = true
	s.gcGrace = -1
	t.Cleanup(func() { s.Close() })

	meta, err := s.ResolveWithOptions(context.Background(), refStr, RequestOptions{})
	if err != nil {
		t.Fatalf("ResolveWithOptions: %v", err)
	}
	wantPlats := []PlatformImage{
		{Platform: linuxAMD64, Digest: amd1Dig},
		{Platform: linuxARM64, Digest: arm1Dig},
	}
	if meta.Reference != refStr || meta.Digest != top1 || !meta.IsIndex || meta.MediaType == "" || !slices.Equal(meta.Platforms, wantPlats) {
		t.Fatalf("ResolveWithOptions metadata = %+v, want top=%s plats=%+v", meta, top1, wantPlats)
	}
	if listed, err := s.descriptorListed(top1); err != nil || listed {
		t.Fatalf("Resolve appended top1 to oci/index.json: listed=%v err=%v", listed, err)
	}
	if casFiles := treeFiles(t, filepath.Join(dir, "blobs")); len(casFiles) != 0 {
		t.Fatalf("Resolve unpacked CAS blobs: %v", casFiles)
	}

	// Subsequent Resolve under PullIfNotPresent and PullNever succeeds with 0 network calls.
	for _, pol := range []PullPolicy{PullIfNotPresent, PullNever} {
		off := newStoreAt(t, dir, pol, linuxAMD64, cutTransport(t))
		got, err := off.ResolveWithOptions(context.Background(), refStr, RequestOptions{})
		_ = off.Close()
		if err != nil || got.Digest != top1 || !slices.Equal(got.Platforms, wantPlats) {
			t.Fatalf("offline Resolve(%v) = %+v (%v), want %s", pol, got, err, top1)
		}
	}

	// Move remote tag to idx2 BEFORE calling Image(refStr) under PullIfNotPresent!
	amd2 := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("ver", "v2-amd"))))
	idx2 := makeIndex(t, platformImage{plat: linuxAMD64, img: amd2})
	pushIndex(t, reg, refStr, idx2)
	top2 := mustDigest(t, idx2)

	// Offline PullNever fails with PolicyMissingArtifact (child manifest not yet fetched).
	neverPol := PullNever
	var pe *PolicyError
	if _, err := s.ImageWithOptions(context.Background(), refStr, RequestOptions{Policy: &neverPol}); !errors.Is(err, ErrPolicyNever) || !errors.As(err, &pe) || pe.Kind != PolicyMissingArtifact {
		t.Fatalf("ImageWithOptions(PullNever) after Resolve = %v (%+v), want PolicyMissingArtifact", err, pe)
	}

	// PullIfNotPresent materializes top1's child/config/layers strictly BY DIGEST,
	// never re-resolving the moved remote tag!
	rec := &recordingTransport{inner: reg}
	sDigestFetch := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, rec)
	t.Cleanup(func() { sDigestFetch.Close() })
	img, err := sDigestFetch.Image(context.Background(), refStr, nil)
	if err != nil {
		t.Fatalf("Image(PullIfNotPresent) after Resolve and remote tag move: %v", err)
	}
	if img.Hash() != amd1Dig {
		t.Fatalf("Image materialized %s, want cached top1 child %s", img.Hash(), amd1Dig)
	}
	for _, reqLine := range rec.requests() {
		if strings.Contains(reqLine, ":v1") || strings.HasSuffix(reqLine, "/manifests/v1") {
			t.Fatalf("Image(PullIfNotPresent) re-resolved tag instead of fetching by digest: %s", reqLine)
		}
	}
	if listed, err := sDigestFetch.descriptorListed(top1); err != nil || !listed {
		t.Fatalf("oci/index.json missing top1 after Image materialization: listed=%v err=%v", listed, err)
	}

	// Re-resolving under PullAlways updates refs[refStr] = top2 (moved == true)
	// and releases the ingest lease before AutoCollect without deadlocking.
	alwaysPol := PullAlways
	movedMeta, err := s.ResolveWithOptions(context.Background(), refStr, RequestOptions{Policy: &alwaysPol})
	if err != nil || movedMeta.Digest != top2 {
		t.Fatalf("ResolveWithOptions(PullAlways) = %+v (%v), want %s", movedMeta, err, top2)
	}
}

func TestVerifyTopMetadataIsolationAndMalformedEmitters(t *testing.T) {
	reg := newTestRegistry()
	dir := scratchDir(t)
	s := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, reg)
	t.Cleanup(func() { s.Close() })

	// 1. Standalone manifest does not fetch config/layers during Resolve and returns IsIndex=false, Platforms=[].
	soloImg := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("f", "solo"))))
	soloRef := testHost + "/seam/meta-solo:v1"
	push(t, reg, soloRef, soloImg)
	soloDig := mustDigest(t, soloImg)
	soloMeta, err := s.ResolveWithOptions(context.Background(), soloRef, RequestOptions{})
	if err != nil {
		t.Fatalf("Resolve standalone manifest: %v", err)
	}
	if soloMeta.IsIndex || soloMeta.Digest != soloDig || soloMeta.MediaType == "" || soloMeta.Platforms == nil || len(soloMeta.Platforms) != 0 {
		t.Fatalf("standalone ResolvedTop = %+v", soloMeta)
	}

	// 2. Index containing valid platforms (unsorted), nil platform, partial OS/Arch,
	//    unknown/unknown attestation, and omitted top-level mediaType!
	rawCustomIdx := []byte(`{
		"schemaVersion": 2,
		"manifests": [
			{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":100,"digest":"` + soloDig.String() + `","platform":{"os":"linux","architecture":"arm64","variant":"v8"}},
			{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":100,"digest":"` + soloDig.String() + `","platform":{"os":"unknown","architecture":"unknown"}},
			{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":100,"digest":"` + soloDig.String() + `"},
			{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":100,"digest":"` + soloDig.String() + `","platform":{"os":"linux"}},
			{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":100,"digest":"` + soloDig.String() + `","platform":{"architecture":"386"}},
			{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":100,"digest":"` + soloDig.String() + `","platform":{"os":"linux","architecture":"amd64"}}
		]
	}`)
	customDig := oci.SHA256Bytes(rawCustomIdx)
	if err := s.writeOCIBlob(customDig, func() (fsFile io.ReadCloser, err error) {
		return io.NopCloser(bytes.NewReader(rawCustomIdx)), nil
	}); err != nil {
		t.Fatal(err)
	}
	customRef := testHost + "/seam/custom@" + customDig.String()

	var storeSeen, callSeen ResolvedIdentity
	s.verifier = func(_ context.Context, id ResolvedIdentity) error {
		storeSeen = id
		// Mutate slices in-place to prove isolation from call verifier and return value!
		if len(id.Platforms) > 0 {
			id.Platforms[0].Platform.OS = "corrupted-os"
		}
		if len(id.Artifact) > 0 {
			id.Artifact[0] = 'X'
		}
		return nil
	}
	customMeta, err := s.ResolveWithOptions(context.Background(), customRef, RequestOptions{
		Verifier: func(_ context.Context, id ResolvedIdentity) error {
			callSeen = id
			if len(id.Platforms) > 0 {
				id.Platforms[0].Platform.Architecture = "corrupted-arch"
			}
			return nil
		},
	})
	s.verifier = nil
	if err != nil {
		t.Fatalf("Resolve custom index: %v", err)
	}
	wantCustomPlats := []PlatformImage{
		{Platform: oci.Platform{OS: "linux", Architecture: "amd64"}, Digest: soloDig},
		{Platform: oci.Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}, Digest: soloDig},
	}
	if !customMeta.IsIndex || customMeta.MediaType != string(types.OCIImageIndex) || !slices.Equal(customMeta.Platforms, wantCustomPlats) {
		t.Fatalf("customMeta = %+v, want mediaType=%s plats=%+v", customMeta, types.OCIImageIndex, wantCustomPlats)
	}
	if callSeen.Artifact[0] != '{' || callSeen.Platforms[0].Platform.OS != "linux" || storeSeen.Digest != customDig {
		t.Fatalf("store verifier mutation leaked into call verifier: %+v", callSeen)
	}

	// 3. Malformed retained/remote top-level artifacts fail closed with *ArtifactError before any verifier runs
	//    and leave 0 refs rows recorded for tag resolutions/acquisitions.
	nestedDig := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("b", 64)}
	validCfgDig := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("c", 64)}
	malformedCases := []struct {
		name       string
		raw        []byte
		mediaType  types.MediaType
		wantKind   ArtifactErrorKind
		wantDigest oci.Digest // zero means top digest (badDig)
	}{
		{
			name:      "invalid_json",
			raw:       []byte("{not-valid-json"),
			mediaType: types.OCIManifestSchema1,
			wantKind:  ArtifactInvalidManifest,
		},
		{
			name:      "unsupported_media_type",
			raw:       []byte(`{"schemaVersion":2,"mediaType":"application/vnd.unknown.v1+json"}`),
			mediaType: "application/vnd.unknown.v1+json",
			wantKind:  ArtifactUnsupportedMediaType,
		},
		{
			name:      "invalid_index_manifests_field",
			raw:       []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":"not-an-array"}`),
			mediaType: types.OCIImageIndex,
			wantKind:  ArtifactInvalidIndex,
		},
		{
			name:      "index_missing_child_digest",
			raw:       []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":10,"platform":{"os":"linux","architecture":"amd64"}}]}`),
			mediaType: types.OCIImageIndex,
			wantKind:  ArtifactMissingDigest,
		},
		{
			name:      "index_malformed_child_digest",
			raw:       []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":10,"digest":"sha512:` + strings.Repeat("a", 128) + `"}]}`),
			mediaType: types.OCIImageIndex,
			wantKind:  ArtifactInvalidIndex,
		},
		{
			name:       "index_nested_index_descriptor",
			raw:        []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.index.v1+json","size":10,"digest":"` + nestedDig.String() + `"}]}`),
			mediaType:  types.OCIImageIndex,
			wantKind:   ArtifactNestedIndex,
			wantDigest: nestedDig,
		},
		{
			name:      "invalid_manifest_config_field",
			raw:       []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":"not-an-object"}`),
			mediaType: types.OCIManifestSchema1,
			wantKind:  ArtifactInvalidManifest,
		},
		{
			name:      "manifest_missing_config_digest",
			raw:       []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":2},"layers":[]}`),
			mediaType: types.OCIManifestSchema1,
			wantKind:  ArtifactMissingDigest,
		},
		{
			name:      "manifest_malformed_config_digest",
			raw:       []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":2,"digest":"sha512:` + strings.Repeat("a", 128) + `"},"layers":[]}`),
			mediaType: types.OCIManifestSchema1,
			wantKind:  ArtifactInvalidManifest,
		},
		{
			name:      "manifest_missing_layer_digest",
			raw:       []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":2,"digest":"` + validCfgDig.String() + `"},"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar+gzip","size":10}]}`),
			mediaType: types.OCIManifestSchema1,
			wantKind:  ArtifactMissingDigest,
		},
		{
			name:      "manifest_malformed_layer_digest",
			raw:       []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":2,"digest":"` + validCfgDig.String() + `"},"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar+gzip","size":10,"digest":"sha512:` + strings.Repeat("b", 128) + `"}]}`),
			mediaType: types.OCIManifestSchema1,
			wantKind:  ArtifactInvalidManifest,
		},
		{
			name:       "manifest_nested_index_layer_descriptor",
			raw:        []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":2,"digest":"` + validCfgDig.String() + `"},"layers":[{"mediaType":"application/vnd.oci.image.index.v1+json","size":10,"digest":"` + nestedDig.String() + `"}]}`),
			mediaType:  types.OCIManifestSchema1,
			wantKind:   ArtifactNestedIndex,
			wantDigest: nestedDig,
		},
	}
	for _, tc := range malformedCases {
		badDig := oci.SHA256Bytes(tc.raw)
		wantDig := tc.wantDigest
		if wantDig.IsZero() {
			wantDig = badDig
		}
		caseRT := handlerTransport{h: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/v2/":
				w.WriteHeader(http.StatusOK)
			case strings.Contains(r.URL.Path, "/manifests/"):
				w.Header().Set("Content-Type", string(tc.mediaType))
				w.Header().Set("Docker-Content-Digest", badDig.String())
				_, _ = w.Write(tc.raw)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		})}
		caseDir := scratchDir(t)
		caseStore := newStoreAt(t, caseDir, PullIfNotPresent, linuxAMD64, caseRT)
		tagRef := testHost + "/seam/" + tc.name + ":v1"

		for _, isPull := range []bool{false, true} {
			verifierCalled := false
			opts := RequestOptions{
				Verifier: func(context.Context, ResolvedIdentity) error {
					verifierCalled = true
					return nil
				},
			}
			var merr error
			if isPull {
				_, merr = caseStore.ImageWithOptions(context.Background(), tagRef, opts)
			} else {
				_, merr = caseStore.ResolveWithOptions(context.Background(), tagRef, opts)
			}
			var ae *ArtifactError
			if !errors.Is(merr, ErrArtifactFormat) || !errors.As(merr, &ae) || ae.Kind != tc.wantKind || ae.Digest != wantDig {
				t.Fatalf("%s (pull=%v): got %v (%+v), want ArtifactError(%v, %s)", tc.name, isPull, merr, ae, tc.wantKind, wantDig)
			}
			if verifierCalled {
				t.Fatalf("%s (pull=%v): verifier ran on malformed top-level artifact", tc.name, isPull)
			}
			if rows := refRows(t, caseDir); len(rows) != 0 {
				t.Fatalf("%s (pull=%v): malformed artifact recorded refs rows: %v", tc.name, isPull, rows)
			}
		}
		_ = caseStore.Close()
	}

	// 4. Child manifests selected from a valid top-level index are validated with the
	//    exact same digest and nested-index mediaType rules during Image assembly,
	//    recording 0 refs rows on failure!
	childCases := []struct {
		name         string
		childRaw     []byte
		wantKind     ArtifactErrorKind
		wantLayerDig bool
	}{
		{
			name:     "child_missing_config_digest",
			childRaw: []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":2},"layers":[]}`),
			wantKind: ArtifactMissingDigest,
		},
		{
			name:     "child_missing_layer_digest",
			childRaw: []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":2,"digest":"` + validCfgDig.String() + `"},"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar+gzip","size":10}]}`),
			wantKind: ArtifactMissingDigest,
		},
		{
			name:         "child_nested_index_layer_mediatype",
			childRaw:     []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":2,"digest":"` + validCfgDig.String() + `"},"layers":[{"mediaType":"application/vnd.oci.image.index.v1+json","size":10,"digest":"` + nestedDig.String() + `"}]}`),
			wantKind:     ArtifactNestedIndex,
			wantLayerDig: true,
		},
		{
			name:     "child_actual_payload_is_index",
			childRaw: []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[]}`),
			wantKind: ArtifactNestedIndex,
		},
		{
			name:     "child_unsupported_payload_mediatype",
			childRaw: []byte(`{"schemaVersion":2,"mediaType":"application/vnd.unknown.child.v1+json"}`),
			wantKind: ArtifactUnsupportedMediaType,
		},
	}
	for _, cc := range childCases {
		childDig := oci.SHA256Bytes(cc.childRaw)
		parentIdxRaw := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":100,"digest":"` + childDig.String() + `","platform":{"os":"linux","architecture":"amd64"}}]}`)
		parentDig := oci.SHA256Bytes(parentIdxRaw)
		ccRT := handlerTransport{h: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/v2/":
				w.WriteHeader(http.StatusOK)
			case strings.HasSuffix(r.URL.Path, "/manifests/"+childDig.String()):
				w.Header().Set("Content-Type", string(types.OCIManifestSchema1))
				w.Header().Set("Docker-Content-Digest", childDig.String())
				_, _ = w.Write(cc.childRaw)
			case strings.Contains(r.URL.Path, "/manifests/"):
				w.Header().Set("Content-Type", string(types.OCIImageIndex))
				w.Header().Set("Docker-Content-Digest", parentDig.String())
				_, _ = w.Write(parentIdxRaw)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		})}
		ccDir := scratchDir(t)
		ccStore := newStoreAt(t, ccDir, PullIfNotPresent, linuxAMD64, ccRT)
		_, ierr := ccStore.Image(context.Background(), testHost+"/seam/"+cc.name+":v1", nil)
		_ = ccStore.Close()
		wantDig := childDig
		if cc.wantLayerDig {
			wantDig = nestedDig
		}
		var ae *ArtifactError
		if !errors.Is(ierr, ErrArtifactFormat) || !errors.As(ierr, &ae) || ae.Kind != cc.wantKind || ae.Digest != wantDig {
			t.Fatalf("%s: Image = %v (%+v), want ArtifactError(%v, %s)", cc.name, ierr, ae, cc.wantKind, wantDig)
		}
		if rows := refRows(t, ccDir); len(rows) != 0 {
			t.Fatalf("%s: failed child assembly recorded refs rows: %v", cc.name, rows)
		}
	}

	// Standalone assemble totality guard when an on-disk index blob omits the selected child digest.
	tamperedTopRaw := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":10,"platform":{"os":"linux","architecture":"amd64"}}]}`)
	tamperedTopDig := oci.SHA256Bytes(tamperedTopRaw)
	if err := s.writeOCIBlob(tamperedTopDig, func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(tamperedTopRaw)), nil
	}); err != nil {
		t.Fatal(err)
	}
	var asmAE *ArtifactError
	if _, err := s.assemble(context.Background(), request{platform: linuxAMD64}, tamperedTopDig, nil); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &asmAE) || asmAE.Kind != ArtifactMissingDigest || asmAE.Digest != tamperedTopDig {
		t.Fatalf("standalone assemble(invalid selected child digest) = %v (%+v), want ArtifactMissingDigest(%s)", err, asmAE, tamperedTopDig)
	}
}

func TestResolveAndImageGuardsCondemnedRetryAndLiveSweepFence(t *testing.T) {
	// 1. Nil store and nil context guards on ImageWithOptions and ResolveWithOptions.
	var nilStore *Store
	if _, err := nilStore.ImageWithOptions(nil, "r.io/a:v1", RequestOptions{}); !errors.Is(err, ErrNilStore) {
		t.Fatalf("nilStore.ImageWithOptions = %v, want ErrNilStore", err)
	}
	if _, err := nilStore.ResolveWithOptions(nil, "r.io/a:v1", RequestOptions{}); !errors.Is(err, ErrNilStore) {
		t.Fatalf("nilStore.ResolveWithOptions = %v, want ErrNilStore", err)
	}

	reg := newTestRegistry()
	img := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("f", "live-sweep"))))
	refStr := testHost + "/seam/fence:v1"
	push(t, reg, refStr, img)
	top := mustDigest(t, img)
	digestRef := testHost + "/seam/fence@" + top.String()

	dir := scratchDir(t)
	s := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, reg)
	t.Cleanup(func() { s.Close() })

	// Nil context succeeds cleanly on both ResolveWithOptions and ImageWithOptions.
	var nilCtx context.Context
	if got, err := s.ResolveWithOptions(nilCtx, refStr, RequestOptions{}); err != nil || got.Digest != top {
		t.Fatalf("ResolveWithOptions(nilCtx) = %+v (%v), want %s", got, err, top)
	}
	if gotImg, err := s.ImageWithOptions(nilCtx, refStr, RequestOptions{}); err != nil || gotImg.Hash() != top {
		t.Fatalf("ImageWithOptions(nilCtx) = %v (%v), want %s", gotImg, err, top)
	}

	// 2. PolicyInvalid and PolicyHeldAtNever on both ImageWithOptions and ResolveWithOptions.
	badPol := PullPolicy(99)
	var pe *PolicyError
	if _, err := s.ImageWithOptions(context.Background(), refStr, RequestOptions{Policy: &badPol}); !errors.Is(err, ErrInvalidPullPolicy) || !errors.As(err, &pe) || pe.Kind != PolicyInvalid {
		t.Fatalf("ImageWithOptions(PolicyInvalid) = %v (%+v)", err, pe)
	}
	if _, err := s.ResolveWithOptions(context.Background(), refStr, RequestOptions{Policy: &badPol}); !errors.Is(err, ErrInvalidPullPolicy) || !errors.As(err, &pe) || pe.Kind != PolicyInvalid {
		t.Fatalf("ResolveWithOptions(PolicyInvalid) = %v (%+v)", err, pe)
	}

	sNever := newStoreAt(t, dir, PullNever, linuxAMD64, cutTransport(t))
	t.Cleanup(func() { sNever.Close() })
	for _, stronger := range []PullPolicy{PullIfNotPresent, PullAlways} {
		pol := stronger
		if _, err := sNever.ImageWithOptions(context.Background(), refStr, RequestOptions{Policy: &pol}); !errors.Is(err, ErrPolicyNever) || !errors.As(err, &pe) || pe.Kind != PolicyHeldAtNever || pe.Policy != stronger || pe.Reference != refStr {
			t.Fatalf("ImageWithOptions(%v on Never store) = %v (%+v)", stronger, err, pe)
		}
		if _, err := sNever.ResolveWithOptions(context.Background(), refStr, RequestOptions{Policy: &pol}); !errors.Is(err, ErrPolicyNever) || !errors.As(err, &pe) || pe.Kind != PolicyHeldAtNever || pe.Policy != stronger || pe.Reference != refStr {
			t.Fatalf("ResolveWithOptions(%v on Never store) = %v (%+v)", stronger, err, pe)
		}
	}

	// 3. ErrCondemned retry path in runLeasedAttempt for ResolveWithOptions and ImageWithOptions:
	//    remove refs rows so needRecord == true, plant a live sweep condemning top, and verify
	//    ErrCondemned is surfaced after retry; when sweep ends inside verifier before RefPut on
	//    attempt 2, retry succeeds cleanly!
	if err := s.RemoveRef(context.Background(), refStr); err != nil {
		t.Fatal(err)
	}
	sweepOp, err := s.BeginOp(context.Background(), opKindSweep, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.condemn(context.Background(), sweepOp.ID, []gcItem{{tier: "oci", digest: top}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ResolveWithOptions(context.Background(), digestRef, RequestOptions{}); !errors.Is(err, ErrCondemned) {
		t.Fatalf("ResolveWithOptions under active sweep = %v, want ErrCondemned", err)
	}
	attempts := 0
	resAfterRetry, err := s.ResolveWithOptions(context.Background(), digestRef, RequestOptions{
		Verifier: func(ctx context.Context, _ ResolvedIdentity) error {
			attempts++
			if attempts == 2 {
				return s.EndOp(ctx, sweepOp)
			}
			return nil
		},
	})
	if err != nil || attempts != 2 || resAfterRetry.Digest != top {
		t.Fatalf("ResolveWithOptions retry after sweep ends = %+v (attempts=%d, err=%v)", resAfterRetry, attempts, err)
	}

	// Canceled context when lg.ensure is needed (needRecord == true) fails cleanly before verify.
	if err := s.RemoveRef(context.Background(), digestRef); err != nil {
		t.Fatal(err)
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.ResolveWithOptions(canceledCtx, digestRef, RequestOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("ResolveWithOptions(canceledCtx) = %v, want context.Canceled", err)
	}

	// Also test lg.ensure failure inside runLeasedAttempt's ErrCondemned retry when cached
	// content is already recorded (needRecord == false) or locks/ becomes inaccessible on Unix.
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		if err := s.RemoveRef(context.Background(), digestRef); err != nil {
			t.Fatal(err)
		}
		locksDir := filepath.Join(dir, "locks")
		_ = os.Remove(filepath.Join(locksDir, "ingest"))
		if err := os.Chmod(locksDir, 0o500); err != nil {
			t.Fatal(err)
		}
		_, permErr := s.ResolveWithOptions(context.Background(), digestRef, RequestOptions{})
		_ = os.Chmod(locksDir, 0o755)
		if !errors.Is(permErr, fs.ErrPermission) {
			t.Fatalf("ResolveWithOptions(0500 locks/) = %v, want fs.ErrPermission", permErr)
		}
	}

	// 4. Concurrent Resolve(digestRef) + Collect(Grace: -1) live-sweep race:
	//    the top-level blob starts on disk unrooted, and Resolve + GC race repeatedly.
	//    The lg.ensure fence when needRecord == true guarantees Resolve never records
	//    a refs row whose oci/blobs/<top> file was unlinked by a concurrent sweep!
	for round := range 12 {
		if err := s.RemoveRef(context.Background(), digestRef); err != nil {
			t.Fatalf("round %d RemoveRef: %v", round, err)
		}
		if err := s.RemoveRef(context.Background(), refStr); err != nil {
			t.Fatalf("round %d RemoveRef(tag): %v", round, err)
		}
		var wg sync.WaitGroup
		errCh := make(chan error, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, rerr := s.ResolveWithOptions(context.Background(), digestRef, RequestOptions{})
			errCh <- rerr
		}()
		go func() {
			defer wg.Done()
			_, cerr := s.Collect(context.Background(), CollectOpts{Grace: -1})
			errCh <- cerr
		}()
		wg.Wait()
		close(errCh)
		for e := range errCh {
			if e != nil {
				t.Fatalf("round %d concurrent Resolve/Collect failed: %v", round, e)
			}
		}
		// Immediately after Resolve completes, an offline PullNever Resolve MUST succeed!
		if got, err := sNever.ResolveWithOptions(context.Background(), digestRef, RequestOptions{}); err != nil || got.Digest != top {
			t.Fatalf("round %d offline Resolve after concurrent Collect failed: %+v (%v)", round, got, err)
		}
	}

	// 5. ImageWithOptions missing-blob lg.ensure cancellation (when refs row is cached
	//    from Resolve, needRecord == false, and child/layer blobs are unmaterialized)
	//    and ImageWithOptions ErrCondemned on RefPut!
	unmatImg := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("u", "unmat"))))
	unmatRef := testHost + "/seam/unmat:v1"
	push(t, reg, unmatRef, unmatImg)
	unmatTop := mustDigest(t, unmatImg)
	if _, err := s.Resolve(context.Background(), unmatRef); err != nil {
		t.Fatal(err)
	}
	midCancelCtx, midCancel := context.WithCancel(context.Background())
	if _, err := s.ImageWithOptions(midCancelCtx, unmatRef, RequestOptions{
		Verifier: func(context.Context, ResolvedIdentity) error {
			midCancel()
			return nil
		},
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("ImageWithOptions(midCancelCtx on unmaterialized cached ref) = %v, want context.Canceled", err)
	}

	if err := s.RemoveRef(context.Background(), unmatRef); err != nil {
		t.Fatal(err)
	}
	imgSweepOp, err := s.BeginOp(context.Background(), opKindSweep, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.condemn(context.Background(), imgSweepOp.ID, []gcItem{{tier: "oci", digest: unmatTop}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ImageWithOptions(context.Background(), unmatRef, RequestOptions{}); !errors.Is(err, ErrCondemned) {
		t.Fatalf("ImageWithOptions under active sweep = %v, want ErrCondemned", err)
	}
	_ = s.EndOp(context.Background(), imgSweepOp)

	// Standalone runLeasedAttempt totality when attempt returns ErrCondemned unleased under canceled ctx.
	if _, err := runLeasedAttempt(canceledCtx, s, func(context.Context, *leaseGuard) (int, bool, error) {
		return 0, false, ErrCondemned
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("runLeasedAttempt(ErrCondemned + canceledCtx) = %v, want context.Canceled", err)
	}
}

func TestReadVerifiedSourceStoreKernel(t *testing.T) {
	dir := scratchDir(t)
	ctx := context.Background()

	if _, err := ReadVerifiedSource(nil, "   "); !errors.Is(err, ErrEmptyPath) {
		t.Fatalf("ReadVerifiedSource(empty) = %v, want ErrEmptyPath", err)
	}
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := ReadVerifiedSource(canceledCtx, dir); !errors.Is(err, context.Canceled) {
		t.Fatalf("ReadVerifiedSource(canceled) = %v, want context.Canceled", err)
	}
	if _, err := ReadVerifiedSource(ctx, filepath.Join(dir, "missing")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("ReadVerifiedSource(missing) = %v, want fs.ErrNotExist", err)
	}

	// Build a real layout + OCI layout tar archive via Store.LoadIndex -> Archive(OCILayout) & Archive(DockerArchive).
	reg := newTestRegistry()
	img := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("hello.txt", "world"))))
	refStr := testHost + "/source/kernel:v1"
	push(t, reg, refStr, img)
	s := newStoreAt(t, filepath.Join(dir, "store"), PullIfNotPresent, linuxAMD64, reg)
	t.Cleanup(func() { s.Close() })
	matImg, err := s.Image(ctx, refStr, nil)
	if err != nil {
		t.Fatal(err)
	}

	ociTar := filepath.Join(dir, "oci-layout.tar")
	fOci, err := os.Create(ociTar)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Archive(ctx, matImg, fOci, OCILayout); err != nil {
		_ = fOci.Close()
		t.Fatal(err)
	}
	_ = fOci.Close()

	vFromOCI, err := ReadVerifiedSource(ctx, ociTar)
	if err != nil || len(vFromOCI.Platforms()) != 1 || !slices.Equal(vFromOCI.Manifests(), vFromOCI.Entries()) {
		t.Fatalf("ReadVerifiedSource(oci-layout.tar) = %v (%v)", vFromOCI, err)
	}

	dockerTar := filepath.Join(dir, "docker-save.tar")
	fDocker, err := os.Create(dockerTar)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Archive(ctx, matImg, fDocker, DockerArchive); err != nil {
		_ = fDocker.Close()
		t.Fatal(err)
	}
	_ = fDocker.Close()

	vFromDocker, err := ReadVerifiedSource(ctx, dockerTar)
	if err != nil || len(vFromDocker.Platforms()) != 1 || !slices.Equal(vFromDocker.Manifests(), vFromDocker.Entries()) {
		t.Fatalf("ReadVerifiedSource(docker-save.tar) = %v (%v)", vFromDocker, err)
	}

	vFromStoreOCIDir, err := ReadVerifiedSource(ctx, filepath.Join(dir, "store", "oci"))
	if err != nil || len(vFromStoreOCIDir.Platforms()) != 1 || !slices.Equal(vFromStoreOCIDir.Manifests(), vFromStoreOCIDir.Entries()) {
		t.Fatalf("ReadVerifiedSource(store/oci layout dir) = %v (%v)", vFromStoreOCIDir, err)
	}

	// Verify wire-order Manifests() vs canonical sorted Entries() inside package store.
	darwinARM64 := oci.Platform{OS: "darwin", Architecture: "arm64"}
	darwinImg := imageWithPlatform(t, darwinARM64, newRawLayer(t, tarBytes(t, tfile("hello.txt", "darwin"))))
	linuxDescPl := oci.ToV1Platform(linuxAMD64)
	darwinDescPl := oci.ToV1Platform(darwinARM64)
	outOfOrderII := mutate.AppendManifests(
		mutate.IndexMediaType(v1.ImageIndex(empty.Index), types.OCIImageIndex),
		mutate.IndexAddendum{Add: img, Descriptor: v1.Descriptor{Platform: &linuxDescPl}},
		mutate.IndexAddendum{Add: darwinImg, Descriptor: v1.Descriptor{Platform: &darwinDescPl}},
	)
	outOfOrderTop, err := s.LoadIndex(ctx, outOfOrderII)
	if err != nil {
		t.Fatalf("s.LoadIndex(outOfOrderII): %v", err)
	}
	vReadIdx, err := s.ReadIndex(ctx, outOfOrderTop)
	if err != nil {
		t.Fatalf("s.ReadIndex(outOfOrderTop): %v", err)
	}
	gotEntries := vReadIdx.Entries()
	gotMans := vReadIdx.Manifests()
	if len(gotEntries) != 2 || gotEntries[0].Platform != darwinARM64 || gotEntries[1].Platform != linuxAMD64 {
		t.Fatalf("vReadIdx.Entries() = %+v, want [darwin/arm64 linux/amd64]", gotEntries)
	}
	if len(gotMans) != 2 || gotMans[0].Platform != linuxAMD64 || gotMans[1].Platform != darwinARM64 {
		t.Fatalf("vReadIdx.Manifests() = %+v, want [linux/amd64 darwin/arm64]", gotMans)
	}
	gotMans[0] = PlatformEntry{}
	if vReadIdx.Manifests()[0].Platform != linuxAMD64 {
		t.Fatal("mutating returned VerifiedIndex.Manifests() slice mutated VerifiedIndex state")
	}
	vSingleWrapped, err := s.ReadIndexForPlatform(ctx, outOfOrderTop, &darwinARM64)
	if err != nil || len(vSingleWrapped.Manifests()) != 1 || vSingleWrapped.Manifests()[0].Platform != darwinARM64 {
		t.Fatalf("s.ReadIndexForPlatform(darwin/arm64) = %+v (%v)", vSingleWrapped, err)
	}

	// Direct (*Store).Load coverage inside package store: nil store, archive load, and layout dir load.
	var nilStore *Store
	if _, _, err := nilStore.Load(ctx, ociTar); !errors.Is(err, ErrNilStore) {
		t.Fatalf("nilStore.Load = %v, want ErrNilStore", err)
	}
	loadStore := newStoreAt(t, filepath.Join(dir, "load-store"), PullNever, linuxAMD64, cutTransport(t))
	t.Cleanup(func() { loadStore.Close() })
	loadedDig, loadedPlats, err := loadStore.Load(ctx, ociTar)
	if err != nil || !loadedDig.Valid() || len(loadedPlats) != 1 {
		t.Fatalf("loadStore.Load(ociTar) = (%s, %v, %v)", loadedDig, loadedPlats, err)
	}
	if _, _, err := loadStore.Load(ctx, filepath.Join(dir, "missing.tar")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("loadStore.Load(missing) = %v, want fs.ErrNotExist", err)
	}

	if runtime.GOOS != "windows" {
		sym := filepath.Join(dir, "sym.tar")
		if err := os.Symlink(ociTar, sym); err != nil {
			t.Fatal(err)
		}
		var ae *ArtifactError
		if _, err := ReadVerifiedSource(ctx, sym); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != ArtifactSymlink {
			t.Fatalf("ReadVerifiedSource(symlink) = %v (%+v), want ArtifactSymlink", err, ae)
		}
	}

	corruptTar := filepath.Join(dir, "corrupt.tar.gz")
	if err := os.WriteFile(corruptTar, []byte{0x1f, 0x8b, 0x00}, 0o644); err != nil {
		t.Fatal(err)
	}
	var ae *ArtifactError
	if _, err := ReadVerifiedSource(ctx, corruptTar); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != ArtifactInvalidArchive {
		t.Fatalf("ReadVerifiedSource(corrupt) = %v (%+v), want ArtifactInvalidArchive", err, ae)
	}
	badDockerTar := filepath.Join(dir, "bad-docker.tar")
	var badDockerBuf bytes.Buffer
	dtw := tar.NewWriter(&badDockerBuf)
	if err := dtw.WriteHeader(&tar.Header{Name: "manifest.json", Typeflag: tar.TypeReg, Mode: 0o644, Size: 2}); err != nil {
		t.Fatal(err)
	}
	_, _ = dtw.Write([]byte("[]"))
	_ = dtw.Close()
	if err := os.WriteFile(badDockerTar, badDockerBuf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadVerifiedSource(ctx, badDockerTar); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) {
		t.Fatalf("ReadVerifiedSource(bad-docker.tar) = %v (%+v), want ArtifactError", err, ae)
	}

	// Deterministic TOCTOU SameFile / IsRegular guards on extractBoundedArchive.
	otherFile := filepath.Join(dir, "other-regular.bin")
	if err := os.WriteFile(otherFile, []byte("other"), 0o644); err != nil {
		t.Fatal(err)
	}
	ociLFI, err := os.Lstat(ociTar)
	if err != nil {
		t.Fatal(err)
	}
	otherLFI, err := os.Lstat(otherFile)
	if err != nil {
		t.Fatal(err)
	}
	openFreshDstRoot := func(sub string) *os.Root {
		p := filepath.Join(dir, sub)
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
		r, err := os.OpenRoot(p)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		return r
	}
	if err := extractBoundedArchive(ctx, ociTar, nil, openFreshDstRoot("ext-nil-lfi")); err != nil {
		t.Fatalf("extractBoundedArchive(wantLFI=nil): %v", err)
	}
	if err := extractBoundedArchive(ctx, ociTar, ociLFI, openFreshDstRoot("ext-match-lfi")); err != nil {
		t.Fatalf("extractBoundedArchive(matching wantLFI): %v", err)
	}
	if err := extractBoundedArchive(ctx, filepath.Join(dir, "no-such.tar"), ociLFI, openFreshDstRoot("ext-missing")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("extractBoundedArchive(missing) = %v, want fs.ErrNotExist", err)
	}
	if err := extractBoundedArchive(ctx, ociTar, otherLFI, openFreshDstRoot("ext-mismatch-lfi")); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != ArtifactSymlink || ae.Path != ociTar {
		t.Fatalf("extractBoundedArchive(mismatched wantLFI) = %v (%+v), want ArtifactSymlink(%s)", err, ae, ociTar)
	}
	if runtime.GOOS != "windows" {
		subDir := filepath.Join(dir, "non-regular-dir")
		if err := os.MkdirAll(subDir, 0o755); err != nil {
			t.Fatal(err)
		}
		subDirLFI, err := os.Lstat(subDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := extractBoundedArchive(ctx, subDir, subDirLFI, openFreshDstRoot("ext-dir-lfi")); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != ArtifactSymlink || ae.Path != subDir {
			t.Fatalf("extractBoundedArchive(dir with matching wantLFI) = %v (%+v), want ArtifactSymlink(%s)", err, ae, subDir)
		}
	}
}

func TestPropertyResolveCacheAndMonotonicVerifierModel(t *testing.T) {
	reg := newTestRegistry()
	soloImg := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("m", "solo"))))
	idxAmd := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("m", "amd"))))
	idxArm := imageWithPlatform(t, linuxARM64, newRawLayer(t, tarBytes(t, tfile("m", "arm"))))
	v1Arm64 := oci.ToV1Platform(linuxARM64)
	v1Amd64 := oci.ToV1Platform(linuxAMD64)
	attPl := v1.Platform{OS: "unknown", Architecture: "unknown"}
	attImg := imageWithPlatform(t, linuxAMD64, newRawLayer(t, tarBytes(t, tfile("m", "att"))))
	multiIdx := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{Add: idxArm, Descriptor: v1.Descriptor{Platform: &v1Arm64}},
		mutate.IndexAddendum{Add: attImg, Descriptor: v1.Descriptor{Platform: &attPl}},
		mutate.IndexAddendum{Add: idxAmd, Descriptor: v1.Descriptor{Platform: &v1Amd64}},
	)
	soloRef := testHost + "/prop/solo:v1"
	idxRef := testHost + "/prop/multi:v1"
	push(t, reg, soloRef, soloImg)
	pushIndex(t, reg, idxRef, multiIdx)
	soloDig := mustDigest(t, soloImg)
	multiDig := mustDigest(t, multiIdx)
	wantMultiPlats := []PlatformImage{
		{Platform: linuxAMD64, Digest: mustDigest(t, idxAmd)},
		{Platform: linuxARM64, Digest: mustDigest(t, idxArm)},
	}

	const (
		verNone = iota
		verAdmit
		verReject
	)
	const (
		errStoreReject Error = "store verifier rejected"
		errCallReject  Error = "call verifier rejected"
	)

	rapid.Check(t, func(rt *rapid.T) {
		isIdx := rapid.Bool().Draw(rt, "isIdx")
		preCached := rapid.Bool().Draw(rt, "preCached")
		storePol := rapid.SampledFrom([]PullPolicy{PullIfNotPresent, PullAlways, PullNever}).Draw(rt, "storePol")
		callPolChoice := rapid.SampledFrom([]int{-1, int(PullIfNotPresent), int(PullAlways), int(PullNever), 77}).Draw(rt, "callPol")
		storeVerKind := rapid.SampledFrom([]int{verNone, verAdmit, verReject}).Draw(rt, "storeVer")
		callVerKind := rapid.SampledFrom([]int{verNone, verAdmit, verReject}).Draw(rt, "callVer")
		isPull := rapid.Bool().Draw(rt, "isPull")

		targetRef := soloRef
		wantDig := soloDig
		wantPlats := []PlatformImage{}
		if isIdx {
			targetRef = idxRef
			wantDig = multiDig
			wantPlats = wantMultiPlats
		}

		dir := scratchDir(t)
		if preCached {
			seed := newStoreAt(t, dir, PullIfNotPresent, linuxAMD64, reg)
			if _, err := seed.Image(context.Background(), targetRef, nil); err != nil {
				_ = seed.Close()
				rt.Fatalf("seed Image: %v", err)
			}
			_ = seed.Close()
		}

		var tr http.RoundTripper = reg
		if storePol == PullNever && (callPolChoice == -1 || callPolChoice == int(PullNever)) {
			tr = cutTransport(t)
		}
		s := newStoreAt(t, dir, storePol, linuxAMD64, tr)
		defer s.Close()

		var order []string
		if storeVerKind != verNone {
			s.verifier = func(_ context.Context, id ResolvedIdentity) error {
				order = append(order, "store")
				if id.Reference != targetRef || id.Digest != wantDig || id.IsIndex != isIdx || !slices.Equal(id.Platforms, wantPlats) {
					rt.Fatalf("store verifier saw bad identity: %+v", id)
				}
				if len(id.Platforms) > 0 {
					id.Platforms[0].Platform.OS = "tampered"
				}
				if len(id.Artifact) > 0 {
					id.Artifact[0] ^= 0xff
				}
				if storeVerKind == verReject {
					return errStoreReject
				}
				return nil
			}
		}

		var opts RequestOptions
		if callPolChoice != -1 {
			cp := PullPolicy(callPolChoice)
			opts.Policy = &cp
		}
		if callVerKind != verNone {
			opts.Verifier = func(_ context.Context, id ResolvedIdentity) error {
				order = append(order, "call")
				if id.Reference != targetRef || id.Digest != wantDig || id.IsIndex != isIdx || !slices.Equal(id.Platforms, wantPlats) {
					rt.Fatalf("call verifier saw mutated/bad identity: %+v", id)
				}
				if callVerKind == verReject {
					return errCallReject
				}
				return nil
			}
		}

		var callErr error
		var gotMeta ResolvedTop
		if isPull {
			_, callErr = s.ImageWithOptions(context.Background(), targetRef, opts)
		} else {
			gotMeta, callErr = s.ResolveWithOptions(context.Background(), targetRef, opts)
		}

		effPol := storePol
		if opts.Policy != nil {
			effPol = *opts.Policy
		}

		switch {
		case effPol != PullIfNotPresent && effPol != PullAlways && effPol != PullNever:
			var pe *PolicyError
			if !errors.Is(callErr, ErrInvalidPullPolicy) || !errors.As(callErr, &pe) || pe.Kind != PolicyInvalid || len(order) != 0 {
				rt.Fatalf("expected PolicyInvalid, got err=%v order=%v", callErr, order)
			}
		case storePol == PullNever && effPol != PullNever:
			var pe *PolicyError
			if !errors.Is(callErr, ErrPolicyNever) || !errors.As(callErr, &pe) || pe.Kind != PolicyHeldAtNever || len(order) != 0 {
				rt.Fatalf("expected PolicyHeldAtNever, got err=%v order=%v", callErr, order)
			}
		case effPol == PullNever && !preCached:
			var pe *PolicyError
			if !errors.Is(callErr, ErrPolicyNever) || !errors.As(callErr, &pe) || pe.Kind != PolicyUncached || len(order) != 0 {
				rt.Fatalf("expected PolicyUncached, got err=%v order=%v", callErr, order)
			}
		case storeVerKind == verReject:
			var ve *VerificationError
			if !errors.Is(callErr, errStoreReject) || !errors.As(callErr, &ve) || !slices.Equal(order, []string{"store"}) {
				rt.Fatalf("expected store verifier short-circuit reject, got err=%v order=%v", callErr, order)
			}
		case callVerKind == verReject:
			wantOrd := []string{"call"}
			if storeVerKind == verAdmit {
				wantOrd = []string{"store", "call"}
			}
			var ve *VerificationError
			if !errors.Is(callErr, errCallReject) || !errors.As(callErr, &ve) || !slices.Equal(order, wantOrd) {
				rt.Fatalf("expected call verifier reject, got err=%v order=%v want=%v", callErr, order, wantOrd)
			}
		default:
			if callErr != nil {
				rt.Fatalf("expected success, got %v", callErr)
			}
			var wantOrd []string
			if storeVerKind == verAdmit {
				wantOrd = append(wantOrd, "store")
			}
			if callVerKind == verAdmit {
				wantOrd = append(wantOrd, "call")
			}
			if !slices.Equal(order, wantOrd) {
				rt.Fatalf("verifier execution order = %v, want %v", order, wantOrd)
			}
			if !isPull && (gotMeta.Digest != wantDig || gotMeta.IsIndex != isIdx || !slices.Equal(gotMeta.Platforms, wantPlats)) {
				rt.Fatalf("ResolveWithOptions meta = %+v, want dig=%s idx=%v plats=%+v", gotMeta, wantDig, isIdx, wantPlats)
			}
			if rows := refRows(t, dir); len(rows) != 1 {
				rt.Fatalf("admitted request left %d ref rows, want 1", len(rows))
			}
		}
	})
}
