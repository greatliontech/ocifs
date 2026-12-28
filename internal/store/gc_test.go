package store

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/greatliontech/oslock"
	"github.com/greatliontech/pando"
	"pgregory.net/rapid"

	"github.com/greatliontech/ocifs/internal/layer"
	"github.com/greatliontech/ocifs/internal/oci"
)

// pullTwo pushes and pulls two distinct images, returning their
// refs and the store.
func pullTwo(t *testing.T) (*Store, string, string, string) {
	t.Helper()
	reg := newTestRegistry()
	ref1 := testHost + "/gc/keep:v1"
	ref2 := testHost + "/gc/drop:v1"
	push(t, reg, ref1, makeImage(t, newRawLayer(t, tarBytes(t, tfile("keep", "keep-bytes")))))
	push(t, reg, ref2, makeImage(t, newRawLayer(t, tarBytes(t, tfile("drop", "drop-bytes")))))
	s, dir := newTestStore(t, PullIfNotPresent, reg)
	if _, err := s.Image(context.Background(), ref1, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Image(context.Background(), ref2, nil); err != nil {
		t.Fatal(err)
	}
	return s, dir, ref1, ref2
}

// TestCollectReclaimsUnreachable pins REQ-store-gc-roots/collect:
// severing a ref makes its content collectable; rooted content and
// shared reachability survive, and the survivor still serves.
func TestCollectReclaimsUnreachable(t *testing.T) {
	s, dir, ref1, ref2 := pullTwo(t)
	if err := s.RemoveRef(context.Background(), ref2); err != nil {
		t.Fatal(err)
	}
	res, err := s.Collect(context.Background(), CollectOpts{Grace: -1})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.CollectedBlobs) == 0 {
		t.Fatal("nothing collected after severing the ref")
	}
	// The dropped image's content-CAS entry is gone.
	dropDigest := digestOfBytes("drop-bytes")
	if _, err := os.Stat(s.BlobPath(dropDigest)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("severed image's CAS blob survived: %v", err)
	}
	// The kept image survives whole and still serves offline.
	keepDigest := digestOfBytes("keep-bytes")
	if _, err := os.Stat(s.BlobPath(keepDigest)); err != nil {
		t.Fatalf("rooted image's CAS blob collected: %v", err)
	}
	never := newStoreAt(t, dir, PullNever, oci.Platform{}, cutTransport(t))
	img, err := never.Image(context.Background(), ref1, nil)
	if err != nil {
		t.Fatalf("rooted image no longer serves offline: %v", err)
	}
	if got := string(readEntry(t, never, img, "keep")); got != "keep-bytes" {
		t.Fatalf("kept content = %q", got)
	}
}

// TestGraceRetainsYoungGarbage pins the retention grace: young
// unreachable content is retained (first-seen recorded), and the
// same pass with the grace ignored collects it.
func TestGraceRetainsYoungGarbage(t *testing.T) {
	s, _, _, ref2 := pullTwo(t)
	if err := s.RemoveRef(context.Background(), ref2); err != nil {
		t.Fatal(err)
	}
	res, err := s.Collect(context.Background(), CollectOpts{Grace: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.CollectedBlobs) != 0 || len(res.CollectedPaths) != 0 {
		t.Fatalf("grace-protected garbage collected: %+v", res)
	}
	dropDigest := digestOfBytes("drop-bytes")
	if _, err := os.Stat(s.BlobPath(dropDigest)); err != nil {
		t.Fatalf("blob gone under grace: %v", err)
	}
	res2, err := s.Collect(context.Background(), CollectOpts{Grace: -1})
	if err != nil {
		t.Fatal(err)
	}
	if len(res2.CollectedBlobs) == 0 {
		t.Fatal("grace-ignored pass collected nothing")
	}
}

// TestSharedBlobSurvivesPartialRemoval pins reachability sharing:
// two images sharing content, one severed — the shared blob stays.
func TestSharedBlobSurvivesPartialRemoval(t *testing.T) {
	reg := newTestRegistry()
	shared := tfile("shared", "common-bytes")
	refA := testHost + "/gc/a:v1"
	refB := testHost + "/gc/b:v1"
	push(t, reg, refA, makeImage(t, newRawLayer(t, tarBytes(t, shared, tfile("only-a", "a")))))
	push(t, reg, refB, makeImage(t, newRawLayer(t, tarBytes(t, shared, tfile("only-b", "b")))))
	s, _ := newTestStore(t, PullIfNotPresent, reg)
	if _, err := s.Image(context.Background(), refA, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Image(context.Background(), refB, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveRef(context.Background(), refA); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Collect(context.Background(), CollectOpts{Grace: -1}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.BlobPath(digestOfBytes("common-bytes"))); err != nil {
		t.Fatalf("shared blob collected while still reachable: %v", err)
	}
	if _, err := os.Stat(s.BlobPath(digestOfBytes("a"))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("severed-only blob survived: %v", err)
	}
}

// TestCondemnedConsultRefusesUnleasedPublish pins
// REQ-store-gc-safe's fence for unleased root publishes: a digest
// condemned by a LIVE sweeper refuses registration, ref rows,
// bindings, and op pins; a dead or finished sweeper binds nobody.
func TestCondemnedConsultRefusesUnleasedPublish(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("ee", 32)}

	sweepOp, err := s.BeginOp(context.Background(), "sweep", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.condemn(context.Background(), sweepOp.ID, []gcItem{{tier: "oci", digest: h}}); err != nil {
		t.Fatal(err)
	}

	upClaim, err := s.ClaimUpper("u-cond")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.RegisterMountRecordArbitrated(context.Background(), "m1", h, "u-cond", "/x", upClaim); !errors.Is(err, ErrCondemned) {
		t.Fatalf("registration over a condemned digest: %v", err)
	}
	// The refused registration released BOTH claims (a leaked upper
	// would refuse every later writable mount of the name forever).
	if reup, err := s.ClaimUpper("u-cond"); err != nil {
		t.Fatalf("upper claim leaked by refused registration: %v", err)
	} else {
		reup.Close()
	}
	if ml, err := oslock.TryAcquire(s.mountLockPath("m1")); err != nil {
		t.Fatalf("mount claim leaked by refused registration: %v", err)
	} else {
		ml.Close()
	}
	if err := s.bk.RefPut(context.Background(), mustRef(t, "r.io/xx:yy"), h); !errors.Is(err, ErrCondemned) {
		t.Fatalf("ref row over a condemned digest: %v", err)
	}
	if _, err := s.bk.UpperBind(context.Background(), "u1", h); !errors.Is(err, ErrCondemned) {
		t.Fatalf("binding over a condemned digest: %v", err)
	}
	if _, err := s.BeginOp(context.Background(), opKindExport, []oci.Digest{h}, nil); !errors.Is(err, ErrCondemned) {
		t.Fatalf("op pin over a condemned digest: %v", err)
	}

	// The sweeper finishing (op row gone) unbinds the condemned row.
	if err := s.EndOp(context.Background(), sweepOp); err != nil {
		t.Fatal(err)
	}
	if claim, err := s.RegisterMountRecordArbitrated(context.Background(), "m1", h, "", "/x", nil); err != nil {
		t.Fatalf("finished sweeper still binds: %v", err)
	} else {
		claim.release()
	}
}

// TestRemovalRefusedWhileServed pins REQ-api-remove's refusals.
func TestRemovalRefusedWhileServed(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("dd", 32)}
	upClaim, err := s.ClaimUpper("up1")
	if err != nil {
		t.Fatal(err)
	}
	claim, err := s.RegisterMountRecordArbitrated(context.Background(), "served", h, "up1", "/m", upClaim)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveImage(context.Background(), h); err == nil {
		t.Fatal("served image removed")
	}
	if err := s.RemoveUpper(context.Background(), "up1"); err == nil {
		t.Fatal("served upper removed")
	}
	if err := s.DeregisterMount(context.Background(), "served", claim); err != nil {
		t.Fatal(err)
	}
	// Deregistration retired both claim files (row removed, unlink
	// while held, then released — REQ-store-mount-registry).
	requireRetired(t, s.mountLockPath("served"))
	requireRetired(t, s.upperLockPath("up1"))
	if err := s.RemoveImage(context.Background(), h); err != nil {
		t.Fatalf("unserved image removal: %v", err)
	}
	if err := s.RemoveUpper(context.Background(), "up1"); err != nil {
		t.Fatalf("unserved upper removal: %v", err)
	}
	if _, err := s.bk.UpperBinding(context.Background(), "up1"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("upper binding survived removal: %v", err)
	}
}

// TestAutoCollectOnRemoval pins the automatic transition
// (REQ-store-gc-collect): with automatic collection on and zero
// grace, severing the ref alone reclaims the content — no explicit
// pass.
func TestAutoCollectOnRemoval(t *testing.T) {
	reg := newTestRegistry()
	ref := testHost + "/gc/auto:v1"
	push(t, reg, ref, makeImage(t, newRawLayer(t, tarBytes(t, tfile("f", "auto-bytes")))))
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullIfNotPresent, AutoGC: true, Transport: reg})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if _, err := s.Image(context.Background(), ref, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveRef(context.Background(), ref); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.BlobPath(digestOfBytes("auto-bytes"))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("automatic collection did not run on removal: %v", err)
	}
}

// TestDebrisSweepAtInit pins the initialization transition: dead
// ops rows' temporaries (wherever they live), dead mounts, and
// unowned export temporaries go at open.
func TestDebrisSweepAtInit(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	callerTemp := filepath.Join(scratchDir(t), ".export-orphan")
	if err := os.MkdirAll(callerTemp, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writeOpRow(t, dir, "export-dead", OpRecord{
		Kind: opKindExport, Owner: deadIdentity(), Temps: []string{callerTemp},
	}); err != nil {
		t.Fatal(err)
	}
	storeTemp := filepath.Join(dir, "exports", "sha256", ".export-unowned")
	if err := os.MkdirAll(storeTemp, 0o755); err != nil {
		t.Fatal(err)
	}
	// A stranded residue-free lock file: the init debris sweep's own
	// lock-tier pass must dispose of it.
	if l, err := oslock.TryAcquire(s.mountLockPath("init-stranded")); err != nil {
		t.Fatal(err)
	} else {
		l.Close()
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s2, err := NewStore(Config{Path: dir, PullPolicy: PullNever, AutoGC: true, GCGrace: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s2.Close() })
	if _, err := os.Stat(callerTemp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dead op's caller-side temporary survived init: %v", err)
	}
	if _, err := os.Stat(storeTemp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unowned export temporary survived init: %v", err)
	}
	if n := len(opsRows(t, dir)); n != 0 {
		t.Fatalf("%d dead ops rows survived init", n)
	}
	requireRetired(t, s2.mountLockPath("init-stranded"))
}

// TestOwnedTempExemptFromCollection pins ops-row temp ownership:
// a live op's temporary survives even a grace-ignored pass.
func TestOwnedTempExemptFromCollection(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	tmp := filepath.Join(dir, "exports", "sha256", ".export-live")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatal(err)
	}
	claim, err := s.BeginOp(context.Background(), opKindExport, nil, []string{tmp})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Collect(context.Background(), CollectOpts{Grace: -1}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tmp); err != nil {
		t.Fatalf("live op's temporary collected: %v", err)
	}
	if err := s.EndOp(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Collect(context.Background(), CollectOpts{Grace: -1}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unowned temporary survived: %v", err)
	}
}

func digestOfBytes(content string) oci.Digest {
	return oci.SHA256Bytes([]byte(content))
}

func mustRef(t *testing.T, s string) name.Reference {
	t.Helper()
	r, err := name.ParseReference(s)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// TestRootArms pins each non-ref root of REQ-store-gc-roots: a live
// mount's image, an upper binding's base, a live op's pins, and a
// localimages row each keep content collectable-not-collected.
func TestRootArms(t *testing.T) {
	for _, arm := range []string{"mount", "upper", "oppin", "localimage"} {
		t.Run(arm, func(t *testing.T) {
			reg := newTestRegistry()
			ref := testHost + "/gc/rootarm:v1"
			push(t, reg, ref, makeImage(t, newRawLayer(t, tarBytes(t, tfile("f", "rooted-"+arm)))))
			s, _ := newTestStore(t, PullIfNotPresent, reg)
			img, err := s.Image(context.Background(), ref, nil)
			if err != nil {
				t.Fatal(err)
			}
			top := img.Hash()
			switch arm {
			case "mount":
				claim, err := s.RegisterMountRecordArbitrated(context.Background(), "root-m", top, "", "/m", nil)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(claim.release)
			case "upper":
				if _, err := s.bk.UpperBind(context.Background(), "root-u", top); err != nil {
					t.Fatal(err)
				}
			case "oppin":
				claim, err := s.BeginOp(context.Background(), opKindExport, []oci.Digest{top}, nil)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = s.EndOp(context.Background(), claim) })
			case "localimage":
				if err := s.bk.LocalImagePut(context.Background(), top, time.Now().Unix()); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.RemoveRef(context.Background(), ref); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Collect(context.Background(), CollectOpts{Grace: -1}); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(s.BlobPath(digestOfBytes("rooted-" + arm))); err != nil {
				t.Fatalf("%s-rooted content collected: %v", arm, err)
			}
		})
	}
}

// TestCondemnReVerifiesRoots pins REQ-store-gc-safe's re-check: an
// item rooted between the mark and the condemn transaction is
// dropped from the condemned set untouched.
func TestCondemnReVerifiesRoots(t *testing.T) {
	reg := newTestRegistry()
	ref := testHost + "/gc/reverify:v1"
	push(t, reg, ref, makeImage(t, newRawLayer(t, tarBytes(t, tfile("f", "re-rooted")))))
	s, _ := newTestStore(t, PullIfNotPresent, reg)
	img, err := s.Image(context.Background(), ref, nil)
	if err != nil {
		t.Fatal(err)
	}
	// The item was marked unreachable (say, by an earlier pass);
	// it is rooted NOW — condemn must drop it.
	op, err := s.BeginOp(context.Background(), "sweep", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.EndOp(context.Background(), op)
	out, _, _, err := s.condemn(context.Background(), op.ID, []gcItem{{tier: "oci", digest: img.Hash()}})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 0 {
		t.Fatalf("condemn kept a rooted item: %+v", out)
	}
}

// TestAutoCollectDisabled pins the construction knob: with
// automatic collection off, severing a ref reclaims nothing until
// an explicit pass.
func TestAutoCollectDisabled(t *testing.T) {
	reg := newTestRegistry()
	ref := testHost + "/gc/manual:v1"
	push(t, reg, ref, makeImage(t, newRawLayer(t, tarBytes(t, tfile("f", "manual-bytes")))))
	s, _ := newTestStore(t, PullIfNotPresent, reg) // autoGC=false in fixtures
	if _, err := s.Image(context.Background(), ref, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveRef(context.Background(), ref); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.BlobPath(digestOfBytes("manual-bytes"))); err != nil {
		t.Fatalf("disabled auto-collect still collected: %v", err)
	}
	if _, err := s.Collect(context.Background(), CollectOpts{Grace: -1}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.BlobPath(digestOfBytes("manual-bytes"))); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("explicit pass did not collect")
	}
}

// TestForeignMountRowHaltsImageCollection pins the one
// irreducible foreign-version conservatism
// (REQ-store-bookkeeping): a LIVE foreign-version mounts row — its
// claim lock held, its image unreadable — halts image-tier
// collection visibly and refuses image removal; dead, the same row
// is ordinary debris: reclaimed, halting nothing.
func TestForeignMountRowHaltsImageCollection(t *testing.T) {
	reg := newTestRegistry()
	ref := testHost + "/gc/foreignrow:v1"
	push(t, reg, ref, makeImage(t, newRawLayer(t, tarBytes(t, tfile("f", "foreign-guard")))))
	s, dir := newTestStore(t, PullIfNotPresent, reg)
	img, err := s.Image(context.Background(), ref, nil)
	if err != nil {
		t.Fatal(err)
	}
	foreign := append([]byte{mountRecVersion + 1}, encodeMountRecord(MountRecord{Owner: deadIdentity()})[1:]...)
	if err := writeRawMountRow(t, dir, "future", foreign); err != nil {
		t.Fatal(err)
	}
	// The future-version mount is ALIVE: its claim lock is held.
	holder, err := oslock.TryAcquire(s.mountLockPath("future"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveRef(context.Background(), ref); err != nil {
		t.Fatal(err)
	}
	res, err := s.Collect(context.Background(), CollectOpts{Grace: -1})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.ForeignVersionRows) == 0 {
		t.Fatal("live foreign row not reported")
	}
	if len(res.CollectedBlobs) != 0 {
		t.Fatalf("image-tier collection proceeded under a live foreign row: %+v", res.CollectedBlobs)
	}
	if err := s.RemoveImage(context.Background(), img.Hash()); err == nil {
		t.Fatal("removal proceeded under a live unreadable mount row")
	}

	// Dead — the lock released — the same row halts nothing: image
	// removal proceeds past it (the narrowing to LIVE foreign rows
	// only), and the sweep reclaims it while collection proceeds.
	holder.Close()
	if err := s.RemoveImage(context.Background(), img.Hash()); err != nil {
		t.Fatalf("dead foreign row refused image removal: %v", err)
	}
	res, err = s.Collect(context.Background(), CollectOpts{Grace: -1})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.ForeignVersionRows) != 0 {
		t.Fatalf("dead foreign row still reported live: %v", res.ForeignVersionRows)
	}
	found := false
	for _, id := range res.ReclaimedMounts {
		found = found || id == "future"
	}
	if !found {
		t.Fatalf("dead foreign row not reclaimed: %v", res.ReclaimedMounts)
	}
	if len(res.CollectedBlobs) == 0 {
		t.Fatal("collection did not proceed after the foreign mount died")
	}
}

func writeRawMountRow(t testing.TB, storeDir, id string, raw []byte) error {
	t.Helper()
	db, err := pando.Open(filepath.Join(storeDir, "bookkeeping", "db"), bkOptions())
	if err != nil {
		return err
	}
	defer db.Close()
	return db.Update(context.Background(), func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksMounts)
		if err != nil {
			return err
		}
		return ks.Put([]byte(id), raw)
	})
}

// TestMediaTypelessIndexWalks pins the reachability walk's index
// detection: OCI 1.0 allows an index document without a mediaType
// body field, and its children must still mark — misreading it as a
// manifest would collect a live root's children.
func TestMediaTypelessIndexWalks(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })

	child := []byte(`{"schemaVersion":2,"config":{"digest":"sha256:` + strings.Repeat("11", 32) + `","size":2},"layers":[]}`)
	childDigest := digestOfBytes(string(child))
	idx := []byte(`{"schemaVersion":2,"manifests":[{"digest":"` + childDigest.String() + `","size":` + fmt.Sprint(len(child)) + `}]}`)
	idxDigest := digestOfBytes(string(idx))
	for _, b := range []struct {
		h oci.Digest
		d []byte
	}{{childDigest, child}, {idxDigest, idx}} {
		p := s.ociBlobPath(b.h)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, b.d, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	reachable, err := s.reachableFrom(context.Background(), []oci.Digest{idxDigest})
	if err != nil {
		t.Fatal(err)
	}
	if !reachable["oci\x00"+childDigest.Algorithm+"\x00"+childDigest.Hex] {
		t.Fatal("mediaType-less index's child not marked reachable")
	}
}

// TestCASRootTempCollected pins the tier-root temporary sweep: a
// crashed cas.Put leaves its temp at blobs/ itself, not under the
// algorithm directory.
func TestCASRootTempCollected(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	rootTemp := filepath.Join(dir, "blobs", ".tmp-crashed")
	if err := os.WriteFile(rootTemp, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Collect(context.Background(), CollectOpts{Grace: -1}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(rootTemp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("CAS-root temporary survived: %v", err)
	}
}

// TestReclaimDeferralKeepsRowAndFile pins the deferral branch
// (REQ-store-mount-registry): a dead mount whose state-directory
// removal fails keeps BOTH its row and its lock file for a later
// sweep — released without unlink, never a half-reclaimed id — and
// the retry reclaims once removal works again. The failure is
// injected at the removal seam; nothing on a healthy filesystem
// reaches this branch.
func TestReclaimDeferralKeepsRowAndFile(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("d4", 32)}
	if _, _, err := s.NewMountState("deferred"); err != nil {
		t.Fatal(err)
	}
	if err := s.bk.MountPut(context.Background(), "deferred", MountRecord{Owner: deadIdentity(), Image: h}); err != nil {
		t.Fatal(err)
	}
	orig := removeMountState
	removeMountState = func(string) error { return errors.New("injected removal failure") }
	defer func() { removeMountState = orig }()

	reclaimed, err := s.ReclaimDeadMounts(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range reclaimed {
		if id == "deferred" {
			t.Fatal("deferral reported as reclaimed")
		}
	}
	if _, err := s.MountRecord(context.Background(), "deferred"); err != nil {
		t.Fatalf("deferral lost the row: %v", err)
	}
	if _, err := os.Stat(s.mountLockPath("deferred")); err != nil {
		t.Fatalf("deferral lost the lock file: %v", err)
	}

	// Removal healed: the retry reclaims row, state, and lock file.
	removeMountState = orig
	if _, err := s.ReclaimDeadMounts(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MountRecord(context.Background(), "deferred"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retry left the row: %v", err)
	}
	requireRetired(t, s.mountLockPath("deferred"))
}

// TestReclaimDeadOpDeferral pins the op reclamation deferral
// (held-lock liveness): a dead op whose temporary removal fails
// keeps BOTH its row and its lock file for a later sweep; healed,
// the retry reclaims all three.
func TestReclaimDeadOpDeferral(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	tmp := filepath.Join(dir, "exports", "sha256", ".export-dead-deferred")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writeOpRow(t, dir, "export-deferred", OpRecord{Kind: opKindExport, Owner: deadIdentity(), Temps: []string{tmp}}); err != nil {
		t.Fatal(err)
	}
	orig := removeOpTemp
	removeOpTemp = func(string) error { return errors.New("injected removal failure") }
	defer func() { removeOpTemp = orig }()

	res := &GCResult{}
	if err := s.reclaimDeadOps(context.Background(), res); err != nil {
		t.Fatal(err)
	}
	if _, ok := opsRows(t, dir)["export-deferred"]; !ok {
		t.Fatal("deferral lost the op row")
	}
	if _, err := os.Stat(s.opLockPath("export-deferred")); err != nil {
		t.Fatalf("deferral lost the lock file: %v", err)
	}

	removeOpTemp = orig
	if err := s.reclaimDeadOps(context.Background(), res); err != nil {
		t.Fatal(err)
	}
	if _, ok := opsRows(t, dir)["export-deferred"]; ok {
		t.Fatal("retry left the op row")
	}
	requireRetired(t, s.opLockPath("export-deferred"))
	if _, err := os.Stat(tmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retry left the temporary: %v", err)
	}
}

// TestCondemnMarksUnderWriteGrant pins the amended
// REQ-store-gc-safe structurally: the re-mark runs while the
// condemning transaction holds the database's write grant — the
// hook, firing just before the mark, attempts a second write
// transaction under a short deadline and must FAIL, because the
// grant is held. A mark moved back outside the transaction would
// let the hook's write succeed.
func TestCondemnMarksUnderWriteGrant(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("77", 32)}
	op, err := s.BeginOp(context.Background(), opKindSweep, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.EndOp(context.Background(), op) })

	var hookErr error
	fired := false
	markHook = func() {
		fired = true
		// The deadline is LOAD-BEARING: a no-deadline write here
		// self-deadlocks on the grant this goroutine's own stack
		// holds (pando's serialized committer). Never remove.
		short, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		hookErr = s.bk.db.Update(short, func(tx *pando.Tx) error { return nil })
	}
	defer func() { markHook = nil }()

	if _, _, _, err := s.condemn(context.Background(), op.ID, []gcItem{{tier: "oci", digest: h}}); err != nil {
		t.Fatal(err)
	}
	if !fired {
		t.Fatal("hook never fired")
	}
	if !errors.Is(hookErr, context.DeadlineExceeded) {
		t.Fatalf("probe write during the re-mark: %v, want DeadlineExceeded (the held grant) — nil means the mark is not under the write grant", hookErr)
	}
}

// TestForeignDeadOpDefers pins the foreign-dead deferral: a dead
// foreign-version ops row keeps its row and lock file — its
// recorded temporaries are unreadable to this binary, so
// reclamation defers to one that can read them (reclaim what the
// key alone names, defer what needs the value).
func TestForeignDeadOpDefers(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	foreign := encodeOpRecord(OpRecord{Kind: opKindExport, Owner: deadIdentity()})
	foreign[0] = opRecVersion + 1
	if err := writeRawOpRow(t, dir, "future-dead", foreign); err != nil {
		t.Fatal(err)
	}
	if l, err := oslock.TryAcquire(s.opLockPath("future-dead")); err != nil {
		t.Fatal(err)
	} else {
		l.Close()
	}
	res := &GCResult{}
	if err := s.reclaimDeadOps(context.Background(), res); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.opLockPath("future-dead")); err != nil {
		t.Fatalf("foreign-dead op's lock file gone: %v", err)
	}
	rows := opsRowsRaw(t, dir)
	if _, ok := rows["future-dead"]; !ok {
		t.Fatal("foreign-dead op's row reclaimed")
	}
	s.sweepLockTier(context.Background())
	if _, err := os.Stat(s.opLockPath("future-dead")); err != nil {
		t.Fatalf("lock-tier sweep ate a deferred foreign op's file: %v", err)
	}
}

// TestUndecidedReadsNeverDestroy pins the destruction-relevant
// undecided arms through the read seam: with every verdict View
// failing, a live op's temporary still reads owned, a mount row
// still reads existing (its lock file survives the tier sweep),
// and a grace-ignoring Collect defers path candidates VISIBLY
// instead of eating them.
func TestUndecidedReadsNeverDestroy(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	// A live op with an in-store temporary, and a stray rowless
	// path candidate.
	tmp := filepath.Join(dir, "exports", "sha256", ".export-undecided")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatal(err)
	}
	claim, err := s.BeginOp(context.Background(), opKindExport, nil, []string{tmp})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.EndOp(context.Background(), claim) })
	stray := filepath.Join(dir, "mounts", "strayreg")
	if err := os.MkdirAll(stray, 0o755); err != nil {
		t.Fatal(err)
	}

	orig := dbView
	dbView = func(ctx context.Context, bk *bookkeeping, fn func(*pando.Tx) error) error {
		return errors.New("injected read failure")
	}
	defer func() { dbView = orig }()

	if !s.tempOwnedByLiveOp(context.Background(), tmp) {
		t.Fatal("undecided read judged a live op's temporary unowned")
	}
	if !s.rowExists(context.Background(), ksMounts, "anything") {
		t.Fatal("undecided read judged a row absent")
	}
	res, err := s.Collect(context.Background(), CollectOpts{Grace: -1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tmp); err != nil {
		t.Fatalf("live op's temporary destroyed under undecided reads: %v", err)
	}
	found := false
	for _, d := range res.Deferred {
		found = found || d == "path\x00"+stray
	}
	if !found {
		t.Fatalf("undecided path skip not visible in Deferred (keyed form): %+v", res.Deferred)
	}
	if _, err := os.Stat(stray); err != nil {
		t.Fatalf("path candidate destroyed under undecided reads: %v", err)
	}
}

// TestMidRegistrationStateSurvivesSweep pins the lock-before-row
// window (REQ-store-mount-registry): a registrant holds its claim
// before its row exists, and its freshly created state directory —
// rowless but claimed — must survive even a grace-ignoring sweep.
func TestMidRegistrationStateSurvivesSweep(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	// The mid-registration state: claim held, directory minted, row
	// not yet written.
	held, err := oslock.TryAcquire(s.mountLockPath("midreg"))
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	stateDir := filepath.Join(dir, "mounts", "midreg", "mnt")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// A stranded residue-free lock file rides along: Collect's own
	// lock-tier sweep — not just a direct sweepLockTier call — must
	// dispose of it (the delivery path of the disposer).
	if l, err := oslock.TryAcquire(s.mountLockPath("stranded")); err != nil {
		t.Fatal(err)
	} else {
		l.Close()
	}
	if _, err := s.Collect(context.Background(), CollectOpts{Grace: -1}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stateDir); err != nil {
		t.Fatalf("claimed mid-registration state collected: %v", err)
	}
	requireRetired(t, s.mountLockPath("stranded"))
}

// TestMountIDRejectsControlBytes pins the id hygiene rule: API ids
// never carry control bytes — they name registry rows, state
// directories, and claim lock files (api.md REQ-api-mount-id).
func TestMountIDRejectsControlBytes(t *testing.T) {
	for _, bad := range []string{"\x00x", "a\x00b", "a\tb", "a\nb"} {
		if validMountID(bad) {
			t.Fatalf("control-byte id %q accepted", bad)
		}
	}
	if !validMountID("ordinary-id.v1") {
		t.Fatal("ordinary id rejected")
	}
}

// TestDeadSweeperCondemnedRowBindsNobody pins REQ-store-gc-safe's
// crash clause deterministically: a condemned row whose sweeper
// died mid-sweep refuses nothing, and the next pass drops it as
// debris.
func TestDeadSweeperCondemnedRowBindsNobody(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("99", 32)}

	// The dead sweeper's op row and condemned row, with NO held
	// claim lock — exactly as a kill between condemn and delete
	// leaves them (the crashed lease released with the process; the
	// lease is not a row at all).
	if err := writeOpRow(t, dir, "sweep-corpse", OpRecord{Kind: "sweep", Owner: deadIdentity()}); err != nil {
		t.Fatal(err)
	}
	if err := writeGCRow(t, dir, gcCondemnedPrefix+"oci\x00"+h.Algorithm+"\x00"+h.Hex, []byte("sweep-corpse")); err != nil {
		t.Fatal(err)
	}

	// Publication proceeds: the try-lock verdict reads the sweeper
	// dead, and the judging consult clears the debris rows before
	// releasing — later consults meet nothing. The lock FILE stays
	// with the surviving row (the deferral shape; the row's own
	// reclamation disposes both).
	if err := s.bk.RefPut(context.Background(), mustRef(t, "r.io/xx:zz"), h); err != nil {
		t.Fatalf("dead sweeper's condemned row refused publication: %v", err)
	}
	if gcRowExists(t, dir, gcCondemnedPrefix+"oci\x00"+h.Algorithm+"\x00"+h.Hex) {
		t.Fatal("judging consult left the dead sweeper's condemned row")
	}
	if _, err := os.Stat(s.opLockPath("sweep-corpse")); err != nil {
		t.Fatalf("judging consult unlinked a file whose row survives: %v", err)
	}
	// The row-driven reclamation disposes row and file together.
	res := &GCResult{}
	if err := s.reclaimDeadOps(context.Background(), res); err != nil {
		t.Fatal(err)
	}
	if _, ok := opsRows(t, dir)["sweep-corpse"]; ok {
		t.Fatal("dead sweeper's row survived reclamation")
	}
	requireRetired(t, s.opLockPath("sweep-corpse"))

	// A FINISHED sweeper — condemned rows outliving a deleted op
	// row (a cancelled ctx failing the row clears while the
	// deferred EndOp still ran) — binds nobody and the consult
	// clears its stale rows without any lock: a crashed or finished
	// sweeper must not wedge publication (REQ-store-gc-safe).
	h2 := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("88", 32)}
	if err := writeGCRow(t, dir, gcCondemnedPrefix+"oci\x00"+h2.Algorithm+"\x00"+h2.Hex, []byte("sweep-finished")); err != nil {
		t.Fatal(err)
	}
	if err := s.bk.RefPut(context.Background(), mustRef(t, "r.io/xx:done"), h2); err != nil {
		t.Fatalf("finished sweeper's condemned row refused publication: %v", err)
	}
	if gcRowExists(t, dir, gcCondemnedPrefix+"oci\x00"+h2.Algorithm+"\x00"+h2.Hex) {
		t.Fatal("finished sweeper's stale condemned row survived the consult")
	}
}

func writeGCRow(t testing.TB, storeDir, key string, val []byte) error {
	t.Helper()
	db, err := pando.Open(filepath.Join(storeDir, "bookkeeping", "db"), bkOptions())
	if err != nil {
		return err
	}
	defer db.Close()
	return db.Update(context.Background(), func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksGC)
		if err != nil {
			return err
		}
		return ks.Put([]byte(key), val)
	})
}

func gcRowExists(t testing.TB, storeDir, key string) bool {
	t.Helper()
	db, err := pando.Open(filepath.Join(storeDir, "bookkeeping", "db"), bkOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	exists := false
	_ = db.View(func(rtx *pando.Tx) error {
		ks, err := rtx.Tree(ksGC)
		if err != nil {
			return err
		}
		if _, ok, err := ks.Get([]byte(key)); err == nil && ok {
			exists = true
		}
		return nil
	})
	return exists
}

// TestPropertyCollectNeverEatsRooted is REQ-store-gc-safe's for-all
// witness: over random sequences of pull, remove, and collect (any
// grace, ignore included), every currently-rooted reference always
// serves offline — collection never takes what a root reaches,
// whatever the interleaving of transitions.
func TestPropertyCollectNeverEatsRooted(t *testing.T) {
	reg := newTestRegistry()
	tags := make([]string, 4)
	contents := make([]string, 4)
	for i := range tags {
		tags[i] = fmt.Sprintf("%s/gcprop/img%d:v1", testHost, i)
		contents[i] = fmt.Sprintf("gcprop-payload-%d", i)
		push(t, reg, tags[i], makeImage(t, newRawLayer(t, tarBytes(t, tfile("f", contents[i])))))
	}
	rapid.Check(t, func(rt *rapid.T) {
		dir := scratchDir(t)
		s, err := NewStore(Config{Path: dir, PullPolicy: PullIfNotPresent, Transport: reg})
		if err != nil {
			rt.Fatal(err)
		}
		defer s.Close()
		reader := newStoreAt(t, dir, PullNever, oci.Platform{}, cutTransport(t))
		defer reader.Close()

		rooted := map[int]bool{}
		nOps := rapid.IntRange(3, 10).Draw(rt, "ops")
		for op := 0; op < nOps; op++ {
			i := rapid.IntRange(0, 3).Draw(rt, "tag")
			switch rapid.IntRange(0, 2).Draw(rt, "kind") {
			case 0:
				if _, err := s.Image(context.Background(), tags[i], nil); err != nil {
					rt.Fatalf("pull %d: %v", i, err)
				}
				rooted[i] = true
			case 1:
				if err := s.RemoveRef(context.Background(), tags[i]); err != nil {
					rt.Fatalf("remove %d: %v", i, err)
				}
				delete(rooted, i)
			case 2:
				grace := rapid.SampledFrom([]time.Duration{-1, 0, time.Hour}).Draw(rt, "grace")
				if _, err := s.Collect(context.Background(), CollectOpts{Grace: grace}); err != nil {
					rt.Fatalf("collect: %v", err)
				}
			}
			// The invariant, after every operation: rooted content
			// serves offline — no heal-by-refetch can mask a wrong
			// deletion.
			for j := range rooted {
				img, err := reader.Image(context.Background(), tags[j], nil)
				if err != nil {
					rt.Fatalf("op %d: rooted tag %d lost: %v", op, j, err)
				}
				if got := string(readEntry(t, reader, img, "f")); got != contents[j] {
					rt.Fatalf("op %d: rooted tag %d content %q", op, j, got)
				}
			}
		}
	})
}

// TestPropertyTierKeyspacesDisjoint is REQ-store-ns's for-all
// witness under the bookkeeping layout: whatever the digest, a
// layer-index row and a content-CAS entry under the SAME key
// coexist byte-intact — the structural split holds over the whole
// keyspace, not just one collision fixture.
func TestPropertyTierKeyspacesDisjoint(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	hexRunes := rapid.RuneFrom([]rune("0123456789abcdef"))
	rapid.Check(t, func(rt *rapid.T) {
		h := oci.Digest{Algorithm: "sha256", Hex: rapid.StringOfN(hexRunes, 64, 64, -1).Draw(rt, "hex")}
		idxName := rapid.StringOfN(rapid.RuneFrom([]rune("abc\x00\xff/")), 1, 12, -1).Draw(rt, "name")
		blobBytes := rapid.SliceOfN(rapid.Byte(), 0, 64).Draw(rt, "blob")

		idx := layer.Layer{{Header: tar.Header{Name: idxName, Typeflag: tar.TypeReg}}}
		if err := s.bk.LayerIdxPut(context.Background(), h, idx); err != nil {
			rt.Fatal(err)
		}
		blobPath := s.cas.Path(h)
		if err := os.MkdirAll(filepath.Dir(blobPath), 0o755); err != nil {
			rt.Fatal(err)
		}
		if err := os.WriteFile(blobPath, blobBytes, 0o644); err != nil {
			rt.Fatal(err)
		}

		got, err := s.bk.LayerIdxGet(context.Background(), h)
		if err != nil || len(got) != 1 || got[0].Header.Name != idxName {
			rt.Fatalf("index under colliding key: %v %v", got, err)
		}
		b, err := os.ReadFile(blobPath)
		if err != nil || !bytes.Equal(b, blobBytes) {
			rt.Fatalf("blob under colliding key: %v", err)
		}
	})
}

// TestCollectHygieneDropsDeadSweeperCondemnedRows pins gcRowHygiene's
// condemned-row arm (REQ-store-gc-safe): a Collect pass drops
// condemned rows whose sweeper is dead (op row present, claim lock
// held by nobody) or gone (no op row), and KEEPS rows whose sweeper
// is live (held claim) — the fence a live sweep relies on. Without
// the drop, dead sweepers' condemned rows accumulate across passes;
// the judging consult ignores them independently, so this is the
// hygiene tier, not the safety tier.
func TestCollectHygieneDropsDeadSweeperCondemnedRows(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h1 := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("11", 32)}
	h2 := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("22", 32)}
	h3 := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("33", 32)}

	// Dead sweeper whose ROW survives into hygiene: a FOREIGN
	// (future-version) op row — reclaimDeadOps defers it wholesale,
	// so hygiene meets a present row with no held claim and must
	// judge it through the dead arm. (A native dead sweeper's row is
	// deleted by reclaimDeadOps earlier in the same pass, arriving
	// at hygiene as GONE — the dead arm's reachable case is exactly
	// the foreign corpse.)
	foreignRec := encodeOpRecord(OpRecord{Kind: "sweep", Owner: deadIdentity()})
	foreignRec[0] = opRecVersion + 1
	if err := writeRawOpRow(t, dir, "sweep-dead", foreignRec); err != nil {
		t.Fatal(err)
	}
	deadKey := gcCondemnedPrefix + "oci\x00" + h1.Algorithm + "\x00" + h1.Hex
	if err := writeGCRow(t, dir, deadKey, []byte("sweep-dead")); err != nil {
		t.Fatal(err)
	}
	// Gone sweeper: condemned row naming no op row at all.
	goneKey := gcCondemnedPrefix + "oci\x00" + h2.Algorithm + "\x00" + h2.Hex
	if err := writeGCRow(t, dir, goneKey, []byte("sweep-gone")); err != nil {
		t.Fatal(err)
	}
	// Live sweeper: op row with a HELD claim lock.
	if err := writeOpRow(t, dir, "sweep-live", OpRecord{Kind: "sweep", Owner: deadIdentity()}); err != nil {
		t.Fatal(err)
	}
	liveClaim, err := oslock.TryAcquire(s.opLockPath("sweep-live"))
	if err != nil {
		t.Fatal(err)
	}
	defer liveClaim.Close()
	liveKey := gcCondemnedPrefix + "oci\x00" + h3.Algorithm + "\x00" + h3.Hex
	if err := writeGCRow(t, dir, liveKey, []byte("sweep-live")); err != nil {
		t.Fatal(err)
	}

	if _, err := s.Collect(context.Background(), CollectOpts{Grace: -1}); err != nil {
		t.Fatal(err)
	}
	if gcRowExists(t, dir, deadKey) {
		t.Fatal("dead sweeper's condemned row survived hygiene")
	}
	if gcRowExists(t, dir, goneKey) {
		t.Fatal("gone sweeper's condemned row survived hygiene")
	}
	if !gcRowExists(t, dir, liveKey) {
		t.Fatal("live sweeper's condemned row dropped (fence lost)")
	}
}

// TestRemoveAllEmptiesEveryRoot pins REQ-api-remove's emptying: every
// refs row and every unserved local image severed in one pass, the
// image a live mount serves kept and reported, and severed once the
// mount is gone.
func TestRemoveAllEmptiesEveryRoot(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	ctx := context.Background()
	served := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("ee", 32)}
	idle := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("ef", 32)}
	for _, h := range []oci.Digest{served, idle} {
		if err := s.bk.LocalImagePut(ctx, h, 1); err != nil {
			t.Fatal(err)
		}
	}
	refs := []string{"r.io/xx:aa", "r.io/yy@sha256:" + strings.Repeat("ab", 32)}
	for _, r := range refs {
		ref, err := name.ParseReference(r)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.bk.RefPut(ctx, ref, idle); err != nil {
			t.Fatal(err)
		}
	}
	upClaim, err := s.ClaimUpper("up1")
	if err != nil {
		t.Fatal(err)
	}
	claim, err := s.RegisterMountRecordArbitrated(ctx, "served", served, "up1", "/m", upClaim)
	if err != nil {
		t.Fatal(err)
	}
	// A crashed mount — its row left, its claim released — serves
	// nothing: liveness is the claim's, never the row's.
	if dead, err := s.RegisterMountRecordArbitrated(ctx, "crashed", idle, "", "/c", nil); err != nil {
		t.Fatal(err)
	} else {
		dead.release()
	}
	kept, err := s.RemoveAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(kept) != 1 || kept[0] != served {
		t.Fatalf("kept = %v, want the served image alone", kept)
	}
	for _, r := range refs {
		ref, _ := name.ParseReference(r)
		if _, ok, err := s.bk.RefGet(ctx, ref); err != nil || ok {
			t.Fatalf("ref %s survived the emptying (%v, %v)", r, ok, err)
		}
	}
	if present, err := s.bk.LocalImagePresent(ctx, idle); err != nil || present {
		t.Fatalf("the unserved image survived the emptying (%v, %v)", present, err)
	}
	if present, err := s.bk.LocalImagePresent(ctx, served); err != nil || !present {
		t.Fatalf("the served image was severed under its live mount (%v, %v)", present, err)
	}
	if err := s.DeregisterMount(ctx, "served", claim); err != nil {
		t.Fatal(err)
	}
	// A named upper's base binding is the explicit act's to remove:
	// the emptying leaves the binding row, the root collection reads.
	if _, err := s.bk.UpperBind(ctx, "bound", served); err != nil {
		t.Fatal(err)
	}
	if kept, err := s.RemoveAll(ctx); err != nil || len(kept) != 0 {
		t.Fatalf("emptying after the mount's end: kept %v, %v", kept, err)
	}
	if present, err := s.bk.LocalImagePresent(ctx, served); err != nil || present {
		t.Fatalf("the once-served image survived the emptying (%v, %v)", present, err)
	}
	if base, err := s.bk.UpperBinding(ctx, "bound"); err != nil || base != served {
		t.Fatalf("the upper's base binding did not survive the emptying: %v, %v", base, err)
	}

	// A live mount row this version cannot read may serve any local
	// image: every one is kept and reported, the references severed;
	// dead, the row keeps nothing.
	if err := s.bk.LocalImagePut(ctx, idle, 1); err != nil {
		t.Fatal(err)
	}
	if err := s.bk.RefPut(ctx, mustRef(t, "r.io/xx:again"), idle); err != nil {
		t.Fatal(err)
	}
	foreign := append([]byte{mountRecVersion + 1}, encodeMountRecord(MountRecord{Owner: deadIdentity()})[1:]...)
	if err := writeRawMountRow(t, dir, "future", foreign); err != nil {
		t.Fatal(err)
	}
	holder, err := oslock.TryAcquire(s.mountLockPath("future"))
	if err != nil {
		t.Fatal(err)
	}
	kept, err = s.RemoveAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(kept) != 1 || kept[0] != idle {
		t.Fatalf("kept under a live unreadable row = %v, want every local image", kept)
	}
	if _, ok, err := s.bk.RefGet(ctx, mustRef(t, "r.io/xx:again")); err != nil || ok {
		t.Fatalf("a reference survived the emptying under a live unreadable row (%v, %v)", ok, err)
	}
	holder.Close()
	if kept, err := s.RemoveAll(ctx); err != nil || len(kept) != 0 {
		t.Fatalf("emptying past the dead unreadable row: kept %v, %v", kept, err)
	}
	if present, err := s.bk.LocalImagePresent(ctx, idle); err != nil || present {
		t.Fatalf("the image survived the emptying past the dead unreadable row (%v, %v)", present, err)
	}

	// A live hold's pin is reported among the kept, its reference
	// severed all the same; a dead hold — its row left, its claim
	// released — keeps nothing.
	heldImage := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("aa", 32)}
	if err := s.bk.RefPut(ctx, mustRef(t, "r.io/held:v1"), heldImage); err != nil {
		t.Fatal(err)
	}
	hold, err := s.BeginOp(ctx, opKindHold, []oci.Digest{heldImage}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if kept, err := s.RemoveAll(ctx); err != nil || len(kept) != 1 || kept[0] != heldImage {
		t.Fatalf("kept under a live hold = %v, %v, want the held image", kept, err)
	}
	if _, ok, err := s.bk.RefGet(ctx, mustRef(t, "r.io/held:v1")); err != nil || ok {
		t.Fatalf("the held image's reference survived the emptying (%v, %v)", ok, err)
	}
	hold.lock.Close() // the holder gone, its row left
	if kept, err := s.RemoveAll(ctx); err != nil || len(kept) != 0 {
		t.Fatalf("kept under a dead hold = %v, %v", kept, err)
	}

	// The kept list is one entry per digest, sorted: a local image a
	// live mount serves and a hold also pins appears once, beside a
	// second held digest that sorts before it.
	if err := s.bk.LocalImagePut(ctx, served, 1); err != nil {
		t.Fatal(err)
	}
	upClaim2, err := s.ClaimUpper("up2")
	if err != nil {
		t.Fatal(err)
	}
	claim2, err := s.RegisterMountRecordArbitrated(ctx, "served-again", served, "up2", "/m2", upClaim2)
	if err != nil {
		t.Fatal(err)
	}
	first := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("11", 32)}
	last := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("ff", 32)}
	holds := []*OpClaim{}
	for _, h := range []oci.Digest{served, last, first} {
		c, err := s.BeginOp(ctx, opKindHold, []oci.Digest{h}, nil)
		if err != nil {
			t.Fatal(err)
		}
		holds = append(holds, c)
	}
	kept, err = s.RemoveAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(kept) != 3 || kept[0] != first || kept[1] != served || kept[2] != last {
		t.Fatalf("kept = %v, want [%s %s %s]: one entry per digest, sorted", kept, first, served, last)
	}
	for _, c := range holds {
		if err := s.EndOp(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.DeregisterMount(ctx, "served-again", claim2); err != nil {
		t.Fatal(err)
	}
}

// TestCondemnedExportNeverHalfServed pins REQ-store-gc-collect's
// crash rule for the export cache: a condemned export is renamed to
// an unowned temporary before its removal, so a sweeper dying
// mid-removal leaves the final path absent — never a partial tree
// Export's fast path would serve whole — and debris the next sweep
// collects.
func TestCondemnedExportNeverHalfServed(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("cc", 32)}
	final := filepath.Join(dir, "exports", h.Algorithm, h.Hex)
	for _, f := range []string{"a", "b", "c"} {
		if err := os.MkdirAll(final, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(final, f), []byte(f), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// The sweeper dies after removing one file of the renamed tree.
	orig := removeTree
	defer func() { removeTree = orig }()
	removeTree = func(p string) error {
		if err := os.Remove(filepath.Join(p, "a")); err != nil {
			return err
		}
		return errors.New("the sweeper died")
	}
	res, err := s.Collect(context.Background(), CollectOpts{Grace: -1})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Deferred) != 1 || res.Deferred[0] != "export\x00"+final {
		t.Fatalf("the failed removal was not deferred: %+v", res)
	}
	removeTree = orig
	if _, err := os.Stat(final); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a partial tree stands at the final path: %v", err)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "exports", h.Algorithm))
	if err != nil || len(entries) != 1 || !strings.HasPrefix(entries[0].Name(), ".export-") {
		t.Fatalf("the exports tier after the crash: %v, %v; want the renamed temporary alone", entries, err)
	}
	if _, err := s.Collect(context.Background(), CollectOpts{Grace: -1}); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(filepath.Join(dir, "exports", h.Algorithm)); err != nil || len(entries) != 0 {
		t.Fatalf("the debris survived the next sweep: %v, %v", entries, err)
	}
}

// TestHoldBetweenMarkAndCondemnKeepsTheExport pins REQ-api-hold's
// export clause against the sweep's window: a hold taken after the
// mark found the image unreachable, and the export served from the
// cache under it, survive the condemnation — the re-mark under the
// write grant judges the export by its digest, rooted again.
func TestHoldBetweenMarkAndCondemnKeepsTheExport(t *testing.T) {
	reg := newTestRegistry()
	ref := testHost + "/gc/heldexport:v1"
	push(t, reg, ref, makeImage(t, newRawLayer(t, tarBytes(t, tfile("f", "held")))))
	s, _ := newTestStore(t, PullIfNotPresent, reg)
	ctx := context.Background()
	img, err := s.Image(ctx, ref, nil)
	if err != nil {
		t.Fatal(err)
	}
	final, err := s.Export(ctx, img)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveRef(ctx, ref); err != nil {
		t.Fatal(err)
	}
	var hold *OpClaim
	var served string
	var hookErr error
	fired := false
	condemnHook = func() {
		if fired {
			return
		}
		fired = true
		// Between the mark and the condemnation: the consumer holds,
		// then exports from the cache.
		hold, hookErr = s.Hold(ctx, img.Hash())
		if hookErr != nil {
			return
		}
		served, hookErr = s.Export(ctx, img)
	}
	defer func() { condemnHook = nil }()
	res, err := s.Collect(ctx, CollectOpts{Grace: -1})
	if err != nil {
		t.Fatal(err)
	}
	if hookErr != nil {
		t.Fatalf("the hold or the export in the window: %v", hookErr)
	}
	if served != final {
		t.Fatalf("the export in the window = %s, want the cached %s", served, final)
	}
	if _, err := os.Stat(final); err != nil {
		t.Fatalf("the export held in the window was condemned: %v (collected %v)", err, res.CollectedPaths)
	}
	if err := s.EndOp(ctx, hold); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Collect(ctx, CollectOpts{Grace: -1}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(final); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the export survived the hold's release: %v", err)
	}
}

// TestCondemnedExportGoneBeforeRemoval pins the report's honesty: a
// cached export gone by the time its removal runs (deleted by hand
// between the mark and the condemnation) fails nothing and is not
// reported removed.
func TestCondemnedExportGoneBeforeRemoval(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("dc", 32)}
	final := filepath.Join(dir, "exports", h.Algorithm, h.Hex)
	if err := os.MkdirAll(final, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(final, "f"), []byte("f"), 0o644); err != nil {
		t.Fatal(err)
	}
	condemnHook = func() { _ = os.RemoveAll(final) }
	defer func() { condemnHook = nil }()
	res, err := s.Collect(context.Background(), CollectOpts{Grace: -1})
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(res.CollectedPaths, final) || len(res.Deferred) != 0 {
		t.Fatalf("an export gone before its removal was reported: %+v", res)
	}
}

// TestCollectPostSweepGCRowAccounting pins post-condemnation row
// accounting in Collect: succeeded layeridx and disk items clear both
// their condemned and first-seen rows (and remove the layeridx row),
// whereas a failed disk deletion reports in Deferred, clears its
// condemned row, and preserves its first-seen row for the next pass.
func TestCollectPostSweepGCRowAccounting(t *testing.T) {
	reg := newTestRegistry()
	l := newRawLayer(t, tarBytes(t, tfile("hello", "world-payload")))
	rawLD, err := l.Digest()
	if err != nil {
		t.Fatal(err)
	}
	ld := oci.FromV1Hash(rawLD)
	refStr := testHost + "/gc/accounting:v1"
	push(t, reg, refStr, makeImage(t, l))

	s, dir := newTestStore(t, PullIfNotPresent, reg)
	ctx := context.Background()
	img, err := s.Image(ctx, refStr, nil)
	if err != nil {
		t.Fatal(err)
	}
	view, err := img.Unify()
	if err != nil {
		t.Fatal(err)
	}
	entry, ok := view.Lookup("hello")
	if !ok {
		t.Fatal("missing hello entry in unified view")
	}
	expPath, err := s.Export(ctx, img)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveRef(ctx, refStr); err != nil {
		t.Fatal(err)
	}

	// Plant an orphan layeridx-only row (with no oci/ blob) so
	// CollectedBlobs accounting on layerIdxItems is pinned independently
	// of oci-tier blob deletion.
	onlyIdxHash := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("ef", 32)}
	if err := s.bk.LayerIdxPut(ctx, onlyIdxHash, layer.Layer{{Header: tar.Header{Name: "idx-only", Typeflag: tar.TypeReg}}}); err != nil {
		t.Fatal(err)
	}

	// First pass under a positive grace records seen\x00 rows without collecting.
	if _, err := s.Collect(ctx, CollectOpts{Grace: time.Hour}); err != nil {
		t.Fatal(err)
	}
	layerItemKey := (gcItem{tier: "layeridx", digest: ld}).key()
	onlyIdxItemKey := (gcItem{tier: "layeridx", digest: onlyIdxHash}).key()
	casItemKey := (gcItem{tier: "cas", digest: entry.Digest}).key()
	exportItemKey := (gcItem{tier: "export", path: expPath, digest: img.Hash()}).key()
	for _, k := range []string{layerItemKey, onlyIdxItemKey, casItemKey, exportItemKey} {
		if !gcRowExists(t, dir, gcFirstSeenPrefix+k) {
			t.Fatalf("missing first-seen row before sweep for %q", k)
		}
	}

	origRemoveTree := removeTree
	removeTree = func(string) error { return errors.New("injected export rm failure") }
	defer func() { removeTree = origRemoveTree }()

	res, err := s.Collect(ctx, CollectOpts{Grace: -1})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(res.Deferred, exportItemKey) {
		t.Fatalf("Deferred = %v, want %q", res.Deferred, exportItemKey)
	}
	for _, h := range []oci.Digest{ld, onlyIdxHash, entry.Digest} {
		if !slices.Contains(res.CollectedBlobs, h) {
			t.Fatalf("CollectedBlobs = %v, missing %s", res.CollectedBlobs, h)
		}
	}
	for _, d := range []oci.Digest{ld, onlyIdxHash} {
		if _, err := s.bk.LayerIdxGet(ctx, d); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("layeridx row %s survived Collect: %v", d, err)
		}
	}
	for _, k := range []string{layerItemKey, onlyIdxItemKey, casItemKey} {
		if gcRowExists(t, dir, gcCondemnedPrefix+k) {
			t.Fatalf("condemned row survived succeeded Collect for %q", k)
		}
		if gcRowExists(t, dir, gcFirstSeenPrefix+k) {
			t.Fatalf("first-seen row survived succeeded Collect for %q", k)
		}
	}
	if gcRowExists(t, dir, gcCondemnedPrefix+exportItemKey) {
		t.Fatalf("condemned row survived failed Collect for %q", exportItemKey)
	}
	if !gcRowExists(t, dir, gcFirstSeenPrefix+exportItemKey) {
		t.Fatalf("first-seen row dropped on failed Collect for %q", exportItemKey)
	}
}

// TestCondemnSeesSameBatchOpTemps pins REQ-store-gc-safe under pando
// group commit: when an earlier closure in the same write batch records
// a live ops row owning a temporary path, condemn's re-check reads tx
// directly (not the pre-batch committed disk state) and keeps the path.
func TestCondemnSeesSameBatchOpTemps(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })

	ctx := context.Background()
	sweepOp, err := s.BeginOp(ctx, opKindSweep, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.EndOp(ctx, sweepOp)

	tmp := filepath.Join(dir, "exports", "sha256", ".export-same-batch")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatal(err)
	}
	opID := "export-same-batch"
	opLock, err := oslock.TryAcquire(s.opLockPath(opID))
	if err != nil {
		t.Fatal(err)
	}
	defer opLock.Retire()

	// Hold the committer in batch 1 while queueing (a) the ops-row
	// registration and (b) condemn in arrival order so pando's
	// committer drains both into batch 2.
	inBlocker := make(chan struct{})
	releaseBlocker := make(chan struct{})
	blockerDone := make(chan error, 1)
	go func() {
		blockerDone <- s.bk.db.Update(context.Background(), func(*pando.Tx) error {
			close(inBlocker)
			<-releaseBlocker
			return nil
		})
	}()
	<-inBlocker
	// WriteBacklog counts both the applying blocker (1) and queued items,
	// so wait for baseBacklog+1 before launching condemn and baseBacklog+2
	// before releasing the blocker.
	baseBacklog := s.bk.db.Stats().WriteBacklog
	baseBatches := s.bk.db.Stats().Batches

	opDone := make(chan error, 1)
	go func() {
		opDone <- s.bk.db.Update(ctx, func(tx *pando.Tx) error {
			ks, err := tx.Tree(ksOps)
			if err != nil {
				return err
			}
			return ks.Put([]byte(opID), encodeOpRecord(OpRecord{
				Kind:  opKindExport,
				Owner: selfIdentity(),
				Temps: []string{tmp},
			}))
		})
	}()
	for s.bk.db.Stats().WriteBacklog < baseBacklog+1 {
		time.Sleep(time.Millisecond)
	}

	type condemnOut struct {
		condemned []gcItem
		deferred  []string
		err       error
	}
	condDone := make(chan condemnOut, 1)
	go func() {
		c, d, _, cerr := s.condemn(ctx, sweepOp.ID, []gcItem{{tier: "path", path: tmp}})
		condDone <- condemnOut{c, d, cerr}
	}()
	for s.bk.db.Stats().WriteBacklog < baseBacklog+2 {
		time.Sleep(time.Millisecond)
	}

	close(releaseBlocker)
	if err := <-blockerDone; err != nil {
		t.Fatal(err)
	}
	if err := <-opDone; err != nil {
		t.Fatal(err)
	}
	out := <-condDone
	if out.err != nil {
		t.Fatal(out.err)
	}
	if got := s.bk.db.Stats().Batches - baseBatches; got != 1 {
		t.Fatalf("Batches delta = %d, want 1 (grouped op+condemn batch; 2 means separate batches)", got)
	}
	if len(out.condemned) != 0 || len(out.deferred) != 0 {
		t.Fatalf("condemn missed same-batch live op temporary: condemned=%v deferred=%v", out.condemned, out.deferred)
	}
}

// TestDeferredForeignDeadMountStateSurvivesCollect pins
// REQ-store-mount-registry on foreign-version mounts rows: when
// ReclaimDeadMounts defers on a dead foreign-version row (leaving row
// and lock file intact), unreachableItems must still recognize the row
// as present rather than mistaking decode's os.ErrNotExist for rowless
// scaffolding and deleting mounts/<id> unheld.
func TestDeferredForeignDeadMountStateSurvivesCollect(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })

	const id = "foreign-deferred-mount"
	stateDir := filepath.Join(dir, "mounts", id)
	if err := os.MkdirAll(filepath.Join(stateDir, "mnt"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Plant a foreign-version mounts row with an unheld lock file.
	l, err := oslock.TryAcquire(s.mountLockPath(id))
	if err != nil {
		t.Fatal(err)
	}
	l.Close()
	raw := encodeMountRecord(MountRecord{
		Owner:      deadIdentity(),
		Image:      oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("12", 32)},
		Mountpoint: filepath.Join(stateDir, "mnt"),
	})
	raw[0] = mountRecVersion + 1
	if err := s.bk.db.Update(context.Background(), func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksMounts)
		if err != nil {
			return err
		}
		return ks.Put([]byte(id), raw)
	}); err != nil {
		t.Fatal(err)
	}

	origRemoveMountState := removeMountState
	removeMountState = func(string) error { return errors.New("busy mountpoint") }
	defer func() { removeMountState = origRemoveMountState }()

	res, err := s.Collect(context.Background(), CollectOpts{Grace: -1})
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(res.CollectedPaths, stateDir) {
		t.Fatalf("deferred foreign mount state collected unheld: %+v", res)
	}
	if _, err := os.Stat(filepath.Join(stateDir, "mnt")); err != nil {
		t.Fatalf("deferred foreign mount state removed unheld: %v", err)
	}
}

// TestCondemnDropsMountPathWhenRowAppearsBetweenMarkAndCondemn pins
// predicate symmetry between unreachableItems and condemn's
// pathReclaimed: if a mount registers and crashes between enumeration
// and condemnation (so locks/mount-<id> is unheld again while
// ksMounts[id] now exists), condemn must skip mounts/<id> rather than
// removing it unheld without detachStaleMount.
func TestCondemnDropsMountPathWhenRowAppearsBetweenMarkAndCondemn(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })

	const id = "registered-then-crashed"
	stateDir := filepath.Join(dir, "mounts", id)
	if err := os.MkdirAll(filepath.Join(stateDir, "mnt"), 0o755); err != nil {
		t.Fatal(err)
	}

	condemnHook = func() {
		// Between unreachableItems and condemn, a mount registers id
		// and then crashes (releasing its claim lock while leaving
		// its mounts row in place).
		if err := s.bk.MountPut(context.Background(), id, MountRecord{
			Owner:      deadIdentity(),
			Image:      oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("34", 32)},
			Mountpoint: filepath.Join(stateDir, "mnt"),
		}); err != nil {
			t.Errorf("plant mounts row in condemnHook: %v", err)
		}
	}
	defer func() { condemnHook = nil }()

	res, err := s.Collect(context.Background(), CollectOpts{Grace: -1})
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(res.CollectedPaths, stateDir) {
		t.Fatalf("condemn swept mounts/%s unheld after row appeared: %+v", id, res)
	}
	if _, err := os.Stat(filepath.Join(stateDir, "mnt")); err != nil {
		t.Fatalf("mounts/%s/mnt removed unheld without ReclaimDeadMounts: %v", id, err)
	}
}

func TestCollectCondemnForeignRowAndExportGCTempOwnership(t *testing.T) {
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })

	// Plant a collectible orphan so Collect reaches condemn.
	orphan := filepath.Join(dir, "exports", "sha256", ".export-orphan-due")
	if err := os.MkdirAll(orphan, 0o755); err != nil {
		t.Fatal(err)
	}

	// Hold a foreign-version mount lock and inject its foreign row during
	// condemnHook (between rootSet and condemn) so condemn observes it.
	foreignLock, err := oslock.TryAcquire(s.mountLockPath("mid-foreign"))
	if err != nil {
		t.Fatal(err)
	}
	defer foreignLock.Retire()

	defer func() { condemnHook = nil }()
	condemnHook = func() {
		foreignVal := append([]byte{mountRecVersion + 1}, encodeMountRecord(MountRecord{})[1:]...)
		if err := s.bk.db.Update(context.Background(), func(tx *pando.Tx) error {
			ks, err := tx.Tree(ksMounts)
			if err != nil {
				return err
			}
			return ks.Put([]byte("mid-foreign"), foreignVal)
		}); err != nil {
			t.Errorf("plant foreign row in condemnHook: %v", err)
		}
	}
	res, err := s.Collect(context.Background(), CollectOpts{Grace: -1})
	condemnHook = nil
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(res.ForeignVersionRows, "mid-foreign") {
		t.Fatalf("ForeignVersionRows = %v, want mid-foreign reported when foreign row appears before condemn", res.ForeignVersionRows)
	}
	if _, err := os.Stat(orphan); err != nil {
		t.Fatalf("orphan collected despite mid-collect foreign row: %v", err)
	}

	// Clean up foreign row so DebrisSweep checks run cleanly.
	if err := s.DeleteMountRecord(context.Background(), "mid-foreign"); err != nil {
		t.Fatal(err)
	}

	// A .export-gc-<sweepOpID>.<uuid> temp belonging to a live sweep op must
	// not be touched by a concurrent DebrisSweep, and must be swept once the
	// op ends.
	liveSweep, err := s.BeginOp(context.Background(), opKindSweep, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	liveTemp := filepath.Join(dir, "exports", "sha256", ".export-gc-"+liveSweep.ID+".live")
	if err := os.MkdirAll(liveTemp, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DebrisSweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(liveTemp); err != nil {
		t.Fatalf("DebrisSweep removed active sweeper temp %s: %v", liveTemp, err)
	}
	if err := s.EndOp(context.Background(), liveSweep); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DebrisSweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(liveTemp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("DebrisSweep left crashed sweeper temp %s behind: %v", liveTemp, err)
	}
	// Probing the retired sweep op must not recreate locks/op-<liveSweep.ID>.
	requireRetired(t, s.opLockPath(liveSweep.ID))
}

const errInjectedRemoveFailure Error = "injected temp removal failure"

func writeTestOCILayoutArchive(t *testing.T, dstPath string) oci.Digest {
	t.Helper()
	reg := newTestRegistry()
	ref := testHost + "/gc/loadarchive:v1"
	push(t, reg, ref, imageWithPlatform(t, hostPlatform(), newRawLayer(t, tarBytes(t, tfile("bin/app", "archive-payload")))))
	srcStore, _ := newTestStore(t, PullIfNotPresent, reg)
	img, err := srcStore.Image(context.Background(), ref, nil)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(dstPath)
	if err != nil {
		t.Fatal(err)
	}
	id, err := srcStore.Archive(context.Background(), img, f, OCILayout)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestLoadAndExportOpTempTeardownAndScopedStaging(t *testing.T) {
	ctx := context.Background()
	archivePath := filepath.Join(scratchDir(t), "image-oci.tar")
	wantChild := writeTestOCILayoutArchive(t, archivePath)

	// 1. Scoped archive staging: tmpRoot, .load-<uuid>, and the load ops
	// row are closed and retired BEFORE LoadIndex acquires the ingest lease.
	stagedDir := scratchDir(t)
	stagedStore, err := NewStore(Config{Path: stagedDir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stagedStore.Close() })

	heldLease, err := stagedStore.AcquireIngestLease(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stagedStore.ReleaseIngestLease(ctx, heldLease) }()

	origRemoveOpTemp := removeOpTemp
	defer func() { removeOpTemp = origRemoveOpTemp }()

	removedWhileLeaseHeld := make(chan struct{})
	removeOpTemp = func(p string) error {
		err := origRemoveOpTemp(p)
		if strings.HasPrefix(filepath.Base(p), ".load-") {
			close(removedWhileLeaseHeld)
		}
		return err
	}

	type loadResult struct {
		top   oci.Digest
		plats []oci.Platform
		err   error
	}
	loadDone := make(chan loadResult, 1)
	go func() {
		top, plats, lerr := stagedStore.Load(ctx, archivePath)
		loadDone <- loadResult{top: top, plats: plats, err: lerr}
	}()

	select {
	case <-removedWhileLeaseHeld:
	case res := <-loadDone:
		t.Fatalf("Load returned while ingest lease was held: %+v", res)
	case <-time.After(5 * time.Second):
		t.Fatal("Load did not tear down archive staging before waiting on ingest lease")
	}
	ociEntries, err := os.ReadDir(stagedStore.ociDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ociEntries {
		if strings.HasPrefix(e.Name(), ".load-") {
			t.Fatalf("staging directory %s still present while waiting on ingest lease", e.Name())
		}
	}
	removeOpTemp = origRemoveOpTemp
	if err := stagedStore.ReleaseIngestLease(ctx, heldLease); err != nil {
		t.Fatal(err)
	}
	heldLease = nil
	res := <-loadDone
	if res.err != nil {
		t.Fatalf("Load failed after lease release: %v", res.err)
	}
	if len(opsRows(t, stagedDir)) != 0 {
		t.Fatalf("ops rows leaked after Load: %+v", opsRows(t, stagedDir))
	}

	// 2. Fallible-first teardown on Store.Load: when removeOpTemp fails,
	// Load succeeds, .load-<uuid> remains on disk, and the ksOps row
	// (recording Temps=[tmpDir]) and lock file survive with the lock
	// released so reclaimDeadOps / DebrisSweep reclaims all three once
	// removal works again.
	deferDir := scratchDir(t)
	deferStore, err := NewStore(Config{Path: deferDir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { deferStore.Close() })

	removeOpTemp = func(string) error { return errInjectedRemoveFailure }
	topDigest, plats, err := deferStore.Load(ctx, archivePath)
	if err != nil {
		t.Fatalf("Load failed when post-verify temp removal failed: %v", err)
	}
	if len(plats) != 1 {
		t.Fatalf("Load platforms = %+v, want 1 platform", plats)
	}
	loadedImg, err := deferStore.Image(ctx, "ocifs.local/loaded@"+topDigest.String(), nil)
	if err != nil {
		t.Fatalf("loaded image not servable offline: %v", err)
	}
	if loadedImg.Hash() != wantChild {
		t.Fatalf("loaded child digest = %s, want %s", loadedImg.Hash(), wantChild)
	}

	var loadTmpDir string
	ociEntries, err = os.ReadDir(deferStore.ociDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ociEntries {
		if strings.HasPrefix(e.Name(), ".load-") {
			loadTmpDir = filepath.Join(deferStore.ociDir, e.Name())
		}
	}
	if loadTmpDir == "" {
		t.Fatal("expected surviving .load-<uuid> directory when removeOpTemp failed")
	}

	rows := opsRows(t, deferDir)
	if len(rows) != 1 {
		t.Fatalf("ops rows after failed temp removal = %+v, want 1 surviving load row", rows)
	}
	var loadOpID string
	var loadOpRec OpRecord
	for id, rec := range rows {
		loadOpID = id
		loadOpRec = rec
	}
	if loadOpRec.Kind != opKindLoad {
		t.Fatalf("surviving op kind = %q, want %q", loadOpRec.Kind, opKindLoad)
	}
	if !slices.Equal(loadOpRec.Temps, []string{loadTmpDir}) {
		t.Fatalf("surviving op Temps = %v, want [%s]", loadOpRec.Temps, loadTmpDir)
	}
	if _, err := os.Stat(deferStore.opLockPath(loadOpID)); err != nil {
		t.Fatalf("surviving op lock file missing: %v", err)
	}
	if deferStore.opClaimHeld(loadOpID) {
		t.Fatalf("op claim %s still held after deferred teardown", loadOpID)
	}

	// While removeOpTemp continues to fail, DebrisSweep also defers without
	// losing the row or lock file.
	if _, err := deferStore.DebrisSweep(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := opsRows(t, deferDir)[loadOpID]; !ok {
		t.Fatal("DebrisSweep dropped load ops row while removeOpTemp still failed")
	}
	if _, err := os.Stat(loadTmpDir); err != nil {
		t.Fatalf("loadTmpDir missing while removeOpTemp still failed: %v", err)
	}

	// Restore removeOpTemp: reclaimDeadOps deletes tmpDir solely via the
	// recorded ksOps row's Temps slice, deletes the ksOps row, and retires
	// the lock file.
	removeOpTemp = origRemoveOpTemp
	var reclaimRes GCResult
	if err := deferStore.reclaimDeadOps(ctx, &reclaimRes); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(reclaimRes.CollectedPaths, loadTmpDir) {
		t.Fatalf("reclaimDeadOps CollectedPaths = %v, want %s", reclaimRes.CollectedPaths, loadTmpDir)
	}
	if _, err := os.Stat(loadTmpDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("loadTmpDir survived reclaimDeadOps: %v", err)
	}
	if len(opsRows(t, deferDir)) != 0 {
		t.Fatalf("ops rows survived reclaimDeadOps: %+v", opsRows(t, deferDir))
	}
	requireRetired(t, deferStore.opLockPath(loadOpID))

	// 3. ExportVerified with a dirtied cached export preserves its ksOps
	// row and lock file when removing the condemned sibling fails, and
	// reclaimDeadOps cleans it up on retry.
	cachedFinal, err := deferStore.ExportVerified(ctx, loadedImg)
	if err != nil {
		t.Fatalf("initial ExportVerified failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cachedFinal, "tampered"), []byte("dirty"), 0o644); err != nil {
		t.Fatal(err)
	}
	removeOpTemp = func(p string) error {
		if strings.HasPrefix(filepath.Base(p), ".export-condemned-") {
			return errInjectedRemoveFailure
		}
		return origRemoveOpTemp(p)
	}
	healedFinal, err := deferStore.ExportVerified(ctx, loadedImg)
	if err != nil || healedFinal != cachedFinal {
		t.Fatalf("healed ExportVerified = (%q, %v), want %q", healedFinal, err, cachedFinal)
	}
	var condemnedPath string
	evRows := opsRows(t, deferDir)
	if len(evRows) != 1 {
		t.Fatalf("ops rows after failed condemned removal = %+v, want 1 row", evRows)
	}
	var evOpID string
	for id, rec := range evRows {
		evOpID = id
		if len(rec.Temps) != 2 {
			t.Fatalf("ExportVerified Temps = %v, want [tmp condemned]", rec.Temps)
		}
		condemnedPath = rec.Temps[1]
	}
	if _, err := os.Stat(condemnedPath); err != nil {
		t.Fatalf("condemned directory missing before retry: %v", err)
	}
	if deferStore.opClaimHeld(evOpID) {
		t.Fatalf("ExportVerified op claim %s still held after deferred teardown", evOpID)
	}
	removeOpTemp = origRemoveOpTemp
	var evReclaimRes GCResult
	if err := deferStore.reclaimDeadOps(ctx, &evReclaimRes); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(evReclaimRes.CollectedPaths, condemnedPath) {
		t.Fatalf("reclaimDeadOps CollectedPaths = %v, want %s", evReclaimRes.CollectedPaths, condemnedPath)
	}
	if _, err := os.Stat(condemnedPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("condemnedPath survived reclaimDeadOps: %v", err)
	}
	requireRetired(t, deferStore.opLockPath(evOpID))

	// 4. Caller-target ExportTo also preserves its ksOps row and lock file
	// when removeOpTemp fails on a failed export's external temporary so
	// DebrisSweep reclaims the out-of-store directory later.
	view, err := loadedImg.Unify()
	if err != nil {
		t.Fatal(err)
	}
	entry, ok := view.Lookup("bin/app")
	if !ok {
		t.Fatal("missing bin/app in loaded view")
	}
	if err := os.Remove(deferStore.BlobPath(entry.Digest)); err != nil {
		t.Fatal(err)
	}
	callerParent := scratchDir(t)
	callerTarget := filepath.Join(callerParent, "rootfs")

	removeOpTemp = func(string) error { return errInjectedRemoveFailure }
	if err := deferStore.ExportTo(ctx, view, callerTarget, loadedImg.Hash()); err == nil {
		t.Fatal("expected ExportTo with missing CAS blob to fail")
	}
	var callerTmp string
	parentEntries, err := os.ReadDir(callerParent)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range parentEntries {
		if strings.HasPrefix(e.Name(), ".export-") {
			callerTmp = filepath.Join(callerParent, e.Name())
		}
	}
	if callerTmp == "" {
		t.Fatal("expected surviving caller-side .export-<uuid> temporary")
	}
	expRows := opsRows(t, deferDir)
	if len(expRows) != 1 {
		t.Fatalf("ops rows after failed ExportTo temp removal = %+v, want 1 row", expRows)
	}
	var expOpID string
	for id, rec := range expRows {
		expOpID = id
		if !slices.Equal(rec.Temps, []string{callerTmp}) {
			t.Fatalf("ExportTo surviving Temps = %v, want [%s]", rec.Temps, callerTmp)
		}
	}
	if deferStore.opClaimHeld(expOpID) {
		t.Fatalf("export op claim %s still held after deferred teardown", expOpID)
	}

	removeOpTemp = origRemoveOpTemp
	sweepRes, err := deferStore.DebrisSweep(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(sweepRes.CollectedPaths, callerTmp) {
		t.Fatalf("DebrisSweep CollectedPaths = %v, want %s", sweepRes.CollectedPaths, callerTmp)
	}
	if _, err := os.Stat(callerTmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("callerTmp survived DebrisSweep: %v", err)
	}
	if len(opsRows(t, deferDir)) != 0 {
		t.Fatalf("ops rows survived DebrisSweep: %+v", opsRows(t, deferDir))
	}
	requireRetired(t, deferStore.opLockPath(expOpID))
}

func TestLoadOpTempAndForeignOpSweepProtection(t *testing.T) {
	ctx := context.Background()
	dir := scratchDir(t)
	s, err := NewStore(Config{Path: dir, PullPolicy: PullNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })

	// Paired negative control: atomicfile write temporaries in oci/
	// (.tmp-*) must never be touched by unownedOpTempPaths in DebrisSweep
	// or Collect.
	atomicTmp := filepath.Join(s.ociDir, ".tmp-keep")
	if err := os.WriteFile(atomicTmp, []byte(`{"schemaVersion":2}`), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Live opKindLoad row protects oci/.load-<uuid> from concurrent
	// DebrisSweep and Collect.
	liveLoadTmp := filepath.Join(s.ociDir, ".load-live-op")
	if err := os.MkdirAll(liveLoadTmp, 0o755); err != nil {
		t.Fatal(err)
	}
	liveClaim, err := s.BeginOp(ctx, opKindLoad, nil, []string{liveLoadTmp})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.DebrisSweep(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(liveLoadTmp); err != nil {
		t.Fatalf("DebrisSweep removed live load op temporary: %v", err)
	}
	if _, err := s.Collect(ctx, CollectOpts{Grace: -1}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(liveLoadTmp); err != nil {
		t.Fatalf("Collect removed live load op temporary: %v", err)
	}
	if _, err := os.Stat(atomicTmp); err != nil {
		t.Fatalf("oci/.tmp-keep removed during live load sweep: %v", err)
	}

	// Retiring the op directly via EndOp leaves liveLoadTmp unowned on
	// disk: DebrisSweep and Collect must both sweep unowned oci/.load-*.
	if err := s.EndOp(ctx, liveClaim); err != nil {
		t.Fatal(err)
	}
	dRes, err := s.DebrisSweep(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(dRes.CollectedPaths, liveLoadTmp) {
		t.Fatalf("DebrisSweep CollectedPaths = %v, missing unowned %s", dRes.CollectedPaths, liveLoadTmp)
	}
	if _, err := os.Stat(liveLoadTmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unowned oci/.load-* survived DebrisSweep: %v", err)
	}

	unownedCollectLoad := filepath.Join(s.ociDir, ".load-unowned-collect")
	if err := os.MkdirAll(unownedCollectLoad, 0o755); err != nil {
		t.Fatal(err)
	}
	cRes, err := s.Collect(ctx, CollectOpts{Grace: -1})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(cRes.CollectedPaths, unownedCollectLoad) {
		t.Fatalf("Collect CollectedPaths = %v, missing unowned %s", cRes.CollectedPaths, unownedCollectLoad)
	}
	if _, err := os.Stat(unownedCollectLoad); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unowned oci/.load-* survived Collect: %v", err)
	}
	if _, err := os.Stat(atomicTmp); err != nil {
		t.Fatalf("oci/.tmp-keep removed by unowned load sweep: %v", err)
	}

	// 2. A LIVE foreign-version ops row conservatively protects both
	// exports/<algo>/.export-* and oci/.load-* from DebrisSweep (and halts
	// Collect), whereas once that foreign ops row dies its row and lock
	// file defer while in-store .export-* and .load-* temporaries fall to
	// the orphan sweep in both DebrisSweep and Collect.
	const foreignID = "foreign-live-then-dead"
	foreignRaw := encodeOpRecord(OpRecord{Kind: opKindLoad, Owner: deadIdentity()})
	foreignRaw[0] = opRecVersion + 1
	if err := writeRawOpRow(t, dir, foreignID, foreignRaw); err != nil {
		t.Fatal(err)
	}
	foreignHolder, err := oslock.TryAcquire(s.opLockPath(foreignID))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if foreignHolder != nil {
			foreignHolder.Close()
		}
	}()

	foreignExportTmp := filepath.Join(dir, "exports", "sha256", ".export-foreign")
	foreignLoadTmp := filepath.Join(s.ociDir, ".load-foreign")
	for _, p := range []string{foreignExportTmp, foreignLoadTmp} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := s.DebrisSweep(ctx); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{foreignExportTmp, foreignLoadTmp, atomicTmp} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("DebrisSweep removed %s while foreign ops row was live: %v", p, err)
		}
	}
	cLiveRes, err := s.Collect(ctx, CollectOpts{Grace: -1})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(cLiveRes.ForeignVersionRows, foreignID) {
		t.Fatalf("Collect ForeignVersionRows = %v, want %s", cLiveRes.ForeignVersionRows, foreignID)
	}
	for _, p := range []string{foreignExportTmp, foreignLoadTmp, atomicTmp} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("Collect removed %s while foreign ops row was live: %v", p, err)
		}
	}

	// Foreign op dies: lock released, row and lock file persist (deferred),
	// while in-store .export-* and .load-* temporaries are swept by both
	// DebrisSweep and Collect, leaving oci/.tmp-keep intact.
	if err := foreignHolder.Close(); err != nil {
		t.Fatal(err)
	}
	foreignHolder = nil

	dDeadRes, err := s.DebrisSweep(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{foreignExportTmp, foreignLoadTmp} {
		if !slices.Contains(dDeadRes.CollectedPaths, p) {
			t.Fatalf("DebrisSweep CollectedPaths = %v, missing %s after foreign op died", dDeadRes.CollectedPaths, p)
		}
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s survived DebrisSweep after foreign op died: %v", p, err)
		}
	}
	if _, ok := opsRowsRaw(t, dir)[foreignID]; !ok {
		t.Fatal("dead foreign ops row reclaimed instead of deferred")
	}
	if _, err := os.Stat(s.opLockPath(foreignID)); err != nil {
		t.Fatalf("dead foreign ops lock file removed: %v", err)
	}
	if _, err := os.Stat(atomicTmp); err != nil {
		t.Fatalf("oci/.tmp-keep removed by DebrisSweep: %v", err)
	}

	deadForeignExport2 := filepath.Join(dir, "exports", "sha256", ".export-foreign-collect")
	deadForeignLoad2 := filepath.Join(s.ociDir, ".load-foreign-collect")
	for _, p := range []string{deadForeignExport2, deadForeignLoad2} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cDeadRes, err := s.Collect(ctx, CollectOpts{Grace: -1})
	if err != nil {
		t.Fatal(err)
	}
	if len(cDeadRes.ForeignVersionRows) != 0 {
		t.Fatalf("dead foreign ops row halted Collect: %v", cDeadRes.ForeignVersionRows)
	}
	for _, p := range []string{deadForeignExport2, deadForeignLoad2} {
		if !slices.Contains(cDeadRes.CollectedPaths, p) {
			t.Fatalf("Collect CollectedPaths = %v, missing %s after foreign op died", cDeadRes.CollectedPaths, p)
		}
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s survived Collect after foreign op died: %v", p, err)
		}
	}
	if _, ok := opsRowsRaw(t, dir)[foreignID]; !ok {
		t.Fatal("dead foreign ops row removed during Collect")
	}
	if _, err := os.Stat(s.opLockPath(foreignID)); err != nil {
		t.Fatalf("dead foreign ops lock file removed during Collect: %v", err)
	}
	if _, err := os.Stat(atomicTmp); err != nil {
		t.Fatalf("oci/.tmp-keep removed during Collect: %v", err)
	}
}

func TestCollectFailsWhenDigestTierIsRegularFile(t *testing.T) {
	s, dir := newTestStore(t, PullNever, nil)
	ctx := context.Background()

	// Fresh store with absent oci/blobs and deep absent subpaths under an
	// existing directory succeed cleanly via readOptionalDir.
	for _, absentPath := range []string{
		filepath.Join(dir, "oci", "blobs"),
		filepath.Join(dir, "oci", "blobs", "sha256"),
	} {
		entries, err := readOptionalDir(absentPath)
		if err != nil || len(entries) != 0 {
			t.Fatalf("readOptionalDir(%s) = (%v, %v), want (nil, nil)", absentPath, entries, err)
		}
	}
	if _, err := s.Collect(ctx, CollectOpts{Grace: -1}); err != nil {
		t.Fatalf("Collect with absent oci/blobs: %v", err)
	}

	// Symlink handling in readOptionalDir: a symlinked valid directory
	// ancestor resolves as absent (nil, nil), whereas a dangling symlink
	// target or dangling symlink ancestor returns an error.
	symRoot := scratchDir(t)
	realAncestor := filepath.Join(symRoot, "real-dir")
	if err := os.MkdirAll(realAncestor, 0o755); err != nil {
		t.Fatal(err)
	}
	validDirLink := filepath.Join(symRoot, "dir-link")
	if err := os.Symlink("real-dir", validDirLink); err == nil {
		if entries, err := readOptionalDir(filepath.Join(validDirLink, "absent", "leaf")); err != nil || len(entries) != 0 {
			t.Fatalf("readOptionalDir under symlinked directory ancestor = (%v, %v), want (nil, nil)", entries, err)
		}
		danglingLink := filepath.Join(symRoot, "dangling-link")
		if err := os.Symlink("missing-target", danglingLink); err != nil {
			t.Fatal(err)
		}
		if _, err := readOptionalDir(danglingLink); err == nil {
			t.Fatalf("readOptionalDir(%s) succeeded on dangling symlink", danglingLink)
		}
		if _, err := readOptionalDir(filepath.Join(danglingLink, "absent", "child")); err == nil {
			t.Fatalf("readOptionalDir succeeded under dangling-symlink ancestor %s", danglingLink)
		}
	} else if runtime.GOOS != "windows" {
		t.Fatalf("os.Symlink failed on %s: %v", runtime.GOOS, err)
	}

	// Single-pass content-tier traversal sweeps dot-prefixed write
	// temporaries inside <algo>/ while leaving dot-prefixed tier-root
	// directories and non-dot subdirectories out of temp/digest deletion.
	ociAlgoTemp := filepath.Join(dir, "oci", "blobs", "sha256", ".tmp-oci-orphan")
	casAlgoTemp := filepath.Join(dir, "blobs", "sha256", ".tmp-cas-orphan")
	casRootDotDir := filepath.Join(dir, "blobs", ".keepdir")
	casSubDir := filepath.Join(dir, "blobs", "sha256", "subdir")
	for _, d := range []string{filepath.Dir(ociAlgoTemp), filepath.Dir(casAlgoTemp), casRootDotDir, casSubDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{ociAlgoTemp, casAlgoTemp} {
		if err := os.WriteFile(f, []byte("orphan"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	tempRes, err := s.Collect(ctx, CollectOpts{Grace: -1})
	if err != nil {
		t.Fatalf("Collect with <algo>/.tmp-* orphans: %v", err)
	}
	for _, f := range []string{ociAlgoTemp, casAlgoTemp} {
		if !slices.Contains(tempRes.CollectedPaths, f) {
			t.Fatalf("CollectedPaths = %v, want %s", tempRes.CollectedPaths, f)
		}
		if _, err := os.Stat(f); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("orphan temp %s survived Collect: %v", f, err)
		}
	}
	if len(tempRes.CollectedBlobs) != 0 || len(tempRes.Deferred) != 0 {
		t.Fatalf("non-blob directories emitted as digest items: blobs=%v deferred=%v", tempRes.CollectedBlobs, tempRes.Deferred)
	}
	for _, d := range []string{casRootDotDir, casSubDir} {
		if err := os.Remove(d); err != nil {
			t.Fatal(err)
		}
	}

	// Corrupting optional/store directories and <algo> sub-tiers into
	// regular files must fail closed on every OS (including Windows, where
	// ReadDir on or beneath a regular file returns ERROR_PATH_NOT_FOUND
	// matching os.ErrNotExist).
	for _, tc := range []struct {
		rel         []string
		debrisFails bool
	}{
		{rel: []string{"oci", "blobs"}},
		{rel: []string{"oci", "blobs", "sha256"}},
		{rel: []string{"blobs"}},
		{rel: []string{"blobs", "sha256"}},
		{rel: []string{"exports"}, debrisFails: true},
		{rel: []string{"exports", "sha256"}, debrisFails: true},
		{rel: []string{"mounts"}},
	} {
		target := filepath.Join(append([]string{dir}, tc.rel...)...)
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.RemoveAll(target); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(target, []byte("not-a-dir"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Collect(ctx, CollectOpts{Grace: -1}); err == nil {
			t.Fatalf("Collect succeeded when %s was replaced by a regular file", target)
		}
		if tc.debrisFails {
			if _, err := s.DebrisSweep(ctx); err == nil {
				t.Fatalf("DebrisSweep succeeded when %s was replaced by a regular file", target)
			}
		}
		if err := os.Remove(target); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(target, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	// NewMountState validation, reuse, and rollback preservation contracts.
	if _, _, err := (*Store)(nil).NewMountState("m-nil"); !errors.Is(err, ErrNilStore) {
		t.Fatalf("nil Store.NewMountState = %v, want ErrNilStore", err)
	}
	autoState, autoMnt, err := s.NewMountState("")
	if err != nil {
		t.Fatalf("NewMountState(\"\") = %v", err)
	}
	if filepath.Dir(autoMnt) != autoState {
		t.Fatalf("NewMountState(\"\") returned (%q, %q)", autoState, autoMnt)
	}
	// Reusing an unclaimed state directory with an empty mnt/ succeeds,
	// whereas a non-empty mnt/ refuses with InUseMountpointNotEmpty.
	if _, _, err := s.NewMountState("m-reuse-empty"); err != nil {
		t.Fatalf("initial NewMountState(m-reuse-empty): %v", err)
	}
	if _, _, err := s.NewMountState("m-reuse-empty"); err != nil {
		t.Fatalf("reuse empty NewMountState(m-reuse-empty): %v", err)
	}
	nonEmptyMnt := filepath.Join(dir, "mounts", "m-nonempty", "mnt")
	if err := os.MkdirAll(nonEmptyMnt, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(nonEmptyMnt, "leftover"), []byte("busy"), 0o644); err != nil {
		t.Fatal(err)
	}
	var inUseErr *InUseError
	if _, _, err := s.NewMountState("m-nonempty"); !errors.Is(err, ErrInUse) || !errors.As(err, &inUseErr) || inUseErr.Kind != InUseMountpointNotEmpty || inUseErr.Resource != "m-nonempty" {
		t.Fatalf("NewMountState(m-nonempty) = %v (%+v), want InUseMountpointNotEmpty", err, inUseErr)
	}
	// NewMountState refuses a leftover mount state directory whose mnt entry is a regular file.
	corruptStateDir := filepath.Join(dir, "mounts", "m-corrupt-mnt")
	if err := os.MkdirAll(corruptStateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(corruptStateDir, "mnt"), []byte("not-a-dir"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.NewMountState("m-corrupt-mnt"); err == nil {
		t.Fatal("NewMountState succeeded when mounts/m-corrupt-mnt/mnt was a regular file")
	}
	// NewMountState refuses when mounts/<id> itself is a regular file and
	// preserves that pre-existing file intact on disk.
	corruptStateFile := filepath.Join(dir, "mounts", "m-corrupt-state")
	if err := os.WriteFile(corruptStateFile, []byte("keep-file"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.NewMountState("m-corrupt-state"); err == nil {
		t.Fatal("NewMountState succeeded when mounts/m-corrupt-state was a regular file")
	}
	if got, err := os.ReadFile(corruptStateFile); err != nil || string(got) != "keep-file" {
		t.Fatalf("mounts/m-corrupt-state after failed NewMountState = (%q, %v), want preserved regular file", got, err)
	}
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		// Pre-existing read-only mounts/<id> fails Mkdir(mountDir) without
		// deleting the pre-existing state directory on rollback.
		roStateDir := filepath.Join(dir, "mounts", "m-ro-state")
		if err := os.MkdirAll(roStateDir, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(roStateDir, 0o755) })
		if err := os.Chmod(roStateDir, 0o555); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.NewMountState("m-ro-state"); err == nil {
			t.Fatal("NewMountState succeeded under read-only mounts/m-ro-state")
		}
		if fi, err := os.Stat(roStateDir); err != nil || !fi.IsDir() {
			t.Fatalf("pre-existing mounts/m-ro-state deleted on Mkdir(mnt) rollback: fi=%v err=%v", fi, err)
		}
		// Unwritable mounts/ fails Mkdir(stateDir) with a non-ErrExist error.
		mountsRoot := filepath.Join(dir, "mounts")
		if err := os.Chmod(mountsRoot, 0o555); err != nil {
			t.Fatal(err)
		}
		_, _, mkdirErr := s.NewMountState("m-unwritable-parent")
		if err := os.Chmod(mountsRoot, 0o755); err != nil {
			t.Fatal(err)
		}
		if mkdirErr == nil {
			t.Fatal("NewMountState succeeded under read-only mounts/ tier")
		}
		// Traverse-only (0111) <store>/oci allows oci/blobs traversal yet
		// fails unownedOCILoadTempPaths in both DebrisSweep and Collect.
		ociDirPath := filepath.Join(dir, "oci")
		if err := os.Chmod(ociDirPath, 0o111); err != nil {
			t.Fatal(err)
		}
		_, debrisOCIErr := s.DebrisSweep(ctx)
		_, collectOCIErr := s.Collect(ctx, CollectOpts{Grace: -1})
		if err := os.Chmod(ociDirPath, 0o755); err != nil {
			t.Fatal(err)
		}
		if debrisOCIErr == nil {
			t.Fatal("DebrisSweep succeeded when <store>/oci was unreadable (0111)")
		}
		if collectOCIErr == nil {
			t.Fatal("Collect succeeded when <store>/oci was unreadable (0111)")
		}
	}

	// Corrupting <store>/oci/blobs/sha256 into a regular file on a store
	// with live rooted images must fail Collect without condemning or
	// deleting live content-CAS blobs.
	algoStore, algoDir, _, _ := pullTwo(t)
	algoKeepCAS := algoStore.BlobPath(digestOfBytes("keep-bytes"))
	if _, err := os.Stat(algoKeepCAS); err != nil {
		t.Fatalf("precondition: expected rooted CAS blob at %s: %v", algoKeepCAS, err)
	}
	ociSHA256 := filepath.Join(algoDir, "oci", "blobs", "sha256")
	if err := os.RemoveAll(ociSHA256); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ociSHA256, []byte("not-a-dir"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := algoStore.Collect(ctx, CollectOpts{Grace: -1}); err == nil {
		t.Fatal("Collect succeeded when <store>/oci/blobs/sha256 was replaced by a regular file")
	}
	if _, err := os.Stat(algoKeepCAS); err != nil {
		t.Fatalf("Collect deleted live rooted CAS blob %s when <store>/oci/blobs/sha256 was corrupted: %v", algoKeepCAS, err)
	}

	// Corrupting <store>/oci itself into a regular file on a store with live
	// rooted images must fail both DebrisSweep and Collect without condemning
	// or deleting live content-CAS blobs.
	rootedStore, rootedDir, _, _ := pullTwo(t)
	keepCASPath := rootedStore.BlobPath(digestOfBytes("keep-bytes"))
	if _, err := os.Stat(keepCASPath); err != nil {
		t.Fatalf("precondition: expected rooted CAS blob at %s: %v", keepCASPath, err)
	}
	ociRoot := filepath.Join(rootedDir, "oci")
	if err := os.RemoveAll(ociRoot); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ociRoot, []byte("not-a-dir"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := rootedStore.DebrisSweep(ctx); err == nil {
		t.Fatal("DebrisSweep succeeded when <store>/oci was replaced by a regular file")
	}
	if _, err := rootedStore.Collect(ctx, CollectOpts{Grace: -1}); err == nil {
		t.Fatal("Collect succeeded when <store>/oci was replaced by a regular file")
	}
	if _, err := os.Stat(keepCASPath); err != nil {
		t.Fatalf("Collect deleted live rooted CAS blob %s when <store>/oci was corrupted: %v", keepCASPath, err)
	}
}
