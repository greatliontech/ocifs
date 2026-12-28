package mount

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
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/greatliontech/ocifs"
	"github.com/greatliontech/ocifs/internal/scratchtest"
	"github.com/greatliontech/ocifs/internal/store"
)

// TestReportTypesNameable pins that Report, ReportEntry, Disposition,
// and Reason (plus their constants) are exported at the mount library
// boundary on all platforms so consumers can switch exhaustively on
// projection reports.
func TestReportTypesNameable(t *testing.T) {
	var fn func(*ocifs.OCIFS, string) (Report, bool, error) = ReportOf
	if fn == nil {
		t.Fatal("ReportOf signature mismatch")
	}
	disps := []Disposition{DispositionOmitted, DispositionAltered, DispositionResidual}
	reasons := []Reason{
		ReasonSymlinkUnsupported,
		ReasonFIFOUnsupported,
		ReasonDeviceUnsupported,
		ReasonCaseCollision,
		ReasonKindUnknown,
		ReasonNameUnrepresentable,
		ReasonResidualForeignFile,
	}
	if len(disps) != 3 || len(reasons) != 7 {
		t.Fatalf("unexpected exported constant count: %d %d", len(disps), len(reasons))
	}
	entry := ReportEntry{Path: "x", Disposition: DispositionOmitted, Reason: ReasonFIFOUnsupported}
	if (Report{Entries: []ReportEntry{entry}}).Entries[0].Reason != ReasonFIFOUnsupported {
		t.Fatal("ReportEntry round-trip mismatch")
	}
}

func TestMountAndReportValidationGuards(t *testing.T) {
	if _, err := Mount(nil, "registry.invalid/x:v1"); !errors.Is(err, ErrNilStore) {
		t.Fatalf("Mount(nil, ...) = %v, want ErrNilStore", err)
	}
	if _, _, err := ReportOf(nil, "id"); !errors.Is(err, ErrNilStore) {
		t.Fatalf("ReportOf(nil, ...) = %v, want ErrNilStore", err)
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "mount-portable"))
	ofs, err := ocifs.New(ocifs.WithWorkDir(filepath.Join(scratch, "work")), ocifs.WithPullPolicy(ocifs.PullNever))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ofs.Close() })

	if _, err := Mount(ofs, "registry.invalid/x:v1", nil, WithUpperDir("a"), WithNamedUpper("b")); !errors.Is(err, ErrMultipleUppers) {
		t.Fatalf("Mount with both WithUpperDir and WithNamedUpper = %v, want ErrMultipleUppers", err)
	}
	if _, err := Mount(ofs, "registry.invalid/x:v1", nil, WithContext(nil)); !errors.Is(err, ocifs.ErrPolicyNever) || errors.Is(err, ErrMultipleUppers) {
		t.Fatalf("Mount of absent image under PullNever = %v, want ocifs.ErrPolicyNever", err)
	}

	// Verify ClaimUpper rejects path traversal before creating any lock files.
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{Name: "f", Typeflag: tar.TypeReg, Mode: 0o644, Size: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(tw, "x"); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	layerBytes := buf.Bytes()
	lyr, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(layerBytes)), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	img, err := mutate.AppendLayers(empty.Image, lyr)
	if err != nil {
		t.Fatal(err)
	}
	refStr := u.Host + "/test/upperguard:v1"
	ref, err := name.ParseReference(refStr)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(ref, img); err != nil {
		t.Fatal(err)
	}

	liveWork := filepath.Join(scratch, "livework")
	liveOfs, err := ocifs.New(ocifs.WithWorkDir(liveWork))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { liveOfs.Close() })

	escaped := filepath.Join(scratch, "escaped-upper-lock")
	for _, bad := range []string{"a/../forged", "a/../ingest", "a/../../escaped-upper-lock", "..", `a\b`} {
		if _, err := Mount(liveOfs, refStr, WithNamedUpper(bad)); !errors.Is(err, ErrInvalidUpperName) {
			t.Fatalf("Mount WithNamedUpper(%q) = %v, want ErrInvalidUpperName", bad, err)
		}
	}
	ents, err := os.ReadDir(filepath.Join(liveWork, "locks"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		if e.Name() != "ingest" {
			t.Fatalf("rejected WithNamedUpper left unexpected locks entry %q", e.Name())
		}
	}
	if _, err := os.Stat(escaped); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected WithNamedUpper created %s outside store: %v", escaped, err)
	}
}

type fakeMountServer struct {
	unmountCalls   atomic.Int32
	failOnce       atomic.Bool
	unmountStarted chan struct{}
	releaseUnmount chan struct{}
	done           chan struct{}
	once           sync.Once
}

const errFakeDeviceBusy Error = "device busy"

func (f *fakeMountServer) Wait() { <-f.done }
func (f *fakeMountServer) Unmount() error {
	f.unmountCalls.Add(1)
	if f.failOnce.CompareAndSwap(true, false) {
		return errFakeDeviceBusy
	}
	f.once.Do(func() { close(f.done) })
	if f.unmountStarted != nil {
		close(f.unmountStarted)
	}
	if f.releaseUnmount != nil {
		<-f.releaseUnmount
	}
	return nil
}

func TestImageMountWaitAndUnmountSynchronization(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "mount-unmount-sync"))
	ofs, err := ocifs.New(ocifs.WithWorkDir(filepath.Join(scratch, "work")), ocifs.WithPullPolicy(ocifs.PullNever))
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()
	st, _, _ := ofs.MountState(store.Internal{})

	// 1. Concurrent Unmount + Wait: server.Unmount unblocks server.Wait before
	// deregistration runs. Wait must stay blocked on unmountMu until Unmount
	// finishes deregistration, and repeated Unmount calls must be idempotent.
	id1, lock1, err := st.ClaimMount("sync-1")
	if err != nil {
		t.Fatal(err)
	}
	stateDir1, mountDir1, err := st.NewMountStateClaimed(id1)
	if err != nil {
		t.Fatal(err)
	}
	claim1, err := st.RegisterMountRecordClaimed(t.Context(), id1, ocifs.Digest{Algorithm: "sha256", Hex: strings.Repeat("a", 64)}, "", mountDir1, stateDir1, lock1, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv1 := &fakeMountServer{
		done:           make(chan struct{}),
		unmountStarted: make(chan struct{}),
		releaseUnmount: make(chan struct{}),
	}
	im1 := &ImageMount{st: st, id: id1, server: srv1, claim: claim1}

	waitDone := make(chan error, 1)
	go func() {
		im1.Wait()
		// As soon as Wait returns, deregistration must already be complete.
		_, recErr := st.MountRecord(t.Context(), id1)
		waitDone <- recErr
	}()
	unmountDone := make(chan error, 1)
	go func() {
		unmountDone <- im1.Unmount()
	}()

	// Wait until server.Unmount closed srv1.done (releasing server.Wait) while
	// still holding unmountMu before deregistration.
	<-srv1.unmountStarted
	select {
	case recErr := <-waitDone:
		t.Fatalf("Wait returned before Unmount finished deregistration (record err=%v)", recErr)
	case <-time.After(50 * time.Millisecond):
	}
	close(srv1.releaseUnmount)

	if err := <-unmountDone; err != nil {
		t.Fatalf("first Unmount: %v", err)
	}
	select {
	case recErr := <-waitDone:
		if !errors.Is(recErr, os.ErrNotExist) {
			t.Fatalf("MountRecord immediately after Wait = %v, want os.ErrNotExist", recErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Wait did not return after Unmount")
	}
	if err := im1.Unmount(); err != nil {
		t.Fatalf("second Unmount: %v", err)
	}
	if srv1.unmountCalls.Load() != 1 {
		t.Fatalf("server.Unmount called %d times, want 1", srv1.unmountCalls.Load())
	}

	// 2. External unmount (server.Wait unblocks directly without Unmount):
	// Wait deregisters the mount cleanly before returning.
	id2, lock2, err := st.ClaimMount("sync-2")
	if err != nil {
		t.Fatal(err)
	}
	stateDir2, mountDir2, err := st.NewMountStateClaimed(id2)
	if err != nil {
		t.Fatal(err)
	}
	claim2, err := st.RegisterMountRecordClaimed(t.Context(), id2, ocifs.Digest{Algorithm: "sha256", Hex: strings.Repeat("b", 64)}, "", mountDir2, stateDir2, lock2, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv2 := &fakeMountServer{done: make(chan struct{})}
	im2 := &ImageMount{st: st, id: id2, server: srv2, claim: claim2}
	close(srv2.done)
	im2.Wait()
	if _, err := st.MountRecord(t.Context(), id2); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("MountRecord after external unmount = %v, want os.ErrNotExist", err)
	}

	// 3. Busy server.Unmount error preserves the mount row and held claim so a
	// subsequent Unmount retry can succeed and deregister cleanly.
	id3, lock3, err := st.ClaimMount("sync-3")
	if err != nil {
		t.Fatal(err)
	}
	stateDir3, mountDir3, err := st.NewMountStateClaimed(id3)
	if err != nil {
		t.Fatal(err)
	}
	claim3, err := st.RegisterMountRecordClaimed(t.Context(), id3, ocifs.Digest{Algorithm: "sha256", Hex: strings.Repeat("c", 64)}, "", mountDir3, stateDir3, lock3, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv3 := &fakeMountServer{done: make(chan struct{})}
	srv3.failOnce.Store(true)
	im3 := &ImageMount{st: st, id: id3, server: srv3, claim: claim3}
	if err := im3.Unmount(); !errors.Is(err, errFakeDeviceBusy) {
		t.Fatalf("busy Unmount = %v, want errFakeDeviceBusy", err)
	}
	if _, err := st.MountRecord(t.Context(), id3); err != nil {
		t.Fatalf("MountRecord lost after busy Unmount failure: %v", err)
	}
	if _, _, err := st.ClaimMount(id3); err == nil {
		t.Fatal("mount claim released after busy Unmount failure")
	}
	if err := im3.Unmount(); err != nil {
		t.Fatalf("retry Unmount: %v", err)
	}
	if _, err := st.MountRecord(t.Context(), id3); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("MountRecord after retry Unmount = %v, want os.ErrNotExist", err)
	}
}

func TestImageMountIDAndWithPlatform(t *testing.T) {
	var nilMount *ImageMount
	if got := nilMount.ID(); got != "" {
		t.Fatalf("nil ImageMount.ID() = %q, want empty", got)
	}
	if got := nilMount.Digest(); !got.IsZero() {
		t.Fatalf("nil ImageMount.Digest() = %v, want zero", got)
	}
	if got := nilMount.ConfigFile(); got != nil {
		t.Fatalf("nil ImageMount.ConfigFile() = %+v, want nil", got)
	}

	var zeroMount ImageMount
	if got := zeroMount.Digest(); !got.IsZero() {
		t.Fatalf("zero ImageMount.Digest() = %v, want zero", got)
	}
	if got := zeroMount.ConfigFile(); got != nil {
		t.Fatalf("zero ImageMount.ConfigFile() = %+v, want nil", got)
	}

	im := &ImageMount{id: "mnt-test-42"}
	if got := im.ID(); got != "mnt-test-42" {
		t.Fatalf("ImageMount.ID() = %q, want %q", got, "mnt-test-42")
	}

	var cfg mountSettings
	wantPlat := ocifs.Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}
	WithPlatform(wantPlat)(&cfg)
	if cfg.platform == nil || *cfg.platform != wantPlat {
		t.Fatalf("WithPlatform = %+v, want %+v", cfg.platform, wantPlat)
	}
}

func TestMountWithPullPolicyAndWithVerifierPortable(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{Name: "f", Typeflag: tar.TypeReg, Mode: 0o644, Size: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(tw, "ok"); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	layerBytes := buf.Bytes()
	lyr, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(layerBytes)), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	img, err := mutate.AppendLayers(empty.Image, lyr)
	if err != nil {
		t.Fatal(err)
	}
	refStr := u.Host + "/test/mount-opts:v1"
	ref, err := name.ParseReference(refStr)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(ref, img); err != nil {
		t.Fatal(err)
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "mount-policy-verifier"))

	// 1. PullNever store ceiling refuses stronger WithPullPolicy before touching mounts/.
	neverStore, err := ocifs.New(
		ocifs.WithWorkDir(filepath.Join(scratch, "never")),
		ocifs.WithPullPolicy(ocifs.PullNever),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { neverStore.Close() })

	var pe *ocifs.PolicyError
	if _, err := Mount(neverStore, refStr, WithPullPolicy(ocifs.PullAlways)); !errors.Is(err, ocifs.ErrPolicyNever) || !errors.As(err, &pe) || pe.Kind != ocifs.PolicyHeldAtNever {
		t.Fatalf("Mount(WithPullPolicy(Always)) on PullNever store = %v (%+v)", err, pe)
	}
	if _, err := Mount(neverStore, refStr, WithPullPolicy(ocifs.PullPolicy(91))); !errors.Is(err, ocifs.ErrInvalidPullPolicy) {
		t.Fatalf("Mount(WithPullPolicy(91)) = %v, want ErrInvalidPullPolicy", err)
	}

	// 2. Monotonic store-then-call verifier ordering on Mount:
	//    store reject short-circuits mount WithVerifier; mount WithVerifier reject
	//    aborts before creating any mounts/ state!
	const (
		errStoreDeny Error = "store verifier denied mount"
		errMountDeny Error = "per-call verifier denied mount"
	)
	var rejectStore atomic.Bool
	rejectStore.Store(true)
	storeWork := filepath.Join(scratch, "work")
	ofs, err := ocifs.New(
		ocifs.WithWorkDir(storeWork),
		ocifs.WithVerifier(func(_ context.Context, _ ocifs.ResolvedIdentity) error {
			if rejectStore.Load() {
				return errStoreDeny
			}
			return nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ofs.Close() })

	callRan := false
	var ve *ocifs.VerificationError
	if _, err := Mount(ofs, refStr, WithVerifier(func(_ context.Context, _ ocifs.ResolvedIdentity) error {
		callRan = true
		return nil
	})); !errors.Is(err, errStoreDeny) || !errors.As(err, &ve) || callRan {
		t.Fatalf("Mount store reject did not short-circuit WithVerifier: err=%v callRan=%v", err, callRan)
	}
	if _, err := Mount(ofs, refStr, WithVerifier(nil)); !errors.Is(err, errStoreDeny) {
		t.Fatalf("Mount(WithVerifier(nil)) disabled store verifier: %v", err)
	}

	// Uncached reference under WithPullPolicy(PullNever) fails before verifier runs.
	rejectStore.Store(false)
	if _, err := Mount(ofs, u.Host+"/test/absent:v1", WithPullPolicy(ocifs.PullNever)); !errors.Is(err, ocifs.ErrPolicyNever) {
		t.Fatalf("Mount(WithPullPolicy(Never)) on uncached ref = %v, want ErrPolicyNever", err)
	}

	// Store admits, per-call WithVerifier rejects -> no orphan state under mounts/.
	if _, err := Mount(ofs, refStr, WithID("rejected-mnt"), WithVerifier(func(_ context.Context, id ocifs.ResolvedIdentity) error {
		if id.Reference != refStr || id.IsIndex || len(id.Platforms) != 0 {
			t.Errorf("unexpected mount ResolvedIdentity: %+v", id)
		}
		return errMountDeny
	})); !errors.Is(err, errMountDeny) || !errors.As(err, &ve) {
		t.Fatalf("Mount(WithVerifier reject) = %v, want errMountDeny", err)
	}
	if ents, err := os.ReadDir(filepath.Join(storeWork, "mounts")); err != nil || len(ents) != 0 {
		t.Fatalf("rejected Mount left mounts/ entries: %v (%v)", ents, err)
	}
}
