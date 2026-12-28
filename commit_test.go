//go:build linux

package ocifs

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/greatliontech/ocifs/internal/scratchtest"

	"github.com/greatliontech/ocifs/internal/upper"
)

// TestCommitSurface pins REQ-api-commit: base by reference with the
// seam governing, upper in either form, no live mount; the result
// materializes at LocalRef and exports like any image.
func TestCommitSurface(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	refStr := u.Host + "/test/commitbase:v1"
	ref, err := name.ParseReference(refStr)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(ref, testPlatformImage(t, v1.Platform{OS: "linux", Architecture: "amd64"}, "hello", "world")); err != nil {
		t.Fatal(err)
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-commit"))

	ofs, err := New(WithWorkDir(filepath.Join(scratch, "work")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ofs.Close() })

	// Caller-supplied upper.
	upDir := filepath.Join(scratch, "up")
	if err := os.MkdirAll(upDir, 0o755); err != nil {
		t.Fatal(err)
	}
	w := upper.NewWriter(upDir)
	if err := w.PublishFile("hello", strings.NewReader("rewritten"), 0o644, time.Date(2024, 8, 1, 0, 0, 0, 0, time.UTC), nil); err != nil {
		t.Fatal(err)
	}

	img, err := ofs.Commit(context.Background(), refStr, nil, CommitWithUpperDir(upDir))
	if err != nil {
		t.Fatal(err)
	}

	// The committed image exports like any image, offline.
	offline, err := New(WithWorkDir(filepath.Join(scratch, "work")), WithPullPolicy(PullNever))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { offline.Close() })
	out, err := offline.Export(context.Background(), LocalRef(img.Digest()))
	if err != nil {
		t.Fatalf("committed image did not export offline: %v", err)
	}
	if b, err := os.ReadFile(filepath.Join(out, "hello")); err != nil || string(b) != "rewritten" {
		t.Fatalf("committed content = %q, %v", b, err)
	}

	// Named upper: created against the resolved base, then committed.
	base, err := ofs.Pull(context.Background(), refStr)
	if err != nil {
		t.Fatal(err)
	}
	namedDir, err := ofs.store.NewUpper(context.Background(), "session", base.Digest())
	if err != nil {
		t.Fatal(err)
	}
	nw := upper.NewWriter(namedDir)
	if err := nw.Whiteout("hello"); err != nil {
		t.Fatal(err)
	}
	img2, err := ofs.Commit(context.Background(), refStr, CommitWithNamedUpper("session"))
	if err != nil {
		t.Fatal(err)
	}
	out2, err := offline.Export(context.Background(), LocalRef(img2.Digest()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(out2, "hello")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("whited-out entry survived: %v", err)
	}

	// Option misuse.
	if _, err := ofs.Commit(context.Background(), refStr); err == nil {
		t.Fatal("commit with no upper accepted")
	}
	if _, err := ofs.Commit(context.Background(), refStr, CommitWithUpperDir(upDir), CommitWithNamedUpper("session")); err == nil {
		t.Fatal("commit with two uppers accepted")
	}

	// The seam governs the base acquisition.
	rejected := errors.New("untrusted")
	guarded, err := New(
		WithWorkDir(filepath.Join(scratch, "guarded")),
		WithVerifier(func(ctx context.Context, id ResolvedIdentity) error { return rejected }),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { guarded.Close() })
	var verr *VerificationError
	if _, err := guarded.Commit(context.Background(), refStr, CommitWithUpperDir(upDir)); !errors.As(err, &verr) {
		t.Fatalf("rejected commit returned %v, want VerificationError", err)
	}

	// CommitWithVerifier applies monotonically to baseRef acquisition ONLY —
	// a per-call verifier that rejects ocifs.local references still admits
	// Commit because post-commit LocalRef re-acquisition runs only the
	// store-configured verifier!
	const errLocalDisallowedByCall Error = "per-call verifier forbids ocifs.local"
	var callSeenRefs []string
	committedWithBaseVerifier, err := ofs.Commit(
		context.Background(),
		refStr,
		CommitWithUpperDir(upDir),
		CommitWithVerifier(func(_ context.Context, id ResolvedIdentity) error {
			callSeenRefs = append(callSeenRefs, id.Reference)
			if IsLocalRegistry("ocifs.local") && strings.HasPrefix(id.Reference, LocalRegistry+"/") {
				return errLocalDisallowedByCall
			}
			return nil
		}),
	)
	if err != nil || committedWithBaseVerifier == nil {
		t.Fatalf("CommitWithVerifier(base-only) failed on post-commit LocalRef: %v", err)
	}
	if len(callSeenRefs) != 1 || callSeenRefs[0] != refStr {
		t.Fatalf("CommitWithVerifier saw %v, want [%s] only", callSeenRefs, refStr)
	}

	// CommitWithPolicy overrides store policy for baseRef acquisition and respects PullNever ceiling.
	if err := remote.Write(ref, testPlatformImage(t, v1.Platform{OS: "linux", Architecture: "amd64"}, "hello", "base-v2")); err != nil {
		t.Fatal(err)
	}
	if _, err := ofs.Commit(context.Background(), u.Host+"/test/uncached-base:v1", CommitWithUpperDir(upDir), CommitWithPolicy(PullNever)); !errors.Is(err, ErrPolicyNever) {
		t.Fatalf("CommitWithPolicy(PullNever) on uncached base = %v, want ErrPolicyNever", err)
	}
	if _, err := offline.Commit(context.Background(), refStr, CommitWithUpperDir(upDir), CommitWithPolicy(PullAlways)); !errors.Is(err, ErrPolicyNever) {
		t.Fatalf("CommitWithPolicy(PullAlways) on PullNever store = %v, want ErrPolicyNever", err)
	}
	committedV2, err := ofs.Commit(
		context.Background(),
		refStr,
		CommitWithUpperDir(upDir),
		CommitWithPlatform(Platform{OS: "linux", Architecture: "amd64"}),
		CommitWithPolicy(PullAlways),
	)
	if err != nil || committedV2 == nil {
		t.Fatalf("CommitWithPolicy(PullAlways) failed: %v", err)
	}
}
