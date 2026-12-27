//go:build linux || darwin

package ocifs

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/greatliontech/ocifs/internal/scratchtest"
	"github.com/greatliontech/ocifs/internal/store"
)

// Pillar 4: End-to-end inspection across Load, Commit (single-manifest local
// image), named upper lifecycle, RemoveRef, RemoveUpper, and RemoveImage.
func TestInspectLoadCommitAndRemovalLifecycle(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-inspect-lifecycle"))
	ctx := context.Background()

	treeBase := filepath.Join(scratch, "base-tree")
	writeTree(t, treeBase, map[string]string{"etc/hello": "v1"}, 0o644, time.Unix(0, 0))
	built, err := BuildIndex(ctx, BuildSpec{
		Config: ImageConfig{Entrypoint: []string{"/bin/sh"}},
		Platforms: map[string]PlatformSpec{
			"linux/amd64": {Layers: []LayerSource{{Dir: treeBase}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	layoutDir := filepath.Join(scratch, "layout")
	if err := built.WriteLayout(layoutDir); err != nil {
		t.Fatal(err)
	}

	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "work")),
		WithDefaultPlatform(v1.Platform{OS: "linux", Architecture: "amd64"}),
		WithAutoGC(false),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ofs.Close() })

	loadedDigest, _, err := ofs.Load(ctx, layoutDir)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	pulledBase, err := ofs.Pull(ctx, LocalRef(loadedDigest))
	if err != nil {
		t.Fatalf("Pull(LocalRef): %v", err)
	}

	// Bind a named upper over pulledBase.Digest(), write a file in POSIX upper
	// dialect, and commit it to produce a single-manifest LocalImageRecord.
	upperDir := seedNamedUpperForTest(t, ctx, ofs, "work-session", pulledBase.Digest())
	if err := os.WriteFile(filepath.Join(upperDir, "added.txt"), []byte("committed"), 0o644); err != nil {
		t.Fatal(err)
	}

	committedImg, err := ofs.Commit(ctx, LocalRef(loadedDigest), CommitWithNamedUpper("work-session"))
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Refs contains the local-namespace references acquired during Pull and Commit,
	// sorted by (Registry, Repository, Identifier).
	refs, err := ofs.Refs(ctx)
	if err != nil {
		t.Fatalf("Refs: %v", err)
	}
	wantRefDigests := []v1.Hash{loadedDigest, committedImg.Digest()}
	slices.SortFunc(wantRefDigests, func(a, b v1.Hash) int {
		if a.String() < b.String() {
			return -1
		}
		if a.String() > b.String() {
			return 1
		}
		return 0
	})
	wantRefs := []RefRecord{
		{
			Reference:  LocalRef(wantRefDigests[0]),
			Registry:   "ocifs.local",
			Repository: "commits",
			Identifier: wantRefDigests[0].String(),
			Digest:     wantRefDigests[0],
		},
		{
			Reference:  LocalRef(wantRefDigests[1]),
			Registry:   "ocifs.local",
			Repository: "commits",
			Identifier: wantRefDigests[1].String(),
			Digest:     wantRefDigests[1],
		},
	}
	if !slices.Equal(refs, wantRefs) {
		t.Fatalf("Refs = %+v, want %+v", refs, wantRefs)
	}

	// LocalImages contains both the loaded multi-platform index AND the
	// committed single-manifest image, each with linux/amd64 platform metadata.
	locals, err := ofs.LocalImages(ctx)
	if err != nil {
		t.Fatalf("LocalImages: %v", err)
	}
	if len(locals) != 2 {
		t.Fatalf("len(LocalImages) = %d, want 2: %+v", len(locals), locals)
	}
	for _, rec := range locals {
		if rec.Digest != loadedDigest && rec.Digest != committedImg.Digest() {
			t.Fatalf("unexpected LocalImageRecord: %+v", rec)
		}
		if len(rec.Platforms) != 1 || rec.Platforms[0].Platform != "linux/amd64" {
			t.Fatalf("LocalImageRecord(%s).Platforms = %+v, want [linux/amd64]", rec.Digest, rec.Platforms)
		}
	}

	// Uppers reports work-session idle with its bound base digest.
	uppers, err := ofs.Uppers(ctx)
	if err != nil {
		t.Fatalf("Uppers: %v", err)
	}
	st, _, _ := ofs.MountState(store.Internal{})
	wantUppers := []UpperRecord{{
		Name:   "work-session",
		Base:   pulledBase.Digest(),
		Path:   st.UpperDir("work-session"),
		Active: false,
	}}
	if !slices.Equal(uppers, wantUppers) {
		t.Fatalf("Uppers = %+v, want %+v", uppers, wantUppers)
	}

	// Removing upper, ref, and both local images returns every inspection view to empty.
	if err := ofs.RemoveUpper(ctx, "work-session"); err != nil {
		t.Fatalf("RemoveUpper: %v", err)
	}
	if err := ofs.RemoveImage(ctx, loadedDigest.String()); err != nil {
		t.Fatalf("RemoveImage(loaded): %v", err)
	}
	if err := ofs.RemoveImage(ctx, committedImg.Digest().String()); err != nil {
		t.Fatalf("RemoveImage(committed): %v", err)
	}
	if refs, err := ofs.Refs(ctx); err != nil || len(refs) != 0 {
		t.Fatalf("Refs after removal = %+v, %v", refs, err)
	}
	if locals, err := ofs.LocalImages(ctx); err != nil || len(locals) != 0 {
		t.Fatalf("LocalImages after removal = %+v, %v", locals, err)
	}
	if uppers, err := ofs.Uppers(ctx); err != nil || len(uppers) != 0 {
		t.Fatalf("Uppers after removal = %+v, %v", uppers, err)
	}
}
