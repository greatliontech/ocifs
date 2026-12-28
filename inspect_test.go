package ocifs

import (
	"cmp"
	"context"
	"errors"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/greatliontech/oslock"
	"github.com/greatliontech/pando"
	"pgregory.net/rapid"

	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/projection"
	"github.com/greatliontech/ocifs/internal/scratchtest"
	"github.com/greatliontech/ocifs/internal/store"
)

// Compile-time type identity between ocifs.Report* and projection.Report*
// (matching mount.Report*), empty-store non-nil slice guarantees, and read-only
// purity on a fresh OCIFS store.
func TestInspectEmptyStoreAndReportTypeIdentity(t *testing.T) {
	// Exact type-alias identity check: assigning projection.Report directly to
	// Report without conversion proves ocifs.Report and mount.Report are identical.
	var projRep projection.Report = Report{
		Entries: []ReportEntry{
			{Path: "a", Disposition: DispositionOmitted, Reason: ReasonSymlinkUnsupported, Detail: "d1"},
			{Path: "b", Disposition: DispositionAltered, Reason: ReasonFIFOUnsupported, Detail: "d2"},
			{Path: "c", Disposition: DispositionResidual, Reason: ReasonDeviceUnsupported, Detail: "d3"},
			{Path: "d", Disposition: DispositionOmitted, Reason: ReasonCaseCollision},
			{Path: "e", Disposition: DispositionOmitted, Reason: ReasonKindUnknown},
			{Path: "f", Disposition: DispositionOmitted, Reason: ReasonNameUnrepresentable},
			{Path: "g", Disposition: DispositionResidual, Reason: ReasonResidualForeignFile},
		},
	}
	var pubRep Report = projRep
	if len(pubRep.Entries) != 7 {
		t.Fatalf("len(pubRep.Entries) = %d, want 7", len(pubRep.Entries))
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-inspect-empty"))
	workDir := filepath.Join(scratch, "work")
	ofs, err := New(WithWorkDir(workDir), WithAutoGC(false))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ofs.Close() })

	ctx := context.Background()
	refs, err := ofs.Refs(ctx)
	if err != nil || refs == nil || len(refs) != 0 {
		t.Fatalf("Refs = (%#v, %v), want non-nil empty", refs, err)
	}
	locals, err := ofs.LocalImages(ctx)
	if err != nil || locals == nil || len(locals) != 0 {
		t.Fatalf("LocalImages = (%#v, %v), want non-nil empty", locals, err)
	}
	uppers, err := ofs.Uppers(ctx)
	if err != nil || uppers == nil || len(uppers) != 0 {
		t.Fatalf("Uppers = (%#v, %v), want non-nil empty", uppers, err)
	}
	mounts, err := ofs.Mounts(ctx)
	if err != nil || mounts == nil || len(mounts) != 0 {
		t.Fatalf("Mounts = (%#v, %v), want non-nil empty", mounts, err)
	}

	lockEnts, err := os.ReadDir(filepath.Join(workDir, "locks"))
	if err != nil {
		t.Fatal(err)
	}
	if len(lockEnts) != 0 {
		t.Fatalf("locks/ residue after empty inspection: %v", lockEnts)
	}
}

func seedNamedUpperForTest(t *testing.T, ctx context.Context, ofs *OCIFS, name string, base Digest) string {
	t.Helper()
	st, _, _ := ofs.MountState(store.Internal{})
	dir, err := st.NewUpper(ctx, name, base)
	if err != nil {
		t.Fatalf("NewUpper(%s): %v", name, err)
	}
	return dir
}

type inspectRefFixture struct {
	pullRef string
	want    RefRecord
}

type inspectLocalFixture struct {
	idx       *Index
	archive   string // non-empty for docker-save single-manifest fixture
	digest    Digest
	platforms []PlatformImage
}

type inspectUpperSpec struct {
	name   string
	base   Digest
	active bool
}

type inspectMountSpec struct {
	id         string
	image      Digest
	upperName  string
	mountPoint string
	live       bool
	published  bool
	entries    []ReportEntry
}

// Shrink-monotonic constructive rapid property test verifying exact
// `<==>` field-by-field ground-truth equality across Refs, LocalImages, Uppers,
// Mounts, and MountStatus with zero manual draw loops and zero switch-IntRange.
func TestPropertyInspectExactGroundTruth(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-inspect-prop"))
	ctx := context.Background()

	// Hoist deterministic fixture assembly and in-process registry population
	// outside rapid.Check so per-iteration execution is O(N) and fast under -race.
	treeA := filepath.Join(scratch, "tree-a")
	treeB := filepath.Join(scratch, "tree-b")
	treeC := filepath.Join(scratch, "tree-c")
	writeTree(t, treeA, map[string]string{"bin/a": "payload-a"}, 0o644, time.Unix(0, 0))
	writeTree(t, treeB, map[string]string{"bin/b": "payload-b"}, 0o644, time.Unix(0, 0))
	writeTree(t, treeC, map[string]string{"bin/c": "payload-c"}, 0o644, time.Unix(0, 0))

	idxMulti1, err := BuildIndex(ctx, BuildSpec{
		Config: ImageConfig{Entrypoint: []string{"/bin/a"}},
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}:                {Layers: []LayerSource{{Dir: treeA}}},
			{OS: "linux", Architecture: "arm64", Variant: "v8"}: {Layers: []LayerSource{{Dir: treeB}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	idxMulti2, err := BuildIndex(ctx, BuildSpec{
		Config: ImageConfig{Entrypoint: []string{"/bin/b"}},
		Platforms: map[Platform]PlatformSpec{
			{OS: "darwin", Architecture: "arm64"}:             {Layers: []LayerSource{{Dir: treeB}}},
			{OS: "linux", Architecture: "amd64"}:              {Layers: []LayerSource{{Dir: treeC}}},
			{OS: "linux", Architecture: "arm", Variant: "v7"}: {Layers: []LayerSource{{Dir: treeA}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	idxSingle, err := BuildIndex(ctx, BuildSpec{
		Config: ImageConfig{Entrypoint: []string{"/bin/c"}},
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: treeC}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	singleManifestImg := testPlatformImage(t, v1.Platform{OS: "linux", Architecture: "amd64"}, "single.txt", "single-manifest")
	rawSingleManifestDigest, err := singleManifestImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	singleManifestDigest := oci.FromV1Hash(rawSingleManifestDigest)

	regHandler := registry.New(registry.Logger(log.New(io.Discard, "", 0)))
	regRT := handlerRoundTripper{h: regHandler}
	regClient := NewRegistry(WithTransport(regRT), WithGetenv(func(string) string { return "" }))

	if _, err := regClient.Push(ctx, "Alpha.Test.Invalid/team/app:v1", idxMulti1); err != nil {
		t.Fatal(err)
	}
	if _, err := regClient.Push(ctx, "beta.test.invalid/org/svc:2.0", idxMulti2); err != nil {
		t.Fatal(err)
	}
	if _, err := regClient.Push(ctx, "127.0.0.1:5000/nested/repo/tool:latest", idxSingle); err != nil {
		t.Fatal(err)
	}
	directRef, err := name.ParseReference("alpha.test.invalid/direct/img:stable")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(directRef, singleManifestImg, remote.WithTransport(regRT)); err != nil {
		t.Fatal(err)
	}

	// Materialize a single-manifest docker save archive fixture so the property
	// generator exercises both multi-platform LoadIndex and single-manifest
	// docker save Load local image roots.
	dockerSavePath := filepath.Join(scratch, "single-docker-save.tar")
	setupStore, err := New(
		WithWorkDir(filepath.Join(scratch, "setup-store")),
		WithTransport(regRT),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
		WithAutoGC(false),
		WithGetenv(func(string) string { return "" }),
	)
	if err != nil {
		t.Fatal(err)
	}
	pulledDirect, err := setupStore.Pull(ctx, "alpha.test.invalid/direct/img:stable")
	if err != nil {
		_ = setupStore.Close()
		t.Fatal(err)
	}
	dockerFile, err := os.Create(dockerSavePath)
	if err != nil {
		_ = setupStore.Close()
		t.Fatal(err)
	}
	if _, err := pulledDirect.Archive(ctx, dockerFile, DockerArchive); err != nil {
		_ = dockerFile.Close()
		_ = setupStore.Close()
		t.Fatal(err)
	}
	if err := dockerFile.Close(); err != nil {
		_ = setupStore.Close()
		t.Fatal(err)
	}
	dockerSaveDigest, _, err := setupStore.Load(ctx, dockerSavePath)
	if err != nil {
		_ = setupStore.Close()
		t.Fatal(err)
	}
	dockerSaveIdx, err := setupStore.Index(ctx, dockerSaveDigest)
	if err != nil {
		_ = setupStore.Close()
		t.Fatal(err)
	}
	if err := setupStore.Close(); err != nil {
		t.Fatal(err)
	}

	refPool := []inspectRefFixture{
		{
			pullRef: "Alpha.Test.Invalid/team/app:v1",
			want: RefRecord{
				Reference:  "alpha.test.invalid/team/app:v1",
				Registry:   "alpha.test.invalid",
				Repository: "team/app",
				Identifier: "v1",
				Digest:     idxMulti1.Digest(),
			},
		},
		{
			pullRef: "beta.test.invalid/org/svc:2.0",
			want: RefRecord{
				Reference:  "beta.test.invalid/org/svc:2.0",
				Registry:   "beta.test.invalid",
				Repository: "org/svc",
				Identifier: "2.0",
				Digest:     idxMulti2.Digest(),
			},
		},
		{
			pullRef: "127.0.0.1:5000/nested/repo/tool:latest",
			want: RefRecord{
				Reference:  "127.0.0.1:5000/nested/repo/tool:latest",
				Registry:   "127.0.0.1:5000",
				Repository: "nested/repo/tool",
				Identifier: "latest",
				Digest:     idxSingle.Digest(),
			},
		},
		{
			pullRef: "alpha.test.invalid/team/app@" + idxMulti1.Digest().String(),
			want: RefRecord{
				Reference:  "alpha.test.invalid/team/app@" + idxMulti1.Digest().String(),
				Registry:   "alpha.test.invalid",
				Repository: "team/app",
				Identifier: idxMulti1.Digest().String(),
				Digest:     idxMulti1.Digest(),
			},
		},
		{
			pullRef: "alpha.test.invalid/direct/img:stable",
			want: RefRecord{
				Reference:  "alpha.test.invalid/direct/img:stable",
				Registry:   "alpha.test.invalid",
				Repository: "direct/img",
				Identifier: "stable",
				Digest:     singleManifestDigest,
			},
		},
	}

	localPool := []inspectLocalFixture{
		{idx: idxMulti1, digest: idxMulti1.Digest(), platforms: idxMulti1.Platforms()},
		{idx: idxMulti2, digest: idxMulti2.Digest(), platforms: idxMulti2.Platforms()},
		{idx: idxSingle, digest: idxSingle.Digest(), platforms: idxSingle.Platforms()},
		{archive: dockerSavePath, digest: dockerSaveDigest, platforms: dockerSaveIdx.Platforms()},
	}

	allDigests := []Digest{
		idxMulti1.Digest(),
		idxMulti2.Digest(),
		idxSingle.Digest(),
		singleManifestDigest,
		dockerSaveDigest,
	}

	dispositions := []Disposition{
		DispositionOmitted,
		DispositionAltered,
		DispositionResidual,
	}
	reasons := []Reason{
		ReasonSymlinkUnsupported,
		ReasonFIFOUnsupported,
		ReasonDeviceUnsupported,
		ReasonCaseCollision,
		ReasonKindUnknown,
		ReasonNameUnrepresentable,
		ReasonResidualForeignFile,
	}

	reportEntryGen := rapid.Custom(func(rt *rapid.T) ReportEntry {
		return ReportEntry{
			Path:        rapid.SampledFrom([]string{"etc/link", "dev/tty0", "var/run/ sock", "Upper/Case"}).Draw(rt, "path"),
			Disposition: rapid.SampledFrom(dispositions).Draw(rt, "disp"),
			Reason:      rapid.SampledFrom(reasons).Draw(rt, "reason"),
			Detail:      rapid.OneOf(rapid.Just(""), rapid.SampledFrom([]string{"mode 0600", "target ../x", "conflict"})).Draw(rt, "detail"),
		}
	})

	upperSpecGen := rapid.Custom(func(rt *rapid.T) inspectUpperSpec {
		return inspectUpperSpec{
			name:   rapid.SampledFrom([]string{"up-alpha", "up-beta", "up-gamma", "up-01"}).Draw(rt, "name"),
			base:   rapid.SampledFrom(allDigests).Draw(rt, "base"),
			active: rapid.Bool().Draw(rt, "active"),
		}
	})

	mountSpecGen := rapid.Custom(func(rt *rapid.T) inspectMountSpec {
		return inspectMountSpec{
			id:         rapid.SampledFrom([]string{"mnt-1", "mnt-2", "mnt-a", "mnt-z"}).Draw(rt, "id"),
			image:      rapid.SampledFrom(allDigests).Draw(rt, "image"),
			upperName:  rapid.OneOf(rapid.Just(""), rapid.SampledFrom([]string{"mup-1", "mup-2"})).Draw(rt, "upperName"),
			mountPoint: rapid.SampledFrom([]string{"/mnt/one", "/mnt/two", "/var/ocifs/m"}).Draw(rt, "mountPoint"),
			live:       rapid.Bool().Draw(rt, "live"),
			published:  rapid.Bool().Draw(rt, "published"),
			entries:    rapid.SliceOfN(reportEntryGen, 0, 3).Draw(rt, "entries"),
		}
	})

	var iterSeq int
	rapid.Check(t, func(rt *rapid.T) {
		iterSeq++
		workDir := filepath.Join(scratch, "runs", uniqueIterName(iterSeq))

		pulled := rapid.SliceOfNDistinct(
			rapid.SampledFrom(refPool),
			0, len(refPool),
			func(f inspectRefFixture) string { return f.pullRef },
		).Draw(rt, "pulled")

		loaded := rapid.SliceOfNDistinct(
			rapid.SampledFrom(localPool),
			0, len(localPool),
			func(f inspectLocalFixture) Digest { return f.digest },
		).Draw(rt, "loaded")

		uppers := rapid.SliceOfNDistinct(
			upperSpecGen,
			0, 4,
			func(u inspectUpperSpec) string { return u.name },
		).Draw(rt, "uppers")

		mounts := rapid.SliceOfNDistinct(
			mountSpecGen,
			0, 4,
			func(m inspectMountSpec) string { return m.id },
		).Draw(rt, "mounts")

		ofs, err := New(
			WithWorkDir(workDir),
			WithTransport(regRT),
			WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
			WithAutoGC(false),
			WithGetenv(func(string) string { return "" }),
		)
		if err != nil {
			rt.Fatalf("New: %v", err)
		}
		var heldUpperLocks []*oslock.Lock
		var liveClaims []struct {
			id    string
			claim *store.MountClaim
		}
		st, _, _ := ofs.MountState(store.Internal{})
		defer func() {
			for _, lc := range liveClaims {
				_ = st.DeregisterMount(ctx, lc.id, lc.claim)
			}
			for _, l := range heldUpperLocks {
				l.Retire()
			}
			_ = ofs.Close()
		}()

		wantRefs := make([]RefRecord, 0, len(pulled))
		for _, p := range pulled {
			if _, err := ofs.Pull(ctx, p.pullRef); err != nil {
				rt.Fatalf("Pull(%s): %v", p.pullRef, err)
			}
			wantRefs = append(wantRefs, p.want)
		}
		slices.SortFunc(wantRefs, func(a, b RefRecord) int {
			return cmp.Or(
				cmp.Compare(a.Registry, b.Registry),
				cmp.Compare(a.Repository, b.Repository),
				cmp.Compare(a.Identifier, b.Identifier),
			)
		})

		beforeLoadUnix := time.Now().UTC().Unix() - 1
		wantLocals := make([]LocalImageRecord, 0, len(loaded))
		for _, lf := range loaded {
			var gotHash Digest
			if lf.archive != "" {
				var lerr error
				gotHash, _, lerr = ofs.Load(ctx, lf.archive)
				if lerr != nil {
					rt.Fatalf("Load(%s): %v", lf.archive, lerr)
				}
			} else {
				var lerr error
				gotHash, lerr = ofs.LoadIndex(ctx, lf.idx)
				if lerr != nil {
					rt.Fatalf("LoadIndex: %v", lerr)
				}
			}
			if gotHash != lf.digest {
				rt.Fatalf("loaded digest = %s, want %s", gotHash, lf.digest)
			}
			wantLocals = append(wantLocals, LocalImageRecord{
				Digest:    lf.digest,
				Reference: LocalRef(lf.digest),
				Platforms: lf.platforms,
			})
		}
		afterLoadUnix := time.Now().UTC().Unix() + 1
		slices.SortFunc(wantLocals, func(a, b LocalImageRecord) int {
			return cmp.Compare(a.Digest.String(), b.Digest.String())
		})

		wantUppers := make([]UpperRecord, 0, len(uppers))
		for _, u := range uppers {
			upperPath := seedNamedUpperForTest(t, ctx, ofs, u.name, u.base)
			st, _, _ = ofs.MountState(store.Internal{})
			if u.active {
				l, err := st.ClaimUpper(u.name)
				if err != nil {
					rt.Fatalf("ClaimUpper(%s): %v", u.name, err)
				}
				heldUpperLocks = append(heldUpperLocks, l)
			}
			wantUppers = append(wantUppers, UpperRecord{
				Name:   u.name,
				Base:   u.base,
				Path:   upperPath,
				Active: u.active,
			})
		}
		slices.SortFunc(wantUppers, func(a, b UpperRecord) int {
			return cmp.Compare(a.Name, b.Name)
		})

		wantMounts := make([]MountStatus, 0, len(mounts))
		myPID := int64(os.Getpid())
		for _, m := range mounts {
			resolvedID, mLock, err := st.ClaimMount(m.id)
			if err != nil {
				rt.Fatalf("ClaimMount(%s): %v", m.id, err)
			}
			claim, err := st.RegisterMountRecordClaimed(ctx, resolvedID, m.image, m.upperName, m.mountPoint, "", mLock, nil)
			if err != nil {
				rt.Fatalf("RegisterMountRecordClaimed(%s): %v", m.id, err)
			}
			wantEntries := []ReportEntry{}
			if m.published {
				if m.entries != nil {
					wantEntries = slices.Clone(m.entries)
				}
				if err := st.PublishMountReport(ctx, m.id, Report{Entries: wantEntries}); err != nil {
					rt.Fatalf("PublishMountReport(%s): %v", m.id, err)
				}
			}
			if m.live {
				liveClaims = append(liveClaims, struct {
					id    string
					claim *store.MountClaim
				}{id: m.id, claim: claim})
			} else {
				// Release lock fd without unlinking locks/mount-<id>.
				mLock.Close()
			}
			wantMounts = append(wantMounts, MountStatus{
				ID:             m.id,
				Live:           m.live,
				ForeignVersion: false,
				PID:            myPID,
				Image:          m.image,
				UpperName:      m.upperName,
				MountPoint:     m.mountPoint,
				Published:      m.published,
				Report:         Report{Entries: wantEntries},
			})
		}
		slices.SortFunc(wantMounts, func(a, b MountStatus) int {
			return cmp.Compare(a.ID, b.ID)
		})

		// Verify Refs `<==>`.
		gotRefs, err := ofs.Refs(ctx)
		if err != nil {
			rt.Fatalf("ofs.Refs: %v", err)
		}
		if gotRefs == nil || !slices.Equal(gotRefs, wantRefs) {
			rt.Fatalf("ofs.Refs = %+v, want %+v", gotRefs, wantRefs)
		}

		// Verify LocalImages `<==>`.
		gotLocals, err := ofs.LocalImages(ctx)
		if err != nil {
			rt.Fatalf("ofs.LocalImages: %v", err)
		}
		if gotLocals == nil || len(gotLocals) != len(wantLocals) {
			rt.Fatalf("ofs.LocalImages = %+v, want %+v", gotLocals, wantLocals)
		}
		for i, got := range gotLocals {
			want := wantLocals[i]
			if got.Digest != want.Digest || got.Reference != want.Reference {
				rt.Fatalf("LocalImages[%d] = %+v, want %+v", i, got, want)
			}
			if got.Created.Location() != time.UTC || got.Created.Unix() < beforeLoadUnix || got.Created.Unix() > afterLoadUnix {
				rt.Fatalf("LocalImages[%d].Created = %v (loc=%v), want UTC within [%d, %d]", i, got.Created, got.Created.Location(), beforeLoadUnix, afterLoadUnix)
			}
			if got.Platforms == nil || !slices.Equal(got.Platforms, want.Platforms) {
				rt.Fatalf("LocalImages[%d].Platforms = %+v, want %+v", i, got.Platforms, want.Platforms)
			}
		}

		// Verify Uppers `<==>` and zero leftover idle upper lock files.
		gotUppers, err := ofs.Uppers(ctx)
		if err != nil {
			rt.Fatalf("ofs.Uppers: %v", err)
		}
		if gotUppers == nil || !slices.Equal(gotUppers, wantUppers) {
			rt.Fatalf("ofs.Uppers = %+v, want %+v", gotUppers, wantUppers)
		}
		for _, u := range wantUppers {
			lockPath := filepath.Join(workDir, "locks", "upper-"+u.Name)
			_, statErr := os.Stat(lockPath)
			if u.Active && statErr != nil {
				rt.Fatalf("active upper lock %s missing: %v", lockPath, statErr)
			}
			if !u.Active && !errors.Is(statErr, os.ErrNotExist) {
				rt.Fatalf("idle upper lock %s left behind after Uppers(): %v", lockPath, statErr)
			}
		}

		// Verify Mounts and MountStatus `<==>` and dead mount lock inode preservation.
		deadInodes := make(map[string]os.FileInfo, len(wantMounts))
		for _, want := range wantMounts {
			if !want.Live {
				lockPath := filepath.Join(workDir, "locks", "mount-"+want.ID)
				fi, statErr := os.Stat(lockPath)
				if statErr != nil {
					rt.Fatalf("dead mount lock %s missing before Mounts(): %v", lockPath, statErr)
				}
				deadInodes[want.ID] = fi
			}
		}
		gotMounts, err := ofs.Mounts(ctx)
		if err != nil {
			rt.Fatalf("ofs.Mounts: %v", err)
		}
		if gotMounts == nil || len(gotMounts) != len(wantMounts) {
			rt.Fatalf("ofs.Mounts = %+v, want %+v", gotMounts, wantMounts)
		}
		for i, got := range gotMounts {
			want := wantMounts[i]
			assertMountStatusEqual(rt, got, want)
			if !want.Live {
				lockPath := filepath.Join(workDir, "locks", "mount-"+want.ID)
				fiAfterMounts, statErr := os.Stat(lockPath)
				if statErr != nil || !os.SameFile(deadInodes[want.ID], fiAfterMounts) {
					rt.Fatalf("dead mount lock %s unlinked or replaced by Mounts(): %v", lockPath, statErr)
				}
			}
			single, err := ofs.MountStatus(ctx, want.ID)
			if err != nil {
				rt.Fatalf("ofs.MountStatus(%s): %v", want.ID, err)
			}
			assertMountStatusEqual(rt, single, want)
			if !want.Live {
				lockPath := filepath.Join(workDir, "locks", "mount-"+want.ID)
				fiAfterSingle, statErr := os.Stat(lockPath)
				if statErr != nil || !os.SameFile(deadInodes[want.ID], fiAfterSingle) {
					rt.Fatalf("dead mount lock %s unlinked or replaced by MountStatus(): %v", lockPath, statErr)
				}
			}
		}

		if _, err := ofs.MountStatus(ctx, "never-registered"); !errors.Is(err, ErrMountNotFound) {
			rt.Fatalf("MountStatus(never-registered) = %v, want ErrMountNotFound", err)
		}
	})
}

func uniqueIterName(seq int) string {
	var buf [20]byte
	i := len(buf)
	n := seq
	if n == 0 {
		return "iter-0"
	}
	for n > 0 {
		i--
		buf[i] = byte('0' + (n % 10))
		n /= 10
	}
	return "iter-" + string(buf[i:])
}

func assertMountStatusEqual(tb interface {
	Fatalf(string, ...any)
}, got, want MountStatus) {
	if got.ID != want.ID || got.Live != want.Live || got.ForeignVersion != want.ForeignVersion ||
		got.PID != want.PID || got.Image != want.Image || got.UpperName != want.UpperName ||
		got.MountPoint != want.MountPoint || got.Published != want.Published ||
		got.Report.Entries == nil || !slices.Equal(got.Report.Entries, want.Report.Entries) {
		tb.Fatalf("MountStatus = %+v, want %+v", got, want)
	}
}

// Public OCIFS fault matrix across nil/zero handles, nil/canceled
// contexts, invalid/missing mount IDs, closed handles, and corrupt bookkeeping
// surfacing through root OCIFS methods.
func TestInspectPublicFaultMatrix(t *testing.T) {
	ctx := context.Background()

	for _, bad := range []*OCIFS{nil, {}} {
		if _, err := bad.Refs(ctx); !errors.Is(err, ErrNilStore) {
			t.Fatalf("Refs on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if _, err := bad.LocalImages(ctx); !errors.Is(err, ErrNilStore) {
			t.Fatalf("LocalImages on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if _, err := bad.Uppers(ctx); !errors.Is(err, ErrNilStore) {
			t.Fatalf("Uppers on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if _, err := bad.Mounts(ctx); !errors.Is(err, ErrNilStore) {
			t.Fatalf("Mounts on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if _, err := bad.MountStatus(ctx, "m1"); !errors.Is(err, ErrNilStore) {
			t.Fatalf("MountStatus on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if _, err := bad.Pull(ctx, "ok.io/team/app:v1"); !errors.Is(err, ErrNilStore) {
			t.Fatalf("Pull on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if _, err := bad.Resolve(ctx, "ok.io/team/app:v1"); !errors.Is(err, ErrNilStore) {
			t.Fatalf("Resolve on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if _, err := bad.LoadIndex(ctx, nil); !errors.Is(err, ErrNilStore) {
			t.Fatalf("LoadIndex on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if _, _, err := bad.Load(ctx, "absent"); !errors.Is(err, ErrNilStore) {
			t.Fatalf("Load on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if _, err := bad.Index(ctx, Digest{}); !errors.Is(err, ErrNilStore) {
			t.Fatalf("Index on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if _, err := bad.GC(ctx); !errors.Is(err, ErrNilStore) {
			t.Fatalf("GC on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if err := bad.RemoveRef(ctx, "ok.io/team/app:v1"); !errors.Is(err, ErrNilStore) {
			t.Fatalf("RemoveRef on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if err := bad.RemoveImage(ctx, Digest{}); !errors.Is(err, ErrNilStore) {
			t.Fatalf("RemoveImage on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if err := bad.RemoveUpper(ctx, "up"); !errors.Is(err, ErrNilStore) {
			t.Fatalf("RemoveUpper on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if _, err := bad.RemoveAll(ctx); !errors.Is(err, ErrNilStore) {
			t.Fatalf("RemoveAll on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if _, err := bad.Hold(ctx, nil); !errors.Is(err, ErrNilStore) {
			t.Fatalf("Hold on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if _, err := bad.BuildIndex(ctx, BuildSpec{}); !errors.Is(err, ErrNilStore) {
			t.Fatalf("BuildIndex on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		var carrierErrs []error
		for _, cerr := range bad.DiscoverCarriers(ctx, "ok.io/team/app:v1", Digest{}) {
			carrierErrs = append(carrierErrs, cerr)
		}
		if len(carrierErrs) != 1 || !errors.Is(carrierErrs[0], ErrNilStore) {
			t.Fatalf("DiscoverCarriers on nil/zero OCIFS = %v, want [ErrNilStore]", carrierErrs)
		}
		if _, err := bad.Export(ctx, "ok.io/team/app:v1"); !errors.Is(err, ErrNilStore) {
			t.Fatalf("Export on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if _, err := bad.Commit(ctx, "ok.io/team/app:v1"); !errors.Is(err, ErrNilStore) {
			t.Fatalf("Commit on nil/zero OCIFS = %v, want ErrNilStore", err)
		}
		if err := bad.Close(); err != nil {
			t.Fatalf("Close on nil/zero OCIFS = %v, want nil", err)
		}
		if got := bad.Registry(); got != nil {
			t.Fatalf("Registry on nil/zero OCIFS = %v, want nil", got)
		}
		if got := bad.Keychain(); got != nil {
			t.Fatalf("Keychain on nil/zero OCIFS = %v, want nil", got)
		}
		if st, wd, ed := bad.MountState(store.Internal{}); st != nil || wd != "" || ed != nil {
			t.Fatalf("MountState on nil/zero OCIFS = (%v, %q, %v), want nil/empty", st, wd, ed)
		}
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-inspect-faults"))
	workDir := filepath.Join(scratch, "work")
	ofs, err := New(WithWorkDir(workDir), WithAutoGC(false))
	if err != nil {
		t.Fatal(err)
	}

	// Nil context succeeds.
	var nilCtx context.Context
	if _, err := ofs.Refs(nilCtx); err != nil {
		t.Fatalf("Refs(nil): %v", err)
	}
	if _, err := ofs.LocalImages(nilCtx); err != nil {
		t.Fatalf("LocalImages(nil): %v", err)
	}
	if _, err := ofs.Uppers(nilCtx); err != nil {
		t.Fatalf("Uppers(nil): %v", err)
	}
	if _, err := ofs.Mounts(nilCtx); err != nil {
		t.Fatalf("Mounts(nil): %v", err)
	}
	if _, err := ofs.MountStatus(nilCtx, "absent"); !errors.Is(err, ErrMountNotFound) {
		t.Fatalf("MountStatus(nil, absent) = %v, want ErrMountNotFound", err)
	}

	// Canceled context fails with context.Canceled.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := ofs.Refs(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Refs(canceled) = %v, want context.Canceled", err)
	}
	if _, err := ofs.LocalImages(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("LocalImages(canceled) = %v, want context.Canceled", err)
	}
	if _, err := ofs.Uppers(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Uppers(canceled) = %v, want context.Canceled", err)
	}
	if _, err := ofs.Mounts(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Mounts(canceled) = %v, want context.Canceled", err)
	}
	if _, err := ofs.MountStatus(cctx, "m1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("MountStatus(canceled) = %v, want context.Canceled", err)
	}

	// Invalid mount IDs fail with ErrInvalidMountID; invalid upper names fail with ErrInvalidUpperName.
	for _, badID := range []string{"", ".", "..", "a/b", `a\b`, "id\x00", "id\x1f"} {
		if _, err := ofs.MountStatus(ctx, badID); !errors.Is(err, ErrInvalidMountID) {
			t.Fatalf("MountStatus(%q) = %v, want ErrInvalidMountID", badID, err)
		}
		if err := ofs.RemoveUpper(ctx, badID); !errors.Is(err, ErrInvalidUpperName) {
			t.Fatalf("RemoveUpper(%q) = %v, want ErrInvalidUpperName", badID, err)
		}
	}
	if ErrCommitUnsupported.Error() == "" || ErrInvalidUpperName.Error() != "ocifs: upper name is not a single path element" {
		t.Fatalf("unexpected exported sentinel strings: %q / %q", ErrCommitUnsupported, ErrInvalidUpperName)
	}
	if err := ofs.RemoveImage(ctx, Digest{Algorithm: "sha256", Hex: "not-a-digest"}); !errors.Is(err, ErrInvalidDigest) {
		t.Fatalf("RemoveImage(invalid digest) = %v, want ErrInvalidDigest", err)
	}
	ube := &UpperBaseError{
		Name:     "u1",
		Recorded: Digest{Algorithm: "sha256", Hex: strings.Repeat("aa", 32)},
		Base:     Digest{Algorithm: "sha256", Hex: strings.Repeat("bb", 32)},
	}
	var targetUBE *UpperBaseError
	if !errors.As(ube, &targetUBE) || targetUBE.Name != "u1" {
		t.Fatalf("UpperBaseError alias mismatch: %+v", targetUBE)
	}

	// Closed store handle surfaces fs.ErrClosed without leaking pando.ErrClosed.
	if err := ofs.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := ofs.Refs(ctx); !errors.Is(err, fs.ErrClosed) || errors.Is(err, pando.ErrClosed) {
		t.Fatalf("Refs after Close = %v, want fs.ErrClosed without pando.ErrClosed", err)
	}

	// Foreign-version mounts row surfaces ForeignVersion: true via OCIFS.Mounts / MountStatus.
	pdbForeign, err := pando.Open(filepath.Join(workDir, "bookkeeping", "db"), pando.Options{
		CrossProcess: &pando.CrossProcessOptions{},
	})
	if err != nil {
		t.Fatal(err)
	}
	err = pdbForeign.Update(ctx, func(tx *pando.Tx) error {
		tr, err := tx.Tree("mounts")
		if err != nil {
			return err
		}
		return tr.Put([]byte("future-mount"), []byte{99, 1, 2, 3})
	})
	_ = pdbForeign.Close()
	if err != nil {
		t.Fatal(err)
	}
	ofsForeign, err := New(WithWorkDir(workDir), WithAutoGC(false))
	if err != nil {
		t.Fatal(err)
	}
	fSt, err := ofsForeign.MountStatus(ctx, "future-mount")
	if err != nil {
		t.Fatalf("ofsForeign.MountStatus: %v", err)
	}
	if !fSt.ForeignVersion || fSt.Live || fSt.Report.Entries == nil || len(fSt.Report.Entries) != 0 {
		t.Fatalf("ofsForeign.MountStatus = %+v", fSt)
	}
	fList, err := ofsForeign.Mounts(ctx)
	if err != nil || len(fList) != 1 || !fList[0].ForeignVersion {
		t.Fatalf("ofsForeign.Mounts = (%+v, %v)", fList, err)
	}
	if err := ofsForeign.Close(); err != nil {
		t.Fatal(err)
	}

	// Corrupt on-disk bookkeeping rows surface ErrCorruptBookkeeping through OCIFS.
	pdb, err := pando.Open(filepath.Join(workDir, "bookkeeping", "db"), pando.Options{
		CrossProcess: &pando.CrossProcessOptions{},
	})
	if err != nil {
		t.Fatal(err)
	}
	err = pdb.Update(ctx, func(tx *pando.Tx) error {
		for _, item := range []struct {
			tree string
			k, v []byte
		}{
			{"refs", []byte("corrupt-ref-key"), []byte("bad")},
			{"localimages", []byte("corrupt-local-key"), []byte{1}},
			{"uppers", []byte("ok-name"), []byte("not-a-digest")},
			{"mounts", []byte("corrupt-v1"), []byte{1}},
			{"mounts", []byte("bad/mount-id"), []byte{1}},
		} {
			tr, err := tx.Tree(item.tree)
			if err != nil {
				return err
			}
			if err := tr.Put(item.k, item.v); err != nil {
				return err
			}
		}
		return nil
	})
	_ = pdb.Close()
	if err != nil {
		t.Fatal(err)
	}

	reopened, err := New(WithWorkDir(workDir), WithAutoGC(false))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()

	if _, err := reopened.Refs(ctx); !errors.Is(err, ErrCorruptBookkeeping) {
		t.Fatalf("reopened.Refs = %v, want ErrCorruptBookkeeping", err)
	}
	if _, err := reopened.LocalImages(ctx); !errors.Is(err, ErrCorruptBookkeeping) {
		t.Fatalf("reopened.LocalImages = %v, want ErrCorruptBookkeeping", err)
	}
	if _, err := reopened.Uppers(ctx); !errors.Is(err, ErrCorruptBookkeeping) {
		t.Fatalf("reopened.Uppers = %v, want ErrCorruptBookkeeping", err)
	}
	if _, err := reopened.Mounts(ctx); !errors.Is(err, ErrCorruptBookkeeping) {
		t.Fatalf("reopened.Mounts = %v, want ErrCorruptBookkeeping", err)
	}
	if _, err := reopened.MountStatus(ctx, "corrupt-v1"); !errors.Is(err, ErrCorruptBookkeeping) {
		t.Fatalf("reopened.MountStatus(corrupt-v1) = %v, want ErrCorruptBookkeeping", err)
	}
}

func TestOCIFSCanonicalDockerHubAndLocalRefsRoundTrip(t *testing.T) {
	ctx := context.Background()
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-inspect-dockerhub"))

	srcDir := filepath.Join(scratch, "src")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "hello.txt"), []byte("dockerhub-canonical"), 0o644); err != nil {
		t.Fatal(err)
	}
	idxApp, err := BuildIndex(ctx, BuildSpec{
		Config:    ImageConfig{Entrypoint: []string{"/app"}},
		Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: srcDir}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	idxAlp, err := BuildIndex(ctx, BuildSpec{
		Config:    ImageConfig{Entrypoint: []string{"/alp"}},
		Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: srcDir}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	idxBusy, err := BuildIndex(ctx, BuildSpec{
		Config:    ImageConfig{Entrypoint: []string{"/busy"}},
		Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: srcDir}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	idxLocal, err := BuildIndex(ctx, BuildSpec{
		Config:    ImageConfig{Entrypoint: []string{"/local"}},
		Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: srcDir}}}},
	})
	if err != nil {
		t.Fatal(err)
	}

	regHandler := registry.New(registry.Logger(log.New(io.Discard, "", 0)))
	regRT := handlerRoundTripper{h: regHandler}
	regClient := NewRegistry(WithTransport(regRT), WithGetenv(func(string) string { return "" }))
	if _, err := regClient.Push(ctx, "index.docker.io/team/app:v1", idxApp); err != nil {
		t.Fatal(err)
	}
	if _, err := regClient.Push(ctx, "index.docker.io/library/alpine:3.19", idxAlp); err != nil {
		t.Fatal(err)
	}
	if _, err := regClient.Push(ctx, "index.docker.io/library/busybox:latest", idxBusy); err != nil {
		t.Fatal(err)
	}

	var verifierRefs []string
	workDir := filepath.Join(scratch, "work")
	ofs, err := New(
		WithWorkDir(workDir),
		WithTransport(regRT),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
		WithAutoGC(false),
		WithGetenv(func(string) string { return "" }),
		WithVerifier(func(_ context.Context, id ResolvedIdentity) error {
			verifierRefs = append(verifierRefs, id.Reference)
			return nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	localDigest, err := ofs.LoadIndex(ctx, idxLocal)
	if err != nil {
		_ = ofs.Close()
		t.Fatal(err)
	}
	localRef := "ocifs.local/commits@" + localDigest.String()

	pullOrder := []string{
		"Docker.IO/team/app:v1",
		"INDEX.DOCKER.IO/alpine:3.19",
		"docker.io/busybox",
		localRef,
	}
	for _, ref := range pullOrder {
		if _, err := ofs.Pull(ctx, ref); err != nil {
			_ = ofs.Close()
			t.Fatalf("Pull(%q): %v", ref, err)
		}
	}
	if !slices.Equal(verifierRefs, pullOrder) {
		_ = ofs.Close()
		t.Fatalf("Verifier saw %v, want exact caller strings %v", verifierRefs, pullOrder)
	}

	refs, err := ofs.Refs(ctx)
	if err != nil {
		_ = ofs.Close()
		t.Fatalf("Refs(): %v", err)
	}
	wantRefs := []RefRecord{
		{
			Reference:  "index.docker.io/library/alpine:3.19",
			Registry:   "index.docker.io",
			Repository: "library/alpine",
			Identifier: "3.19",
			Digest:     idxAlp.Digest(),
		},
		{
			Reference:  "index.docker.io/library/busybox:latest",
			Registry:   "index.docker.io",
			Repository: "library/busybox",
			Identifier: "latest",
			Digest:     idxBusy.Digest(),
		},
		{
			Reference:  "index.docker.io/team/app:v1",
			Registry:   "index.docker.io",
			Repository: "team/app",
			Identifier: "v1",
			Digest:     idxApp.Digest(),
		},
		{
			Reference:  localRef,
			Registry:   "ocifs.local",
			Repository: "commits",
			Identifier: localDigest.String(),
			Digest:     localDigest,
		},
	}
	if !slices.Equal(refs, wantRefs) {
		_ = ofs.Close()
		t.Fatalf("Refs() = %+v, want %+v", refs, wantRefs)
	}
	if err := ofs.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen under PullNever with no transport: case-varied aliases hit the cache,
	// and mixed-case RemoveRef cleanly deletes every row.
	offline, err := New(
		WithWorkDir(workDir),
		WithPullPolicy(PullNever),
		WithDefaultPlatform(Platform{OS: "linux", Architecture: "amd64"}),
		WithAutoGC(false),
		WithGetenv(func(string) string { return "" }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = offline.Close() }()

	for _, alias := range []string{
		"docker.io/team/app:v1",
		"Docker.IO/alpine:3.19",
		"INDEX.DOCKER.IO/busybox:latest",
		"OCIFS.LOCAL/commits@" + localDigest.String(),
	} {
		if _, err := offline.Pull(ctx, alias); err != nil {
			t.Fatalf("offline Pull(%q): %v", alias, err)
		}
	}
	for _, rm := range pullOrder {
		if err := offline.RemoveRef(ctx, rm); err != nil {
			t.Fatalf("RemoveRef(%q): %v", rm, err)
		}
	}
	emptyRefs, err := offline.Refs(ctx)
	if err != nil || len(emptyRefs) != 0 {
		t.Fatalf("Refs() after RemoveRef = (%+v, %v), want empty", emptyRefs, err)
	}
}

func testPlatformImageWithOSVersion(t *testing.T, p v1.Platform, file, content string) v1.Image {
	t.Helper()
	img := testPlatformImage(t, p, file, content)
	cf, err := img.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	cf = cf.DeepCopy()
	cf.OSVersion = p.OSVersion
	img, err = mutate.ConfigFile(img, cf)
	if err != nil {
		t.Fatal(err)
	}
	return mutate.MediaType(img, types.OCIManifestSchema1)
}

func TestOCIFSLocalImagesPreservesOSVersion(t *testing.T) {
	ctx := context.Background()
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-inspect-osversion"))

	win20348Pl := v1.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"}
	win17763Pl := v1.Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.17763.1"}
	linuxAmd64Pl := v1.Platform{OS: "linux", Architecture: "amd64"}

	win20348Img := testPlatformImageWithOSVersion(t, win20348Pl, "bin/app.exe", "win-20348")
	win17763Img := testPlatformImageWithOSVersion(t, win17763Pl, "bin/app.exe", "win-17763")
	linuxAmd64Img := testPlatformImageWithOSVersion(t, linuxAmd64Pl, "bin/app", "linux-amd64")

	win20348Hash, err := win20348Img.Digest()
	if err != nil {
		t.Fatal(err)
	}
	win17763Hash, err := win17763Img.Digest()
	if err != nil {
		t.Fatal(err)
	}
	linuxAmd64Hash, err := linuxAmd64Img.Digest()
	if err != nil {
		t.Fatal(err)
	}
	win20348Dig := oci.FromV1Hash(win20348Hash)
	win17763Dig := oci.FromV1Hash(win17763Hash)
	linuxAmd64Dig := oci.FromV1Hash(linuxAmd64Hash)

	regHandler := registry.New(registry.Logger(log.New(io.Discard, "", 0)))
	regRT := handlerRoundTripper{h: regHandler}

	// 1. Push standalone windows/amd64 (OSVersion 10.0.20348.1) manifest,
	//    a multi-platform index (linux/amd64 + windows/amd64:10.0.20348.1),
	//    and an index with two windows/amd64 entries differing by OSVersion in reverse order.
	soloRef, err := name.ParseReference("osv.test.invalid/team/solo-win:v1")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(soloRef, win20348Img, remote.WithTransport(regRT)); err != nil {
		t.Fatal(err)
	}

	pLinux := linuxAmd64Pl
	pWin20348 := win20348Pl
	pWin17763 := win17763Pl
	multiII := mutate.AppendManifests(
		mutate.IndexMediaType(v1.ImageIndex(empty.Index), types.OCIImageIndex),
		mutate.IndexAddendum{Add: win20348Img, Descriptor: v1.Descriptor{Platform: &pWin20348}},
		mutate.IndexAddendum{Add: linuxAmd64Img, Descriptor: v1.Descriptor{Platform: &pLinux}},
	)
	twoWinII := mutate.AppendManifests(
		mutate.IndexMediaType(v1.ImageIndex(empty.Index), types.OCIImageIndex),
		mutate.IndexAddendum{Add: win20348Img, Descriptor: v1.Descriptor{Platform: &pWin20348}},
		mutate.IndexAddendum{Add: win17763Img, Descriptor: v1.Descriptor{Platform: &pWin17763}},
		mutate.IndexAddendum{Add: linuxAmd64Img, Descriptor: v1.Descriptor{Platform: &pLinux}},
	)
	twoWinHash, err := twoWinII.Digest()
	if err != nil {
		t.Fatal(err)
	}
	twoWinDig := oci.FromV1Hash(twoWinHash)

	twoWinRef, err := name.ParseReference("osv.test.invalid/team/two-win:v1")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.WriteIndex(twoWinRef, twoWinII, remote.WithTransport(regRT)); err != nil {
		t.Fatal(err)
	}

	workDir := filepath.Join(scratch, "work")
	ofs, err := New(
		WithWorkDir(workDir),
		WithTransport(regRT),
		WithDefaultPlatform(Platform{OS: "windows", Architecture: "amd64"}),
		WithAutoGC(false),
		WithGetenv(func(string) string { return "" }),
	)
	if err != nil {
		t.Fatal(err)
	}

	// Load multi-platform index (linux/amd64 + windows/amd64:10.0.20348.1) via store.LoadIndex -> OCIFS.Index -> OCIFS.LoadIndex.
	st, _, _ := ofs.MountState(store.Internal{})
	multiDig, err := st.LoadIndex(ctx, multiII)
	if err != nil {
		_ = ofs.Close()
		t.Fatal(err)
	}
	multiIdx, err := ofs.Index(ctx, multiDig)
	if err != nil {
		_ = ofs.Close()
		t.Fatal(err)
	}
	if gotMulti, err := ofs.LoadIndex(ctx, multiIdx); err != nil || gotMulti != multiDig {
		_ = ofs.Close()
		t.Fatalf("LoadIndex(multiIdx) = (%s, %v), want %s", gotMulti, err, multiDig)
	}

	// Pull standalone windows/amd64:10.0.20348.1 manifest and both windows variants of twoWinRef so all blobs reside in store CAS.
	pulledSolo, err := ofs.Pull(ctx, soloRef.Name(), PullWithPlatform(Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"}))
	if err != nil {
		_ = ofs.Close()
		t.Fatal(err)
	}
	if pulledSolo.Digest() != win20348Dig {
		_ = ofs.Close()
		t.Fatalf("pulledSolo.Digest() = %s, want %s", pulledSolo.Digest(), win20348Dig)
	}
	for _, osv := range []string{"10.0.20348.1", "10.0.17763.1"} {
		if _, err := ofs.Pull(ctx, twoWinRef.Name(), PullWithPlatform(Platform{OS: "windows", Architecture: "amd64", OSVersion: osv})); err != nil {
			_ = ofs.Close()
			t.Fatalf("Pull(twoWinRef, %s): %v", osv, err)
		}
	}

	// On Unix hosts where Commit is supported, commit an upper over the standalone windows/amd64:10.0.20348.1 image
	// so a live public-API committed standalone manifest root is also verified.
	var committedWinDig Digest
	upperDir := filepath.Join(scratch, "win-upper")
	if err := os.MkdirAll(upperDir, 0o755); err != nil {
		_ = ofs.Close()
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(upperDir, "patch.txt"), []byte("win-commit"), 0o644); err != nil {
		_ = ofs.Close()
		t.Fatal(err)
	}
	committedImg, commitErr := ofs.Commit(
		ctx,
		soloRef.Name(),
		CommitWithPlatform(Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"}),
		CommitWithUpperDir(upperDir),
	)
	if commitErr != nil && !errors.Is(commitErr, ErrCommitUnsupported) {
		_ = ofs.Close()
		t.Fatalf("Commit(windows/amd64:10.0.20348.1): %v", commitErr)
	}
	if commitErr == nil {
		committedWinDig = committedImg.Digest()
	}

	if err := ofs.Close(); err != nil {
		t.Fatal(err)
	}

	// Register standalone win20348Dig and twoWinDig in localimages portably across all OSes.
	pdb, err := pando.Open(filepath.Join(workDir, "bookkeeping", "db"), pando.Options{
		CrossProcess: &pando.CrossProcessOptions{},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Version 1 localimages value: version byte 1 + varint-encoded unix timestamp 0 (0x01, 0x00).
	err = pdb.Update(ctx, func(tx *pando.Tx) error {
		tr, err := tx.Tree("localimages")
		if err != nil {
			return err
		}
		for _, d := range []Digest{win20348Dig, twoWinDig} {
			k := []byte(d.Algorithm + "\x00" + d.Hex)
			if err := tr.Put(k, []byte{1, 0}); err != nil {
				return err
			}
		}
		return nil
	})
	_ = pdb.Close()
	if err != nil {
		t.Fatal(err)
	}

	ofsCheck, err := New(
		WithWorkDir(workDir),
		WithPullPolicy(PullNever),
		WithDefaultPlatform(Platform{OS: "windows", Architecture: "amd64"}),
		WithAutoGC(false),
		WithGetenv(func(string) string { return "" }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ofsCheck.Close() }()

	locals, err := ofsCheck.LocalImages(ctx)
	if err != nil {
		t.Fatalf("ofsCheck.LocalImages: %v", err)
	}
	byDigest := make(map[Digest]LocalImageRecord, len(locals))
	for _, rec := range locals {
		byDigest[rec.Digest] = rec
	}

	// A. Standalone manifest preserves OSVersion and matches ofs.Index(ctx, d).Platforms().
	wantSoloPlats := []PlatformImage{{
		Platform: Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"},
		Digest:   win20348Dig,
	}}
	soloIdx, err := ofsCheck.Index(ctx, win20348Dig)
	if err != nil {
		t.Fatalf("ofsCheck.Index(win20348Dig): %v", err)
	}
	if !slices.Equal(byDigest[win20348Dig].Platforms, wantSoloPlats) || !slices.Equal(soloIdx.Platforms(), wantSoloPlats) {
		t.Fatalf("standalone windows LocalImages=%+v Index.Platforms=%+v, want %+v",
			byDigest[win20348Dig].Platforms, soloIdx.Platforms(), wantSoloPlats)
	}

	if !committedWinDig.IsZero() {
		wantCommittedPlats := []PlatformImage{{
			Platform: Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"},
			Digest:   committedWinDig,
		}}
		committedIdx, err := ofsCheck.Index(ctx, committedWinDig)
		if err != nil {
			t.Fatalf("ofsCheck.Index(committedWinDig): %v", err)
		}
		if !slices.Equal(byDigest[committedWinDig].Platforms, wantCommittedPlats) || !slices.Equal(committedIdx.Platforms(), wantCommittedPlats) {
			t.Fatalf("committed standalone windows LocalImages=%+v Index.Platforms=%+v, want %+v",
				byDigest[committedWinDig].Platforms, committedIdx.Platforms(), wantCommittedPlats)
		}
	}

	// B. Multi-platform index preserves OSVersion and matches both ofs.Index(ctx, d).Platforms() and ofs.Resolve(ctx, LocalRef(d)).Platforms.
	wantMultiPlats := []PlatformImage{
		{Platform: Platform{OS: "linux", Architecture: "amd64"}, Digest: linuxAmd64Dig},
		{Platform: Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"}, Digest: win20348Dig},
	}
	reloadedMultiIdx, err := ofsCheck.Index(ctx, multiDig)
	if err != nil {
		t.Fatalf("ofsCheck.Index(multiDig): %v", err)
	}
	resolvedMulti, err := ofsCheck.Resolve(ctx, LocalRef(multiDig))
	if err != nil {
		t.Fatalf("ofsCheck.Resolve(LocalRef(multiDig)): %v", err)
	}
	if !slices.Equal(byDigest[multiDig].Platforms, wantMultiPlats) ||
		!slices.Equal(reloadedMultiIdx.Platforms(), wantMultiPlats) ||
		!slices.Equal(resolvedMulti.Platforms, wantMultiPlats) {
		t.Fatalf("multi-platform LocalImages=%+v Index=%+v Resolve=%+v, want %+v",
			byDigest[multiDig].Platforms, reloadedMultiIdx.Platforms(), resolvedMulti.Platforms, wantMultiPlats)
	}

	// C. Same-os/arch multi-OSVersion index preserves both OSVersions in OSVersion tie-break order, matching ofs.Resolve(ctx, LocalRef(d)).Platforms.
	wantTwoWinPlats := []PlatformImage{
		{Platform: Platform{OS: "linux", Architecture: "amd64"}, Digest: linuxAmd64Dig},
		{Platform: Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.17763.1"}, Digest: win17763Dig},
		{Platform: Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348.1"}, Digest: win20348Dig},
	}
	resolvedTwoWin, err := ofsCheck.Resolve(ctx, LocalRef(twoWinDig))
	if err != nil {
		t.Fatalf("ofsCheck.Resolve(LocalRef(twoWinDig)): %v", err)
	}
	if !slices.Equal(byDigest[twoWinDig].Platforms, wantTwoWinPlats) ||
		!slices.Equal(resolvedTwoWin.Platforms, wantTwoWinPlats) {
		t.Fatalf("two-win LocalImages=%+v Resolve=%+v, want %+v",
			byDigest[twoWinDig].Platforms, resolvedTwoWin.Platforms, wantTwoWinPlats)
	}
}
