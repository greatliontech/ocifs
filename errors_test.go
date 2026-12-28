package ocifs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	ggcr_transport "github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/greatliontech/oslock"
	"pgregory.net/rapid"

	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/scratchtest"
	"github.com/greatliontech/ocifs/internal/store"
)

const errRootTestCause Error = "underlying root test cause"

func TestOcifsStructuredErrorTypes(t *testing.T) {
	digA := Digest{Algorithm: "sha256", Hex: strings.Repeat("a", 64)}
	digB := Digest{Algorithm: "sha256", Hex: strings.Repeat("b", 64)}
	plat := Platform{OS: "linux", Architecture: "amd64"}

	// 1. AuthError across nil receiver, all 7 kinds + unknown kind, Error(), Is(), Unwrap().
	var nilAE *AuthError
	if nilAE.Error() != string(ErrAuth) || nilAE.Unwrap() != nil || nilAE.Is(ErrAuth) {
		t.Fatalf("nil AuthError behavior wrong: %q / %v / %v", nilAE.Error(), nilAE.Unwrap(), nilAE.Is(ErrAuth))
	}
	execCause := &exec.Error{Name: "docker-credential-vault", Err: exec.ErrNotFound}
	authCases := []struct {
		err     *AuthError
		kindStr string
		wantStr string
	}{
		{
			err:     &AuthError{Kind: AuthConfigTooLarge, Source: "DOCKER_AUTH_CONFIG"},
			kindStr: "config_too_large",
			wantStr: `ocifs: auth config exceeds ` + strconv.Itoa(MaxAuthConfigBytes) + ` bytes: "DOCKER_AUTH_CONFIG"`,
		},
		{
			err:     &AuthError{Kind: AuthConfigParse, Source: "/etc/auth.json", detail: "unexpected EOF"},
			kindStr: "config_parse",
			wantStr: `ocifs: auth parsing config: "/etc/auth.json": unexpected EOF`,
		},
		{
			err:     &AuthError{Kind: AuthInvalidBase64, Source: "DOCKER_AUTH_CONFIG", detail: "missing ':' separator"},
			kindStr: "invalid_base64",
			wantStr: `ocifs: auth invalid base64 auth entry: "DOCKER_AUTH_CONFIG": missing ':' separator`,
		},
		{
			err:     &AuthError{Kind: AuthInvalidHelperName, Source: "../evil"},
			kindStr: "invalid_helper_name",
			wantStr: `ocifs: auth invalid credential helper name: "../evil"`,
		},
		{
			err:     &AuthError{Kind: AuthHelperExec, Source: "docker-credential-vault", Err: execCause, detail: "stderr msg"},
			kindStr: "helper_exec",
			wantStr: `ocifs: auth credential helper execution failed: "docker-credential-vault": ` + execCause.Error() + `: stderr msg`,
		},
		{
			err:     &AuthError{Kind: AuthHelperOutputTooLarge, Source: "docker-credential-flood"},
			kindStr: "helper_output_too_large",
			wantStr: `ocifs: auth credential helper output exceeds ` + strconv.Itoa(MaxAuthHelperBytes) + ` bytes: "docker-credential-flood"`,
		},
		{
			err:     &AuthError{Kind: AuthHelperOutputParse, Source: "docker-credential-bad", detail: "invalid character"},
			kindStr: "helper_output_parse",
			wantStr: `ocifs: auth parsing credential helper output: "docker-credential-bad": invalid character`,
		},
		{
			err:     &AuthError{Kind: AuthErrorKind(77)},
			kindStr: "auth_error_kind(77)",
			wantStr: "ocifs: auth auth_error_kind(77)",
		},
	}
	for _, tc := range authCases {
		if ks := tc.err.Kind.String(); ks != tc.kindStr {
			t.Fatalf("AuthErrorKind.String() = %q, want %q", ks, tc.kindStr)
		}
		if s := tc.err.Error(); s != tc.wantStr {
			t.Fatalf("AuthError.Error() = %q, want %q", s, tc.wantStr)
		}
		if !errors.Is(tc.err, ErrAuth) || errors.Is(tc.err, ErrRegistry) {
			t.Fatalf("AuthError.Is wrong for %v", tc.err.Kind)
		}
	}
	if !errors.Is(authCases[4].err, exec.ErrNotFound) {
		t.Fatal("AuthError lost exec.ErrNotFound in Unwrap")
	}

	// 2. TagTakenError across nil receiver, Error(), Is(ErrTagTaken).
	var nilTTE *TagTakenError
	if nilTTE.Error() != string(ErrTagTaken) || nilTTE.Is(ErrTagTaken) {
		t.Fatalf("nil TagTakenError behavior wrong")
	}
	tte := &TagTakenError{Reference: "ghcr.io/org/app:v1", Existing: digA, Incoming: digB}
	wantTTE := `ocifs: push "ghcr.io/org/app:v1" holds ` + digA.String() + `, incoming index is ` + digB.String()
	if s := tte.Error(); s != wantTTE {
		t.Fatalf("TagTakenError.Error() = %q, want %q", s, wantTTE)
	}
	if !errors.Is(tte, ErrTagTaken) || errors.Is(tte, ErrRegistry) {
		t.Fatal("TagTakenError.Is wrong")
	}

	// 3. CarrierError across nil receiver, all 9 kinds + unknown kind, Error(), Is().
	var nilCE *CarrierError
	if nilCE.Error() != string(ErrRejectedCarrier) || nilCE.Is(ErrRejectedCarrier) {
		t.Fatalf("nil CarrierError behavior wrong")
	}
	carrierCases := []struct {
		err     *CarrierError
		kindStr string
		wantStr string
	}{
		{
			err:     &CarrierError{Kind: CarrierInvalidReferrerDigest, Where: "referrer sha256:00", detail: "sha256:00"},
			kindStr: "invalid_referrer_digest",
			wantStr: "ocifs: carrier referrer sha256:00: invalid referrer digest: sha256:00",
		},
		{
			err:     &CarrierError{Kind: CarrierUnexpectedIndex, Where: "tag sha256-aa.sig", detail: "application/vnd.oci.image.index.v1+json"},
			kindStr: "unexpected_index",
			wantStr: "ocifs: carrier tag sha256-aa.sig: unexpected index media type: application/vnd.oci.image.index.v1+json",
		},
		{
			err:     &CarrierError{Kind: CarrierCorruptManifest, Where: "referrer " + digA.String(), detail: "bad json"},
			kindStr: "corrupt_manifest",
			wantStr: "ocifs: carrier referrer " + digA.String() + ": corrupt carrier manifest: bad json",
		},
		{
			err:     &CarrierError{Kind: CarrierMissingConfig, Where: "tag sha256-aa.sig"},
			kindStr: "missing_config",
			wantStr: "ocifs: carrier tag sha256-aa.sig: carrier manifest missing config descriptor",
		},
		{
			err:     &CarrierError{Kind: CarrierLayerCount, Where: "referrer " + digA.String(), detail: "2 layers, want 1"},
			kindStr: "layer_count",
			wantStr: "ocifs: carrier referrer " + digA.String() + ": invalid carrier layer count: 2 layers, want 1",
		},
		{
			err:     &CarrierError{Kind: CarrierSizeOutOfBounds, Where: "tag sha256-aa.sig layer 0", Size: MaxCarrierBytes + 1},
			kindStr: "size_out_of_bounds",
			wantStr: "ocifs: carrier tag sha256-aa.sig layer 0: carrier size " + strconv.Itoa(MaxCarrierBytes+1) + " out of bounds [0, " + strconv.Itoa(MaxCarrierBytes) + "]",
		},
		{
			err:     &CarrierError{Kind: CarrierInvalidLayerDigest, Where: "tag sha256-aa.sig layer 0", detail: "sha256:bad"},
			kindStr: "invalid_layer_digest",
			wantStr: "ocifs: carrier tag sha256-aa.sig layer 0: invalid carrier layer digest: sha256:bad",
		},
		{
			err:     &CarrierError{Kind: CarrierMissingLayerBlob, Where: "referrer " + digA.String()},
			kindStr: "missing_layer_blob",
			wantStr: "ocifs: carrier referrer " + digA.String() + ": missing carrier layer blob",
		},
		{
			err:     &CarrierError{Kind: CarrierCorruptLayerBlob, Where: "referrer " + digA.String()},
			kindStr: "corrupt_layer_blob",
			wantStr: "ocifs: carrier referrer " + digA.String() + ": corrupt carrier layer blob",
		},
		{
			err:     &CarrierError{Kind: CarrierErrorKind(99)},
			kindStr: "carrier_error_kind(99)",
			wantStr: "ocifs: carrier: carrier_error_kind(99)",
		},
	}
	for _, tc := range carrierCases {
		if ks := tc.err.Kind.String(); ks != tc.kindStr {
			t.Fatalf("CarrierErrorKind.String() = %q, want %q", ks, tc.kindStr)
		}
		if s := tc.err.Error(); s != tc.wantStr {
			t.Fatalf("CarrierError.Error() = %q, want %q", s, tc.wantStr)
		}
		if !errors.Is(tc.err, ErrRejectedCarrier) || errors.Is(tc.err, ErrRegistry) || errors.Is(tc.err, ErrInvalidReference) {
			t.Fatalf("CarrierError.Is wrong for %v", tc.err.Kind)
		}
		if errors.Unwrap(tc.err) != nil {
			t.Fatalf("CarrierError(%v) unexpectedly unwrapped %v", tc.err.Kind, errors.Unwrap(tc.err))
		}
	}

	// 4. BuildError across nil receiver, all 13 kinds + unknown kind, Error(), Unwrap(),
	//    and exact Is(ErrBuildSpec) / Is(ErrInvalidCompression) partition!
	var nilBE *BuildError
	if nilBE.Error() != string(ErrBuildSpec) || nilBE.Unwrap() != nil || nilBE.Is(ErrBuildSpec) || nilBE.Is(ErrInvalidCompression) {
		t.Fatalf("nil BuildError behavior wrong")
	}
	buildCases := []struct {
		err      *BuildError
		kindStr  string
		wantStr  string
		wantSpec bool
		wantComp bool
	}{
		{
			err:      &BuildError{Kind: BuildInvalidCompression, LayerIndex: -1, detail: "compression 9"},
			kindStr:  "invalid_compression",
			wantStr:  "ocifs: build: unsupported compression: compression 9",
			wantSpec: true,
			wantComp: true,
		},
		{
			err:      &BuildError{Kind: BuildEmptyPlatforms, LayerIndex: -1},
			kindStr:  "empty_platforms",
			wantStr:  "ocifs: build: at least one platform is required",
			wantSpec: true,
		},
		{
			err:      &BuildError{Kind: BuildInvalidPlatform, Platform: Platform{OS: "BAD"}, LayerIndex: -1, Err: errRootTestCause},
			kindStr:  "invalid_platform",
			wantStr:  `ocifs: build platform "BAD/": invalid platform: underlying root test cause`,
			wantSpec: true,
		},
		{
			err:      &BuildError{Kind: BuildInvalidConfig, Platform: plat, LayerIndex: -1, Path: "/bin/../x", detail: "must be clean"},
			kindStr:  "invalid_config",
			wantStr:  `ocifs: build platform "linux/amd64": invalid image config: path "/bin/../x": must be clean`,
			wantSpec: true,
		},
		{
			err:      &BuildError{Kind: BuildInvalidBaseSpec, Platform: plat, LayerIndex: -1, Path: "r.io/a:v1"},
			kindStr:  "invalid_base_spec",
			wantStr:  `ocifs: build platform "linux/amd64": invalid base specification: path "r.io/a:v1"`,
			wantSpec: true,
		},
		{
			err:      &BuildError{Kind: BuildInvalidLayerSpec, Platform: plat, LayerIndex: 0, Path: "bad", detail: "must be absolute"},
			kindStr:  "invalid_layer_spec",
			wantStr:  `ocifs: build platform "linux/amd64" layer 0: invalid layer specification: path "bad": must be absolute`,
			wantSpec: true,
		},
		{
			err:      &BuildError{Kind: BuildBaseFetch, Platform: plat, LayerIndex: -1, Path: "r.io/a@" + digA.String(), Err: errRootTestCause},
			kindStr:  "base_fetch",
			wantStr:  `ocifs: build platform "linux/amd64": fetching remote base: path "r.io/a@` + digA.String() + `": underlying root test cause`,
			wantSpec: false,
		},
		{
			err:      &BuildError{Kind: BuildBasePlatformMismatch, Platform: plat, LayerIndex: -1},
			kindStr:  "base_platform_mismatch",
			wantStr:  `ocifs: build platform "linux/amd64": base platform mismatch`,
			wantSpec: false,
		},
		{
			err:      &BuildError{Kind: BuildBaseArtifactInvalid, Platform: plat, LayerIndex: -1, detail: "nested index"},
			kindStr:  "base_artifact_invalid",
			wantStr:  `ocifs: build platform "linux/amd64": invalid base artifact: nested index`,
			wantSpec: false,
		},
		{
			err:      &BuildError{Kind: BuildLayerWalk, Platform: plat, LayerIndex: 1, Path: "dev/fifo"},
			kindStr:  "layer_walk",
			wantStr:  `ocifs: build platform "linux/amd64" layer 1: packaging layer directory: path "dev/fifo"`,
			wantSpec: false,
		},
		{
			err:      &BuildError{Kind: BuildSymlink, Platform: plat, LayerIndex: 0, Path: "bin/link"},
			kindStr:  "symlink",
			wantStr:  `ocifs: build platform "linux/amd64" layer 0: invalid or disallowed symbolic link: path "bin/link"`,
			wantSpec: false,
		},
		{
			err:      &BuildError{Kind: BuildCaseCollision, Platform: plat, LayerIndex: 0, Path: "app/readme"},
			kindStr:  "case_collision",
			wantStr:  `ocifs: build platform "linux/amd64" layer 0: case-colliding layer paths: path "app/readme"`,
			wantSpec: false,
		},
		{
			err:      &BuildError{Kind: BuildMissingRequiredPath, Platform: plat, LayerIndex: -1, Path: "/bin/app"},
			kindStr:  "missing_required_path",
			wantStr:  `ocifs: build platform "linux/amd64": required path not found in layer: path "/bin/app"`,
			wantSpec: false,
		},
		{
			err:      &BuildError{Kind: BuildErrorKind(111), LayerIndex: -1},
			kindStr:  "build_error_kind(111)",
			wantStr:  "ocifs: build: build_error_kind(111)",
			wantSpec: false,
		},
	}
	for _, tc := range buildCases {
		if ks := tc.err.Kind.String(); ks != tc.kindStr {
			t.Fatalf("BuildErrorKind.String() = %q, want %q", ks, tc.kindStr)
		}
		if s := tc.err.Error(); s != tc.wantStr {
			t.Fatalf("BuildError.Error() = %q, want %q", s, tc.wantStr)
		}
		if got := errors.Is(tc.err, ErrBuildSpec); got != tc.wantSpec {
			t.Fatalf("BuildError(%v).Is(ErrBuildSpec) = %v, want %v", tc.err.Kind, got, tc.wantSpec)
		}
		if got := errors.Is(tc.err, ErrInvalidCompression); got != tc.wantComp {
			t.Fatalf("BuildError(%v).Is(ErrInvalidCompression) = %v, want %v", tc.err.Kind, got, tc.wantComp)
		}
		if tc.err.Err != nil && !errors.Is(tc.err, errRootTestCause) {
			t.Fatalf("BuildError(%v) lost causal Unwrap", tc.err.Kind)
		}
	}
}

func TestPropertyBuildErrorPartition(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		kind := BuildErrorKind(rapid.Uint8Range(0, 15).Draw(rt, "kind"))
		layerIdx := rapid.IntRange(-1, 4).Draw(rt, "layerIdx")
		be := &BuildError{
			Kind:       kind,
			Platform:   Platform{OS: "linux", Architecture: "amd64"},
			LayerIndex: layerIdx,
			Path:       rapid.StringN(0, 12, 12).Draw(rt, "path"),
		}
		gotSpec := errors.Is(be, ErrBuildSpec)
		wantSpec := kind <= BuildInvalidLayerSpec
		if gotSpec != wantSpec {
			rt.Fatalf("BuildError(%v).Is(ErrBuildSpec) = %v, want %v", kind, gotSpec, wantSpec)
		}
		gotComp := errors.Is(be, ErrInvalidCompression)
		if gotComp != (kind == BuildInvalidCompression) {
			rt.Fatalf("BuildError(%v).Is(ErrInvalidCompression) = %v", kind, gotComp)
		}
		if be.Error() == "" || be.Kind.String() == "" {
			rt.Fatal("empty BuildError projection")
		}
	})
}

func TestRootStructuredErrorEmitterMatrix(t *testing.T) {
	ctx := context.Background()
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-root-error-emitters"))

	// 1. Nil receiver / handle sentinels across OCIFS, Image, Index, Registry, ReadLayout, WriteLayout.
	var nilReg *Registry
	if _, err := nilReg.Resolve(ctx, "ghcr.io/org/app:v1"); !errors.Is(err, ErrNilRegistry) {
		t.Fatalf("nilReg.Resolve = %v, want ErrNilRegistry", err)
	}
	if _, err := nilReg.ListTags(ctx, "ghcr.io/org/app"); !errors.Is(err, ErrNilRegistry) {
		t.Fatalf("nilReg.ListTags = %v, want ErrNilRegistry", err)
	}
	if _, err := nilReg.Push(ctx, "ghcr.io/org/app:v1", nil); !errors.Is(err, ErrNilRegistry) {
		t.Fatalf("nilReg.Push = %v, want ErrNilRegistry", err)
	}
	for _, cerr := range nilReg.DiscoverCarriers(ctx, "ghcr.io/org/app", SHA256Bytes([]byte("x"))) {
		if !errors.Is(cerr, ErrNilRegistry) {
			t.Fatalf("nilReg.DiscoverCarriers = %v, want ErrNilRegistry", cerr)
		}
	}

	reg := NewRegistry()
	if _, err := reg.Push(ctx, "ghcr.io/org/app:v1", nil); !errors.Is(err, ErrNilIndex) {
		t.Fatalf("reg.Push(nil Index) = %v, want ErrNilIndex", err)
	}

	var nilIdx *Index
	if err := nilIdx.WriteLayout(filepath.Join(scratch, "out")); !errors.Is(err, ErrNilIndex) {
		t.Fatalf("nilIdx.WriteLayout = %v, want ErrNilIndex", err)
	}
	if _, err := nilIdx.ConfigFile(SHA256Bytes([]byte("x"))); !errors.Is(err, ErrNilIndex) {
		t.Fatalf("nilIdx.ConfigFile = %v, want ErrNilIndex", err)
	}
	if _, err := ReadLayout(ctx, "   "); !errors.Is(err, ErrEmptyPath) {
		t.Fatalf("ReadLayout(empty) = %v, want ErrEmptyPath", err)
	}

	tree := filepath.Join(scratch, "tree")
	if err := os.MkdirAll(filepath.Join(tree, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tree, "bin", "app"), []byte("ok"), 0o755); err != nil {
		t.Fatal(err)
	}
	validIdx, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: tree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := validIdx.WriteLayout("  "); !errors.Is(err, ErrEmptyPath) {
		t.Fatalf("WriteLayout(empty) = %v, want ErrEmptyPath", err)
	}
	existingDir := filepath.Join(scratch, "existing-layout")
	if err := os.MkdirAll(existingDir, 0o755); err != nil {
		t.Fatal(err)
	}
	var pathErr *os.PathError
	if err := validIdx.WriteLayout(existingDir); !errors.Is(err, fs.ErrExist) || !errors.As(err, &pathErr) || pathErr.Op != "layout" {
		t.Fatalf("WriteLayout(existing) = %v, want *os.PathError{Op: layout, Err: fs.ErrExist}", err)
	}

	ofs, err := New(WithWorkDir(filepath.Join(scratch, "store")), WithPullPolicy(PullNever))
	if err != nil {
		t.Fatal(err)
	}
	defer ofs.Close()

	if _, err := ofs.LoadIndex(ctx, nil); !errors.Is(err, ErrNilIndex) {
		t.Fatalf("ofs.LoadIndex(nil) = %v, want ErrNilIndex", err)
	}
	if _, _, err := ofs.Load(ctx, ""); !errors.Is(err, ErrEmptyPath) {
		t.Fatalf("ofs.Load(empty) = %v, want ErrEmptyPath", err)
	}
	if _, err := ofs.Hold(ctx, nil); !errors.Is(err, ErrNilImage) {
		t.Fatalf("ofs.Hold(nil) = %v, want ErrNilImage", err)
	}
	var nilImg *Image
	if _, err := nilImg.Index(ctx); !errors.Is(err, ErrNilImage) {
		t.Fatalf("nilImg.Index = %v, want ErrNilImage", err)
	}

	// 2. BuildIndex schema (ErrBuildSpec == true) vs operational (ErrBuildSpec == false) emitters.
	posUID := 1000
	negUID := -1
	badMode := fs.ModeDir | 0o755
	fileNotDir := filepath.Join(scratch, "regular-file")
	if err := os.WriteFile(fileNotDir, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	absentDir := filepath.Join(scratch, "does-not-exist")

	buildEmitterCases := []struct {
		name     string
		spec     BuildSpec
		wantKind BuildErrorKind
		wantSpec bool
		wantComp bool
	}{
		{
			name:     "schema_invalid_compression",
			spec:     BuildSpec{Compression: Compression(77), Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {}}},
			wantKind: BuildInvalidCompression,
			wantSpec: true,
			wantComp: true,
		},
		{
			name:     "schema_empty_platforms",
			spec:     BuildSpec{},
			wantKind: BuildEmptyPlatforms,
			wantSpec: true,
		},
		{
			name:     "schema_invalid_platform_key",
			spec:     BuildSpec{Platforms: map[Platform]PlatformSpec{{OS: "LINUX", Architecture: "amd64"}: {}}},
			wantKind: BuildInvalidPlatform,
			wantSpec: true,
		},
		{
			name:     "schema_invalid_config_env",
			spec:     BuildSpec{Config: ImageConfig{Env: []string{"MISSING_EQUALS"}}, Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {}}},
			wantKind: BuildInvalidConfig,
			wantSpec: true,
		},
		{
			name:     "schema_invalid_base_ref_tag",
			spec:     BuildSpec{Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Base: BaseSource{Ref: "ghcr.io/org/base:v1"}}}},
			wantKind: BuildInvalidBaseSpec,
			wantSpec: true,
		},
		{
			name:     "schema_invalid_base_nil_index",
			spec:     BuildSpec{Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Base: BaseSource{Index: &Index{}}}}},
			wantKind: BuildInvalidBaseSpec,
			wantSpec: true,
		},
		{
			name:     "schema_invalid_layer_empty_dir",
			spec:     BuildSpec{Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: "  "}}}}},
			wantKind: BuildInvalidLayerSpec,
			wantSpec: true,
		},
		{
			name:     "schema_invalid_layer_exec_syntax",
			spec:     BuildSpec{Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: tree, Executables: []string{"relative/bin"}}}}}},
			wantKind: BuildInvalidLayerSpec,
			wantSpec: true,
		},
		{
			name:     "schema_invalid_layer_override_uid",
			spec:     BuildSpec{Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: tree, Overrides: map[string]EntryOverride{"/bin/app": {UID: &negUID}}}}}}},
			wantKind: BuildInvalidLayerSpec,
			wantSpec: true,
		},
		{
			name:     "schema_invalid_layer_override_mode",
			spec:     BuildSpec{Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: tree, Overrides: map[string]EntryOverride{"/bin/app": {Mode: &badMode}}}}}}},
			wantKind: BuildInvalidLayerSpec,
			wantSpec: true,
		},
		{
			name:     "operational_base_platform_mismatch",
			spec:     BuildSpec{Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "arm64"}: {Base: BaseSource{Index: validIdx}}}},
			wantKind: BuildBasePlatformMismatch,
			wantSpec: false,
		},
		{
			name:     "operational_layer_walk_absent_dir",
			spec:     BuildSpec{Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: absentDir}}}}},
			wantKind: BuildLayerWalk,
			wantSpec: false,
		},
		{
			name:     "operational_layer_walk_file_not_dir",
			spec:     BuildSpec{Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: fileNotDir}}}}},
			wantKind: BuildLayerWalk,
			wantSpec: false,
		},
		{
			name:     "operational_missing_required_entrypoint",
			spec:     BuildSpec{Config: ImageConfig{Entrypoint: []string{"/bin/missing"}, RequireEntrypointInLayers: true}, Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: tree}}}}},
			wantKind: BuildMissingRequiredPath,
			wantSpec: false,
		},
		{
			name:     "operational_missing_required_executable",
			spec:     BuildSpec{Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: tree, Executables: []string{"/bin/missing"}, RequireExecutables: true}}}}},
			wantKind: BuildMissingRequiredPath,
			wantSpec: false,
		},
		{
			name:     "operational_unmatched_override_file",
			spec:     BuildSpec{Platforms: map[Platform]PlatformSpec{{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: tree, Overrides: map[string]EntryOverride{"/bin/missing": {UID: &posUID}}}}}}},
			wantKind: BuildMissingRequiredPath,
			wantSpec: false,
		},
	}
	for _, tc := range buildEmitterCases {
		_, bErr := BuildIndex(ctx, tc.spec)
		var be *BuildError
		if !errors.As(bErr, &be) || be.Kind != tc.wantKind {
			t.Fatalf("%s: BuildIndex = %v (%+v), want Kind=%v", tc.name, bErr, be, tc.wantKind)
		}
		if got := errors.Is(bErr, ErrBuildSpec); got != tc.wantSpec {
			t.Fatalf("%s: errors.Is(err, ErrBuildSpec) = %v, want %v (%v)", tc.name, got, tc.wantSpec, bErr)
		}
		if got := errors.Is(bErr, ErrInvalidCompression); got != tc.wantComp {
			t.Fatalf("%s: errors.Is(err, ErrInvalidCompression) = %v, want %v", tc.name, got, tc.wantComp)
		}
	}

	// 3. AuthError emitters for oversized/malformed DOCKER_AUTH_CONFIG, config file, and base64 entries.
	kcOversized := NewKeychain(
		WithEnableDefaultKeychain(),
		WithGetenv(func(k string) string {
			if k == "DOCKER_AUTH_CONFIG" {
				return strings.Repeat(" ", MaxAuthConfigBytes+1)
			}
			return ""
		}),
	)
	var ae *AuthError
	if _, err := kcOversized.ResolveAuth(ctx, "ghcr.io/org/app"); !errors.Is(err, ErrAuth) || !errors.As(err, &ae) || ae.Kind != AuthConfigTooLarge || ae.Source != "DOCKER_AUTH_CONFIG" {
		t.Fatalf("oversized DOCKER_AUTH_CONFIG = %v (%+v), want AuthConfigTooLarge", err, ae)
	}

	kcBadB64 := NewKeychain(
		WithEnableDefaultKeychain(),
		WithGetenv(func(k string) string {
			if k == "DOCKER_AUTH_CONFIG" {
				return `{"auths":{"ghcr.io":{"auth":"%%%not-base64%%%"}}}`
			}
			return ""
		}),
	)
	if _, err := kcBadB64.ResolveAuth(ctx, "ghcr.io/org/app"); !errors.Is(err, ErrAuth) || !errors.As(err, &ae) || ae.Kind != AuthInvalidBase64 || ae.Source != "DOCKER_AUTH_CONFIG" || ae.Unwrap() != nil {
		t.Fatalf("bad base64 DOCKER_AUTH_CONFIG = %v (%+v), want AuthInvalidBase64 with nil Unwrap", err, ae)
	}

	kcNoColon := NewKeychain(
		WithEnableDefaultKeychain(),
		WithGetenv(func(k string) string {
			if k == "DOCKER_AUTH_CONFIG" {
				return `{"auths":{"ghcr.io":{"auth":"dXNlcm9ubHk="}}}`
			}
			return ""
		}),
	)
	if _, err := kcNoColon.ResolveAuth(ctx, "ghcr.io/org/app"); !errors.Is(err, ErrAuth) || !errors.As(err, &ae) || ae.Kind != AuthInvalidBase64 || ae.Source != "DOCKER_AUTH_CONFIG" {
		t.Fatalf("missing-colon base64 = %v (%+v), want AuthInvalidBase64", err, ae)
	}

	bigCfgFile := filepath.Join(scratch, "big-auth.json")
	if err := os.WriteFile(bigCfgFile, []byte(strings.Repeat(" ", MaxAuthConfigBytes+2)), 0o600); err != nil {
		t.Fatal(err)
	}
	kcBigFile := NewKeychain(
		WithEnableDefaultKeychain(),
		WithGetenv(func(k string) string {
			if k == "REGISTRY_AUTH_FILE" {
				return bigCfgFile
			}
			return ""
		}),
	)
	if _, err := kcBigFile.ResolveAuth(ctx, "ghcr.io/org/app"); !errors.Is(err, ErrAuth) || !errors.As(err, &ae) || ae.Kind != AuthConfigTooLarge || ae.Source != bigCfgFile {
		t.Fatalf("oversized auth file = %v (%+v), want AuthConfigTooLarge(%s)", err, ae, bigCfgFile)
	}

	// Malformed JSON in ambient config.json -> AuthConfigParse.
	badCfgFile := filepath.Join(scratch, "bad-auth.json")
	if err := os.WriteFile(badCfgFile, []byte("{malformed-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	kcBadFile := NewKeychain(
		WithEnableDefaultKeychain(),
		WithGetenv(func(k string) string {
			if k == "REGISTRY_AUTH_FILE" {
				return badCfgFile
			}
			return ""
		}),
	)
	if _, err := kcBadFile.ResolveAuth(ctx, "ghcr.io/org/app"); !errors.Is(err, ErrAuth) || !errors.As(err, &ae) || ae.Kind != AuthConfigParse || ae.Source != badCfgFile || ae.Unwrap() != nil {
		t.Fatalf("malformed auth file = %v (%+v), want AuthConfigParse(%s)", err, ae, badCfgFile)
	}

	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		unreadableCfgFile := filepath.Join(scratch, "unreadable-auth.json")
		if err := os.WriteFile(unreadableCfgFile, []byte(`{"auths":{}}`), 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(unreadableCfgFile, 0o600) })
		kcPermFile := NewKeychain(
			WithEnableDefaultKeychain(),
			WithGetenv(func(k string) string {
				if k == "REGISTRY_AUTH_FILE" {
					return unreadableCfgFile
				}
				return ""
			}),
		)
		if _, err := kcPermFile.ResolveAuth(ctx, "ghcr.io/org/app"); !errors.Is(err, ErrAuth) || !errors.Is(err, fs.ErrPermission) || !errors.As(err, &ae) || ae.Kind != AuthConfigParse || ae.Source != unreadableCfgFile {
			t.Fatalf("unreadable auth file = %v (%+v), want AuthConfigParse(%s) wrapping fs.ErrPermission", err, ae, unreadableCfgFile)
		}
	}

	// Non-zero credential-helper exit (with stderr URL and stdout secret) -> AuthHelperExec, and invalid JSON helper stdout -> AuthHelperOutputParse.
	isolateAmbientAuthEnv(t)
	coverDir := t.TempDir()
	t.Setenv("GOCOVERDIR", coverDir)
	helperBin := installFakeCredHelpers(t, "vaulturlerr", "badjson", "crashsecret", "notfoundstderr", "emptyout", "emptyjson")
	helperGetenv := func(authCfg string) func(string) string {
		return func(k string) string {
			switch k {
			case "PATH":
				return helperBin
			case "PATHEXT":
				return os.Getenv("PATHEXT")
			case "GOCOVERDIR":
				return coverDir
			case "OCIFS_TEST_CRED_STDERR":
				return os.Getenv("OCIFS_TEST_CRED_STDERR")
			case "DOCKER_AUTH_CONFIG":
				return authCfg
			default:
				return ""
			}
		}
	}

	kcHelperExec := NewKeychain(
		WithEnableDefaultKeychain(),
		WithGetenv(helperGetenv(`{"credsStore":"vaulturlerr"}`)),
	)
	_, helperExecErr := kcHelperExec.ResolveAuth(ctx, "ghcr.io/org/app")
	var exitErr *exec.ExitError
	if !errors.Is(helperExecErr, ErrAuth) || !errors.As(helperExecErr, &ae) || ae.Kind != AuthHelperExec || ae.Source != "docker-credential-vaulturlerr" || ae.Unwrap() == nil || !errors.As(helperExecErr, &exitErr) {
		t.Fatalf("helper non-zero exit = %v (%+v), want AuthHelperExec unwrapping *exec.ExitError", helperExecErr, ae)
	}
	for _, banned := range []string{"secret", "vault.local", "xxxxx", "<redacted>"} {
		if strings.Contains(helperExecErr.Error(), banned) {
			t.Fatalf("helper non-zero exit leaked stderr content %q in %q", banned, helperExecErr.Error())
		}
	}

	for _, stderrTC := range []struct {
		name   string
		stderr string
		secret string
	}{
		{
			name:   "subdelim-comma-password",
			stderr: "vault failure at (https://user:1234,secretcomma@vault.local/v1),",
			secret: "secretcomma",
		},
		{
			name:   "subdelim-semicolon-password",
			stderr: "vault failure at https://user:1234;secretsemi@vault.local/v1;",
			secret: "secretsemi",
		},
		{
			name:   "single-quoted-apostrophe-password",
			stderr: "vault failure at 'https://user:my'secretapos@vault.local/v1'",
			secret: "secretapos",
		},
		{
			name:   "parenthesized-unmatched-close-paren-password",
			stderr: "vault failure at (https://user:1234)secretparen@vault.local/v1)",
			secret: "secretparen",
		},
		{
			name:   "parenthesized-unmatched-bracket-password",
			stderr: "vault failure at (https://user:1234]secretbrack@vault.local/v1)",
			secret: "secretbrack",
		},
		{
			name:   "json-quoted-prose-starting-with-public-url",
			stderr: `{"msg":"https://public.example/v1 failed calling https://user:1234,secretjson@vault.local/v1"}`,
			secret: "secretjson",
		},
		{
			name:   "json-quoted-whitespace-authority-and-second-url",
			stderr: `{"msg":"https://u1:1234 secretws@a.io/v1 failed calling https://u2:secretws2@b.io/v1"}`,
			secret: "secretws",
		},
		{
			name:   "comma-list-public-url-then-paren-password-url",
			stderr: "endpoints https://a.io/v1,https://u2:1234)secretlist@b.io/v1 failed",
			secret: "secretlist",
		},
		{
			name:   "json-quoted-nonzero-offset-whitespace-password",
			stderr: `{"msg":"vault failure at https://user:1234 secretmidws@vault.local/v1"}`,
			secret: "secretmidws",
		},
		{
			name:   "single-quoted-dict-vault-url",
			stderr: "{'a':'vault://u1:secretdict@a.io/v1','b':'plain'}",
			secret: "secretdict",
		},
		{
			name:   "embedded-slash-url-after-proxy-prefix",
			stderr: "GET https://proxy.example.com/fetch/https://user:secretproxy@vault.local/v1",
			secret: "secretproxy",
		},
		{
			name:   "single-quoted-dict-get-space-url-then-credentialed-url",
			stderr: "{'err':'Get https://a.io/v1','url':'https://user:secretgetdict@b.io/v1'}",
			secret: "secretgetdict",
		},
		{
			name:   "ambient-paren-prose-close-paren-password",
			stderr: "(calling https://user:1234)secretambparen@vault.local/v1 failed)",
			secret: "secretambparen",
		},
		{
			name:   "json-quoted-whitespace-bearing-username",
			stderr: `{"err":"https://my user:secretwsuser@vault.local/v1"}`,
			secret: "secretwsuser",
		},
		{
			name:   "plain-bearer-token-on-stderr",
			stderr: "Authorization: Bearer secretbearertoken",
			secret: "secretbearertoken",
		},
	} {
		t.Setenv("OCIFS_TEST_CRED_STDERR", stderrTC.stderr)
		_, subErr := kcHelperExec.ResolveAuth(ctx, "ghcr.io/org/app")
		exitErr = nil
		if !errors.Is(subErr, ErrAuth) || !errors.As(subErr, &ae) || ae.Kind != AuthHelperExec || ae.Source != "docker-credential-vaulturlerr" || !errors.As(subErr, &exitErr) {
			t.Fatalf("%s: ResolveAuth = %v (%+v), want AuthHelperExec unwrapping *exec.ExitError", stderrTC.name, subErr, ae)
		}
		for _, banned := range []string{stderrTC.secret, "vault.local", "a.io", "b.io", "xxxxx", "<redacted>"} {
			if strings.Contains(subErr.Error(), banned) {
				t.Fatalf("%s: helper stderr leaked %q in %q", stderrTC.name, banned, subErr.Error())
			}
		}
	}
	t.Setenv("OCIFS_TEST_CRED_STDERR", "")

	kcCrashSecret := NewKeychain(
		WithEnableDefaultKeychain(),
		WithGetenv(helperGetenv(`{"credsStore":"crashsecret"}`)),
	)
	_, crashErr := kcCrashSecret.ResolveAuth(ctx, "ghcr.io/org/app")
	exitErr = nil
	if !errors.Is(crashErr, ErrAuth) || !errors.As(crashErr, &ae) || ae.Kind != AuthHelperExec || ae.Source != "docker-credential-crashsecret" || ae.Unwrap() == nil || !errors.As(crashErr, &exitErr) {
		t.Fatalf("crashsecret helper = %v (%+v), want AuthHelperExec with *exec.ExitError Unwrap", crashErr, ae)
	}
	for _, banned := range []string{"top-secret-stdout-token", "vaultsecret", "vaultuser", "vault.local", "xxxxx", "<redacted>"} {
		if strings.Contains(crashErr.Error(), banned) {
			t.Fatalf("crashsecret helper leaked subprocess output %q in %q", banned, crashErr.Error())
		}
	}

	kcNotFoundStderr := NewKeychain(
		WithEnableDefaultKeychain(),
		WithGetenv(helperGetenv(`{"credsStore":"notfoundstderr"}`)),
	)
	if ac, err := kcNotFoundStderr.ResolveAuth(ctx, "ghcr.io/org/app"); err != nil || !ac.IsZero() {
		t.Fatalf("notfoundstderr helper = (%+v, %v), want anonymous zero AuthConfig", ac, err)
	}
	for _, anonHelper := range []string{"emptyout", "emptyjson"} {
		kcAnon := NewKeychain(
			WithEnableDefaultKeychain(),
			WithGetenv(helperGetenv(`{"credsStore":"`+anonHelper+`"}`)),
		)
		if ac, err := kcAnon.ResolveAuth(ctx, "ghcr.io/org/app"); err != nil || !ac.IsZero() {
			t.Fatalf("%s helper = (%+v, %v), want anonymous zero AuthConfig", anonHelper, ac, err)
		}
	}

	kcHelperParse := NewKeychain(
		WithEnableDefaultKeychain(),
		WithGetenv(helperGetenv(`{"credsStore":"badjson"}`)),
	)
	if _, err := kcHelperParse.ResolveAuth(ctx, "ghcr.io/org/app"); !errors.Is(err, ErrAuth) || !errors.As(err, &ae) || ae.Kind != AuthHelperOutputParse || ae.Source != "docker-credential-badjson" || ae.Unwrap() != nil {
		t.Fatalf("helper invalid json = %v (%+v), want AuthHelperOutputParse with nil Unwrap", err, ae)
	}

	// Ensure created timestamp does not trigger unused import in time-free paths.
	_ = time.Second
}

func TestRegistryAndPullPreserveAuthErrorAndExcludeUntypedUnwrap(t *testing.T) {
	isolateAmbientAuthEnv(t)
	coverDir := t.TempDir()
	t.Setenv("GOCOVERDIR", coverDir)
	helperBin := installFakeCredHelpers(t, "vaulturlerr", "verifytext")
	ctx := context.Background()
	scratch := scratchtest.In(t, filepath.Join(".scratch", "ocifs-auth-and-unwrap"))

	wantDigest := SHA256Bytes([]byte("expected-manifest"))
	wrongManifest := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json"}`)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v2/":
			w.WriteHeader(http.StatusOK)
		case strings.HasSuffix(r.URL.Path, "/tags/list"):
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "<<<invalid-json-tags>>>")
		case strings.Contains(r.URL.Path, "/referrers/"):
			w.Header().Set("Content-Type", "application/vnd.oci.image.index.v1+json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "<<<invalid-json-referrers>>>")
		case r.Method == http.MethodHead && strings.Contains(r.URL.Path, "/manifests/"):
			// HTTP 200 HEAD missing Docker-Content-Digest header.
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/manifests/"+wantDigest.String()):
			// HTTP 200 manifest whose SHA-256 mismatches wantDigest.
			w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(wrongManifest)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	tree := filepath.Join(scratch, "tree")
	if err := os.MkdirAll(tree, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tree, "f"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	builtIdx, err := BuildIndex(ctx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			{OS: "linux", Architecture: "amd64"}: {Layers: []LayerSource{{Dir: tree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Both malformed DOCKER_AUTH_CONFIG and helper stderr containing https://user:secret@vault.local/v1
	//    preserve *AuthError (ErrAuth == true, ErrRegistry == false) across Pull, ListTags, Resolve, Push,
	//    DiscoverCarriers, and BuildIndex!
	for _, authMode := range []struct {
		name     string
		authCfg  string
		wantKind AuthErrorKind
	}{
		{
			name:     "malformed_docker_auth_config",
			authCfg:  "{not-valid-json",
			wantKind: AuthConfigParse,
		},
		{
			name:     "helper_stderr_with_credentialed_url",
			authCfg:  `{"credsStore":"vaulturlerr"}`,
			wantKind: AuthHelperExec,
		},
		{
			name:     "helper_stderr_with_verification_shaped_text",
			authCfg:  `{"credsStore":"verifytext"}`,
			wantKind: AuthHelperExec,
		},
	} {
		getenv := func(k string) string {
			switch k {
			case "PATH":
				return helperBin
			case "PATHEXT":
				return os.Getenv("PATHEXT")
			case "GOCOVERDIR":
				return coverDir
			case "OCIFS_TEST_CRED_STDERR":
				return os.Getenv("OCIFS_TEST_CRED_STDERR")
			case "DOCKER_AUTH_CONFIG":
				return authMode.authCfg
			default:
				return ""
			}
		}
		reg := NewRegistry(WithEnableDefaultKeychain(), WithGetenv(getenv))
		ofs, err := New(
			WithWorkDir(filepath.Join(scratch, "store-"+authMode.name)),
			WithEnableDefaultKeychain(),
			WithGetenv(getenv),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer ofs.Close()

		assertAuthPreserved := func(op string, err error) {
			t.Helper()
			var gotAE *AuthError
			if !errors.Is(err, ErrAuth) || errors.Is(err, ErrRegistry) || errors.Is(err, ErrRejectedCarrier) || !errors.As(err, &gotAE) || gotAE.Kind != authMode.wantKind {
				t.Fatalf("%s / %s = %T (%v), want *AuthError(%v) without ErrRegistry/ErrRejectedCarrier", authMode.name, op, err, err, authMode.wantKind)
			}
			if authMode.name == "helper_stderr_with_credentialed_url" {
				var exitErr *exec.ExitError
				if gotAE.Source != "docker-credential-vaulturlerr" || !errors.As(err, &exitErr) {
					t.Fatalf("%s / %s = %+v (unwrap=%T), want Source=docker-credential-vaulturlerr unwrapping *exec.ExitError", authMode.name, op, gotAE, gotAE.Unwrap())
				}
				for _, banned := range []string{"secret", "vault.local", "xxxxx", "<redacted>"} {
					if strings.Contains(err.Error(), banned) {
						t.Fatalf("%s / %s leaked helper stderr token %q in %q", authMode.name, op, banned, err.Error())
					}
				}
			}
		}

		_, pullErr := ofs.Pull(ctx, u.Host+"/team/app:v1")
		assertAuthPreserved("OCIFS.Pull", pullErr)

		_, listErr := reg.ListTags(ctx, u.Host+"/team/app")
		assertAuthPreserved("Registry.ListTags", listErr)

		_, resErr := reg.Resolve(ctx, u.Host+"/team/app:v1")
		assertAuthPreserved("Registry.Resolve", resErr)

		_, pushErr := reg.Push(ctx, u.Host+"/team/app:v1", builtIdx)
		assertAuthPreserved("Registry.Push", pushErr)

		var discErr error
		for _, cerr := range reg.DiscoverCarriers(ctx, u.Host+"/team/app", wantDigest) {
			discErr = cerr
		}
		assertAuthPreserved("Registry.DiscoverCarriers", discErr)

		_, buildErr := BuildIndex(ctx, BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				{OS: "linux", Architecture: "amd64"}: {
					Base:   BaseSource{Ref: u.Host + "/team/app@" + wantDigest.String()},
					Layers: []LayerSource{{Dir: tree}},
				},
			},
		}, BuildWithRegistry(reg))
		assertAuthPreserved("BuildIndex", buildErr)
	}

	// 2. HTTP 200 invalid JSON on ListTags/DiscoverCarriers, missing Docker-Content-Digest on Resolve HEAD,
	//    and remote manifest digest mismatch return *RegistryError with Unwrap() == nil (no *json.SyntaxError or ggcr leaf).
	cleanReg := NewRegistry(WithGetenv(func(string) string { return "" }))
	cleanStore, err := New(
		WithWorkDir(filepath.Join(scratch, "store-clean")),
		WithGetenv(func(string) string { return "" }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanStore.Close()

	assertNilUnwrapRegistryError := func(op string, err error) {
		t.Helper()
		var re *RegistryError
		if !errors.Is(err, ErrRegistry) || !errors.As(err, &re) {
			t.Fatalf("%s = %T (%v), want *RegistryError", op, err, err)
		}
		if re.Unwrap() != nil {
			t.Fatalf("%s leaked non-nil Unwrap() = %T (%v)", op, re.Unwrap(), re.Unwrap())
		}
		var syntaxErr *json.SyntaxError
		if errors.As(err, &syntaxErr) {
			t.Fatalf("%s leaked *json.SyntaxError via errors.As", op)
		}
	}

	_, tagsErr := cleanReg.ListTags(ctx, u.Host+"/team/app")
	assertNilUnwrapRegistryError("Registry.ListTags(invalid JSON)", tagsErr)

	var refErr error
	for _, cerr := range cleanReg.DiscoverCarriers(ctx, u.Host+"/team/app", wantDigest) {
		refErr = cerr
	}
	assertNilUnwrapRegistryError("Registry.DiscoverCarriers(invalid JSON)", refErr)

	_, headErr := cleanReg.Resolve(ctx, u.Host+"/team/app:v1")
	assertNilUnwrapRegistryError("Registry.Resolve(missing Docker-Content-Digest)", headErr)

	_, mismatchErr := cleanStore.Pull(ctx, u.Host+"/team/app@"+wantDigest.String())
	assertNilUnwrapRegistryError("OCIFS.Pull(manifest digest mismatch)", mismatchErr)

	// 3. Deferred credential-helper failure inside fetchCarrierImage (after Referrers succeeds anonymously)
	//    emitting verification-shaped stderr (": Content-Length header 5 does not match expected size 9"):
	//    DiscoverCarriers must halt immediately with *AuthError (ErrAuth) rather than downgrading to
	//    *CarrierError (ErrRejectedCarrier) or continuing to subsequent carriers.
	refMan1Dig := SHA256Bytes([]byte("referrer-manifest-1"))
	refMan2Dig := SHA256Bytes([]byte("referrer-manifest-2"))
	twoBundleReferrers := `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[` +
		`{"mediaType":"application/vnd.oci.image.manifest.v1+json","artifactType":"application/vnd.dev.sigstore.bundle.v0.3+json","size":100,"digest":"` + refMan1Dig.String() + `","annotations":{"dev.sigstore.bundle.predicateType":"https://sigstore.dev/cosign/sign/v1"}},` +
		`{"mediaType":"application/vnd.oci.image.manifest.v1+json","artifactType":"application/vnd.dev.sigstore.bundle.v0.3+json","size":100,"digest":"` + refMan2Dig.String() + `","annotations":{"dev.sigstore.bundle.predicateType":"https://sigstore.dev/cosign/sign/v1"}}` +
		`]}`
	emptyReferrers := `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[]}`

	for _, refMode := range []struct {
		name     string
		refBody  string
		repoPath string
	}{
		{name: "bundle_referrer_manifest_fetch", refBody: twoBundleReferrers, repoPath: "/team/refauth"},
		{name: "legacy_sig_tag_manifest_fetch", refBody: emptyReferrers, repoPath: "/team/sigauth"},
	} {
		callFile := filepath.Join(scratch, "cred-calls-"+refMode.name)
		var manifestReqs int
		authCarrierSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/v2/":
				w.WriteHeader(http.StatusOK)
			case strings.Contains(r.URL.Path, "/referrers/"):
				w.Header().Set("Content-Type", "application/vnd.oci.image.index.v1+json")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, refMode.refBody)
			default:
				manifestReqs++
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		t.Cleanup(authCarrierSrv.Close)
		acURL, parseErr := url.Parse(authCarrierSrv.URL)
		if parseErr != nil {
			t.Fatal(parseErr)
		}

		verifyTextReg := NewRegistry(
			WithEnableDefaultKeychain(),
			WithGetenv(func(k string) string {
				switch k {
				case "PATH":
					return helperBin
				case "PATHEXT":
					return os.Getenv("PATHEXT")
				case "GOCOVERDIR":
					return coverDir
				case "OCIFS_TEST_CRED_CALL_FILE":
					return callFile
				case "DOCKER_AUTH_CONFIG":
					return `{"credsStore":"verifytext"}`
				default:
					return ""
				}
			}),
		)

		var yieldedErrs []error
		for _, cerr := range verifyTextReg.DiscoverCarriers(ctx, acURL.Host+refMode.repoPath, wantDigest) {
			yieldedErrs = append(yieldedErrs, cerr)
		}
		if len(yieldedErrs) != 1 || manifestReqs != 0 {
			t.Fatalf("%s: DiscoverCarriers yielded %d items (manifestReqs=%d): %v; want single halting *AuthError", refMode.name, len(yieldedErrs), manifestReqs, yieldedErrs)
		}
		var gotAE *AuthError
		if !errors.Is(yieldedErrs[0], ErrAuth) || errors.Is(yieldedErrs[0], ErrRejectedCarrier) || errors.Is(yieldedErrs[0], ErrRegistry) || !errors.As(yieldedErrs[0], &gotAE) || gotAE.Kind != AuthHelperExec {
			t.Fatalf("%s: DiscoverCarriers error = %T (%v), want *AuthError(AuthHelperExec) without ErrRejectedCarrier", refMode.name, yieldedErrs[0], yieldedErrs[0])
		}
		if store.IsRegistryVerificationErrorContext(ctx, yieldedErrs[0]) {
			t.Fatalf("%s: IsRegistryVerificationErrorContext matched *AuthError: %v", refMode.name, yieldedErrs[0])
		}
	}
}

func TestWrapBuildOperationalErrStripsOuterWrappersAndRedactsURLs(t *testing.T) {
	plat := Platform{OS: "linux", Architecture: "amd64"}
	dig := SHA256Bytes([]byte("build-wrap-target"))

	if wrapBuildOperationalErr(nil, BuildBaseArtifactInvalid, plat, -1, "", nil) != nil {
		t.Fatal("wrapBuildOperationalErr(nil) != nil")
	}

	// Wrapped context errors extract bare context.DeadlineExceeded / context.Canceled,
	// including custom WithCancelCause / WithTimeoutCause causes (even ErrAuth / ErrNotFound / non-comparable structs).
	if got := wrapBuildOperationalErr(nil, BuildBaseFetch, plat, -1, "ref", fmt.Errorf("outer: %w", context.DeadlineExceeded)); got != context.DeadlineExceeded {
		t.Fatalf("wrapped DeadlineExceeded = %T (%v), want exact context.DeadlineExceeded", got, got)
	}
	if got := wrapBuildOperationalErr(nil, BuildBaseFetch, plat, -1, "ref", fmt.Errorf("outer: %w", context.Canceled)); got != context.Canceled {
		t.Fatalf("wrapped Canceled = %T (%v), want exact context.Canceled", got, got)
	}
	for _, customCause := range []error{
		ErrAuth,
		ErrNotFound,
		nonComparableRootSliceErr{label: "build-cancel", tags: []string{"x", "y"}},
	} {
		cctx, cancel := context.WithCancelCause(context.Background())
		cancel(customCause)
		gotCancel := wrapBuildOperationalErr(cctx, BuildBaseFetch, plat, -1, "ref", &url.Error{Op: "Get", URL: "https://host/v2/x", Err: customCause})
		if gotCancel != context.Canceled {
			t.Fatalf("wrapBuildOperationalErr(cancel(%T)) = %T (%v), want exact context.Canceled", customCause, gotCancel, gotCancel)
		}
		tctx, tcancel := context.WithTimeoutCause(context.Background(), -1, customCause)
		gotTimeout := wrapBuildOperationalErr(tctx, BuildBaseFetch, plat, -1, "ref", customCause)
		tcancel()
		if gotTimeout != context.DeadlineExceeded {
			t.Fatalf("wrapBuildOperationalErr(timeout(%T)) = %T (%v), want exact context.DeadlineExceeded", customCause, gotTimeout, gotTimeout)
		}
	}

	// Wrapped *AuthError, custom caller Keychain errors matching ErrAuth, and bare oci.ErrAuth
	// strip outer fmt.Errorf and *url.Error wrappers while preserving typed domain errors intact.
	innerAuth := &AuthError{Kind: AuthHelperExec, Source: "docker-credential-test"}
	for _, in := range []error{
		fmt.Errorf("outer: %w", innerAuth),
		&url.Error{Op: "Get", URL: "https://u:build-auth-pw@host/v2/x", Err: innerAuth},
	} {
		got := wrapBuildOperationalErr(nil, BuildBaseFetch, plat, -1, "ref", in)
		if got != innerAuth {
			t.Fatalf("wrapBuildOperationalErr(%T) = %T (%v), want exact innerAuth", in, got, got)
		}
	}
	customAuth := &customCallerAuthErr{realm: "https://auth.internal/token", code: "VAULT_SEALED"}
	for _, in := range []error{
		customAuth,
		fmt.Errorf("outer: %w", customAuth),
		&url.Error{Op: "Get", URL: "https://u:build-custom-auth-pw@host/v2/x", Err: customAuth},
	} {
		got := wrapBuildOperationalErr(nil, BuildBaseFetch, plat, -1, "ref", in)
		var gotCustom *customCallerAuthErr
		if !errors.Is(got, ErrAuth) || !errors.As(got, &gotCustom) || gotCustom != customAuth {
			t.Fatalf("wrapBuildOperationalErr(customAuth %T) = %T (%v), want exact *customCallerAuthErr", in, got, got)
		}
		if gotCustom.realm != customAuth.realm || gotCustom.code != customAuth.code {
			t.Fatalf("customCallerAuthErr fields mutated: %+v", gotCustom)
		}
	}
	if got := wrapBuildOperationalErr(nil, BuildBaseFetch, plat, -1, "ref", fmt.Errorf("outer: %w", oci.ErrAuth)); got != oci.ErrAuth {
		t.Fatalf("wrapped oci.ErrAuth = %T (%v), want exact oci.ErrAuth", got, got)
	}

	unwrapAuth := &customUnwrapAuthErr{Vault: "prod", Err: ErrAuth}
	for _, in := range []error{
		unwrapAuth,
		fmt.Errorf("outer: %w", unwrapAuth),
		&url.Error{Op: "Get", URL: "https://u:build-unwrap-auth-pw@host/v2/x", Err: unwrapAuth},
		&BuildError{Kind: BuildBaseFetch, Platform: plat, LayerIndex: -1, Err: unwrapAuth},
	} {
		extracted, ok := store.ExtractAuthError(in)
		var gotExtracted *customUnwrapAuthErr
		if !ok || !errors.Is(extracted, ErrAuth) || !errors.As(extracted, &gotExtracted) || gotExtracted != unwrapAuth || gotExtracted.Vault != "prod" {
			t.Fatalf("store.ExtractAuthError(%T) = (%T, %v), want exact *customUnwrapAuthErr(prod)", in, extracted, ok)
		}
		got := wrapBuildOperationalErr(nil, BuildBaseFetch, plat, -1, "ref", in)
		var gotUnwrap *customUnwrapAuthErr
		if !errors.Is(got, ErrAuth) || !errors.As(got, &gotUnwrap) || gotUnwrap != unwrapAuth || gotUnwrap.Vault != "prod" {
			t.Fatalf("wrapBuildOperationalErr(unwrapAuth %T) = %T (%v), want exact *customUnwrapAuthErr(prod)", in, got, got)
		}
	}

	// End-to-end custom caller Keychain errors (both Is(ErrAuth) and Unwrap() -> ErrAuth)
	// preserved across Registry.Resolve, OCIFS.Pull, OCIFS.LoadIndex, store.WrapArtifactCause, and BuildIndex.
	authChallengeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("WWW-Authenticate", `Basic realm="custom-keychain-test"`)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(authChallengeSrv.Close)
	challengeURL, err := url.Parse(authChallengeSrv.URL)
	if err != nil {
		t.Fatal(err)
	}

	scratch := scratchtest.In(t, filepath.Join(".scratch", "custom-keychain-auth-surface"))
	baseTree := filepath.Join(scratch, "base-tree")
	if err := os.MkdirAll(baseTree, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(baseTree, "hello.txt"), []byte("layer-data"), 0o644); err != nil {
		t.Fatal(err)
	}
	baseIdx, err := BuildIndex(context.Background(), BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			plat: {Layers: []LayerSource{{Dir: baseTree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	baseLayout := filepath.Join(scratch, "base-layout")
	if err := baseIdx.WriteLayout(baseLayout); err != nil {
		t.Fatal(err)
	}
	rawIdxBytes, err := os.ReadFile(filepath.Join(baseLayout, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	var parsedBaseIdx struct {
		Manifests []struct {
			Digest string `json:"digest"`
		} `json:"manifests"`
	}
	if err := json.Unmarshal(rawIdxBytes, &parsedBaseIdx); err != nil || len(parsedBaseIdx.Manifests) != 1 {
		t.Fatalf("parse base index: %v", err)
	}
	baseManDig := parsedBaseIdx.Manifests[0].Digest
	_, baseManHex, _ := strings.Cut(baseManDig, ":")
	baseManBytes, err := os.ReadFile(filepath.Join(baseLayout, "blobs", "sha256", baseManHex))
	if err != nil {
		t.Fatal(err)
	}
	var parsedBaseMan struct {
		Config struct {
			Digest string `json:"digest"`
		} `json:"config"`
		Layers []struct {
			Digest string `json:"digest"`
		} `json:"layers"`
	}
	if err := json.Unmarshal(baseManBytes, &parsedBaseMan); err != nil || len(parsedBaseMan.Layers) != 1 {
		t.Fatalf("parse base manifest: %v", err)
	}
	baseCfgDig := parsedBaseMan.Config.Digest
	_, baseCfgHex, _ := strings.Cut(baseCfgDig, ":")
	baseCfgBytes, err := os.ReadFile(filepath.Join(baseLayout, "blobs", "sha256", baseCfgHex))
	if err != nil {
		t.Fatal(err)
	}
	baseLayerDig := parsedBaseMan.Layers[0].Digest

	e2eIsAuth := &customCallerAuthErr{realm: challengeURL.Host, code: "TOKEN_EXPIRED"}
	e2eUnwrapAuth := &customUnwrapAuthErr{Vault: "prod", Err: ErrAuth}

	for _, authVariant := range []struct {
		name string
		err  error
		chk  func(t *testing.T, op string, got error)
	}{
		{
			name: "custom_is_auth",
			err:  e2eIsAuth,
			chk: func(t *testing.T, op string, got error) {
				t.Helper()
				var gotIs *customCallerAuthErr
				if !errors.Is(got, ErrAuth) || errors.Is(got, ErrRegistry) || errors.Is(got, ErrArtifactFormat) || !errors.As(got, &gotIs) || gotIs != e2eIsAuth || gotIs.realm != challengeURL.Host || gotIs.code != "TOKEN_EXPIRED" {
					t.Fatalf("%s(custom Is) = %T (%v), want exact *customCallerAuthErr", op, got, got)
				}
			},
		},
		{
			name: "custom_unwrap_auth",
			err:  e2eUnwrapAuth,
			chk: func(t *testing.T, op string, got error) {
				t.Helper()
				var gotUnwrap *customUnwrapAuthErr
				if !errors.Is(got, ErrAuth) || errors.Is(got, ErrRegistry) || errors.Is(got, ErrArtifactFormat) || !errors.As(got, &gotUnwrap) || gotUnwrap != e2eUnwrapAuth || gotUnwrap.Vault != "prod" {
					t.Fatalf("%s(custom Unwrap) = %T (%v), want exact *customUnwrapAuthErr(Vault=prod)", op, got, got)
				}
			},
		},
	} {
		kc := customErrKeychain{err: authVariant.err}
		customReg := &Registry{
			authn:     kc,
			transport: authChallengeSrv.Client().Transport,
		}
		storeDir := filepath.Join(scratch, "store-"+authVariant.name)
		rawStore, sErr := store.NewStore(store.Config{
			Path:            storeDir,
			Auth:            kc,
			PullPolicy:      PullAlways,
			DefaultPlatform: plat,
			AutoGC:          false,
			Transport:       authChallengeSrv.Client().Transport,
		})
		if sErr != nil {
			t.Fatal(sErr)
		}
		customStore := &OCIFS{
			workDir:    storeDir,
			pullPolicy: PullAlways,
			store:      rawStore,
		}
		defer func() { _ = customStore.Close() }()

		_, resErr := customReg.Resolve(context.Background(), challengeURL.Host+"/team/app:v1")
		authVariant.chk(t, "Registry.Resolve", resErr)

		_, pullErr := customStore.Pull(context.Background(), challengeURL.Host+"/team/app:v1")
		authVariant.chk(t, "OCIFS.Pull", pullErr)

		_, buildAuthErr := BuildIndex(context.Background(), BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				plat: {Base: BaseSource{Ref: challengeURL.Host + "/team/base@" + dig.String()}},
			},
		}, BuildWithRegistry(customReg))
		authVariant.chk(t, "BuildIndex", buildAuthErr)

		wArtErr := store.WrapArtifactCause(
			ArtifactInvalidManifest,
			"manifest.json",
			dig,
			&url.Error{Op: "Get", URL: "https://u:pw@host/v2/x", Err: fmt.Errorf("auth: %w", authVariant.err)},
		)
		authVariant.chk(t, "store.WrapArtifactCause", wArtErr)

		layerAuthReg := NewRegistry(
			WithGetenv(func(string) string { return "" }),
			WithTransport(roundTripperFuncProp(func(req *http.Request) (*http.Response, error) {
				switch req.URL.Path {
				case "/v2/":
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
				case "/v2/team/base/manifests/" + baseManDig:
					hdr := http.Header{
						"Content-Type":          []string{"application/vnd.oci.image.manifest.v1+json"},
						"Docker-Content-Digest": []string{baseManDig},
					}
					return &http.Response{
						StatusCode:    http.StatusOK,
						Header:        hdr,
						ContentLength: int64(len(baseManBytes)),
						Body:          io.NopCloser(strings.NewReader(string(baseManBytes))),
						Request:       req,
					}, nil
				case "/v2/team/base/blobs/" + baseCfgDig:
					return &http.Response{
						StatusCode:    http.StatusOK,
						ContentLength: int64(len(baseCfgBytes)),
						Body:          io.NopCloser(strings.NewReader(string(baseCfgBytes))),
						Request:       req,
					}, nil
				case "/v2/team/base/blobs/" + baseLayerDig:
					_, kErr := kc.ResolveAuth(req.Context(), req.URL.Host)
					return nil, fmt.Errorf("resolving layer auth: %w", kErr)
				default:
					return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
				}
			})),
		)
		remoteDerivedIdx, bErr := BuildIndex(context.Background(), BuildSpec{
			Platforms: map[Platform]PlatformSpec{
				plat: {Base: BaseSource{Ref: "src.example.com/team/base@" + baseManDig}},
			},
		}, BuildWithRegistry(layerAuthReg))
		if bErr != nil {
			t.Fatalf("%s: BuildIndex setup for LoadIndex failed: %v", authVariant.name, bErr)
		}
		_, loadIdxErr := customStore.LoadIndex(context.Background(), remoteDerivedIdx)
		authVariant.chk(t, "OCIFS.LoadIndex", loadIdxErr)
	}

	// Wrapped *BuildError returns inner *BuildError directly.
	innerBuild := &BuildError{Kind: BuildSymlink, Platform: plat, LayerIndex: 0, Path: "bin/link"}
	if got := wrapBuildOperationalErr(nil, BuildLayerWalk, plat, 0, "bin/link", fmt.Errorf("outer: %w", innerBuild)); got != innerBuild {
		t.Fatalf("wrapped *BuildError = %T (%v), want exact innerBuild", got, got)
	}

	// Wrapped *RegistryError strips outer fmt.Errorf and converts outer *url.Error into sanitized *RegistryError.
	innerRE := &RegistryError{Method: "GET", URL: "https://src.example.com/v2/blobs/1", StatusCode: http.StatusBadGateway}
	gotFmtRE := wrapBuildOperationalErr(nil, BuildBaseArtifactInvalid, plat, -1, "base@"+dig.String(), fmt.Errorf("outer: %w", innerRE))
	var be *BuildError
	if !errors.As(gotFmtRE, &be) || be.Kind != BuildBaseFetch || be.Unwrap() != innerRE {
		t.Fatalf("wrapped fmt.Errorf(*RegistryError) = %+v (unwrap=%T), want BuildBaseFetch unwrapping innerRE", be, be.Unwrap())
	}

	gotURLRE := wrapBuildOperationalErr(
		nil,
		BuildBaseArtifactInvalid,
		plat,
		-1,
		"base@"+dig.String(),
		&url.Error{Op: "Get", URL: "https://u:pw@host/v2/x", Err: innerRE},
	)
	var ue *url.Error
	if errors.As(gotURLRE, &ue) {
		t.Fatalf("wrapBuildOperationalErr retained *url.Error in chain: %v", ue)
	}
	if strings.Contains(gotURLRE.Error(), "pw") || !strings.Contains(gotURLRE.Error(), "https://u:xxxxx@host/v2/x") {
		t.Fatalf("wrapBuildOperationalErr failed to redact *url.Error URL: %q", gotURLRE.Error())
	}
	if !errors.As(gotURLRE, &be) || be.Kind != BuildBaseFetch || !errors.Is(gotURLRE, innerRE) {
		t.Fatalf("wrapBuildOperationalErr(url.Error{innerRE}) = %+v, want BuildBaseFetch wrapping innerRE", be)
	}
	var outerRE *RegistryError
	if !errors.As(be.Unwrap(), &outerRE) || outerRE.Method != "GET" || outerRE.URL != "https://u:xxxxx@host/v2/x" || outerRE.Unwrap() != innerRE {
		t.Fatalf("outerRE = %+v (unwrap=%v), want GET https://u:xxxxx@host/v2/x unwrapping innerRE", outerRE, outerRE.Unwrap())
	}

	// PlatformError, ArtifactError, *os.PathError, and *os.LinkError strip outer fmt.Errorf wrappers.
	innerPE := &PlatformError{Kind: PlatformNotFound, Digest: dig, Requested: "linux/arm64", Available: []string{"linux/amd64"}}
	if got := wrapBuildOperationalErr(nil, BuildBaseArtifactInvalid, plat, -1, "base", fmt.Errorf("outer: %w", innerPE)); !errors.As(got, &be) || be.Kind != BuildBasePlatformMismatch || be.Unwrap() != innerPE {
		t.Fatalf("wrapped *PlatformError = %+v, want BuildBasePlatformMismatch unwrapping innerPE", be)
	}
	innerArt := store.NewArtifactError(ArtifactInvalidManifest, "manifest.json", dig, Digest{}, 0, nil, "bad")
	if got := wrapBuildOperationalErr(nil, BuildBaseArtifactInvalid, plat, -1, "base", fmt.Errorf("outer: %w", innerArt)); !errors.As(got, &be) || be.Unwrap() != innerArt {
		t.Fatalf("wrapped *ArtifactError = %+v, want Unwrap() == innerArt", be)
	}
	innerPath := &os.PathError{Op: "open", Path: "/tmp/x", Err: fs.ErrPermission}
	if got := wrapBuildOperationalErr(nil, BuildLayerWalk, plat, 0, "x", fmt.Errorf("outer: %w", innerPath)); !errors.As(got, &be) || be.Unwrap() != innerPath {
		t.Fatalf("wrapped *os.PathError = %+v, want Unwrap() == innerPath", be)
	}
	innerLink := &os.LinkError{Op: "rename", Old: "a", New: "b", Err: syscall.EXDEV}
	if got := wrapBuildOperationalErr(nil, BuildLayerWalk, plat, 0, "x", fmt.Errorf("outer: %w", innerLink)); !errors.As(got, &be) || be.Unwrap() != innerLink {
		t.Fatalf("wrapped *os.LinkError = %+v, want Unwrap() == innerLink", be)
	}

	// Fallback detail arm consumes local codec leaves into detail and keeps Unwrap() == nil.
	var badManifest map[string]any
	codecErr := json.Unmarshal([]byte("{not-valid-manifest-json"), &badManifest)
	if codecErr == nil {
		t.Fatal("expected json.Unmarshal error")
	}
	gotLeaf := wrapBuildOperationalErr(
		nil,
		BuildBaseArtifactInvalid,
		plat,
		-1,
		"base",
		codecErr,
	)
	var syntaxErr *json.SyntaxError
	if !errors.As(gotLeaf, &be) || be.Unwrap() != nil || errors.As(gotLeaf, &syntaxErr) {
		t.Fatalf("fallback codec leaf = %+v (unwrap=%v), want nil Unwrap and consumed *json.SyntaxError", be, be.Unwrap())
	}
	if be.Kind != BuildBaseArtifactInvalid || be.Platform != plat || be.LayerIndex != -1 || be.Path != "base" {
		t.Fatalf("fallback codec leaf coordinates = %+v", be)
	}
	if !strings.Contains(gotLeaf.Error(), codecErr.Error()) {
		t.Fatalf("fallback codec leaf = %q, want %q", gotLeaf.Error(), codecErr.Error())
	}
}

func assertCleanPublicErrorChain(t *testing.T, label string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected non-nil error", label)
	}
	var visit func(error)
	visit = func(cur error) {
		if cur == nil {
			return
		}
		if _, multi := cur.(interface{ Unwrap() []error }); multi {
			t.Fatalf("%s: leaked multi-error Unwrap() []error node %T (%v)", label, cur, cur)
		}
		rt := reflect.TypeOf(cur)
		for rt != nil && rt.Kind() == reflect.Pointer {
			rt = rt.Elem()
		}
		if rt != nil {
			pkg := rt.PkgPath()
			for _, banned := range []string{"pando", "oslock", "go-containerregistry", "go-fuse", "projfs"} {
				if strings.Contains(pkg, banned) {
					t.Fatalf("%s: leaked third-party type %T from %s", label, cur, pkg)
				}
			}
		}
		visit(errors.Unwrap(cur))
	}
	visit(err)
}

func TestNilReceiversNilContextNilWriterClosedStoreAndLockPermission(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "nil-totality-and-locks"))
	tree := filepath.Join(scratch, "tree")
	if err := os.MkdirAll(tree, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tree, "app.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	plat := Platform{OS: "linux", Architecture: runtime.GOARCH}

	// BuildIndex and ReadLayout accept nil context.Context.
	var nilCtx context.Context
	idx, err := BuildIndex(nilCtx, BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			plat: {Layers: []LayerSource{{Dir: tree}}},
		},
	})
	if err != nil {
		t.Fatalf("BuildIndex(nilCtx): %v", err)
	}
	layoutDir := filepath.Join(scratch, "layout")
	if err := idx.WriteLayout(layoutDir); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadLayout(nilCtx, layoutDir); err != nil {
		t.Fatalf("ReadLayout(nilCtx): %v", err)
	}

	ofs, err := New(
		WithWorkDir(filepath.Join(scratch, "store")),
		WithPullPolicy(PullNever),
		WithDefaultPlatform(plat),
		WithAutoGC(false),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ofs.Close() }()

	// 1. Nil and zero/partial *Image totality -> ErrNilImage across all Image methods and Hold.
	for _, badImg := range []*Image{nil, {}, {ofs: ofs}, {ofs: &OCIFS{}}} {
		if _, err := badImg.Index(nilCtx); !errors.Is(err, ErrNilImage) {
			t.Fatalf("badImg.Index = %v, want ErrNilImage", err)
		}
		if _, err := badImg.Export(nilCtx); !errors.Is(err, ErrNilImage) {
			t.Fatalf("badImg.Export = %v, want ErrNilImage", err)
		}
		if _, err := badImg.ExportVerified(nilCtx); !errors.Is(err, ErrNilImage) {
			t.Fatalf("badImg.ExportVerified = %v, want ErrNilImage", err)
		}
		if _, err := badImg.Archive(nilCtx, io.Discard, DockerArchive); !errors.Is(err, ErrNilImage) {
			t.Fatalf("badImg.Archive = %v, want ErrNilImage", err)
		}
		if _, err := badImg.ExportTo(nilCtx, filepath.Join(scratch, "unused-to")); !errors.Is(err, ErrNilImage) {
			t.Fatalf("badImg.ExportTo = %v, want ErrNilImage", err)
		}
		if _, err := badImg.ExportVerifiedTo(nilCtx, filepath.Join(scratch, "unused-vto")); !errors.Is(err, ErrNilImage) {
			t.Fatalf("badImg.ExportVerifiedTo = %v, want ErrNilImage", err)
		}
		if _, err := ofs.Hold(nilCtx, badImg); !errors.Is(err, ErrNilImage) {
			t.Fatalf("ofs.Hold(badImg) = %v, want ErrNilImage", err)
		}
	}

	// 2. Nil context across all exported OCIFS, Image, and Hold methods, plus ErrNilWriter on Archive.
	loadedDig, err := ofs.LoadIndex(nilCtx, idx)
	if err != nil {
		t.Fatalf("LoadIndex(nilCtx): %v", err)
	}
	if _, _, err := ofs.Load(nilCtx, layoutDir); err != nil {
		t.Fatalf("Load(nilCtx): %v", err)
	}
	localRef := LocalRef(loadedDig)
	if _, err := ofs.Resolve(nilCtx, localRef); err != nil {
		t.Fatalf("Resolve(nilCtx): %v", err)
	}
	img, err := ofs.Pull(nilCtx, localRef)
	if err != nil {
		t.Fatalf("Pull(nilCtx): %v", err)
	}
	if _, err := img.Archive(nilCtx, nil, DockerArchive); !errors.Is(err, ErrNilWriter) {
		t.Fatalf("img.Archive(nil writer) = %v, want ErrNilWriter", err)
	}
	if _, err := img.Archive(nilCtx, io.Discard, DockerArchive); err != nil {
		t.Fatalf("img.Archive(nilCtx): %v", err)
	}
	if _, err := ofs.Index(nilCtx, loadedDig); err != nil {
		t.Fatalf("ofs.Index(nilCtx): %v", err)
	}
	if _, err := img.Index(nilCtx); err != nil {
		t.Fatalf("img.Index(nilCtx): %v", err)
	}
	if _, err := ofs.Export(nilCtx, localRef); err != nil {
		t.Fatalf("ofs.Export(nilCtx): %v", err)
	}
	if _, err := img.Export(nilCtx); err != nil {
		t.Fatalf("img.Export(nilCtx): %v", err)
	}
	if _, err := img.ExportVerified(nilCtx); err != nil {
		t.Fatalf("img.ExportVerified(nilCtx): %v", err)
	}
	if _, err := img.ExportTo(nilCtx, filepath.Join(scratch, "exp-to")); err != nil {
		t.Fatalf("img.ExportTo(nilCtx): %v", err)
	}
	if _, err := img.ExportVerifiedTo(nilCtx, filepath.Join(scratch, "exp-vto")); err != nil {
		t.Fatalf("img.ExportVerifiedTo(nilCtx): %v", err)
	}
	hold, err := ofs.Hold(nilCtx, img)
	if err != nil {
		t.Fatalf("ofs.Hold(nilCtx): %v", err)
	}
	orphanHold := &Hold{claim: hold.claim}
	if err := orphanHold.Release(nilCtx); !errors.Is(err, ErrNilStore) {
		t.Fatalf("orphan Hold.Release = %v, want ErrNilStore", err)
	}
	if err := (&Hold{}).Release(nilCtx); err != nil {
		t.Fatalf("zero Hold.Release = %v, want nil", err)
	}
	if err := hold.Release(nilCtx); err != nil {
		t.Fatalf("hold.Release(nilCtx): %v", err)
	}
	if _, err := ofs.Refs(nilCtx); err != nil {
		t.Fatalf("ofs.Refs(nilCtx): %v", err)
	}
	if _, err := ofs.LocalImages(nilCtx); err != nil {
		t.Fatalf("ofs.LocalImages(nilCtx): %v", err)
	}
	if _, err := ofs.Uppers(nilCtx); err != nil {
		t.Fatalf("ofs.Uppers(nilCtx): %v", err)
	}
	if _, err := ofs.Mounts(nilCtx); err != nil {
		t.Fatalf("ofs.Mounts(nilCtx): %v", err)
	}
	if _, err := ofs.MountStatus(nilCtx, "absent"); !errors.Is(err, ErrMountNotFound) {
		t.Fatalf("ofs.MountStatus(nilCtx) = %v, want ErrMountNotFound", err)
	}
	if runtime.GOOS == "linux" || runtime.GOOS == "darwin" {
		upperDir := filepath.Join(scratch, "commit-upper")
		if err := os.MkdirAll(upperDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if _, err := ofs.Commit(nilCtx, localRef, CommitWithUpperDir(upperDir)); err != nil {
			t.Fatalf("ofs.Commit(nilCtx): %v", err)
		}
	}
	if err := ofs.RemoveUpper(nilCtx, "nonexistent-upper"); err != nil {
		t.Fatalf("ofs.RemoveUpper(nilCtx): %v", err)
	}
	if err := ofs.RemoveRef(nilCtx, localRef); err != nil {
		t.Fatalf("ofs.RemoveRef(nilCtx): %v", err)
	}
	if err := ofs.RemoveImage(nilCtx, loadedDig); err != nil {
		t.Fatalf("ofs.RemoveImage(nilCtx): %v", err)
	}
	if _, err := ofs.RemoveAll(nilCtx); err != nil {
		t.Fatalf("ofs.RemoveAll(nilCtx): %v", err)
	}
	if _, err := ofs.GC(nilCtx, GCIgnoreGrace()); err != nil {
		t.Fatalf("ofs.GC(nilCtx): %v", err)
	}

	// 3. Non-root Unix test: chmod <work>/locks to 0500 after New + Pull and verify
	//    Hold and RemoveUpper return fs.ErrPermission with zero oslock types and zero Unwrap() []error.
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		lockStoreWork := filepath.Join(scratch, "store-locks-perm")
		lockStore, err := New(
			WithWorkDir(lockStoreWork),
			WithPullPolicy(PullNever),
			WithDefaultPlatform(plat),
			WithAutoGC(false),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = lockStore.Close() }()
		d2, err := lockStore.LoadIndex(nilCtx, idx)
		if err != nil {
			t.Fatal(err)
		}
		img2, err := lockStore.Pull(nilCtx, LocalRef(d2))
		if err != nil {
			t.Fatal(err)
		}
		locksDir := filepath.Join(lockStoreWork, "locks")
		if err := os.Chmod(locksDir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(locksDir, 0o755) })

		_, holdErr := lockStore.Hold(nilCtx, img2)
		if !errors.Is(holdErr, fs.ErrPermission) {
			t.Fatalf("Hold on 0500 locks = %v, want fs.ErrPermission", holdErr)
		}
		assertCleanPublicErrorChain(t, "OCIFS.Hold(0500 locks)", holdErr)

		rmUpperErr := lockStore.RemoveUpper(nilCtx, "u1")
		if !errors.Is(rmUpperErr, fs.ErrPermission) {
			t.Fatalf("RemoveUpper on 0500 locks = %v, want fs.ErrPermission", rmUpperErr)
		}
		assertCleanPublicErrorChain(t, "OCIFS.RemoveUpper(0500 locks)", rmUpperErr)
	}

	// 4. Closed-store operations return fs.ErrClosed with zero pando types and zero Unwrap() []error.
	closedStore, err := New(
		WithWorkDir(filepath.Join(scratch, "store-closed")),
		WithPullPolicy(PullNever),
		WithDefaultPlatform(plat),
		WithAutoGC(false),
	)
	if err != nil {
		t.Fatal(err)
	}
	cdig, err := closedStore.LoadIndex(nilCtx, idx)
	if err != nil {
		t.Fatal(err)
	}
	cimg, err := closedStore.Pull(nilCtx, LocalRef(cdig))
	if err != nil {
		t.Fatal(err)
	}
	if err := closedStore.Close(); err != nil {
		t.Fatal(err)
	}
	for name, cerr := range map[string]error{
		"Refs":        func() error { _, e := closedStore.Refs(nilCtx); return e }(),
		"LocalImages": func() error { _, e := closedStore.LocalImages(nilCtx); return e }(),
		"Uppers":      func() error { _, e := closedStore.Uppers(nilCtx); return e }(),
		"Mounts":      func() error { _, e := closedStore.Mounts(nilCtx); return e }(),
		"MountStatus": func() error { _, e := closedStore.MountStatus(nilCtx, "m1"); return e }(),
		"Pull":        func() error { _, e := closedStore.Pull(nilCtx, LocalRef(cdig)); return e }(),
		"Resolve":     func() error { _, e := closedStore.Resolve(nilCtx, LocalRef(cdig)); return e }(),
		"Hold":        func() error { _, e := closedStore.Hold(nilCtx, cimg); return e }(),
		"Index":       func() error { _, e := closedStore.Index(nilCtx, cdig); return e }(),
		"RemoveRef":   closedStore.RemoveRef(nilCtx, "ghcr.io/org/app:v1"),
		"RemoveImage": closedStore.RemoveImage(nilCtx, cdig),
		"RemoveUpper": closedStore.RemoveUpper(nilCtx, "u1"),
		"RemoveAll":   func() error { _, e := closedStore.RemoveAll(nilCtx); return e }(),
		"GC":          func() error { _, e := closedStore.GC(nilCtx); return e }(),
	} {
		if !errors.Is(cerr, fs.ErrClosed) {
			t.Fatalf("closedStore.%s = %v, want fs.ErrClosed", name, cerr)
		}
		assertCleanPublicErrorChain(t, "closedStore."+name, cerr)
	}
}

type nonComparableRootSliceErr struct {
	label string
	tags  []string
}

type customCallerAuthErr struct {
	realm string
	code  string
}

func (e *customCallerAuthErr) Error() string {
	if e == nil {
		return string(ErrAuth)
	}
	return "custom auth " + e.realm + ": " + e.code
}

func (e *customCallerAuthErr) Is(target error) bool {
	return e != nil && target == ErrAuth
}

type customUnwrapAuthErr struct {
	Vault string
	Err   error
}

func (e *customUnwrapAuthErr) Error() string {
	if e == nil {
		return string(ErrAuth)
	}
	return "vault " + e.Vault + ": " + e.Err.Error()
}

func (e *customUnwrapAuthErr) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

type customErrKeychain struct {
	err error
}

func (k customErrKeychain) ResolveAuth(context.Context, string) (AuthConfig, error) {
	return AuthConfig{}, k.err
}

func (e nonComparableRootSliceErr) Error() string {
	return e.label + ":" + strings.Join(e.tags, ",")
}

func TestContextCancelCauseAndTimeoutCausePreservedAcrossPublicSurface(t *testing.T) {
	isolateAmbientAuthEnv(t)
	scratch := scratchtest.In(t, filepath.Join(".scratch", "cancel-cause-public-surface"))
	plat := Platform{OS: "linux", Architecture: runtime.GOARCH}

	tree := filepath.Join(scratch, "layer-tree")
	if err := os.MkdirAll(tree, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tree, "hello.txt"), []byte("world"), 0o644); err != nil {
		t.Fatal(err)
	}
	idx, err := BuildIndex(context.Background(), BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			plat: {Layers: []LayerSource{{Dir: tree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	workDir := filepath.Join(scratch, "store")
	ofs, err := New(
		WithWorkDir(workDir),
		WithPullPolicy(PullIfNotPresent),
		WithDefaultPlatform(plat),
		WithAutoGC(false),
		WithGetenv(func(string) string { return "" }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ofs.Close() }()

	loadedDig, err := ofs.LoadIndex(context.Background(), idx)
	if err != nil {
		t.Fatal(err)
	}
	img, err := ofs.Pull(context.Background(), LocalRef(loadedDig))
	if err != nil {
		t.Fatal(err)
	}

	causes := []error{
		errRootTestCause,
		nonComparableRootSliceErr{label: "noncomp-cause", tags: []string{"s1", "s2"}},
		ErrNotFound,
		ErrAuth,
		fs.ErrPermission,
	}

	// 1. Contended store locks across ofs.GC(ctx) and img.ExportVerified(ctx).
	heldIngest, err := oslock.TryAcquire(filepath.Join(workDir, "locks", "ingest"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = heldIngest.Retire() }()

	imgHash := img.Digest()
	heldExport, err := oslock.TryAcquire(filepath.Join(workDir, "locks", "export-"+imgHash.Algorithm+"-"+imgHash.Hex))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = heldExport.Retire() }()

	for _, cause := range causes {
		for _, opCase := range []struct {
			name string
			fn   func(context.Context) error
		}{
			{
				name: "OCIFS.GC",
				fn: func(c context.Context) error {
					_, e := ofs.GC(c, GCIgnoreGrace())
					return e
				},
			},
			{
				name: "Image.ExportVerified",
				fn: func(c context.Context) error {
					_, e := img.ExportVerified(c)
					return e
				},
			},
		} {
			cctx, cancel := context.WithCancelCause(context.Background())
			errCh := make(chan error, 1)
			go func() { errCh <- opCase.fn(cctx) }()
			time.Sleep(15 * time.Millisecond)
			cancel(cause)
			got := <-errCh
			var se *StoreError
			if !errors.Is(got, context.Canceled) || errors.As(got, &se) {
				t.Fatalf("%s cancel(%T) = %T (%v), StoreError=%+v; want context.Canceled without StoreError", opCase.name, cause, got, got, se)
			}
			if errors.Is(got, ErrAuth) || errors.Is(got, ErrNotFound) || errors.Is(got, fs.ErrPermission) {
				t.Fatalf("%s cancel(%T) leaked cancel cause classification: %v", opCase.name, cause, got)
			}
			assertCleanPublicErrorChain(t, opCase.name+"/cancel", got)

			tctx, tcancel := context.WithTimeoutCause(context.Background(), 15*time.Millisecond, cause)
			gotT := opCase.fn(tctx)
			tcancel()
			if !errors.Is(gotT, context.DeadlineExceeded) || errors.As(gotT, &se) {
				t.Fatalf("%s timeout(%T) = %T (%v), StoreError=%+v; want context.DeadlineExceeded without StoreError", opCase.name, cause, gotT, gotT, se)
			}
			assertCleanPublicErrorChain(t, opCase.name+"/timeout", gotT)
		}
	}

	// 2. In-flight HTTP handler blocking on <-r.Context().Done() across Pull, Push, DiscoverCarriers, and BuildIndex.
	enteredCh := make(chan string, 16)
	sawWriteOnPush := make(chan string, 4)
	blockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			select {
			case sawWriteOnPush <- r.Method + " " + r.URL.Path:
			default:
			}
		}
		select {
		case enteredCh <- r.Method + " " + r.URL.Path:
		default:
		}
		<-r.Context().Done()
	}))
	t.Cleanup(blockSrv.Close)
	blockURL, err := url.Parse(blockSrv.URL)
	if err != nil {
		t.Fatal(err)
	}

	reg := NewRegistry(WithGetenv(func(string) string { return "" }))
	subjectDig := SHA256Bytes([]byte("cancel-cause-subject"))

	drainEntered := func() {
		for {
			select {
			case <-enteredCh:
			default:
				return
			}
		}
	}

	httpOps := []struct {
		name string
		fn   func(context.Context) error
	}{
		{
			name: "OCIFS.Pull",
			fn: func(c context.Context) error {
				_, e := ofs.Pull(c, blockURL.Host+"/team/pull:v1")
				return e
			},
		},
		{
			name: "Registry.Push",
			fn: func(c context.Context) error {
				_, e := reg.Push(c, blockURL.Host+"/team/push:v1", idx)
				return e
			},
		},
		{
			name: "Registry.DiscoverCarriers",
			fn: func(c context.Context) error {
				for _, cerr := range reg.DiscoverCarriers(c, blockURL.Host+"/team/carriers", subjectDig) {
					if cerr != nil {
						return cerr
					}
				}
				return nil
			},
		},
		{
			name: "BuildIndex",
			fn: func(c context.Context) error {
				_, e := BuildIndex(c, BuildSpec{
					Platforms: map[Platform]PlatformSpec{
						plat: {
							Base:   BaseSource{Ref: blockURL.Host + "/team/base@" + subjectDig.String()},
							Layers: []LayerSource{{Dir: tree}},
						},
					},
				}, BuildWithRegistry(reg))
				return e
			},
		},
	}

	for _, cause := range causes {
		for _, opCase := range httpOps {
			drainEntered()
			cctx, cancel := context.WithCancelCause(context.Background())
			errCh := make(chan error, 1)
			go func() { errCh <- opCase.fn(cctx) }()
			select {
			case <-enteredCh:
			case gotEarly := <-errCh:
				t.Fatalf("%s exited before entering handler: %v", opCase.name, gotEarly)
			case <-time.After(5 * time.Second):
				t.Fatalf("%s timed out waiting for HTTP handler entry", opCase.name)
			}
			cancel(cause)
			got := <-errCh
			if !errors.Is(got, context.Canceled) {
				t.Fatalf("%s cancel(%T) = %T (%v), want errors.Is(..., context.Canceled)", opCase.name, cause, got, got)
			}
			if errors.Is(got, ErrNotFound) || errors.Is(got, ErrAuth) || errors.Is(got, ErrRejectedCarrier) {
				t.Fatalf("%s cancel(%T) misclassified as domain sentinel: %v", opCase.name, cause, got)
			}
			select {
			case writeReq := <-sawWriteOnPush:
				t.Fatalf("%s cancel(%T) unexpectedly proceeded to upload %s after canceled HEAD", opCase.name, cause, writeReq)
			default:
			}
			assertCleanPublicErrorChain(t, opCase.name+"/http-cancel", got)

			drainEntered()
			tctx, tcancel := context.WithTimeoutCause(context.Background(), 20*time.Millisecond, cause)
			gotT := opCase.fn(tctx)
			tcancel()
			if !errors.Is(gotT, context.DeadlineExceeded) {
				t.Fatalf("%s timeout(%T) = %T (%v), want errors.Is(..., context.DeadlineExceeded)", opCase.name, cause, gotT, gotT)
			}
			if errors.Is(gotT, ErrNotFound) || errors.Is(gotT, ErrAuth) || errors.Is(gotT, ErrRejectedCarrier) {
				t.Fatalf("%s timeout(%T) misclassified as domain sentinel: %v", opCase.name, cause, gotT)
			}
			assertCleanPublicErrorChain(t, opCase.name+"/http-timeout", gotT)
		}
	}

	// 3. DiscoverCarriers mid-stream carrier layer body Read canceled with a verification-shaped cause
	//    ("error verifying fake") and a non-comparable struct cause, plus .sig tag GET canceled with ErrNotFound:
	//    must yield context.Canceled immediately, never ErrRejectedCarrier, and never silently succeed as 404/absent!
	bundleBlob := []byte(`{"mediaType":"application/vnd.dev.sigstore.bundle.v0.3+json","content":{}}`)
	bundleDig := SHA256Bytes(bundleBlob)
	cfgBlob := []byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[]}}`)
	cfgDig := SHA256Bytes(cfgBlob)
	refManifest := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","artifactType":"application/vnd.dev.sigstore.bundle.v0.3+json","config":{"mediaType":"application/vnd.oci.empty.v1+json","size":` + strconv.Itoa(len(cfgBlob)) + `,"digest":"` + cfgDig.String() + `"},"layers":[{"mediaType":"application/vnd.dev.sigstore.bundle.v0.3+json","size":` + strconv.Itoa(len(bundleBlob)) + `,"digest":"` + bundleDig.String() + `"}],"annotations":{"dev.sigstore.bundle.predicateType":"https://sigstore.dev/cosign/sign/v1"}}`)
	refManDig := SHA256Bytes(refManifest)
	refIndex := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","artifactType":"application/vnd.dev.sigstore.bundle.v0.3+json","size":` + strconv.Itoa(len(refManifest)) + `,"digest":"` + refManDig.String() + `","annotations":{"dev.sigstore.bundle.predicateType":"https://sigstore.dev/cosign/sign/v1"}}]}`)

	emptyRefIndex := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[]}`)
	sigTagBlocked := make(chan struct{}, 4)
	streamBodyEntered := make(chan struct{}, 4)
	sawSigTagAfterStreamCancel := make(chan struct{}, 4)
	streamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v2/":
			w.WriteHeader(http.StatusOK)
		case strings.Contains(r.URL.Path, "/team/sigonly/referrers/"):
			w.Header().Set("Content-Type", "application/vnd.oci.image.index.v1+json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(emptyRefIndex)
		case strings.Contains(r.URL.Path, "/team/sigonly/manifests/") && strings.HasSuffix(r.URL.Path, ".sig"):
			select {
			case sigTagBlocked <- struct{}{}:
			default:
			}
			<-r.Context().Done()
		case strings.Contains(r.URL.Path, "/referrers/"):
			w.Header().Set("Content-Type", "application/vnd.oci.image.index.v1+json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(refIndex)
		case strings.HasSuffix(r.URL.Path, "/manifests/"+refManDig.String()):
			w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
			w.Header().Set("Docker-Content-Digest", refManDig.String())
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(refManifest)
		case strings.HasSuffix(r.URL.Path, "/blobs/"+bundleDig.String()):
			w.Header().Set("Content-Type", "application/vnd.dev.sigstore.bundle.v0.3+json")
			w.Header().Set("Content-Length", strconv.Itoa(len(bundleBlob)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(bundleBlob[:12])
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			select {
			case streamBodyEntered <- struct{}{}:
			default:
			}
			<-r.Context().Done()
		case strings.HasSuffix(r.URL.Path, ".sig"):
			select {
			case sawSigTagAfterStreamCancel <- struct{}{}:
			default:
			}
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(streamSrv.Close)
	streamURL, err := url.Parse(streamSrv.URL)
	if err != nil {
		t.Fatal(err)
	}

	for _, midStreamCause := range []error{
		errors.New("error verifying fake"),
		nonComparableRootSliceErr{label: "error verifying noncomp", tags: []string{"z"}},
		ErrNotFound,
	} {
		for len(streamBodyEntered) > 0 {
			<-streamBodyEntered
		}
		cctx, cancel := context.WithCancelCause(context.Background())
		errCh := make(chan error, 1)
		go func() {
			var gotErr error
			for _, cerr := range reg.DiscoverCarriers(cctx, streamURL.Host+"/team/stream", subjectDig) {
				if cerr != nil {
					gotErr = cerr
					break
				}
			}
			errCh <- gotErr
		}()
		select {
		case <-streamBodyEntered:
		case early := <-errCh:
			t.Fatalf("DiscoverCarriers mid-stream exited early: %v", early)
		case <-time.After(5 * time.Second):
			t.Fatal("DiscoverCarriers timed out waiting for mid-stream blob Read")
		}
		cancel(midStreamCause)
		got := <-errCh
		if !errors.Is(got, context.Canceled) {
			t.Fatalf("DiscoverCarriers mid-stream cancel(%T) = %T (%v), want context.Canceled", midStreamCause, got, got)
		}
		if errors.Is(got, ErrRejectedCarrier) || errors.Is(got, ErrNotFound) {
			t.Fatalf("DiscoverCarriers mid-stream cancel(%T) misclassified as %v", midStreamCause, got)
		}
		select {
		case <-sawSigTagAfterStreamCancel:
			t.Fatalf("DiscoverCarriers mid-stream cancel(%T) continued fetching .sig tag after context cancellation", midStreamCause)
		default:
		}
		assertCleanPublicErrorChain(t, "DiscoverCarriers/mid-stream", got)
	}

	// Specifically exercise fetchCarrierImage on the optional .sig tag when canceled with ErrNotFound:
	// must NOT treat cancel(ErrNotFound) as HTTP 404 / absent (present == false, err == nil).
	for len(sigTagBlocked) > 0 {
		<-sigTagBlocked
	}
	sigCtx, sigCancel := context.WithCancelCause(context.Background())
	sigErrCh := make(chan error, 1)
	go func() {
		var gotErr error
		for _, cerr := range reg.DiscoverCarriers(sigCtx, streamURL.Host+"/team/sigonly", subjectDig) {
			if cerr != nil {
				gotErr = cerr
				break
			}
		}
		sigErrCh <- gotErr
	}()
	select {
	case <-sigTagBlocked:
	case early := <-sigErrCh:
		t.Fatalf("DiscoverCarriers sigonly exited early: %v", early)
	case <-time.After(5 * time.Second):
		t.Fatal("DiscoverCarriers sigonly timed out waiting for .sig GET")
	}
	sigCancel(ErrNotFound)
	sigGot := <-sigErrCh
	if sigGot == nil || !errors.Is(sigGot, context.Canceled) || errors.Is(sigGot, ErrNotFound) {
		t.Fatalf("DiscoverCarriers(.sig cancel(ErrNotFound)) = %T (%v), want context.Canceled without ErrNotFound", sigGot, sigGot)
	}
	assertCleanPublicErrorChain(t, "DiscoverCarriers/sigonly-cancel-notfound", sigGot)

	// 4. Opposite-sentinel ContextErr precedence and errgroup-style sibling 404/webhook causes
	//    across OCIFS.GC, Image.ExportVerified, OCIFS.Pull, Registry.Push, Registry.DiscoverCarriers, and BuildIndex.
	siblingReqURL, err := url.Parse("https://sib:sibpw@other.internal/v2/sibling/manifests/v1")
	if err != nil {
		t.Fatal(err)
	}
	siblingCauses := []error{
		fmt.Errorf("sibling timeout: %w", context.DeadlineExceeded),
		&ggcr_transport.Error{
			StatusCode: http.StatusNotFound,
			Request:    &http.Request{Method: http.MethodHead, URL: siblingReqURL},
			Errors:     []ggcr_transport.Diagnostic{{Code: ggcr_transport.ManifestUnknownErrorCode}},
		},
		&RegistryError{
			Method:     http.MethodGet,
			URL:        "https://other.internal/v2/sibling/manifests/v1",
			StatusCode: http.StatusNotFound,
			Err:        context.DeadlineExceeded,
		},
		errors.New("GET https://sib:sibpw@other.example/blobs/1: unexpected status 404 Not Found"),
		&url.Error{Op: "Post", URL: "https://sib:sibpw@other.internal/webhook", Err: io.EOF},
	}

	for _, sibCause := range siblingCauses {
		// Contended store locks (GC & ExportVerified) under WithCancelCause(sibCause).
		for _, lockOp := range []struct {
			name string
			fn   func(context.Context) error
		}{
			{
				name: "OCIFS.GC",
				fn: func(c context.Context) error {
					_, e := ofs.GC(c, GCIgnoreGrace())
					return e
				},
			},
			{
				name: "Image.ExportVerified",
				fn: func(c context.Context) error {
					_, e := img.ExportVerified(c)
					return e
				},
			},
		} {
			cctx, cancel := context.WithCancelCause(context.Background())
			errCh := make(chan error, 1)
			go func() { errCh <- lockOp.fn(cctx) }()
			time.Sleep(15 * time.Millisecond)
			cancel(sibCause)
			got := <-errCh
			if !errors.Is(got, context.Canceled) || errors.Is(got, context.DeadlineExceeded) || errors.Is(got, ErrNotFound) {
				t.Fatalf("%s cancel(%T) = %T (%v), want context.Canceled without DeadlineExceeded/ErrNotFound", lockOp.name, sibCause, got, got)
			}
			assertCleanPublicErrorChain(t, lockOp.name+"/sibling-cancel", got)
		}

		// HTTP operations (Pull, Push, DiscoverCarriers, BuildIndex) under WithCancelCause(sibCause).
		for _, opCase := range httpOps {
			drainEntered()
			cctx, cancel := context.WithCancelCause(context.Background())
			errCh := make(chan error, 1)
			go func() { errCh <- opCase.fn(cctx) }()
			select {
			case <-enteredCh:
			case gotEarly := <-errCh:
				t.Fatalf("%s exited before entering handler: %v", opCase.name, gotEarly)
			case <-time.After(5 * time.Second):
				t.Fatalf("%s timed out waiting for HTTP handler entry", opCase.name)
			}
			cancel(sibCause)
			got := <-errCh
			if got == nil || !errors.Is(got, context.Canceled) || errors.Is(got, context.DeadlineExceeded) {
				t.Fatalf("%s cancel(%T) = %T (%v), want context.Canceled without DeadlineExceeded", opCase.name, sibCause, got, got)
			}
			if errors.Is(got, ErrNotFound) || errors.Is(got, ErrAuth) || errors.Is(got, ErrRejectedCarrier) {
				t.Fatalf("%s cancel(%T) leaked domain classification: %v", opCase.name, sibCause, got)
			}
			for _, banned := range []string{"other.internal", "other.example", "sibpw"} {
				if strings.Contains(got.Error(), banned) {
					t.Fatalf("%s cancel(%T) leaked sibling URL/secret %q in %q", opCase.name, sibCause, banned, got.Error())
				}
			}
			select {
			case writeReq := <-sawWriteOnPush:
				t.Fatalf("%s cancel(%T) unexpectedly issued upload %s after canceled HEAD", opCase.name, sibCause, writeReq)
			default:
			}
			assertCleanPublicErrorChain(t, opCase.name+"/sibling-http-cancel", got)
		}
	}

	// Opposite-sentinel WithTimeoutCause(cause wrapping context.Canceled) across GC, ExportVerified, and HTTP ops.
	cancelWrappedCause := fmt.Errorf("sibling canceled: %w", context.Canceled)
	for _, timeoutOp := range []struct {
		name string
		fn   func(context.Context) error
	}{
		{
			name: "OCIFS.GC",
			fn: func(c context.Context) error {
				_, e := ofs.GC(c, GCIgnoreGrace())
				return e
			},
		},
		{
			name: "Image.ExportVerified",
			fn: func(c context.Context) error {
				_, e := img.ExportVerified(c)
				return e
			},
		},
		httpOps[0],
		httpOps[1],
		httpOps[2],
		httpOps[3],
	} {
		tctx, tcancel := context.WithTimeoutCause(context.Background(), 20*time.Millisecond, cancelWrappedCause)
		gotT := timeoutOp.fn(tctx)
		tcancel()
		if gotT == nil || !errors.Is(gotT, context.DeadlineExceeded) || errors.Is(gotT, context.Canceled) {
			t.Fatalf("%s timeout(Canceled cause) = %T (%v), want context.DeadlineExceeded without Canceled", timeoutOp.name, gotT, gotT)
		}
		assertCleanPublicErrorChain(t, timeoutOp.name+"/opposite-timeout", gotT)
	}

	// 5. docker-credential-hang aborted DURING cmd.Run() under WithCancel, WithCancelCause(custom),
	//    and WithTimeoutCause(custom) across OCIFS.Pull and Registry.Resolve:
	//    all three modes produce ErrRegistry wrapping ctx.Err() without leaking ErrAuth.
	{
		binDir := installFakeCredHelpers(t, "hang")
		hangCfgDir := filepath.Join(scratch, "cred-hang-cfg")
		if err := os.MkdirAll(hangCfgDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(hangCfgDir, "config.json"), []byte(`{"credsStore":"hang"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		readyFile := filepath.Join(scratch, "cred-hang-ready")
		t.Setenv("OCIFS_TEST_CRED_HANG_READY", readyFile)
		pathVal := binDir + string(os.PathListSeparator) + os.Getenv("PATH")
		pathtextVal := os.Getenv("PATHEXT")
		hangGetenv := func(k string) string {
			switch k {
			case "DOCKER_CONFIG":
				return hangCfgDir
			case "PATH":
				return pathVal
			case "PATHEXT":
				return pathtextVal
			case "OCIFS_TEST_CRED_HANG_READY":
				return readyFile
			default:
				return ""
			}
		}

		authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("WWW-Authenticate", `Basic realm="test"`)
			w.WriteHeader(http.StatusUnauthorized)
		}))
		t.Cleanup(authSrv.Close)
		authURL, err := url.Parse(authSrv.URL)
		if err != nil {
			t.Fatal(err)
		}

		hangReg := NewRegistry(
			WithEnableDefaultKeychain(),
			WithGetenv(hangGetenv),
		)
		hangStore, err := New(
			WithWorkDir(filepath.Join(scratch, "store-cred-hang")),
			WithPullPolicy(PullAlways),
			WithDefaultPlatform(plat),
			WithAutoGC(false),
			WithEnableDefaultKeychain(),
			WithGetenv(hangGetenv),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = hangStore.Close() }()

		waitHelperStarted := func() {
			t.Helper()
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				if _, stErr := os.Stat(readyFile); stErr == nil {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
			t.Fatal("timed out waiting for docker-credential-hang subprocess to enter cmd.Run()")
		}

		credOps := []struct {
			name string
			fn   func(context.Context) error
		}{
			{
				name: "Registry.Resolve",
				fn: func(c context.Context) error {
					_, e := hangReg.Resolve(c, authURL.Host+"/team/app:v1")
					return e
				},
			},
			{
				name: "OCIFS.Pull",
				fn: func(c context.Context) error {
					_, e := hangStore.Pull(c, authURL.Host+"/team/app:v1")
					return e
				},
			},
		}

		customAuthCancelCause := nonComparableRootSliceErr{label: "cred-hang-sibling", tags: []string{"s1"}}
		for _, opCase := range credOps {
			// (a) WithCancel
			_ = os.Remove(readyFile)
			c1, cancel1 := context.WithCancel(context.Background())
			ch1 := make(chan error, 1)
			go func() { ch1 <- opCase.fn(c1) }()
			waitHelperStarted()
			cancel1()
			got1 := <-ch1
			var leakedAE *AuthError
			if !errors.Is(got1, ErrRegistry) || !errors.Is(got1, context.Canceled) || errors.Is(got1, ErrAuth) || errors.As(got1, &leakedAE) {
				t.Fatalf("%s(cred-hang WithCancel) = %T (%v), want ErrRegistry + context.Canceled without ErrAuth", opCase.name, got1, got1)
			}
			assertCleanPublicErrorChain(t, opCase.name+"/cred-hang-cancel", got1)

			// (b) WithCancelCause(custom)
			_ = os.Remove(readyFile)
			c2, cancel2 := context.WithCancelCause(context.Background())
			ch2 := make(chan error, 1)
			go func() { ch2 <- opCase.fn(c2) }()
			waitHelperStarted()
			cancel2(customAuthCancelCause)
			got2 := <-ch2
			if !errors.Is(got2, ErrRegistry) || !errors.Is(got2, context.Canceled) || errors.Is(got2, ErrAuth) || errors.As(got2, &leakedAE) {
				t.Fatalf("%s(cred-hang WithCancelCause) = %T (%v), want ErrRegistry + context.Canceled without ErrAuth", opCase.name, got2, got2)
			}
			assertCleanPublicErrorChain(t, opCase.name+"/cred-hang-cancel-cause", got2)

			// (c) WithTimeoutCause(custom)
			_ = os.Remove(readyFile)
			c3, cancel3 := context.WithTimeoutCause(context.Background(), 200*time.Millisecond, customAuthCancelCause)
			ch3 := make(chan error, 1)
			go func() { ch3 <- opCase.fn(c3) }()
			waitHelperStarted()
			got3 := <-ch3
			cancel3()
			if !errors.Is(got3, ErrRegistry) || !errors.Is(got3, context.DeadlineExceeded) || errors.Is(got3, ErrAuth) || errors.As(got3, &leakedAE) {
				t.Fatalf("%s(cred-hang WithTimeoutCause) = %T (%v), want ErrRegistry + context.DeadlineExceeded without ErrAuth", opCase.name, got3, got3)
			}
			assertCleanPublicErrorChain(t, opCase.name+"/cred-hang-timeout-cause", got3)
		}
	}
}

func TestSimultaneousNotFoundAndContextCancellationGuards(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "simultaneous-404-cancel-guards"))
	plat := Platform{OS: "linux", Architecture: runtime.GOARCH}
	tree := filepath.Join(scratch, "tree")
	if err := os.MkdirAll(tree, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tree, "f.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	idx, err := BuildIndex(context.Background(), BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			plat: {Layers: []LayerSource{{Dir: tree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Registry.Push pre-flight HEAD returning simultaneous HTTP 404 + context.Canceled:
	//    must return immediately without entering remote.WriteIndex (zero requests after tag HEAD).
	cctxPush, cancelPush := context.WithCancel(context.Background())
	tagHeadDone := false
	sawRequestAfterTagHead := false
	regSimPush := NewRegistry(
		WithGetenv(func(string) string { return "" }),
		WithTransport(roundTripperFuncProp(func(req *http.Request) (*http.Response, error) {
			if tagHeadDone {
				sawRequestAfterTagHead = true
			}
			if req.URL.Path == "/v2/" {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
			}
			tagHeadDone = true
			cancelPush()
			return nil, errors.Join(
				&ggcr_transport.Error{StatusCode: http.StatusNotFound, Request: req},
				cctxPush.Err(),
			)
		})),
	)
	_, pushSimErr := regSimPush.Push(cctxPush, "reg.example.com/team/simpush:v1", idx)
	if pushSimErr == nil || !errors.Is(pushSimErr, context.Canceled) || sawRequestAfterTagHead {
		t.Fatalf("Push(simultaneous 404+Canceled) = %v (sawRequestAfterTagHead=%v), want context.Canceled without entering WriteIndex", pushSimErr, sawRequestAfterTagHead)
	}
	assertCleanPublicErrorChain(t, "Push/simultaneous-404-cancel", pushSimErr)

	// Per-request timeout (context.DeadlineExceeded) joined with HTTP 404 while outer ctx is still active:
	// Push must NOT swallow context.DeadlineExceeded as ErrNotFound and enter WriteIndex.
	tagHeadDeadlineDone := false
	sawWriteIndexRequest := false
	regSimPushDeadline := NewRegistry(
		WithGetenv(func(string) string { return "" }),
		WithTransport(roundTripperFuncProp(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/v2/" {
				if tagHeadDeadlineDone {
					sawWriteIndexRequest = true
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
			}
			if tagHeadDeadlineDone {
				sawWriteIndexRequest = true
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
			}
			tagHeadDeadlineDone = true
			return nil, errors.Join(
				&ggcr_transport.Error{StatusCode: http.StatusNotFound, Request: req},
				context.DeadlineExceeded,
			)
		})),
	)
	_, pushDeadlineErr := regSimPushDeadline.Push(context.Background(), "reg.example.com/team/simpush-deadline:v1", idx)
	if pushDeadlineErr == nil || !errors.Is(pushDeadlineErr, context.DeadlineExceeded) || sawWriteIndexRequest {
		t.Fatalf("Push(simultaneous 404+DeadlineExceeded) = %v (sawWriteIndexRequest=%v), want context.DeadlineExceeded without entering WriteIndex", pushDeadlineErr, sawWriteIndexRequest)
	}
	assertCleanPublicErrorChain(t, "Push/simultaneous-404-deadline", pushDeadlineErr)

	// 2. DiscoverCarriers optional .sig manifest fetch returning simultaneous HTTP 404 + context.Canceled:
	//    must NOT treat 404 as absent (0 carriers, nil err).
	subjectDig := SHA256Bytes([]byte("sim-carrier-subject"))
	emptyRefIndex := `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[]}`
	cctxSig, cancelSig := context.WithCancel(context.Background())
	regSimSig := NewRegistry(
		WithGetenv(func(string) string { return "" }),
		WithTransport(roundTripperFuncProp(func(req *http.Request) (*http.Response, error) {
			switch {
			case req.URL.Path == "/v2/":
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
			case strings.Contains(req.URL.Path, "/referrers/"):
				hdr := http.Header{"Content-Type": []string{"application/vnd.oci.image.index.v1+json"}}
				return &http.Response{StatusCode: http.StatusOK, Header: hdr, Body: io.NopCloser(strings.NewReader(emptyRefIndex)), Request: req}, nil
			default:
				cancelSig()
				return nil, errors.Join(
					&ggcr_transport.Error{StatusCode: http.StatusNotFound, Request: req},
					cctxSig.Err(),
				)
			}
		})),
	)
	var simSigErr error
	for _, cerr := range regSimSig.DiscoverCarriers(cctxSig, "reg.example.com/team/simsig", subjectDig) {
		if cerr != nil {
			simSigErr = cerr
			break
		}
	}
	if simSigErr == nil || !errors.Is(simSigErr, context.Canceled) {
		t.Fatalf("DiscoverCarriers(.sig simultaneous 404+Canceled) = %v, want context.Canceled", simSigErr)
	}
	assertCleanPublicErrorChain(t, "DiscoverCarriers/sim-sig-404-cancel", simSigErr)

	// 3. DiscoverCarriers carrier layer blob open returning simultaneous HTTP 404 + context.Canceled:
	//    must NOT convert cancellation into CarrierMissingLayerBlob (ErrRejectedCarrier) or continue to .sig tag.
	bundleBlob := []byte(`{"mediaType":"application/vnd.dev.sigstore.bundle.v0.3+json","content":{}}`)
	bundleDig := SHA256Bytes(bundleBlob)
	cfgBlob := []byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[]}}`)
	cfgDig := SHA256Bytes(cfgBlob)
	refManifest := `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","artifactType":"application/vnd.dev.sigstore.bundle.v0.3+json","config":{"mediaType":"application/vnd.oci.empty.v1+json","size":` + strconv.Itoa(len(cfgBlob)) + `,"digest":"` + cfgDig.String() + `"},"layers":[{"mediaType":"application/vnd.dev.sigstore.bundle.v0.3+json","size":` + strconv.Itoa(len(bundleBlob)) + `,"digest":"` + bundleDig.String() + `"}],"annotations":{"dev.sigstore.bundle.predicateType":"https://sigstore.dev/cosign/sign/v1"}}`
	refManDig := SHA256Bytes([]byte(refManifest))
	refIndex := `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","artifactType":"application/vnd.dev.sigstore.bundle.v0.3+json","size":` + strconv.Itoa(len(refManifest)) + `,"digest":"` + refManDig.String() + `","annotations":{"dev.sigstore.bundle.predicateType":"https://sigstore.dev/cosign/sign/v1"}}]}`

	cctxBlob, cancelBlob := context.WithCancel(context.Background())
	sawSigFallback := false
	regSimBlob := NewRegistry(
		WithGetenv(func(string) string { return "" }),
		WithTransport(roundTripperFuncProp(func(req *http.Request) (*http.Response, error) {
			switch {
			case req.URL.Path == "/v2/":
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
			case strings.Contains(req.URL.Path, "/referrers/"):
				hdr := http.Header{"Content-Type": []string{"application/vnd.oci.image.index.v1+json"}}
				return &http.Response{StatusCode: http.StatusOK, Header: hdr, Body: io.NopCloser(strings.NewReader(refIndex)), Request: req}, nil
			case strings.HasSuffix(req.URL.Path, "/manifests/"+refManDig.String()):
				hdr := http.Header{
					"Content-Type":          []string{"application/vnd.oci.image.manifest.v1+json"},
					"Docker-Content-Digest": []string{refManDig.String()},
				}
				return &http.Response{StatusCode: http.StatusOK, Header: hdr, Body: io.NopCloser(strings.NewReader(refManifest)), Request: req}, nil
			case strings.HasSuffix(req.URL.Path, "/blobs/"+bundleDig.String()):
				cancelBlob()
				return nil, errors.Join(
					&ggcr_transport.Error{StatusCode: http.StatusNotFound, Request: req},
					cctxBlob.Err(),
				)
			default:
				if strings.HasSuffix(req.URL.Path, ".sig") {
					sawSigFallback = true
				}
				return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
			}
		})),
	)
	var simBlobErr error
	for _, cerr := range regSimBlob.DiscoverCarriers(cctxBlob, "reg.example.com/team/simblob", subjectDig) {
		if cerr != nil {
			simBlobErr = cerr
			break
		}
	}
	if simBlobErr == nil || !errors.Is(simBlobErr, context.Canceled) || errors.Is(simBlobErr, ErrRejectedCarrier) || sawSigFallback {
		t.Fatalf("DiscoverCarriers(blob simultaneous 404+Canceled) = %v (sawSigFallback=%v), want context.Canceled without ErrRejectedCarrier", simBlobErr, sawSigFallback)
	}
	assertCleanPublicErrorChain(t, "DiscoverCarriers/sim-blob-404-cancel", simBlobErr)
}

type midStreamCancelReadCloser struct {
	prefix []byte
	sent   bool
	onFail func() error
}

func (r *midStreamCancelReadCloser) Read(p []byte) (int, error) {
	if !r.sent {
		r.sent = true
		n := copy(p, r.prefix)
		return n, nil
	}
	return 0, r.onFail()
}

func (r *midStreamCancelReadCloser) Close() error { return nil }

func TestPushRemoteBaseLayerCancelCausePrunesCrossContextRegistryErrors(t *testing.T) {
	scratch := scratchtest.In(t, filepath.Join(".scratch", "push-remote-base-cancel-cause"))
	plat := Platform{OS: "linux", Architecture: runtime.GOARCH}

	baseTree := filepath.Join(scratch, "base-tree")
	if err := os.MkdirAll(baseTree, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(baseTree, "base.txt"), []byte("remote-base-layer-content"), 0o644); err != nil {
		t.Fatal(err)
	}
	baseIdx, err := BuildIndex(context.Background(), BuildSpec{
		Platforms: map[Platform]PlatformSpec{
			plat: {Layers: []LayerSource{{Dir: baseTree}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	baseLayout := filepath.Join(scratch, "base-layout")
	if err := baseIdx.WriteLayout(baseLayout); err != nil {
		t.Fatal(err)
	}

	rawIndexJSON, err := os.ReadFile(filepath.Join(baseLayout, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	var parsedIdx struct {
		Manifests []struct {
			Digest string `json:"digest"`
		} `json:"manifests"`
	}
	if err := json.Unmarshal(rawIndexJSON, &parsedIdx); err != nil || len(parsedIdx.Manifests) != 1 {
		t.Fatalf("parse base index.json: %v (len=%d)", err, len(parsedIdx.Manifests))
	}
	baseManDig := parsedIdx.Manifests[0].Digest
	_, baseManHex, _ := strings.Cut(baseManDig, ":")
	baseManBytes, err := os.ReadFile(filepath.Join(baseLayout, "blobs", "sha256", baseManHex))
	if err != nil {
		t.Fatal(err)
	}
	var parsedMan struct {
		Config struct {
			Digest string `json:"digest"`
		} `json:"config"`
		Layers []struct {
			Digest string `json:"digest"`
		} `json:"layers"`
	}
	if err := json.Unmarshal(baseManBytes, &parsedMan); err != nil || len(parsedMan.Layers) != 1 {
		t.Fatalf("parse base manifest: %v (layers=%d)", err, len(parsedMan.Layers))
	}
	baseCfgDig := parsedMan.Config.Digest
	_, baseCfgHex, _ := strings.Cut(baseCfgDig, ":")
	baseCfgBytes, err := os.ReadFile(filepath.Join(baseLayout, "blobs", "sha256", baseCfgHex))
	if err != nil {
		t.Fatal(err)
	}
	baseLayerDig := parsedMan.Layers[0].Digest
	_, baseLayerHex, _ := strings.Cut(baseLayerDig, ":")
	baseLayerBytes, err := os.ReadFile(filepath.Join(baseLayout, "blobs", "sha256", baseLayerHex))
	if err != nil {
		t.Fatal(err)
	}

	siblingRE404 := &RegistryError{
		Method:     http.MethodGet,
		URL:        "https://other.internal/v2/sibling/manifests/v1",
		StatusCode: http.StatusNotFound,
		Codes:      []string{"MANIFEST_UNKNOWN"},
		Err:        context.DeadlineExceeded,
	}

	for _, mode := range []string{"open_base_layer", "mid_stream_patch"} {
		for _, cancelCause := range []error{ErrNotFound, siblingRE404} {
			var (
				pushCtx    context.Context
				cancelPush context.CancelCauseFunc
			)
			srcLayerURL := "https://src.example.com/v2/team/base/blobs/" + baseLayerDig
			dstUploadURL := "https://dst.example.com/v2/team/out/blobs/uploads/u1"

			reg := NewRegistry(
				WithGetenv(func(string) string { return "" }),
				WithTransport(roundTripperFuncProp(func(req *http.Request) (*http.Response, error) {
					switch req.URL.Host {
					case "src.example.com":
						switch req.URL.Path {
						case "/v2/":
							return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
						case "/v2/team/base/manifests/" + baseManDig:
							hdr := http.Header{
								"Content-Type":          []string{"application/vnd.oci.image.manifest.v1+json"},
								"Docker-Content-Digest": []string{baseManDig},
							}
							return &http.Response{
								StatusCode:    http.StatusOK,
								Header:        hdr,
								ContentLength: int64(len(baseManBytes)),
								Body:          io.NopCloser(strings.NewReader(string(baseManBytes))),
								Request:       req,
							}, nil
						case "/v2/team/base/blobs/" + baseCfgDig:
							return &http.Response{
								StatusCode:    http.StatusOK,
								ContentLength: int64(len(baseCfgBytes)),
								Body:          io.NopCloser(strings.NewReader(string(baseCfgBytes))),
								Request:       req,
							}, nil
						case "/v2/team/base/blobs/" + baseLayerDig:
							if mode == "open_base_layer" {
								cancelPush(cancelCause)
								return nil, context.Cause(pushCtx)
							}
							return &http.Response{
								StatusCode:    http.StatusOK,
								ContentLength: int64(len(baseLayerBytes)),
								Body: &midStreamCancelReadCloser{
									prefix: baseLayerBytes[:4],
									onFail: func() error {
										cancelPush(cancelCause)
										return &url.Error{Op: "Get", URL: srcLayerURL, Err: context.Cause(pushCtx)}
									},
								},
								Request: req,
							}, nil
						default:
							return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
						}
					case "dst.example.com":
						switch {
						case req.URL.Path == "/v2/":
							return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
						case req.Method == http.MethodHead && req.URL.Path == "/v2/team/out/manifests/v1":
							return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
						case req.Method == http.MethodHead && req.URL.Path == "/v2/team/out/blobs/"+baseLayerDig:
							return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
						case req.Method == http.MethodHead && strings.HasPrefix(req.URL.Path, "/v2/team/out/blobs/"):
							hdr := http.Header{"Content-Length": []string{"2"}}
							return &http.Response{StatusCode: http.StatusOK, Header: hdr, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
						case req.Method == http.MethodPost && req.URL.Path == "/v2/team/out/blobs/uploads/":
							hdr := http.Header{"Location": []string{"/v2/team/out/blobs/uploads/u1"}}
							return &http.Response{StatusCode: http.StatusAccepted, Header: hdr, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
						case req.Method == http.MethodPatch && req.URL.Path == "/v2/team/out/blobs/uploads/u1":
							if _, copyErr := io.Copy(io.Discard, req.Body); copyErr != nil {
								return nil, copyErr
							}
							hdr := http.Header{"Location": []string{"/v2/team/out/blobs/uploads/u1"}}
							return &http.Response{StatusCode: http.StatusAccepted, Header: hdr, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
						default:
							return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
						}
					default:
						return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
					}
				})),
			)

			// BuildIndex runs under context.Background(), capturing context.Background() on sanitizedRemoteLayer.
			derivedIdx, buildErr := BuildIndex(context.Background(), BuildSpec{
				Config: ImageConfig{Labels: map[string]string{"org.example.mode": mode}},
				Platforms: map[Platform]PlatformSpec{
					plat: {
						Base: BaseSource{Ref: "src.example.com/team/base@" + baseManDig},
					},
				},
			}, BuildWithRegistry(reg))
			if buildErr != nil {
				t.Fatalf("%s / %T: BuildIndex failed: %v", mode, cancelCause, buildErr)
			}

			pushCtx, cancelPush = context.WithCancelCause(context.Background())
			_, pushErr := reg.Push(pushCtx, "dst.example.com/team/out:v1", derivedIdx)
			cancelPush(nil)
			if pushErr == nil {
				t.Fatalf("%s / %T: Push succeeded unexpectedly", mode, cancelCause)
			}
			if !errors.Is(pushErr, ErrRegistry) || !errors.Is(pushErr, context.Canceled) {
				t.Fatalf("%s / %T: Push error = %T (%v), want ErrRegistry + context.Canceled", mode, cancelCause, pushErr, pushErr)
			}
			if errors.Is(pushErr, ErrNotFound) || errors.Is(pushErr, context.DeadlineExceeded) {
				t.Fatalf("%s / %T: Push error leaked cancelCause classification: %v", mode, cancelCause, pushErr)
			}
			var gotRE *RegistryError
			if !errors.As(pushErr, &gotRE) {
				t.Fatalf("%s / %T: Push error missing *RegistryError: %T (%v)", mode, cancelCause, pushErr, pushErr)
			}
			if mode == "open_base_layer" {
				if gotRE.Method != http.MethodGet || gotRE.URL != srcLayerURL || gotRE.Unwrap() != context.Canceled {
					t.Fatalf("%s / %T: outer RegistryError = %+v (unwrap=%v), want GET %s unwrapping context.Canceled", mode, cancelCause, gotRE, gotRE.Unwrap(), srcLayerURL)
				}
			} else {
				if gotRE.Method != http.MethodPatch || gotRE.URL != dstUploadURL {
					t.Fatalf("%s / %T: outer RegistryError = %+v, want PATCH %s", mode, cancelCause, gotRE, dstUploadURL)
				}
				innerRE, ok := gotRE.Unwrap().(*RegistryError)
				if !ok || innerRE.Method != http.MethodGet || innerRE.URL != srcLayerURL || innerRE.Unwrap() != context.Canceled {
					t.Fatalf("%s / %T: inner RegistryError = %#v, want GET %s unwrapping context.Canceled", mode, cancelCause, gotRE.Unwrap(), srcLayerURL)
				}
			}
			if strings.Contains(pushErr.Error(), "other.internal") || strings.Contains(pushErr.Error(), "404") {
				t.Fatalf("%s / %T: Push error leaked sibling details in %q", mode, cancelCause, pushErr.Error())
			}
			assertCleanPublicErrorChain(t, "Push/"+mode, pushErr)
		}
	}
}

func TestRootStoreErrorSentinelBijection(t *testing.T) {
	pairs := []struct {
		kind     StoreErrorKind
		sentinel Error
	}{
		{StorePreLayout, ErrPreLayoutStore},
		{StorePreDatabase, ErrPreDatabaseStore},
		{StorePrePando, ErrPrePandoStore},
		{StoreIncompatibleBookkeeping, ErrIncompatibleBookkeepingStore},
		{StoreLockingUnsound, ErrLockingUnsound},
		{StoreLockProbeIO, ErrLockProbeIO},
		{StoreCorruptBookkeeping, ErrCorruptBookkeeping},
		{StoreBookkeepingIO, ErrBookkeepingIO},
	}

	var nilSE *StoreError
	for _, p := range pairs {
		if errors.Is(nilSE, p.sentinel) {
			t.Fatalf("(*StoreError)(nil) matched %v", p.sentinel)
		}
	}

	for i, p := range pairs {
		se := &StoreError{Kind: p.kind, Path: "/work"}
		if se.Unwrap() != nil {
			t.Fatalf("StoreError(%v).Unwrap() = %v, want nil", p.kind, se.Unwrap())
		}
		for j, q := range pairs {
			want := i == j
			if got := errors.Is(se, q.sentinel); got != want {
				t.Fatalf("StoreError(%v).Is(%v) = %v, want %v", p.kind, q.sentinel, got, want)
			}
		}
		for _, unrelated := range []Error{ErrInUse, ErrGone, ErrRegistry, ErrArtifactFormat} {
			if errors.Is(se, unrelated) {
				t.Fatalf("StoreError(%v) unexpectedly matched %v", p.kind, unrelated)
			}
		}
	}

	unknown := &StoreError{Kind: StoreErrorKind(99), Path: "/work"}
	for _, p := range pairs {
		if errors.Is(unknown, p.sentinel) {
			t.Fatalf("unknown StoreErrorKind(99) matched %v", p.sentinel)
		}
	}
}
