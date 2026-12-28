package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"syscall"
	"testing"

	"github.com/greatliontech/oslock"
	"github.com/greatliontech/pando"
	"pgregory.net/rapid"

	"github.com/greatliontech/ocifs/internal/oci"
)

const errStoreTestCause Error = "underlying store test cause"

func TestStoreStructuredErrorTypes(t *testing.T) {
	digA := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("a", 64)}
	digB := oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("b", 64)}

	// 1. StoreError: nil receiver, all kinds, String(), Error(), Is(), Unwrap().
	var nilSE *StoreError
	if nilSE.Error() != "ocifs: store open failure" || nilSE.Unwrap() != nil || nilSE.Is(ErrPreLayoutStore) {
		t.Fatalf("nil StoreError behavior wrong: %q / %v / %v", nilSE.Error(), nilSE.Unwrap(), nilSE.Is(ErrPreLayoutStore))
	}
	storeSentinels := []Error{
		ErrPreLayoutStore,
		ErrPreDatabaseStore,
		ErrPrePandoStore,
		ErrIncompatibleBookkeepingStore,
		ErrLockingUnsound,
		ErrLockProbeIO,
		ErrCorruptBookkeeping,
		ErrBookkeepingIO,
	}
	storeCases := []struct {
		err          *StoreError
		kindStr      string
		wantStr      string
		wantSentinel error
	}{
		{
			err:          &StoreError{Kind: StorePreLayout, Path: "/work"},
			kindStr:      "pre_layout",
			wantStr:      "/work: " + string(ErrPreLayoutStore),
			wantSentinel: ErrPreLayoutStore,
		},
		{
			err:          &StoreError{Kind: StorePreDatabase, Path: "/work"},
			kindStr:      "pre_database",
			wantStr:      "/work: " + string(ErrPreDatabaseStore),
			wantSentinel: ErrPreDatabaseStore,
		},
		{
			err:          &StoreError{Kind: StorePrePando, Path: "/work"},
			kindStr:      "pre_pando",
			wantStr:      "/work: " + string(ErrPrePandoStore),
			wantSentinel: ErrPrePandoStore,
		},
		{
			err:          &StoreError{Kind: StoreIncompatibleBookkeeping, Path: "/work", GotVersion: 2, WantVersion: 3},
			kindStr:      "incompatible_bookkeeping",
			wantStr:      "/work: " + string(ErrIncompatibleBookkeepingStore) + " (format version 2, want 3)",
			wantSentinel: ErrIncompatibleBookkeepingStore,
		},
		{
			err:          &StoreError{Kind: StoreLockingUnsound, Path: "/work"},
			kindStr:      "locking_unsound",
			wantStr:      "/work: " + string(ErrLockingUnsound),
			wantSentinel: ErrLockingUnsound,
		},
		{
			err:          &StoreError{Kind: StoreLockProbeIO, Path: "/work", detail: "acquiring the probe lock", Err: errStoreTestCause},
			kindStr:      "lock_probe_io",
			wantStr:      "/work: locking-soundness probe: acquiring the probe lock: underlying store test cause",
			wantSentinel: ErrLockProbeIO,
		},
		{
			err:          &StoreError{Kind: StoreLockProbeIO, Path: "/work", detail: "undecided probe"},
			kindStr:      "lock_probe_io",
			wantStr:      "/work: locking-soundness probe: undecided probe",
			wantSentinel: ErrLockProbeIO,
		},
		{
			err:          &StoreError{Kind: StoreCorruptBookkeeping, Path: "/work", Err: errStoreTestCause},
			kindStr:      "corrupt_bookkeeping",
			wantStr:      "/work: " + string(ErrCorruptBookkeeping) + ": underlying store test cause",
			wantSentinel: ErrCorruptBookkeeping,
		},
		{
			err:          &StoreError{Kind: StoreBookkeepingIO, Path: "/work", Err: errStoreTestCause},
			kindStr:      "bookkeeping_io",
			wantStr:      "/work: bookkeeping database: underlying store test cause",
			wantSentinel: ErrBookkeepingIO,
		},
		{
			err:          &StoreError{Kind: StoreBookkeepingIO, Path: "/work", detail: "pando: max database size reached"},
			kindStr:      "bookkeeping_io",
			wantStr:      "/work: bookkeeping database: pando: max database size reached",
			wantSentinel: ErrBookkeepingIO,
		},
		{
			err:          &StoreError{Kind: StoreErrorKind(99)},
			kindStr:      "store_error_kind(99)",
			wantStr:      "ocifs: store error (store_error_kind(99))",
			wantSentinel: nil,
		},
	}
	for _, tc := range storeCases {
		if ks := tc.err.Kind.String(); ks != tc.kindStr {
			t.Fatalf("StoreErrorKind.String() = %q, want %q", ks, tc.kindStr)
		}
		if s := tc.err.Error(); s != tc.wantStr {
			t.Fatalf("StoreError.Error() = %q, want %q", s, tc.wantStr)
		}
		for _, sent := range storeSentinels {
			want := tc.wantSentinel != nil && sent == tc.wantSentinel
			if got := errors.Is(tc.err, sent); got != want {
				t.Fatalf("StoreError(%v).Is(%v) = %v, want %v", tc.err.Kind, sent, got, want)
			}
		}
		if tc.err.Err != nil && !errors.Is(tc.err, errStoreTestCause) {
			t.Fatalf("StoreError(%v) lost causal Unwrap", tc.err.Kind)
		}
	}

	// 2. InUseError: nil receiver, all kinds, String(), Error(), Is().
	var nilIUE *InUseError
	if nilIUE.Error() != string(ErrInUse) || nilIUE.Is(ErrInUse) {
		t.Fatalf("nil InUseError behavior wrong: %q / %v", nilIUE.Error(), nilIUE.Is(ErrInUse))
	}
	inUseCases := []struct {
		err     *InUseError
		kindStr string
		wantStr string
	}{
		{
			err:     &InUseError{Kind: InUseMountID, Resource: "m1"},
			kindStr: "mount_id",
			wantStr: `ocifs: mount id "m1" is in use by a live mount`,
		},
		{
			err:     &InUseError{Kind: InUseMountpointNotEmpty, Resource: "m1"},
			kindStr: "mountpoint_not_empty",
			wantStr: `ocifs: mount id "m1": leftover mountpoint is not empty`,
		},
		{
			err:     &InUseError{Kind: InUseUpper, Resource: "up1"},
			kindStr: "upper",
			wantStr: `ocifs: upper "up1" is served by a live writable mount`,
		},
		{
			err:     &InUseError{Kind: InUseImage, Resource: digA.String(), Holder: "m1"},
			kindStr: "image",
			wantStr: `ocifs: image ` + digA.String() + ` is served by live mount "m1"`,
		},
		{
			err:     &InUseError{Kind: InUseImageForeignMount, Resource: digA.String(), Holder: "m-foreign"},
			kindStr: "image_foreign_mount",
			wantStr: `ocifs: image ` + digA.String() + ` removal refused: live mount row "m-foreign" is unreadable to this version`,
		},
		{
			err:     &InUseError{Kind: InUseKind(91), Resource: "r"},
			kindStr: "in_use_kind(91)",
			wantStr: `ocifs: resource "r" is in use (in_use_kind(91))`,
		},
	}
	for _, tc := range inUseCases {
		if ks := tc.err.Kind.String(); ks != tc.kindStr {
			t.Fatalf("InUseKind.String() = %q, want %q", ks, tc.kindStr)
		}
		if s := tc.err.Error(); s != tc.wantStr {
			t.Fatalf("InUseError.Error() = %q, want %q", s, tc.wantStr)
		}
		if !errors.Is(tc.err, ErrInUse) || errors.Is(tc.err, ErrGone) {
			t.Fatalf("InUseError.Is wrong for %v", tc.err.Kind)
		}
	}

	// 3. PolicyError: nil receiver, all kinds, String(), Error(), disjoint Is(ErrInvalidPullPolicy) vs Is(ErrPolicyNever).
	var nilPE *PolicyError
	if nilPE.Error() != string(ErrInvalidPullPolicy) || nilPE.Is(ErrInvalidPullPolicy) || nilPE.Is(ErrPolicyNever) {
		t.Fatalf("nil PolicyError behavior wrong")
	}
	policyCases := []struct {
		err         *PolicyError
		kindStr     string
		wantStr     string
		wantInvalid bool
		wantNever   bool
	}{
		{
			err:         &PolicyError{Kind: PolicyInvalid, Policy: pullPolicyUnset},
			kindStr:     "invalid",
			wantStr:     "ocifs: pull policy Unset is not one of IfNotPresent, Always, Never",
			wantInvalid: true,
		},
		{
			err:       &PolicyError{Kind: PolicyHeldAtNever, Policy: PullAlways, Reference: "r.io/a:v1"},
			kindStr:   "held_at_never",
			wantStr:   `ocifs: pull policy Always asked of a store held at Never for "r.io/a:v1"`,
			wantNever: true,
		},
		{
			err:       &PolicyError{Kind: PolicyUncached, Policy: PullNever, Reference: "r.io/a:v1"},
			kindStr:   "uncached",
			wantStr:   `ocifs: image "r.io/a:v1" is not cached and pull policy is Never`,
			wantNever: true,
		},
		{
			err:       &PolicyError{Kind: PolicyMissingArtifact, Policy: PullNever, Digest: digA},
			kindStr:   "missing_artifact",
			wantStr:   "ocifs: artifact " + digA.String() + " is not retained in oci/ and pull policy Never forbids fetching it",
			wantNever: true,
		},
		{
			err:       &PolicyError{Kind: PolicyMissingBlob, Policy: PullNever, Digest: digB},
			kindStr:   "missing_blob",
			wantStr:   "ocifs: blob " + digB.String() + " is missing from oci/ and pull policy Never forbids fetching it",
			wantNever: true,
		},
		{
			err:     &PolicyError{Kind: PolicyErrorKind(88), Policy: PullNever},
			kindStr: "policy_error_kind(88)",
			wantStr: "ocifs: pull policy error (policy_error_kind(88)) for Never",
		},
	}
	for _, tc := range policyCases {
		if ks := tc.err.Kind.String(); ks != tc.kindStr {
			t.Fatalf("PolicyErrorKind.String() = %q, want %q", ks, tc.kindStr)
		}
		if s := tc.err.Error(); s != tc.wantStr {
			t.Fatalf("PolicyError.Error() = %q, want %q", s, tc.wantStr)
		}
		if got := errors.Is(tc.err, ErrInvalidPullPolicy); got != tc.wantInvalid {
			t.Fatalf("PolicyError(%v).Is(ErrInvalidPullPolicy) = %v, want %v", tc.err.Kind, got, tc.wantInvalid)
		}
		if got := errors.Is(tc.err, ErrPolicyNever); got != tc.wantNever {
			t.Fatalf("PolicyError(%v).Is(ErrPolicyNever) = %v, want %v", tc.err.Kind, got, tc.wantNever)
		}
	}

	// 4. GoneError: nil receiver, all kinds, String(), Error(), disjoint Is(ErrGone) vs Is(ErrDamagedLocalImage).
	var nilGE *GoneError
	if nilGE.Error() != string(ErrGone) || nilGE.Is(ErrGone) || nilGE.Is(ErrDamagedLocalImage) {
		t.Fatalf("nil GoneError behavior wrong")
	}
	goneCases := []struct {
		err         *GoneError
		kindStr     string
		wantStr     string
		wantGone    bool
		wantDamaged bool
	}{
		{
			err:      &GoneError{Kind: GoneCollected, Digest: digA},
			kindStr:  "collected",
			wantStr:  "ocifs: image " + digA.String() + ": " + string(ErrGone),
			wantGone: true,
		},
		{
			err:      &GoneError{Kind: GoneCollected, Digest: digA, Blob: digB},
			kindStr:  "collected",
			wantStr:  "ocifs: image " + digA.String() + " (blob " + digB.String() + "): " + string(ErrGone),
			wantGone: true,
		},
		{
			err:         &GoneError{Kind: GoneDamagedLocal, Digest: digA},
			kindStr:     "damaged_local",
			wantStr:     "ocifs: local image " + digA.String() + " is missing from oci/ (ocifs.local images are store-resident and never fetched)",
			wantDamaged: true,
		},
		{
			err:         &GoneError{Kind: GoneDamagedLocal, Digest: digA, Blob: digB},
			kindStr:     "damaged_local",
			wantStr:     "ocifs: local image " + digA.String() + " is missing retained blob " + digB.String() + " (ocifs.local images are store-resident and never fetched)",
			wantDamaged: true,
		},
		{
			err:     &GoneError{Kind: GoneKind(77), Digest: digA},
			kindStr: "gone_kind(77)",
			wantStr: "ocifs: gone (gone_kind(77)) " + digA.String(),
		},
	}
	for _, tc := range goneCases {
		if ks := tc.err.Kind.String(); ks != tc.kindStr {
			t.Fatalf("GoneKind.String() = %q, want %q", ks, tc.kindStr)
		}
		if s := tc.err.Error(); s != tc.wantStr {
			t.Fatalf("GoneError.Error() = %q, want %q", s, tc.wantStr)
		}
		if got := errors.Is(tc.err, ErrGone); got != tc.wantGone {
			t.Fatalf("GoneError(%v).Is(ErrGone) = %v, want %v", tc.err.Kind, got, tc.wantGone)
		}
		if got := errors.Is(tc.err, ErrDamagedLocalImage); got != tc.wantDamaged {
			t.Fatalf("GoneError(%v).Is(ErrDamagedLocalImage) = %v, want %v", tc.err.Kind, got, tc.wantDamaged)
		}
	}

	// 5. ArtifactError: nil receiver, all 17 kinds + unknown kind, NewArtifactError, Error(), Is(), Unwrap().
	var nilAE *ArtifactError
	if nilAE.Error() != string(ErrArtifactFormat) || nilAE.Unwrap() != nil || nilAE.Is(ErrArtifactFormat) {
		t.Fatalf("nil ArtifactError behavior wrong")
	}
	osCause := &os.PathError{Op: "open", Path: "oci-layout", Err: fs.ErrNotExist}
	artifactCases := []struct {
		err     *ArtifactError
		kindStr string
		wantStr string
	}{
		{
			err:     NewArtifactError(ArtifactInvalidLayout, "oci-layout", oci.Digest{}, oci.Digest{}, 0, osCause, "missing marker"),
			kindStr: "invalid_layout",
			wantStr: `ocifs: artifact invalid OCI layout: path "oci-layout": missing marker: ` + osCause.Error(),
		},
		{
			err:     &ArtifactError{Kind: ArtifactInvalidArchive, Path: "manifest.json"},
			kindStr: "invalid_archive",
			wantStr: `ocifs: artifact invalid archive: path "manifest.json"`,
		},
		{
			err:     &ArtifactError{Kind: ArtifactInvalidIndex, Digest: digA},
			kindStr: "invalid_index",
			wantStr: "ocifs: artifact invalid image index: digest " + digA.String(),
		},
		{
			err:     &ArtifactError{Kind: ArtifactInvalidManifest, Digest: digA},
			kindStr: "invalid_manifest",
			wantStr: "ocifs: artifact invalid image manifest: digest " + digA.String(),
		},
		{
			err:     &ArtifactError{Kind: ArtifactInvalidConfig, Digest: digA},
			kindStr: "invalid_config",
			wantStr: "ocifs: artifact invalid image config: digest " + digA.String(),
		},
		{
			err:     &ArtifactError{Kind: ArtifactInvalidLayer, Digest: digA},
			kindStr: "invalid_layer",
			wantStr: "ocifs: artifact invalid image layer: digest " + digA.String(),
		},
		{
			err:     &ArtifactError{Kind: ArtifactUnsupportedMediaType, detail: "application/vnd.unknown"},
			kindStr: "unsupported_media_type",
			wantStr: "ocifs: artifact unsupported media type: application/vnd.unknown",
		},
		{
			err:     &ArtifactError{Kind: ArtifactNestedIndex, Digest: digA},
			kindStr: "nested_index",
			wantStr: "ocifs: artifact nested image index is not supported: digest " + digA.String(),
		},
		{
			err:     &ArtifactError{Kind: ArtifactMissingDigest},
			kindStr: "missing_digest",
			wantStr: "ocifs: artifact missing or invalid sha256 digest",
		},
		{
			err:     &ArtifactError{Kind: ArtifactDigestMismatch, Digest: digA, Actual: digB},
			kindStr: "digest_mismatch",
			wantStr: "ocifs: artifact digest mismatch: digest " + digA.String() + " (got " + digB.String() + ")",
		},
		{
			err:     &ArtifactError{Kind: ArtifactDiffIDMismatch, Digest: digA, Actual: digB},
			kindStr: "diff_id_mismatch",
			wantStr: "ocifs: artifact layer diff_id mismatch: digest " + digA.String() + " (got " + digB.String() + ")",
		},
		{
			err:     &ArtifactError{Kind: ArtifactSizeMismatch, Limit: 64},
			kindStr: "size_mismatch",
			wantStr: "ocifs: artifact size mismatch: limit 64",
		},
		{
			err:     &ArtifactError{Kind: ArtifactSizeLimit, Limit: 8192},
			kindStr: "size_limit",
			wantStr: "ocifs: artifact exceeds size limit: limit 8192",
		},
		{
			err:     &ArtifactError{Kind: ArtifactSymlink, Path: "blobs/link"},
			kindStr: "symlink",
			wantStr: `ocifs: artifact disallowed or invalid symbolic link: path "blobs/link"`,
		},
		{
			err:     &ArtifactError{Kind: ArtifactPathTraversal, Path: "../evil"},
			kindStr: "path_traversal",
			wantStr: `ocifs: artifact path escapes root: path "../evil"`,
		},
		{
			err:     &ArtifactError{Kind: ArtifactDuplicateEntry, Path: "dup.txt"},
			kindStr: "duplicate_entry",
			wantStr: `ocifs: artifact duplicate archive entry: path "dup.txt"`,
		},
		{
			err:     &ArtifactError{Kind: ArtifactDuplicatePlatform, detail: "linux/amd64"},
			kindStr: "duplicate_platform",
			wantStr: "ocifs: artifact duplicate platform entry: linux/amd64",
		},
		{
			err:     &ArtifactError{Kind: ArtifactErrorKind(120)},
			kindStr: "artifact_error_kind(120)",
			wantStr: "ocifs: artifact artifact_error_kind(120)",
		},
	}
	for _, tc := range artifactCases {
		if ks := tc.err.Kind.String(); ks != tc.kindStr {
			t.Fatalf("ArtifactErrorKind.String() = %q, want %q", ks, tc.kindStr)
		}
		if s := tc.err.Error(); s != tc.wantStr {
			t.Fatalf("ArtifactError.Error() = %q, want %q", s, tc.wantStr)
		}
		if !errors.Is(tc.err, ErrArtifactFormat) || errors.Is(tc.err, ErrInUse) {
			t.Fatalf("ArtifactError.Is wrong for %v", tc.err.Kind)
		}
	}
	if !errors.Is(artifactCases[0].err, fs.ErrNotExist) {
		t.Fatal("ArtifactError wrapping *os.PathError did not unwrap fs.ErrNotExist")
	}

	// 6. Nil totality on VerificationError and UpperBaseError + helper coverage.
	var nilVE *VerificationError
	if nilVE.Error() != "ocifs: image failed verification" || nilVE.Unwrap() != nil {
		t.Fatalf("nil VerificationError behavior wrong: %q / %v", nilVE.Error(), nilVE.Unwrap())
	}
	ve := &VerificationError{Reference: "r.io/a:v1", Digest: digA, Err: errStoreTestCause}
	if want := "image r.io/a:v1 (resolved to " + digA.String() + ") failed verification: underlying store test cause"; ve.Error() != want {
		t.Fatalf("VerificationError.Error() = %q, want %q", ve.Error(), want)
	}
	veNoCause := &VerificationError{Reference: "r.io/a:v1", Digest: digA}
	if want := "image r.io/a:v1 (resolved to " + digA.String() + ") failed verification"; veNoCause.Error() != want {
		t.Fatalf("VerificationError(nil Err).Error() = %q, want %q", veNoCause.Error(), want)
	}
	var nilUBE *UpperBaseError
	if nilUBE.Error() != "ocifs: upper base mismatch" {
		t.Fatalf("nil UpperBaseError.Error() = %q", nilUBE.Error())
	}

	// 7. isOSCause, WrapArtifactCause, and withArtifactDigest boundary contracts.
	if isOSCause(nil) || isOSCause(errStoreTestCause) {
		t.Fatal("isOSCause accepted nil or non-OS sentinel")
	}
	for _, osErr := range []error{
		osCause,
		&os.LinkError{Op: "link", Old: "a", New: "b", Err: syscall.EPERM},
		&os.SyscallError{Syscall: "fchmod", Err: syscall.EACCES},
		fs.ErrPermission,
		fs.ErrExist,
		fs.ErrClosed,
	} {
		if !isOSCause(osErr) {
			t.Fatalf("isOSCause(%T) = false, want true", osErr)
		}
	}
	if WrapArtifactCause(ArtifactInvalidLayout, "x", digA, nil) != nil {
		t.Fatal("WrapArtifactCause(nil) != nil")
	}
	if WrapArtifactCause(ArtifactInvalidLayout, "x", digA, context.Canceled) != context.Canceled {
		t.Fatal("WrapArtifactCause wrapped context.Canceled")
	}
	if WrapArtifactCause(ArtifactInvalidLayout, "x", digA, fmt.Errorf("outer: %w", context.Canceled)) != context.Canceled {
		t.Fatal("WrapArtifactCause retained outer wrapper around context.Canceled")
	}
	if WrapArtifactCause(ArtifactInvalidLayout, "x", digA, fmt.Errorf("outer: %w", context.DeadlineExceeded)) != context.DeadlineExceeded {
		t.Fatal("WrapArtifactCause retained outer wrapper around context.DeadlineExceeded")
	}
	artCancelCtx, artCancel := context.WithCancelCause(context.Background())
	artCancel(oci.ErrAuth)
	if got := WrapArtifactCauseContext(artCancelCtx, ArtifactInvalidLayout, "x", digA, &url.Error{Op: "Get", URL: "https://host/v2/x", Err: oci.ErrAuth}); got != context.Canceled {
		t.Fatalf("WrapArtifactCauseContext(cancel(ErrAuth)) = %T (%v), want context.Canceled", got, got)
	}
	if WrapArtifactCause(ArtifactInvalidLayout, "x", digA, oci.ErrAuth) != oci.ErrAuth {
		t.Fatal("WrapArtifactCause wrapped oci.ErrAuth")
	}
	if WrapArtifactCause(ArtifactInvalidLayout, "x", digA, fmt.Errorf("outer: %w", oci.ErrAuth)) != oci.ErrAuth {
		t.Fatal("WrapArtifactCause retained outer wrapper around oci.ErrAuth")
	}
	domainAuth := &fakeDomainAuthError{detail: "sanitized"}
	if got := WrapArtifactCause(ArtifactInvalidLayout, "x", digA, &url.Error{Op: "Get", URL: "https://u:pw@host/v2/x", Err: domainAuth}); got != domainAuth {
		t.Fatalf("WrapArtifactCause(url.Error{domainAuth}) = %T (%v), want exact domainAuth", got, got)
	}
	ge := &GoneError{Kind: GoneCollected, Digest: digA}
	if WrapArtifactCause(ArtifactInvalidLayout, "x", digA, ge) != ge {
		t.Fatal("WrapArtifactCause wrapped *GoneError")
	}
	if WrapArtifactCause(ArtifactInvalidLayout, "x", digA, fmt.Errorf("outer: %w", ge)) != ge {
		t.Fatal("WrapArtifactCause retained outer wrapper around *GoneError")
	}
	re := &RegistryError{StatusCode: 500}
	if WrapArtifactCause(ArtifactInvalidLayout, "x", digA, re) != re {
		t.Fatal("WrapArtifactCause wrapped *RegistryError")
	}
	if WrapArtifactCause(ArtifactInvalidLayout, "x", digA, fmt.Errorf("outer: %w", re)) != re {
		t.Fatal("WrapArtifactCause retained outer wrapper around *RegistryError")
	}
	urlWrappedRE := WrapArtifactCause(
		ArtifactInvalidLayout,
		"x",
		digA,
		&url.Error{Op: "Get", URL: "https://u:pw@host/v2/x", Err: re},
	)
	var gotURLRE *RegistryError
	var leakedUE *url.Error
	if !errors.As(urlWrappedRE, &gotURLRE) || gotURLRE.Method != "GET" || gotURLRE.URL != "https://u:xxxxx@host/v2/x" || gotURLRE.Unwrap() != re {
		t.Fatalf("WrapArtifactCause(url.Error{re}) = %T (%+v), want sanitized *RegistryError unwrapping re", urlWrappedRE, gotURLRE)
	}
	if errors.As(urlWrappedRE, &leakedUE) || strings.Contains(urlWrappedRE.Error(), "pw") {
		t.Fatalf("WrapArtifactCause(url.Error{re}) leaked *url.Error or password: %v", urlWrappedRE)
	}
	if WrapArtifactCause(ArtifactInvalidLayout, "x", digA, osCause) != osCause {
		t.Fatal("WrapArtifactCause wrapped *os.PathError")
	}
	if WrapArtifactCause(ArtifactInvalidLayout, "x", digA, fmt.Errorf("outer: %w", osCause)) != osCause {
		t.Fatal("WrapArtifactCause retained outer wrapper around *os.PathError")
	}
	linkCause := &os.LinkError{Op: "rename", Old: "a", New: "b", Err: syscall.EXDEV}
	if WrapArtifactCause(ArtifactInvalidLayout, "x", digA, linkCause) != linkCause {
		t.Fatal("WrapArtifactCause wrapped *os.LinkError")
	}
	if WrapArtifactCause(ArtifactInvalidLayout, "x", digA, fmt.Errorf("outer: %w", linkCause)) != linkCause {
		t.Fatal("WrapArtifactCause retained outer wrapper around *os.LinkError")
	}
	sysWrapped := WrapArtifactCause(ArtifactInvalidLayout, "oci-layout", digA, &os.SyscallError{Syscall: "fchmod", Err: syscall.EACCES})
	var sysAE *ArtifactError
	if !errors.As(sysWrapped, &sysAE) || !errors.Is(sysWrapped, syscall.EACCES) {
		t.Fatalf("WrapArtifactCause(*os.SyscallError) = %v, want *ArtifactError wrapping EACCES", sysWrapped)
	}
	fullAE := &ArtifactError{Kind: ArtifactDiffIDMismatch, Path: "already", Digest: digA}
	if WrapArtifactCause(ArtifactInvalidArchive, "outer.tar", digB, fullAE) != fullAE {
		t.Fatal("WrapArtifactCause cloned an already-populated *ArtifactError")
	}
	if WrapArtifactCause(ArtifactInvalidArchive, "outer.tar", digB, fmt.Errorf("outer: %w", fullAE)) != fullAE {
		t.Fatal("WrapArtifactCause retained outer wrapper around already-populated *ArtifactError")
	}
	leafWrapped := WrapArtifactCause(ArtifactInvalidManifest, "index.json", digA, errStoreTestCause)
	var leafAE *ArtifactError
	if !errors.As(leafWrapped, &leafAE) || leafAE.Unwrap() != nil || leafAE.Path != "index.json" || leafAE.Digest != digA {
		t.Fatalf("WrapArtifactCause on non-OS leaf leaked Unwrap or lost coordinates: %+v", leafAE)
	}
	var badLayout map[string]any
	codecLeaf := json.Unmarshal([]byte("{bad-index-json"), &badLayout)
	if codecLeaf == nil {
		t.Fatal("expected json.Unmarshal error")
	}
	jsonLeafWrapped := WrapArtifactCause(ArtifactInvalidManifest, "index.json", digA, codecLeaf)
	var syntaxErr *json.SyntaxError
	if !errors.As(jsonLeafWrapped, &leafAE) || leafAE.Unwrap() != nil || errors.As(jsonLeafWrapped, &syntaxErr) {
		t.Fatalf("WrapArtifactCause(*json.SyntaxError) retained Unwrap: %+v", leafAE)
	}
	if !strings.Contains(jsonLeafWrapped.Error(), codecLeaf.Error()) {
		t.Fatalf("WrapArtifactCause(*json.SyntaxError) = %q, want %q", jsonLeafWrapped.Error(), codecLeaf.Error())
	}
	enriched := WrapArtifactCause(ArtifactInvalidArchive, "outer.tar", digB, &ArtifactError{Kind: ArtifactDiffIDMismatch})
	var enrichedAE *ArtifactError
	if !errors.As(enriched, &enrichedAE) || enrichedAE.Kind != ArtifactDiffIDMismatch || enrichedAE.Path != "outer.tar" || enrichedAE.Digest != digB {
		t.Fatalf("WrapArtifactCause enrichment failed: %+v", enrichedAE)
	}
	if withArtifactDigest(errStoreTestCause, digA) != errStoreTestCause {
		t.Fatal("withArtifactDigest altered non-ArtifactError")
	}
}

func TestPropertyStorePolicyAndGoneErrorPartition(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		polKind := PolicyErrorKind(rapid.Uint8Range(0, 8).Draw(rt, "polKind"))
		pol := PullPolicy(rapid.IntRange(0, 5).Draw(rt, "policy"))
		pe := &PolicyError{
			Kind:      polKind,
			Policy:    pol,
			Reference: rapid.StringN(0, 16, 16).Draw(rt, "ref"),
		}
		isInvalid := errors.Is(pe, ErrInvalidPullPolicy)
		isNever := errors.Is(pe, ErrPolicyNever)
		if isInvalid && isNever {
			rt.Fatalf("PolicyError(%v) matched both ErrInvalidPullPolicy and ErrPolicyNever", polKind)
		}
		if isInvalid != (polKind == PolicyInvalid) {
			rt.Fatalf("PolicyError(%v).Is(ErrInvalidPullPolicy) = %v", polKind, isInvalid)
		}
		wantNever := polKind == PolicyHeldAtNever || polKind == PolicyUncached || polKind == PolicyMissingArtifact || polKind == PolicyMissingBlob
		if isNever != wantNever {
			rt.Fatalf("PolicyError(%v).Is(ErrPolicyNever) = %v, want %v", polKind, isNever, wantNever)
		}
		if pe.Error() == "" || pe.Kind.String() == "" {
			rt.Fatal("empty PolicyError string projection")
		}

		storeKind := StoreErrorKind(rapid.Uint8Range(0, 9).Draw(rt, "storeKind"))
		se := &StoreError{
			Kind:        storeKind,
			Path:        rapid.StringN(0, 12, 12).Draw(rt, "path"),
			GotVersion:  rapid.Uint32Range(0, 10).Draw(rt, "gotVer"),
			WantVersion: rapid.Uint32Range(0, 10).Draw(rt, "wantVer"),
		}
		matches := 0
		for _, sent := range []Error{
			ErrPreLayoutStore,
			ErrPreDatabaseStore,
			ErrPrePandoStore,
			ErrIncompatibleBookkeepingStore,
			ErrLockingUnsound,
			ErrLockProbeIO,
			ErrCorruptBookkeeping,
			ErrBookkeepingIO,
		} {
			if errors.Is(se, sent) {
				matches++
			}
		}
		wantMatches := 0
		if storeKind <= StoreBookkeepingIO {
			wantMatches = 1
		}
		if matches != wantMatches {
			rt.Fatalf("StoreError(%v) matched %d sentinels, want %d", storeKind, matches, wantMatches)
		}
	})
}

func TestStoreCorruptBookkeepingAndGoneEmitters(t *testing.T) {
	ctx := context.Background()
	reg := newTestRegistry()
	refStr := testHost + "/errors/emitters:v1"
	l := newRawLayer(t, tarBytes(t, tfile("hello.txt", "world")))
	push(t, reg, refStr, makeImage(t, l))

	s, _ := newTestStore(t, PullIfNotPresent, reg)
	img, err := s.Image(ctx, refStr, nil)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Corrupt ksMounts rows (empty, truncated binary, trailing binary, invalid digest, invalid upper)
	//    on MountRecord and PublishMountReport return ErrCorruptBookkeeping (never errBinTruncated/errBinTrailing),
	//    while foreign version returns os.ErrNotExist.
	validRec := newMountRecord(img.Hash(), "valid-upper", "/mnt/ok")
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{name: "empty", raw: []byte{}},
		{name: "truncated", raw: encodeMountRecord(validRec)[:4]},
		{name: "trailing", raw: append(encodeMountRecord(validRec), 0x7f)},
		{name: "invalid_digest", raw: encodeMountRecord(newMountRecord(oci.Digest{Algorithm: "sha256", Hex: "short"}, "", "/mnt/x"))},
		{name: "invalid_upper", raw: encodeMountRecord(newMountRecord(img.Hash(), "bad/upper", "/mnt/x"))},
	} {
		id := "corrupt-" + tc.name
		putRawRow(t, s, ksMounts, []byte(id), tc.raw)
		if _, err := s.MountRecord(ctx, id); !errors.Is(err, ErrCorruptBookkeeping) || errors.Is(err, errBinTruncated) || errors.Is(err, errBinTrailing) {
			t.Fatalf("%s: MountRecord = %v, want ErrCorruptBookkeeping without leaking bin sentinel", tc.name, err)
		}
		if err := s.PublishMountReport(ctx, id, validRec.Report); !errors.Is(err, ErrCorruptBookkeeping) || errors.Is(err, errBinTruncated) || errors.Is(err, errBinTrailing) {
			t.Fatalf("%s: PublishMountReport = %v, want ErrCorruptBookkeeping without leaking bin sentinel", tc.name, err)
		}
	}
	foreignRaw := append([]byte{mountRecVersion + 1}, encodeMountRecord(validRec)[1:]...)
	putRawRow(t, s, ksMounts, []byte("foreign-ver"), foreignRaw)
	if _, err := s.MountRecord(ctx, "foreign-ver"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("MountRecord(foreign) = %v, want os.ErrNotExist", err)
	}
	if err := s.PublishMountReport(ctx, "foreign-ver", validRec.Report); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("PublishMountReport(foreign) = %v, want os.ErrNotExist", err)
	}

	// 2. Corrupt ksUppers digest on UpperBind and UpperBinding returns ErrCorruptBookkeeping.
	putRawRow(t, s, ksUppers, []byte("corrupt-upper"), []byte("not-a-digest"))
	if _, err := s.bk.UpperBind(ctx, "corrupt-upper", img.Hash()); !errors.Is(err, ErrCorruptBookkeeping) {
		t.Fatalf("UpperBind(corrupt) = %v, want ErrCorruptBookkeeping", err)
	}
	if _, err := s.bk.UpperBinding(ctx, "corrupt-upper"); !errors.Is(err, ErrCorruptBookkeeping) {
		t.Fatalf("UpperBinding(corrupt) = %v, want ErrCorruptBookkeeping", err)
	}

	// 3. Corrupt ksRefs digest on RefGet returns ErrCorruptBookkeeping.
	parsedRef, err := oci.ParseRemoteGGCRReference(refStr)
	if err != nil {
		t.Fatal(err)
	}
	putRawRow(t, s, ksRefs, refKey(parsedRef), []byte("corrupt-ref-digest"))
	if _, _, err := s.bk.RefGet(ctx, parsedRef); !errors.Is(err, ErrCorruptBookkeeping) {
		t.Fatalf("RefGet(corrupt) = %v, want ErrCorruptBookkeeping", err)
	}

	// 4. readRetainedVerifiedBlob rejects invalid digest with *ArtifactError{Kind: ArtifactMissingDigest}.
	var ae *ArtifactError
	badDig := oci.Digest{Algorithm: "sha256", Hex: "bad"}
	if _, err := s.readRetainedVerifiedBlob(ctx, badDig, -1, 1024); !errors.Is(err, ErrArtifactFormat) || !errors.As(err, &ae) || ae.Kind != ArtifactMissingDigest || ae.Digest != badDig {
		t.Fatalf("readRetainedVerifiedBlob(invalid) = %v (%+v), want ArtifactMissingDigest", err, ae)
	}

	// 5. Hold over a missing manifest returns *GoneError{Kind: GoneCollected}.
	missingManifest := oci.SHA256Bytes([]byte("collected-manifest"))
	var ge *GoneError
	if _, err := s.Hold(ctx, missingManifest); !errors.Is(err, ErrGone) || !errors.As(err, &ge) || ge.Kind != GoneCollected || ge.Digest != missingManifest {
		t.Fatalf("Hold(missing) = %v (%+v), want GoneError{GoneCollected}", err, ge)
	}

	// 6. Archive over an image condemned by a live sweep translates ErrCondemned -> *GoneError{Kind: GoneCollected}.
	sweepClaim, err := s.BeginOp(ctx, opKindSweep, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.EndOp(ctx, sweepClaim) }()
	putRawRow(t, s, ksGC, []byte(gcCondemnedPrefix+"oci\x00"+img.Hash().Algorithm+"\x00"+img.Hash().Hex), []byte(sweepClaim.ID))
	var archiveGE *GoneError
	var buf bytes.Buffer
	if _, err := s.Archive(ctx, img, &buf, DockerArchive); !errors.Is(err, ErrGone) || !errors.As(err, &archiveGE) || archiveGE.Kind != GoneCollected || archiveGE.Digest != img.Hash() || buf.Len() != 0 {
		t.Fatalf("Archive(condemned) = %v (%+v, wrote %d), want GoneError{GoneCollected} with 0 bytes written", err, archiveGE, buf.Len())
	}
}

func assertNoThirdPartyOrMultiErrInStore(t *testing.T, label string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: got nil error", label)
	}
	walkErrorTree(err, func(cur error) {
		if _, multi := cur.(interface{ Unwrap() []error }); multi {
			t.Fatalf("%s: leaked multi-error Unwrap() []error node %T (%v)", label, cur, cur)
		}
		rt := reflect.TypeOf(cur)
		for rt != nil && rt.Kind() == reflect.Pointer {
			rt = rt.Elem()
		}
		if rt != nil {
			pkg := rt.PkgPath()
			if strings.Contains(pkg, "pando") || strings.Contains(pkg, "oslock") {
				t.Fatalf("%s: leaked third-party error type %T from %s", label, cur, pkg)
			}
		}
	})
}

func TestWrapBookkeepingErrAndOSLockBoundary(t *testing.T) {
	if ErrNilImage.Error() == "" || ErrNilWriter.Error() == "" {
		t.Fatalf("empty sentinel: %q / %q", ErrNilImage, ErrNilWriter)
	}
	if wrapBookkeepingErr("/work", nil) != nil {
		t.Fatal("wrapBookkeepingErr(nil) != nil")
	}
	if unwrapOSLockErr(nil, nil) != nil {
		t.Fatal("unwrapOSLockErr(nil) != nil")
	}
	if c, d := splitOSLockProbeCause(nil, nil); c != nil || d != "" {
		t.Fatalf("splitOSLockProbeCause(nil) = (%v, %q)", c, d)
	}

	// Context causes strip outer third-party wrappers, including custom WithCancelCause / WithTimeoutCause causes.
	for _, ctxErr := range []error{context.Canceled, context.DeadlineExceeded} {
		if got := wrapBookkeepingErr("/work", fmt.Errorf("pando: %w", ctxErr)); got != ctxErr {
			t.Fatalf("wrapBookkeepingErr(%v) = %T (%v)", ctxErr, got, got)
		}
		if got := unwrapOSLockErr(nil, fmt.Errorf("%w: %w", oslock.ErrUndecided, ctxErr)); got != ctxErr {
			t.Fatalf("unwrapOSLockErr(%v) = %T (%v)", ctxErr, got, got)
		}
	}
	for _, customCause := range []error{
		fs.ErrPermission,
		oci.ErrAuth,
		nonComparableSliceStoreErr{msg: "lock-cancel", items: []string{"s1"}},
	} {
		cctx, cancel := context.WithCancelCause(context.Background())
		cancel(customCause)
		if got := unwrapOSLockErr(cctx, fmt.Errorf("%w: %w", oslock.ErrUndecided, customCause)); got != context.Canceled {
			t.Fatalf("unwrapOSLockErr(cancel(%T)) = %T (%v), want context.Canceled", customCause, got, got)
		}
		if got := wrapBookkeepingErrContext(cctx, "/work", fmt.Errorf("pando: %w", customCause)); got != context.Canceled {
			t.Fatalf("wrapBookkeepingErrContext(cancel(%T)) = %T (%v), want context.Canceled", customCause, got, got)
		}
		tctx, tcancel := context.WithTimeoutCause(context.Background(), -1, customCause)
		gotTimeout := unwrapOSLockErr(tctx, customCause)
		tcancel()
		if gotTimeout != context.DeadlineExceeded {
			t.Fatalf("unwrapOSLockErr(timeout(%T)) = %T (%v), want context.DeadlineExceeded", customCause, gotTimeout, gotTimeout)
		}
	}

	// pando.ErrClosed and pando.ErrSnapshotClosed -> fs.ErrClosed.
	for _, closedIn := range []error{fmt.Errorf("view: %w", pando.ErrClosed), pando.ErrSnapshotClosed} {
		gotClosed := wrapBookkeepingErr("/work", closedIn)
		if gotClosed != fs.ErrClosed || errors.Is(gotClosed, pando.ErrClosed) || errors.Is(gotClosed, pando.ErrSnapshotClosed) {
			t.Fatalf("wrapBookkeepingErr(%v) = %T (%v)", closedIn, gotClosed, gotClosed)
		}
	}

	// pando.ErrCorrupt and pando.ErrTreeNotFound -> *StoreError{Kind: StoreCorruptBookkeeping, Err: nil}.
	var se *StoreError
	for _, corruptIn := range []error{
		pando.ErrCorrupt,
		pando.ErrDigest,
		pando.ErrStructure,
		pando.ErrTreeNotFound,
		fmt.Errorf("%w: page 7 checksum", pando.ErrCorrupt),
	} {
		got := wrapBookkeepingErr("/work", corruptIn)
		assertNoThirdPartyOrMultiErrInStore(t, "corrupt", got)
		if !errors.Is(got, ErrCorruptBookkeeping) || !errors.As(got, &se) || se.Kind != StoreCorruptBookkeeping || se.Path != "/work" || se.Unwrap() != nil {
			t.Fatalf("wrapBookkeepingErr(%v) = %+v (unwrap=%v)", corruptIn, se, se.Unwrap())
		}
	}

	// Callback domain errors and sentinels pass through with exact type and coordinates preserved.
	dig := oci.SHA256Bytes([]byte("bk-pass"))
	exactDomainCases := []error{
		os.ErrNotExist,
		fs.ErrPermission,
		ErrCorruptBookkeeping,
		ErrCondemned,
		&StoreError{Kind: StorePrePando, Path: "/work"},
		&InUseError{Kind: InUseUpper, Resource: "u1"},
		&GoneError{Kind: GoneCollected, Digest: dig},
		&ArtifactError{Kind: ArtifactInvalidManifest, Digest: dig},
		&PolicyError{Kind: PolicyUncached, Policy: PullNever, Reference: "r.io/a:v1"},
		&oci.PlatformError{Kind: oci.PlatformNotFound, Digest: dig, Requested: "linux/arm64"},
		oci.NewReferenceError(oci.RefInvalidSyntax, ":::bad", ""),
		&UpperBaseError{Name: "u1", Recorded: dig, Base: dig},
		&RegistryError{Method: "GET", StatusCode: 500},
		&VerificationError{Reference: "r.io/a:v1", Digest: dig, Err: errStoreTestCause},
	}
	for _, dc := range exactDomainCases {
		got := wrapBookkeepingErr("/work", dc)
		assertNoThirdPartyOrMultiErrInStore(t, "domain-passthrough", got)
		if got != dc {
			t.Fatalf("wrapBookkeepingErr(%T) = %T (%v), want exact %T (%v)", dc, got, got, dc, dc)
		}
	}
	if got := wrapBookkeepingErr("/work", fmt.Errorf("wrapped sentinel: %w", ErrCorruptBookkeeping)); got != ErrCorruptBookkeeping {
		t.Fatalf("wrapBookkeepingErr(wrapped sentinel) = %v, want ErrCorruptBookkeeping", got)
	}
	if got := unwrapOSLockErr(nil, ErrCorruptBookkeeping); got != ErrCorruptBookkeeping {
		t.Fatalf("unwrapOSLockErr(ErrCorruptBookkeeping) = %v, want ErrCorruptBookkeeping", got)
	}

	// Stdlib OS errors wrapped inside pando or oslock multi-errors extract cleanly.
	osCases := []error{
		&os.PathError{Op: "open", Path: "/work/locks/x", Err: fs.ErrPermission},
		&os.LinkError{Op: "rename", Old: "a", New: "b", Err: syscall.EXDEV},
		&os.SyscallError{Syscall: "msync", Err: syscall.EIO},
		syscall.ENOSPC,
	}
	for _, osErr := range osCases {
		gotBK := wrapBookkeepingErr("/work", fmt.Errorf("%w: %w", pando.ErrFaulted, osErr))
		assertNoThirdPartyOrMultiErrInStore(t, "bk-os", gotBK)
		if gotBK != osErr {
			t.Fatalf("wrapBookkeepingErr(pando+os) = %T (%v), want exact %T", gotBK, gotBK, osErr)
		}

		gotLock := unwrapOSLockErr(nil, fmt.Errorf("%w: %w", oslock.ErrUndecided, osErr))
		assertNoThirdPartyOrMultiErrInStore(t, "lock-os", gotLock)
		if gotLock != osErr {
			t.Fatalf("unwrapOSLockErr(oslock+os) = %T (%v), want exact %T", gotLock, gotLock, osErr)
		}
	}
	for _, fsSent := range []error{fs.ErrNotExist, fs.ErrPermission, fs.ErrExist, fs.ErrClosed, fs.ErrInvalid} {
		if got := unwrapOSLockErr(nil, fsSent); got != fsSent {
			t.Fatalf("unwrapOSLockErr(%v) = %v, want exact %v", fsSent, got, fsSent)
		}
		if got := unwrapOSLockErr(nil, fmt.Errorf("%w: %w", oslock.ErrUndecided, fsSent)); got != fsSent {
			t.Fatalf("unwrapOSLockErr(wrapped %v) = %v, want exact %v", fsSent, got, fsSent)
		}
	}

	// Remaining pando operational errors -> *StoreError{Kind: StoreBookkeepingIO, Err: nil}.
	for _, bkOpErr := range []error{pando.ErrMaxSize, pando.ErrLocked, pando.ErrFaulted, pando.ErrReadersFull} {
		got := wrapBookkeepingErr("/work", bkOpErr)
		assertNoThirdPartyOrMultiErrInStore(t, "bk-op", got)
		if !errors.Is(got, ErrBookkeepingIO) || !errors.As(got, &se) || se.Kind != StoreBookkeepingIO || se.Path != "/work" || se.Unwrap() != nil {
			t.Fatalf("wrapBookkeepingErr(%v) = %+v", bkOpErr, se)
		}
	}

	// Bare oslock error without OS cause -> *StoreError{Kind: StoreLockProbeIO, Err: nil}.
	gotBareLock := unwrapOSLockErr(nil, oslock.ErrUndecided)
	assertNoThirdPartyOrMultiErrInStore(t, "bare-oslock", gotBareLock)
	if !errors.Is(gotBareLock, ErrLockProbeIO) || !errors.As(gotBareLock, &se) || se.Kind != StoreLockProbeIO || se.Unwrap() != nil {
		t.Fatalf("unwrapOSLockErr(ErrUndecided) = %+v", se)
	}

	// Store nil/validation guards: MountRecord invalid IDs, Archive/Export nil Image/Writer, nil ctx.
	if _, err := ((*Store)(nil)).MountRecord(nil, "m1"); !errors.Is(err, ErrNilStore) {
		t.Fatalf("nil Store.MountRecord = %v, want ErrNilStore", err)
	}
	s, dir := newTestStore(t, PullNever, nil)
	if _, err := s.MountRecord(nil, "valid-absent"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("MountRecord(valid-absent) = %v, want os.ErrNotExist", err)
	}
	for _, badID := range []string{"", ".", "..", "../evil", "a/b", `a\b`, "bad\x00id"} {
		if _, err := s.MountRecord(nil, badID); !errors.Is(err, ErrInvalidMountID) {
			t.Fatalf("MountRecord(%q) = %v, want ErrInvalidMountID", badID, err)
		}
	}
	var buf bytes.Buffer
	if _, err := s.Archive(nil, nil, &buf, DockerArchive); !errors.Is(err, ErrNilImage) {
		t.Fatalf("Archive(nil img) = %v, want ErrNilImage", err)
	}
	if _, err := s.Archive(nil, &Image{}, nil, DockerArchive); !errors.Is(err, ErrNilWriter) {
		t.Fatalf("Archive(nil writer) = %v, want ErrNilWriter", err)
	}
	if _, err := s.Export(nil, nil); !errors.Is(err, ErrNilImage) {
		t.Fatalf("Export(nil img) = %v, want ErrNilImage", err)
	}
	if _, err := s.ExportVerified(nil, nil); !errors.Is(err, ErrNilImage) {
		t.Fatalf("ExportVerified(nil img) = %v, want ErrNilImage", err)
	}

	// Non-root Unix integration test: read-only locks/ directory surfaces fs.ErrPermission
	// with zero oslock types and zero Unwrap() []error nodes.
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		reg := newTestRegistry()
		refStr := testHost + "/locks/perm:v1"
		push(t, reg, refStr, makeImage(t, newRawLayer(t, tarBytes(t, tfile("f.txt", "ok")))))
		sPerm, permDir := newTestStore(t, PullIfNotPresent, reg)
		img, err := sPerm.Image(nil, refStr, nil)
		if err != nil {
			t.Fatal(err)
		}
		locksDir := filepath.Join(permDir, "locks")
		if err := os.Chmod(locksDir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(locksDir, 0o755) })

		_, holdErr := sPerm.Hold(nil, img.Hash())
		if !errors.Is(holdErr, fs.ErrPermission) {
			t.Fatalf("Hold on 0500 locks/ = %v, want fs.ErrPermission", holdErr)
		}
		assertNoThirdPartyOrMultiErrInStore(t, "Hold(0500 locks)", holdErr)

		rmUpperErr := sPerm.RemoveUpper(nil, "u1")
		if !errors.Is(rmUpperErr, fs.ErrPermission) {
			t.Fatalf("RemoveUpper on 0500 locks/ = %v, want fs.ErrPermission", rmUpperErr)
		}
		assertNoThirdPartyOrMultiErrInStore(t, "RemoveUpper(0500 locks)", rmUpperErr)

		_, claimUpperErr := sPerm.ClaimUpper("u1")
		if !errors.Is(claimUpperErr, fs.ErrPermission) {
			t.Fatalf("ClaimUpper on 0500 locks/ = %v, want fs.ErrPermission", claimUpperErr)
		}
		assertNoThirdPartyOrMultiErrInStore(t, "ClaimUpper(0500 locks)", claimUpperErr)

		_, _, claimMountErr := sPerm.ClaimMount("m1")
		if !errors.Is(claimMountErr, fs.ErrPermission) {
			t.Fatalf("ClaimMount on 0500 locks/ = %v, want fs.ErrPermission", claimMountErr)
		}
		assertNoThirdPartyOrMultiErrInStore(t, "ClaimMount(0500 locks)", claimMountErr)
	}
	_ = dir
}
