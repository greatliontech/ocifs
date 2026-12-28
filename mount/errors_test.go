package mount

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"syscall"
	"testing"

	"github.com/greatliontech/ocifs"
	"github.com/greatliontech/ocifs/internal/scratchtest"
	"github.com/greatliontech/ocifs/internal/store"
)

const errMountTestCause Error = "underlying mount test cause"

func TestMountStructuredErrorTypes(t *testing.T) {
	// Verify all re-exported sentinels match package ocifs and own non-empty messages.
	for _, pair := range []struct {
		mountErr Error
		rootErr  ocifs.Error
	}{
		{ErrNilStore, ocifs.ErrNilStore},
		{ErrMultipleUppers, ocifs.ErrMultipleUppers},
		{ErrInvalidMountID, ocifs.ErrInvalidMountID},
		{ErrInvalidUpperName, ocifs.ErrInvalidUpperName},
		{ErrCorruptBookkeeping, ocifs.ErrCorruptBookkeeping},
		{ErrInUse, ocifs.ErrInUse},
		{ErrInvalidExtraDir, ocifs.ErrInvalidExtraDir},
	} {
		if pair.mountErr != pair.rootErr || pair.mountErr.Error() == "" {
			t.Fatalf("sentinel mismatch: %q vs %q", pair.mountErr, pair.rootErr)
		}
	}
	if ErrMountUnsupported.Error() != "mount: mounting is not supported on this platform" {
		t.Fatalf("ErrMountUnsupported = %q", ErrMountUnsupported)
	}
	if ErrWritableUnsupported.Error() != "mount: writable mounts are not supported on this platform" {
		t.Fatalf("ErrWritableUnsupported = %q", ErrWritableUnsupported)
	}

	var nilME *MountError
	if nilME.Error() != "mount: operation failed" || nilME.Unwrap() != nil {
		t.Fatalf("nil MountError behavior wrong: %q / %v", nilME.Error(), nilME.Unwrap())
	}

	cases := []struct {
		err     *MountError
		kindStr string
		wantStr string
	}{
		{
			err:     &MountError{Kind: MountUpperNotDir, Op: "upper", Path: "/tmp/file"},
			kindStr: "upper_not_dir",
			wantStr: `mount upper: upper path "/tmp/file" is not a directory`,
		},
		{
			err:     &MountError{Kind: MountBackendExec, Op: "mount", Path: "/mnt/p", Err: errMountTestCause, detail: "permission denied"},
			kindStr: "backend_exec",
			wantStr: `mount mount: backend command failed for "/mnt/p": underlying mount test cause: permission denied`,
		},
		{
			err:     &MountError{Kind: MountBackendExec, Err: errMountTestCause},
			kindStr: "backend_exec",
			wantStr: "mount: backend command failed: underlying mount test cause",
		},
		{
			err:     &MountError{Kind: MountErrorKind(55), Path: "/mnt/x"},
			kindStr: "mount_error_kind(55)",
			wantStr: `mount: mount_error_kind(55) "/mnt/x"`,
		},
	}
	for _, tc := range cases {
		if ks := tc.err.Kind.String(); ks != tc.kindStr {
			t.Fatalf("MountErrorKind.String() = %q, want %q", ks, tc.kindStr)
		}
		if s := tc.err.Error(); s != tc.wantStr {
			t.Fatalf("MountError.Error() = %q, want %q", s, tc.wantStr)
		}
		if tc.err.Err != nil && !errors.Is(tc.err, errMountTestCause) {
			t.Fatalf("MountError(%v) lost Unwrap cause", tc.err.Kind)
		}
	}

	// Zero-value &ocifs.OCIFS{} also returns ErrNilStore on Mount and ReportOf.
	var zeroStore ocifs.OCIFS
	if _, err := Mount(&zeroStore, "ghcr.io/org/app:v1"); !errors.Is(err, ErrNilStore) {
		t.Fatalf("Mount(&ocifs.OCIFS{}) = %v, want ErrNilStore", err)
	}
	if _, _, err := ReportOf(&zeroStore, "m1"); !errors.Is(err, ErrNilStore) {
		t.Fatalf("ReportOf(&ocifs.OCIFS{}) = %v, want ErrNilStore", err)
	}

	// Corrupt mounts row surfaces as ErrCorruptBookkeeping through mount.ReportOf.
	corruptScratch := scratchtest.In(t, filepath.Join(".scratch", "mount-corrupt-report"))
	corruptStore, err := ocifs.New(
		ocifs.WithWorkDir(filepath.Join(corruptScratch, "store")),
		ocifs.WithPullPolicy(ocifs.PullNever),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer corruptStore.Close()
	st, _, _ := corruptStore.MountState(store.Internal{})
	resolvedID, mLock, err := st.ClaimMount("corrupt-mount")
	if err != nil {
		t.Fatal(err)
	}
	claim, err := st.RegisterMountRecordClaimed(
		t.Context(),
		resolvedID,
		ocifs.Digest{Algorithm: "sha256", Hex: "corrupt-non-hex"},
		"",
		filepath.Join(corruptScratch, "mnt"),
		"",
		mLock,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.DeregisterMount(t.Context(), resolvedID, claim) }()
	if _, _, err := ReportOf(corruptStore, resolvedID); !errors.Is(err, ErrCorruptBookkeeping) {
		t.Fatalf("ReportOf(corrupt row) = %v, want ErrCorruptBookkeeping", err)
	}

	// On Linux, test platformResolveUpper with a missing WithUpperDir (*os.PathError)
	// and a regular-file WithUpperDir (*MountError{Kind: MountUpperNotDir}).
	if runtime.GOOS == "linux" {
		scratch := scratchtest.In(t, filepath.Join(".scratch", "mount-errors"))
		tree := filepath.Join(scratch, "tree")
		if err := os.MkdirAll(tree, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(tree, "hello"), []byte("hi"), 0o644); err != nil {
			t.Fatal(err)
		}
		idx, err := ocifs.BuildIndex(t.Context(), ocifs.BuildSpec{
			Platforms: map[ocifs.Platform]ocifs.PlatformSpec{
				{OS: "linux", Architecture: runtime.GOARCH}: {Layers: []ocifs.LayerSource{{Dir: tree}}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		ofs, err := ocifs.New(
			ocifs.WithWorkDir(filepath.Join(scratch, "store")),
			ocifs.WithPullPolicy(ocifs.PullNever),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer ofs.Close()
		dig, err := ofs.LoadIndex(t.Context(), idx)
		if err != nil {
			t.Fatal(err)
		}
		localRef := ocifs.LocalRef(dig)

		missingUpper := filepath.Join(scratch, "absent-upper")
		var pe *os.PathError
		if _, err := Mount(ofs, localRef, WithUpperDir(missingUpper)); !errors.Is(err, fs.ErrNotExist) || !errors.As(err, &pe) {
			t.Fatalf("Mount(missing upperDir) = %v, want *os.PathError(fs.ErrNotExist)", err)
		}

		fileUpper := filepath.Join(scratch, "file-upper")
		if err := os.WriteFile(fileUpper, []byte("not-a-dir"), 0o644); err != nil {
			t.Fatal(err)
		}
		var me *MountError
		if _, err := Mount(ofs, localRef, WithUpperDir(fileUpper)); !errors.As(err, &me) || me.Kind != MountUpperNotDir || me.Op != "upper" || me.Path != fileUpper {
			t.Fatalf("Mount(file upperDir) = %v (%+v), want MountUpperNotDir(%s)", err, me, fileUpper)
		}
	}
}

type fakeThirdPartyMountError struct {
	msg string
	err error
}

func (e *fakeThirdPartyMountError) Error() string { return e.msg }
func (e *fakeThirdPartyMountError) Unwrap() error { return e.err }

func assertCleanMountErrorChain(t *testing.T, label string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected non-nil error", label)
	}
	for cur := err; cur != nil; cur = errors.Unwrap(cur) {
		if _, multi := cur.(interface{ Unwrap() []error }); multi {
			t.Fatalf("%s: leaked multi-error Unwrap() []error node %T (%v)", label, cur, cur)
		}
		if _, fake := cur.(*fakeThirdPartyMountError); fake {
			t.Fatalf("%s: leaked outer *fakeThirdPartyMountError wrapper", label)
		}
		rt := reflect.TypeOf(cur)
		for rt != nil && rt.Kind() == reflect.Pointer {
			rt = rt.Elem()
		}
		if rt != nil {
			pkg := rt.PkgPath()
			for _, banned := range []string{"pando", "oslock", "go-fuse", "projfs"} {
				if strings.Contains(pkg, banned) {
					t.Fatalf("%s: leaked third-party type %T from %s", label, cur, pkg)
				}
			}
		}
	}
}

func TestWrapMountBackendErrNilImageMountAndReportOfValidation(t *testing.T) {
	// 1. wrapMountBackendErr across nil, *MountError passthrough, context causes,
	//    Error sentinel, all 6 stdlib OS/exec causes (peeling outer third-party wrappers),
	//    and third-party leaf text consumption with nil Unwrap.
	if wrapMountBackendErr("mount", "/mnt/p", nil) != nil {
		t.Fatal("wrapMountBackendErr(nil) != nil")
	}
	existingME := &MountError{Kind: MountUpperNotDir, Op: "upper", Path: "/tmp/u"}
	if got := wrapMountBackendErr("mount", "/mnt/p", fmt.Errorf("wrap: %w", existingME)); got != existingME {
		t.Fatalf("wrapMountBackendErr(existing *MountError) = %v, want exact existingME", got)
	}
	if got := wrapMountBackendErr("mount", "/mnt/p", fmt.Errorf("wrap: %w", context.DeadlineExceeded)); got != context.DeadlineExceeded {
		t.Fatalf("wrapMountBackendErr(DeadlineExceeded) = %v", got)
	}
	if got := wrapMountBackendErr("mount", "/mnt/p", fmt.Errorf("wrap: %w", context.Canceled)); got != context.Canceled {
		t.Fatalf("wrapMountBackendErr(Canceled) = %v", got)
	}

	gotSent := wrapMountBackendErr("umount", "/mnt/p", errMountTestCause)
	var me *MountError
	if !errors.As(gotSent, &me) || me.Kind != MountBackendExec || me.Op != "umount" || me.Path != "/mnt/p" || !errors.Is(gotSent, errMountTestCause) {
		t.Fatalf("wrapMountBackendErr(Error sentinel) = %+v (%v)", me, gotSent)
	}

	osExecCauses := []error{
		&os.PathError{Op: "open", Path: "/dev/fuse", Err: fs.ErrPermission},
		&os.LinkError{Op: "rename", Old: "a", New: "b", Err: syscall.EXDEV},
		&os.SyscallError{Syscall: "mount", Err: syscall.EPERM},
		&exec.ExitError{},
		&exec.Error{Name: "fusermount3", Err: exec.ErrNotFound},
		syscall.EBUSY,
	}
	for _, cause := range osExecCauses {
		wrapped := &fakeThirdPartyMountError{msg: "projfs: StartVirtualizing failed", err: cause}
		got := wrapMountBackendErr("mount", "/mnt/p", wrapped)
		assertCleanMountErrorChain(t, "os-exec-cause", got)
		if !errors.As(got, &me) || me.Kind != MountBackendExec || me.Op != "mount" || me.Path != "/mnt/p" || me.Unwrap() != cause {
			t.Fatalf("wrapMountBackendErr(%T) = %+v (unwrap=%T), want exact %T", cause, me, me.Unwrap(), cause)
		}
	}

	gotLeaf := wrapMountBackendErr("mount", "/mnt/p", errors.New("  fuse: fusermount failed with code 1 \n"))
	assertCleanMountErrorChain(t, "third-party-leaf", gotLeaf)
	if !errors.As(gotLeaf, &me) || me.Kind != MountBackendExec || me.Unwrap() != nil || !strings.Contains(gotLeaf.Error(), "fuse: fusermount failed with code 1") {
		t.Fatalf("wrapMountBackendErr(third-party leaf) = %+v (%q)", me, gotLeaf.Error())
	}

	// 2. Nil and zero &ImageMount{} totality across all exported methods and deregisterLocked.
	for _, im := range []*ImageMount{nil, {}} {
		if im.ID() != "" || !im.Digest().IsZero() || im.ConfigFile() != nil || im.MountPoint() != "" || im.UpperPath() != "" {
			t.Fatalf("nil/zero ImageMount accessors non-zero: %+v", im)
		}
		im.Wait()
		if err := im.Unmount(); err != nil {
			t.Fatalf("nil/zero ImageMount.Unmount() = %v, want nil", err)
		}
		if err := im.deregisterLocked(); err != nil {
			t.Fatalf("nil/zero ImageMount.deregisterLocked() = %v, want nil", err)
		}
	}

	// ImageMount.Unmount wraps a third-party server error into *MountError with nil Unwrap.
	imLeaf := &ImageMount{
		mountPoint: "/mnt/leaf",
		server:     &leafErrMountServer{err: errors.New("fuse: transport endpoint busy")},
	}
	uerr := imLeaf.Unmount()
	assertCleanMountErrorChain(t, "ImageMount.Unmount(leaf)", uerr)
	if !errors.As(uerr, &me) || me.Kind != MountBackendExec || me.Op != "umount" || me.Path != "/mnt/leaf" || me.Unwrap() != nil {
		t.Fatalf("ImageMount.Unmount(leaf) = %+v (%v)", me, uerr)
	}

	// 3. ReportOf rejects empty and path-traversal IDs with ErrInvalidMountID and
	//    returns fs.ErrClosed (never pando.ErrClosed) on a closed store.
	scratch := scratchtest.In(t, filepath.Join(".scratch", "mount-report-validation"))
	ofs, err := ocifs.New(
		ocifs.WithWorkDir(filepath.Join(scratch, "store")),
		ocifs.WithPullPolicy(ocifs.PullNever),
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, badID := range []string{"", ".", "..", "../evil", "a/b", `a\b`, "bad\x00id"} {
		if _, _, err := ReportOf(ofs, badID); !errors.Is(err, ErrInvalidMountID) {
			t.Fatalf("ReportOf(%q) = %v, want ErrInvalidMountID", badID, err)
		}
	}
	if err := ofs.Close(); err != nil {
		t.Fatal(err)
	}
	_, _, closedErr := ReportOf(ofs, "valid-id")
	if !errors.Is(closedErr, fs.ErrClosed) {
		t.Fatalf("ReportOf(closed store) = %v, want fs.ErrClosed", closedErr)
	}
	assertCleanMountErrorChain(t, "ReportOf(closed)", closedErr)
}

type leafErrMountServer struct {
	err error
}

func (s *leafErrMountServer) Wait()          {}
func (s *leafErrMountServer) Unmount() error { return s.err }
