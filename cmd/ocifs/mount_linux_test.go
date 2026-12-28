//go:build linux

package main

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const errStdoutClosed cliError = "stdout closed"

type syncBuffer struct {
	mu       sync.Mutex
	buf      bytes.Buffer
	notifyCh chan struct{}
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	n, err := s.buf.Write(p)
	ch := s.notifyCh
	s.notifyCh = nil
	s.mu.Unlock()
	if ch != nil {
		close(ch)
	}
	return n, err
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func (s *syncBuffer) waitContains(t *testing.T, substr string, timeout time.Duration) string {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		s.mu.Lock()
		cur := s.buf.String()
		if strings.Contains(cur, substr) {
			s.mu.Unlock()
			return cur
		}
		if s.notifyCh == nil {
			s.notifyCh = make(chan struct{})
		}
		ch := s.notifyCh
		s.mu.Unlock()
		select {
		case <-ch:
		case <-deadline.C:
			t.Fatalf("timed out waiting for %q in stderr (got %q)", substr, s.String())
			return ""
		}
	}
}

func skipIfMutationCampaign(t *testing.T) {
	t.Helper()
	if os.Getenv("OCIFS_MUTATION_CAMPAIGN") != "" {
		t.Skip("mount-performing test skipped under mutation campaign")
	}
}

func buildTestBinary(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "ocifs-test-bin")
	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build ocifs: %v\n%s", err, out)
	}
	return bin
}

func registerUnmountCleanup(t *testing.T, mnt string, cmd *exec.Cmd) {
	t.Helper()
	t.Cleanup(func() {
		if cmd != nil && cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		_ = exec.Command("fusermount3", "-u", mnt).Run()
		_ = exec.Command("fusermount", "-u", mnt).Run()
	})
}

// TestLinuxMountSubprocessReadOnlyInspectReportAndSIGTERM builds the ocifs
// binary, mounts an image with an omitted FIFO entry and extra directory,
// synchronizes on the ready mountpoint line on stdout without polling,
// inspects live mount & projection report state via `ocifs ls` and
// `ocifs report`, and verifies clean SIGTERM unmount with exit code 0.
func TestLinuxMountSubprocessReadOnlyInspectReportAndSIGTERM(t *testing.T) {
	skipIfMutationCampaign(t)

	_, host := startLoopbackRegistry(t)
	refStr := host + "/linux/ro:v1"
	pushSyntheticImage(t, refStr, "linux", "amd64", []tarEntrySpec{
		{name: "greeting", typeflag: tar.TypeReg, mode: 0o644, body: "hey"},
		{name: "contig.entry", typeflag: tar.TypeCont, mode: 0o644},
	})

	bin := buildTestBinary(t)
	rootDir := t.TempDir()
	mnt := filepath.Join(rootDir, "mnt")
	work := filepath.Join(rootDir, "work")
	if err := os.MkdirAll(mnt, 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(bin, "mount", refStr, mnt, "-w", work, "--id", "ro-live", "-e", "anchor")
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderrBuf syncBuffer
	cmd.Stderr = &stderrBuf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	registerUnmountCleanup(t, mnt, cmd)

	// Wait reactively on the ready <mnt>\n line on stdout (zero sleep polling).
	readyCh := make(chan string, 1)
	readyErrCh := make(chan error, 1)
	go func() {
		line, rerr := bufio.NewReader(stdoutPipe).ReadString('\n')
		if rerr != nil {
			readyErrCh <- rerr
			return
		}
		readyCh <- strings.TrimSuffix(line, "\n")
	}()
	select {
	case gotMnt := <-readyCh:
		if gotMnt != mnt {
			t.Fatalf("ready mountpoint = %q, want %q", gotMnt, mnt)
		}
	case rerr := <-readyErrCh:
		t.Fatalf("reading mount ready line failed: %v (stderr=%s)", rerr, stderrBuf.String())
	case <-time.After(15 * time.Second):
		t.Fatalf("timed out waiting for mount readiness (stderr=%s)", stderrBuf.String())
	}

	// Projected file and extra anchor directory are immediately readable!
	content, err := os.ReadFile(filepath.Join(mnt, "greeting"))
	if err != nil || string(content) != "hey" {
		t.Fatalf("read greeting = %q, %v, want hey", content, err)
	}
	if fi, err := os.Stat(filepath.Join(mnt, "anchor")); err != nil || !fi.IsDir() {
		t.Fatalf("extra-dir anchor missing: %v", err)
	}

	// Inspect live mount via `ocifs ls mounts --json` and `ocifs report ro-live` (JSON & human).
	lsOut, err := exec.Command(bin, "ls", "mounts", "-w", work, "--json").CombinedOutput()
	if err != nil {
		t.Fatalf("ocifs ls mounts: %v\n%s", err, lsOut)
	}
	var mounts []mountStatusJSON
	if err := json.Unmarshal(lsOut, &mounts); err != nil {
		t.Fatal(err)
	}
	if len(mounts) != 1 || mounts[0].ID != "ro-live" || !mounts[0].Live || !mounts[0].Published {
		t.Fatalf("live mounts = %+v", mounts)
	}

	repJSONOut, err := exec.Command(bin, "report", "ro-live", "-w", work, "--json").CombinedOutput()
	if err != nil {
		t.Fatalf("ocifs report --json: %v\n%s", err, repJSONOut)
	}
	var rep mountStatusJSON
	if err := json.Unmarshal(repJSONOut, &rep); err != nil {
		t.Fatal(err)
	}
	if len(rep.Report) != 1 || rep.Report[0].Reason != "kind-unknown" || rep.Report[0].Disposition != "omitted" {
		t.Fatalf("report JSON = %+v, want omitted kind-unknown entry", rep)
	}

	repHumanOut, err := exec.Command(bin, "report", "ro-live", "-w", work).CombinedOutput()
	if err != nil || !strings.Contains(string(repHumanOut), "kind-unknown") {
		t.Fatalf("ocifs report human: err=%v out=%s", err, repHumanOut)
	}

	// SIGTERM triggers clean unmount and exit code 0.
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()
	select {
	case werr := <-waitCh:
		if werr != nil {
			t.Fatalf("ocifs mount exited non-zero after SIGTERM: %v (stderr=%s)", werr, stderrBuf.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatal("ocifs mount did not exit after SIGTERM")
	}
	cmd.Process = nil

	if _, err := os.Stat(filepath.Join(mnt, "greeting")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("greeting still present after unmount: %v", err)
	}
	if fi, err := os.Stat(mnt); err != nil || !fi.IsDir() {
		t.Fatalf("mountpoint directory missing after unmount: %v", err)
	}

	// Mount row was deregistered cleanly upon exit.
	lsAfterOut, err := exec.Command(bin, "ls", "mounts", "-w", work, "--json").CombinedOutput()
	if err != nil {
		t.Fatalf("ls mounts after unmount: %v\n%s", err, lsAfterOut)
	}
	if err := json.Unmarshal(lsAfterOut, &mounts); err != nil {
		t.Fatal(err)
	}
	if len(mounts) != 0 {
		t.Fatalf("expected 0 mounts after clean SIGTERM unmount, got %+v", mounts)
	}
}

// TestLinuxMountWritableUpperCommitExportAndPush mounts a writable named upper,
// creates/modifies/deletes files inside the mounted projection, unmounts via
// SIGTERM, verifies `ls uppers` transitions from active to idle, commits the
// named upper into ocifs.local, verifies the committed filesystem via
// `export --verify`, pushes the committed image to the registry, and removes
// the named upper.
func TestLinuxMountWritableUpperCommitExportAndPush(t *testing.T) {
	skipIfMutationCampaign(t)

	_, host := startLoopbackRegistry(t)
	refStr := host + "/linux/writable:v1"
	pushSyntheticImage(t, refStr, "linux", "amd64", []tarEntrySpec{
		{name: "greeting", typeflag: tar.TypeReg, mode: 0o644, body: "initial"},
		{name: "obsolete.txt", typeflag: tar.TypeReg, mode: 0o644, body: "delete-me"},
	})

	bin := buildTestBinary(t)
	rootDir := t.TempDir()
	mnt := filepath.Join(rootDir, "mnt-rw")
	work := filepath.Join(rootDir, "work-rw")
	if err := os.MkdirAll(mnt, 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(bin, "mount", "--upper", "dev", "--json", refStr, mnt, "-w", work)
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderrBuf syncBuffer
	cmd.Stderr = &stderrBuf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	registerUnmountCleanup(t, mnt, cmd)

	readyCh := make(chan mountOutputJSON, 1)
	readyErrCh := make(chan error, 1)
	go func() {
		var m mountOutputJSON
		if derr := json.NewDecoder(stdoutPipe).Decode(&m); derr != nil {
			readyErrCh <- derr
			return
		}
		readyCh <- m
	}()
	var ready mountOutputJSON
	select {
	case ready = <-readyCh:
	case rerr := <-readyErrCh:
		t.Fatalf("decoding mount ready JSON failed: %v (stderr=%s)", rerr, stderrBuf.String())
	case <-time.After(15 * time.Second):
		t.Fatalf("timed out waiting for writable mount readiness (stderr=%s)", stderrBuf.String())
	}
	if ready.ID == "" || ready.MountPoint != mnt || ready.UpperPath == "" {
		t.Fatalf("unexpected writable mount ready JSON: %+v", ready)
	}

	// While mounted, `ls uppers --json` reports active: true.
	uppersActiveRaw, err := exec.Command(bin, "ls", "uppers", "-w", work, "--json").CombinedOutput()
	if err != nil {
		t.Fatalf("ls uppers active: %v\n%s", err, uppersActiveRaw)
	}
	var uppers []upperRecordJSON
	if err := json.Unmarshal(uppersActiveRaw, &uppers); err != nil {
		t.Fatal(err)
	}
	if len(uppers) != 1 || uppers[0].Name != "dev" || !uppers[0].Active {
		t.Fatalf("active uppers = %+v, want dev active=true", uppers)
	}

	// Create, modify, and delete files in the live writable mount.
	if err := os.WriteFile(filepath.Join(mnt, "created.txt"), []byte("brand-new"), 0o644); err != nil {
		t.Fatalf("create file in writable mount: %v", err)
	}
	if err := os.WriteFile(filepath.Join(mnt, "greeting"), []byte("updated"), 0o644); err != nil {
		t.Fatalf("modify file in writable mount: %v", err)
	}
	if err := os.Remove(filepath.Join(mnt, "obsolete.txt")); err != nil {
		t.Fatalf("delete file in writable mount: %v", err)
	}

	// Unmount via SIGTERM and assert exit 0.
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()
	select {
	case werr := <-waitCh:
		if werr != nil {
			t.Fatalf("writable mount exited non-zero after SIGTERM: %v (stderr=%s)", werr, stderrBuf.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatal("writable mount did not exit after SIGTERM")
	}
	cmd.Process = nil

	// After unmount, `ls uppers --json` reports active: false.
	uppersIdleRaw, err := exec.Command(bin, "ls", "uppers", "-w", work, "--json").CombinedOutput()
	if err != nil {
		t.Fatalf("ls uppers idle: %v\n%s", err, uppersIdleRaw)
	}
	if err := json.Unmarshal(uppersIdleRaw, &uppers); err != nil {
		t.Fatal(err)
	}
	if len(uppers) != 1 || uppers[0].Name != "dev" || uppers[0].Active {
		t.Fatalf("idle uppers = %+v, want dev active=false", uppers)
	}

	// Commit named upper, export --verify, push to registry, and remove upper!
	commitRaw, err := exec.Command(bin, "commit", "--upper", "dev", refStr, "-w", work, "--json").CombinedOutput()
	if err != nil {
		t.Fatalf("ocifs commit --upper dev: %v\n%s", err, commitRaw)
	}
	var committed commitOutputJSON
	if err := json.Unmarshal(commitRaw, &committed); err != nil {
		t.Fatal(err)
	}

	exportOut := filepath.Join(rootDir, "committed-export")
	if out, err := exec.Command(bin, "export", "--verify", committed.LocalRef, exportOut, "-w", work).CombinedOutput(); err != nil {
		t.Fatalf("export --verify committed image: %v\n%s", err, out)
	}
	if b, err := os.ReadFile(filepath.Join(exportOut, "created.txt")); err != nil || string(b) != "brand-new" {
		t.Fatalf("committed created.txt = %q, %v", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(exportOut, "greeting")); err != nil || string(b) != "updated" {
		t.Fatalf("committed greeting = %q, %v", b, err)
	}
	if _, err := os.Stat(filepath.Join(exportOut, "obsolete.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("obsolete.txt survived whiteout commit: %v", err)
	}

	pushedTag := host + "/linux/committed:v1"
	if out, err := exec.Command(bin, "push", committed.LocalRef, pushedTag, "-w", work).CombinedOutput(); err != nil {
		t.Fatalf("push committed image: %v\n%s", err, out)
	}

	rmUpperOut, err := exec.Command(bin, "rm", "upper", "dev", "-w", work).CombinedOutput()
	if err != nil || !strings.Contains(string(rmUpperOut), "removed upper dev") {
		t.Fatalf("rm upper dev: err=%v out=%s", err, rmUpperOut)
	}
}

// TestLinuxMountInProcessSignalAndBrokenStdout exercises runCLI("mount", ...)
// directly in-process so -coverprofile accounts for the mount RunE path,
// including store-managed mountpoint, --upper-dir, and clean unmount on stdout
// write failure.
func TestLinuxMountInProcessSignalAndBrokenStdout(t *testing.T) {
	skipIfMutationCampaign(t)

	srv, host := startLoopbackRegistry(t)
	refStr := host + "/linux/inproc:v1"
	pushSyntheticImage(t, refStr, "linux", "amd64", []tarEntrySpec{
		{name: "hello.txt", typeflag: tar.TypeReg, mode: 0o644, body: "world"},
		{name: "contig.entry", typeflag: tar.TypeCont, mode: 0o644},
	})

	h := newHarness(t)
	h.env.transport = srv.Client().Transport
	storeDir := filepath.Join(h.rootDir, "store")
	upperDir := filepath.Join(h.rootDir, "caller-upper")
	if err := os.MkdirAll(upperDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// 1. In-process store-managed mountpoint + --upper-dir + multi-signal EBUSY retry via injected sigCh.
	sigs := make(chan os.Signal, 4)

	readyR, readyW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer readyR.Close()

	var inprocStderr syncBuffer
	env := h.env
	env.stdout = readyW
	env.stderr = &inprocStderr
	env.sigCh = sigs

	doneCh := make(chan int, 1)
	go func() {
		doneCh <- runCLI(t.Context(), env, []string{
			"mount", refStr,
			"-w", storeDir,
			"--id", "inproc-1",
			"--platform", "linux/amd64",
			"--upper-dir", upperDir,
			"-e", "extra",
		})
		_ = readyW.Close()
	}()

	mntLine, err := bufio.NewReader(readyR).ReadString('\n')
	if err != nil {
		t.Fatalf("in-process mount ready read: %v", err)
	}
	storeMnt := strings.TrimSuffix(mntLine, "\n")
	registerUnmountCleanup(t, storeMnt, nil)

	if b, err := os.ReadFile(filepath.Join(storeMnt, "hello.txt")); err != nil || string(b) != "world" {
		t.Fatalf("read store-managed mount file: %q, %v", b, err)
	}
	// Exercise in-process ls --json, ls mounts --json, report --json, and report human while mounted!
	if code, out, _ := h.run("ls", "-w", storeDir, "--json"); code != 0 || !strings.Contains(out, `"inproc-1"`) {
		t.Fatalf("in-process ls --json: code=%d out=%s", code, out)
	}
	if code, out, _ := h.run("ls", "mounts", "-w", storeDir, "--json"); code != 0 || !strings.Contains(out, `"kind-unknown"`) {
		t.Fatalf("in-process ls mounts --json: code=%d out=%s", code, out)
	}
	if code, out, _ := h.run("report", "inproc-1", "-w", storeDir, "--json"); code != 0 || !strings.Contains(out, `"kind-unknown"`) {
		t.Fatalf("in-process report --json: code=%d out=%s", code, out)
	}
	if code, out, _ := h.run("report", "inproc-1", "-w", storeDir); code != 0 || !strings.Contains(out, "kind-unknown") {
		t.Fatalf("in-process report human: code=%d out=%s", code, out)
	}

	// Hold an open file inside storeMnt while sending SIGINT (and a second SIGTERM while still busy)
	// so unmountWithRetry hits EBUSY, emits the busy-unmount warning, keeps serving, and unmounts
	// automatically once busyFile closes.
	busyFile, err := os.Open(filepath.Join(storeMnt, "hello.txt"))
	if err != nil {
		t.Fatal(err)
	}
	sigs <- syscall.SIGINT
	inprocStderr.waitContains(t, "(retrying until idle)", 10*time.Second)
	sigs <- syscall.SIGTERM
	if b, rerr := os.ReadFile(filepath.Join(storeMnt, "hello.txt")); rerr != nil || string(b) != "world" {
		_ = busyFile.Close()
		t.Fatalf("mount stopped serving reads while busy: %q, %v", b, rerr)
	}
	select {
	case code := <-doneCh:
		_ = busyFile.Close()
		t.Fatalf("mount unexpectedly exited (%d) while busy file was open", code)
	default:
	}
	if err := busyFile.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case code := <-doneCh:
		if code != 0 {
			t.Fatalf("in-process mount exit = %d, want 0 (stderr=%s)", code, inprocStderr.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatal("in-process mount did not exit automatically after busy file closed")
	}
	close(sigs)

	// 2. In-process writable named-upper mount (--json) -> unmount via context cancel -> ls uppers --json -> commit --upper -> rm upper (--json & human) -> gc human.
	mountCtx2, cancelMountCtx2 := context.WithCancel(t.Context())
	defer cancelMountCtx2()
	readyR2, readyW2, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer readyR2.Close()
	env2 := h.env
	env2.stdout = readyW2
	var inprocStderr2 syncBuffer
	env2.stderr = &inprocStderr2
	env2.sigCh = make(chan os.Signal)
	doneCh2 := make(chan int, 1)
	go func() {
		doneCh2 <- runCLI(mountCtx2, env2, []string{
			"mount", refStr,
			"-w", storeDir,
			"--policy", "never",
			"--upper", "named-u1",
			"--json",
		})
		_ = readyW2.Close()
	}()
	var readyJSON mountOutputJSON
	if err := json.NewDecoder(readyR2).Decode(&readyJSON); err != nil {
		t.Fatalf("decode in-process mount JSON: %v", err)
	}
	registerUnmountCleanup(t, readyJSON.MountPoint, nil)
	if err := os.WriteFile(filepath.Join(readyJSON.MountPoint, "inproc.txt"), []byte("edit"), 0o644); err != nil {
		t.Fatal(err)
	}
	if code, out, _ := h.run("ls", "uppers", "-w", storeDir, "--json"); code != 0 || !strings.Contains(out, `"named-u1"`) {
		t.Fatalf("ls uppers --json: code=%d out=%s", code, out)
	}
	// Refusal to remove an active live-mounted named upper (exit 1), and `rm all` while mounted.
	if code, _, _ := h.run("rm", "upper", "named-u1", "-w", storeDir); code != 1 {
		t.Fatalf("rm active upper exit = %d, want 1", code)
	}
	if code, _, errOut := h.run("rm", "all", "-w", storeDir); code != 0 {
		t.Fatalf("rm all while mounted: code=%d err=%s", code, errOut)
	}
	cancelMountCtx2()
	if code := <-doneCh2; code != 0 {
		t.Fatalf("in-process named-upper mount exit = %d (stderr=%s)", code, inprocStderr2.String())
	}
	if code, out, errOut := h.run("commit", "--upper", "named-u1", refStr, "-w", storeDir, "--json"); code != 0 || !strings.Contains(out, "ocifs.local/commits@") {
		t.Fatalf("commit --upper named-u1: code=%d out=%s err=%s", code, out, errOut)
	}
	if code, out, errOut := h.run("rm", "upper", "named-u1", "-w", storeDir, "--json"); code != 0 || !strings.Contains(out, `"named-u1"`) {
		t.Fatalf("rm upper --json: code=%d out=%s err=%s", code, out, errOut)
	}
	if code, out, errOut := h.run("rm", "upper", "nonexistent-upper", "-w", storeDir); code != 0 || !strings.Contains(out, "removed upper nonexistent-upper") {
		t.Fatalf("rm upper human: code=%d out=%s err=%s", code, out, errOut)
	}
	if code, _, errOut := h.run("gc", "--ignore-grace", "-w", storeDir); code != 0 {
		t.Fatalf("gc human: code=%d err=%s", code, errOut)
	}

	// 3. External unmount without signal wakes `<-waitDone` and exits 0 cleanly (and while mounted,
	// `rm image` refuses to remove a live-mounted local image with exit 1!).
	localSaveDir := filepath.Join(h.rootDir, "local-layout")
	if code, _, errOut := h.run("save", "--platform", "linux/amd64", refStr, localSaveDir, "-w", storeDir); code != 0 {
		t.Fatalf("save localSaveDir: %s", errOut)
	}
	codeLoadLocal, localRefRaw, errOut := h.run("load", localSaveDir, "-w", storeDir)
	if codeLoadLocal != 0 {
		t.Fatalf("load localSaveDir: %s", errOut)
	}
	localImgRef := strings.TrimSpace(localRefRaw)

	extMnt := filepath.Join(h.rootDir, "ext-mnt")
	if err := os.MkdirAll(extMnt, 0o755); err != nil {
		t.Fatal(err)
	}
	registerUnmountCleanup(t, extMnt, nil)
	readyR3, readyW3, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer readyR3.Close()
	env3 := h.env
	env3.stdout = readyW3
	var inprocStderr3 syncBuffer
	env3.stderr = &inprocStderr3
	doneCh3 := make(chan int, 1)
	go func() {
		doneCh3 <- runCLI(t.Context(), env3, []string{"mount", "--platform", "linux/amd64", localImgRef, extMnt, "-w", storeDir, "--id", "ext-1"})
		_ = readyW3.Close()
	}()
	if _, err := bufio.NewReader(readyR3).ReadString('\n'); err != nil {
		t.Fatalf("ext mount ready read: %v", err)
	}
	if code, _, _ := h.run("rm", "image", localImgRef, "-w", storeDir); code != 1 {
		t.Fatalf("rm image on live-mounted local image exit = %d, want 1", code)
	}
	if err := exec.Command("fusermount3", "-u", extMnt).Run(); err != nil {
		if err2 := exec.Command("fusermount", "-u", extMnt).Run(); err2 != nil {
			t.Fatalf("external fusermount -u failed: %v / %v", err, err2)
		}
	}
	select {
	case code := <-doneCh3:
		if code != 0 {
			t.Fatalf("external unmount exit = %d, want 0 (stderr=%s)", code, inprocStderr3.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatal("mount did not exit after external unmount")
	}

	// 4. In-process mount failure on missing image / incompatible platform returns exit 1 cleanly.
	if code, _, _ := h.run("mount", refStr, "--platform", "linux/s390x", "-w", storeDir); code != 1 {
		t.Fatalf("incompatible platform mount exit = %d, want 1", code)
	}

	// 5. Broken stdout writer during readiness output unmounts cleanly via unmountWithRetry and returns exit code 1.
	brokenMnt := filepath.Join(h.rootDir, "broken-mnt")
	if err := os.MkdirAll(brokenMnt, 0o755); err != nil {
		t.Fatal(err)
	}
	registerUnmountCleanup(t, brokenMnt, nil)
	brokenEnv := h.env
	brokenEnv.stdout = failingWriter{err: errStdoutClosed}
	var brokenStderr bytes.Buffer
	brokenEnv.stderr = &brokenStderr
	if code := runCLI(t.Context(), brokenEnv, []string{"mount", refStr, brokenMnt, "-w", storeDir}); code != 1 {
		t.Fatalf("broken stdout mount exit = %d, want 1", code)
	}
	codeLs, outLs, _ := h.run("ls", "mounts", "-w", storeDir, "--json")
	if codeLs != 0 || strings.TrimSpace(outLs) != "[]" {
		t.Fatalf("broken stdout mount leaked mount record: %s", outLs)
	}
}

// TestLinuxDeadMountInspectPreservesAndGCReclaims creates authentic on-disk
// crash-stranded dead mounts by SIGKILL-terminating live `ocifs mount`
// subprocesses, verifying:
//  1. `ocifs ls`, `ocifs ls mounts`, and `ocifs report <dead-id>` report
//     state=dead (live: false) AND preserve both the mounts bookkeeping row
//     and locks/mount-<id> file intact on disk.
//  2. `ocifs gc` and `ocifs rm all --gc` report `reclaimed dead mount <id>`
//     (`reclaimed_mounts: ["<id>"]`) and remove the dead row and lock file.
func TestLinuxDeadMountInspectPreservesAndGCReclaims(t *testing.T) {
	skipIfMutationCampaign(t)

	srv, host := startLoopbackRegistry(t)
	refStr := host + "/linux/deadmount:v1"
	pushSyntheticImage(t, refStr, "linux", "amd64", []tarEntrySpec{
		{name: "data.txt", typeflag: tar.TypeReg, mode: 0o644, body: "crash-test"},
	})

	bin := buildTestBinary(t)
	h := newHarness(t)
	h.env.transport = srv.Client().Transport
	work := filepath.Join(h.rootDir, "work-dead")

	createCrashStrandedDeadMount := func(mountID string) {
		mnt := filepath.Join(h.rootDir, "mnt-"+mountID)
		if err := os.MkdirAll(mnt, 0o755); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(bin, "mount", refStr, mnt, "-w", work, "--id", mountID)
		stdoutPipe, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		var stderrBuf syncBuffer
		cmd.Stderr = &stderrBuf
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		registerUnmountCleanup(t, mnt, cmd)

		if _, err := bufio.NewReader(stdoutPipe).ReadString('\n'); err != nil {
			t.Fatalf("mount %s ready read failed: %v (stderr=%s)", mountID, err, stderrBuf.String())
		}
		// Abruptly SIGKILL the serving process so DeregisterMount cannot run!
		if err := cmd.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		_ = cmd.Wait()
		cmd.Process = nil
		_ = exec.Command("fusermount3", "-u", mnt).Run()
		_ = exec.Command("fusermount", "-u", mnt).Run()
	}

	// Case A: Dead mount inspected by `ls`, `ls mounts`, and `report`, then reclaimed by `ocifs gc`.
	createCrashStrandedDeadMount("dead-gc")
	deadLockA := filepath.Join(work, "locks", "mount-dead-gc")
	if _, err := os.Stat(deadLockA); err != nil {
		t.Fatalf("expected stranded claim lock %s: %v", deadLockA, err)
	}

	code, lsHuman, errOut := h.run("ls", "-w", work)
	if code != 0 || !strings.Contains(lsHuman, "dead-gc") || !strings.Contains(lsHuman, "dead") {
		t.Fatalf("ls dead mount: code=%d out=%q err=%q", code, lsHuman, errOut)
	}
	code, lsMntsJSONRaw, errOut := h.run("ls", "mounts", "-w", work, "--json")
	if code != 0 {
		t.Fatalf("ls mounts --json: %s", errOut)
	}
	var mnts []mountStatusJSON
	if err := json.Unmarshal([]byte(lsMntsJSONRaw), &mnts); err != nil {
		t.Fatal(err)
	}
	if len(mnts) != 1 || mnts[0].ID != "dead-gc" || mnts[0].Live {
		t.Fatalf("ls mounts --json = %+v, want dead-gc with live=false", mnts)
	}

	code, repHuman, errOut := h.run("report", "dead-gc", "-w", work)
	if code != 0 || !strings.Contains(repHuman, "mount dead-gc state=dead") {
		t.Fatalf("report dead-gc human: code=%d out=%q err=%q", code, repHuman, errOut)
	}
	code, repJSONRaw, errOut := h.run("report", "dead-gc", "-w", work, "--json")
	if code != 0 {
		t.Fatalf("report dead-gc --json: %s", errOut)
	}
	var repSt mountStatusJSON
	if err := json.Unmarshal([]byte(repJSONRaw), &repSt); err != nil {
		t.Fatal(err)
	}
	if repSt.ID != "dead-gc" || repSt.Live {
		t.Fatalf("report --json = %+v, want live=false", repSt)
	}

	// Verify neither `ls` nor `report` deleted locks/mount-dead-gc or the bookkeeping row!
	if _, err := os.Stat(deadLockA); err != nil {
		t.Fatalf("ls/report unlinked dead mount lock file %s: %v", deadLockA, err)
	}
	code, lsAgainRaw, _ := h.run("ls", "mounts", "-w", work, "--json")
	if code != 0 || !strings.Contains(lsAgainRaw, `"dead-gc"`) {
		t.Fatalf("ls/report mutated dead mount row: %s", lsAgainRaw)
	}

	// Now `ocifs gc` reclaims and reports dead-gc!
	code, gcHuman, errOut := h.run("gc", "-w", work)
	if code != 0 || !strings.Contains(gcHuman, "reclaimed dead mount dead-gc\n") {
		t.Fatalf("ocifs gc human = %q (code=%d err=%q), want 'reclaimed dead mount dead-gc'", gcHuman, code, errOut)
	}
	if _, err := os.Stat(deadLockA); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("gc left lock file %s: %v", deadLockA, err)
	}
	code, lsPostGC, _ := h.run("ls", "mounts", "-w", work, "--json")
	if code != 0 || strings.TrimSpace(lsPostGC) != "[]" {
		t.Fatalf("ls mounts after gc = %s, want []", lsPostGC)
	}

	// Case B: Dead mount reclaimed and reported by `ocifs rm all --gc --json` and `ocifs gc --json`!
	createCrashStrandedDeadMount("dead-rmall")
	deadLockB := filepath.Join(work, "locks", "mount-dead-rmall")
	if _, err := os.Stat(deadLockB); err != nil {
		t.Fatalf("expected stranded claim lock %s: %v", deadLockB, err)
	}
	code, rmAllGCOut, errOut := h.run("rm", "all", "--gc", "-w", work, "--json")
	if code != 0 {
		t.Fatalf("rm all --gc --json: %s", errOut)
	}
	var rmAllRes rmAllOutputJSON
	if err := json.Unmarshal([]byte(rmAllGCOut), &rmAllRes); err != nil {
		t.Fatal(err)
	}
	if rmAllRes.GC == nil || len(rmAllRes.GC.ReclaimedMounts) != 1 || rmAllRes.GC.ReclaimedMounts[0] != "dead-rmall" {
		t.Fatalf("rm all --gc ReclaimedMounts = %+v, want [dead-rmall]", rmAllRes.GC)
	}
	if _, err := os.Stat(deadLockB); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rm all --gc left lock file %s: %v", deadLockB, err)
	}
}

// TestLinuxMountBusyOpenDirAutoRetryOnSIGINTAndCancel holds an open directory
// file descriptor inside the active FUSE mountpoint while triggering one-shot
// SIGINT and context cancellation respectively, verifying that `ocifs mount`
// emits a busy-unmount warning to stderr, keeps serving file and directory
// reads while busy, and unmounts automatically with exit code 0 as soon as the
// open directory descriptor is closed.
func TestLinuxMountBusyOpenDirAutoRetryOnSIGINTAndCancel(t *testing.T) {
	skipIfMutationCampaign(t)

	srv, host := startLoopbackRegistry(t)
	refStr := host + "/linux/busy-dir:v1"
	pushSyntheticImage(t, refStr, "linux", "amd64", []tarEntrySpec{
		{name: "dir", typeflag: tar.TypeDir, mode: 0o755},
		{name: "dir/inside.txt", typeflag: tar.TypeReg, mode: 0o644, body: "still-serving"},
	})

	h := newHarness(t)
	h.env.transport = srv.Client().Transport
	storeDir := filepath.Join(h.rootDir, "busy-dir-store")

	for _, trigger := range []string{"sigint", "cancel"} {
		t.Run(trigger, func(t *testing.T) {
			mountCtx, cancelMount := context.WithCancel(t.Context())
			defer cancelMount()

			sigs := make(chan os.Signal, 1)
			readyR, readyW, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer readyR.Close()

			var stderrBuf syncBuffer
			env := h.env
			env.stdout = readyW
			env.stderr = &stderrBuf
			env.sigCh = sigs

			doneCh := make(chan int, 1)
			go func() {
				doneCh <- runCLI(mountCtx, env, []string{
					"mount", refStr,
					"-w", storeDir,
					"--id", "busy-" + trigger,
				})
				_ = readyW.Close()
			}()

			line, err := bufio.NewReader(readyR).ReadString('\n')
			if err != nil {
				t.Fatalf("mount ready read: %v (stderr=%s)", err, stderrBuf.String())
			}
			mnt := strings.TrimSuffix(line, "\n")
			registerUnmountCleanup(t, mnt, nil)

			// Hold an open directory descriptor inside the active FUSE mountpoint.
			openDir, err := os.Open(filepath.Join(mnt, "dir"))
			if err != nil {
				t.Fatalf("open mounted directory: %v", err)
			}
			defer openDir.Close()

			if trigger == "sigint" {
				sigs <- syscall.SIGINT
			} else {
				cancelMount()
			}

			warned := stderrBuf.waitContains(t, "(retrying until idle)", 10*time.Second)
			if !strings.Contains(warned, "ocifs: warning: unmount "+mnt+": ") {
				t.Fatalf("unexpected busy unmount warning: %q", warned)
			}

			// Mount continues serving both directory enumeration and regular file reads while busy!
			names, err := openDir.Readdirnames(-1)
			if err != nil || len(names) != 1 || names[0] != "inside.txt" {
				t.Fatalf("Readdirnames while busy = (%v, %v), want [inside.txt]", names, err)
			}
			body, err := os.ReadFile(filepath.Join(mnt, "dir", "inside.txt"))
			if err != nil || string(body) != "still-serving" {
				t.Fatalf("ReadFile while busy = (%q, %v), want still-serving", body, err)
			}
			select {
			case code := <-doneCh:
				t.Fatalf("mount exited early (%d) while open directory fd was held", code)
			default:
			}

			// Closing the open directory fd lets the periodic retry ticker unmount cleanly without a 2nd signal.
			if err := openDir.Close(); err != nil {
				t.Fatalf("close openDir: %v", err)
			}
			select {
			case code := <-doneCh:
				if code != 0 {
					t.Fatalf("mount exit = %d, want 0 (stderr=%s)", code, stderrBuf.String())
				}
			case <-time.After(15 * time.Second):
				t.Fatal("mount did not unmount automatically after open directory fd closed")
			}

			codeLs, lsOut, _ := h.run("ls", "mounts", "-w", storeDir, "--json")
			if codeLs != 0 || strings.TrimSpace(lsOut) != "[]" {
				t.Fatalf("mount row not deregistered after auto-retry unmount: %s", lsOut)
			}
		})
	}
}
