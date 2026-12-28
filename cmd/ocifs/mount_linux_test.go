//go:build linux

package main

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/greatliontech/ocifs/internal/scratchtest"
)

const (
	errStdoutClosed      cliError = "stdout closed"
	errForeignHold       cliError = "foreign fuse hold failed"
	fuseHelperOpEnv               = "OCIFS_TEST_FUSE_HELPER_OP"
	fuseHelperPathEnv             = "OCIFS_TEST_FUSE_HELPER_PATH"
	fuseHelperBodyEnv             = "OCIFS_TEST_FUSE_HELPER_BODY"
)

type foreignReaddirReply struct {
	Names []string `json:"names"`
	Err   string   `json:"err,omitempty"`
}

// TestMain doubles as a foreign-process FUSE client helper for in-process
// mount tests. On Linux, Go spawns subprocesses (including go-fuse's
// `fusermount3 -u` during Unmount) via rawVforkSyscall(CLONE_VFORK|CLONE_VM)
// while holding a running Go P. If the Go process hosting an in-process FUSE
// server also held an open O_CLOEXEC regular-file descriptor inside its own
// mountpoint, the vforked child's execve(2) -> do_close_on_exec() would send a
// synchronous FUSE_FLUSH request over /dev/fuse while the parent's P is frozen
// in vfork, deadlocking whenever Go GC mark termination (forEachP) coincides
// with Unmount. Running VFS holds and file/directory I/O against in-process
// mounts in a child process keeps zero FUSE VFS descriptors in the server's fd
// table so do_close_on_exec never touches /dev/fuse.
func TestMain(m *testing.M) {
	if op := os.Getenv(fuseHelperOpEnv); op != "" {
		os.Exit(runForeignFUSEHelper(op, os.Getenv(fuseHelperPathEnv), os.Getenv(fuseHelperBodyEnv)))
	}
	code := m.Run()
	cleanupSharedTestBinary()
	os.Exit(code)
}

func runForeignFUSEHelper(op, targetPath, body string) int {
	switch op {
	case "hold":
		f, err := os.Open(targetPath)
		if err != nil {
			_, _ = io.WriteString(os.Stderr, err.Error()+"\n")
			return 1
		}
		_, _ = io.WriteString(os.Stdout, "held\n")
		sc := bufio.NewScanner(os.Stdin)
		for sc.Scan() {
			if sc.Text() == "readdir" {
				names, rerr := f.Readdirnames(-1)
				rep := foreignReaddirReply{Names: names}
				if rerr != nil {
					rep.Err = rerr.Error()
				}
				raw, _ := json.Marshal(rep)
				_, _ = os.Stdout.Write(append(raw, '\n'))
			}
		}
		_ = f.Close()
		return 0
	case "read":
		b, err := os.ReadFile(targetPath)
		if err != nil {
			_, _ = io.WriteString(os.Stderr, err.Error()+"\n")
			return 1
		}
		_, _ = os.Stdout.Write(b)
		return 0
	case "write":
		if err := os.WriteFile(targetPath, []byte(body), 0o644); err != nil {
			_, _ = io.WriteString(os.Stderr, err.Error()+"\n")
			return 1
		}
		return 0
	default:
		_, _ = io.WriteString(os.Stderr, "unknown helper op: "+op+"\n")
		return 2
	}
}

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

func newLinuxScratchDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Cleanup(func() {
		_ = scratchtest.ReapMounts(dir)
	})
	return dir
}

func newLinuxHarness(t *testing.T) *testHarness {
	t.Helper()
	h := newHarness(t)
	t.Cleanup(func() {
		_ = scratchtest.ReapMounts(h.rootDir)
	})
	return h
}

var (
	testBinOnce sync.Once
	testBinDir  string
	testBinPath string
	testBinErr  string
)

func cleanupSharedTestBinary() {
	if testBinDir != "" {
		_ = os.RemoveAll(testBinDir)
	}
}

func buildTestBinary(t *testing.T) string {
	t.Helper()
	testBinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "ocifs-cli-testbin-*")
		if err != nil {
			testBinErr = err.Error()
			return
		}
		testBinDir = dir
		bin := filepath.Join(dir, "ocifs-test-bin")
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		build := exec.CommandContext(ctx, "go", "build", "-o", bin, ".")
		build.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
		if out, err := build.CombinedOutput(); err != nil {
			testBinErr = err.Error() + "\n" + string(out)
			return
		}
		testBinPath = bin
	})
	if testBinErr != "" {
		t.Fatalf("go build ocifs: %s", testBinErr)
	}
	return testBinPath
}

func runSubprocess(t *testing.T, bin string, args ...string) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	return cmd.CombinedOutput()
}

type foreignHold struct {
	cmd       *exec.Cmd
	stdinW    io.WriteCloser
	stdoutR   *bufio.Reader
	stderrBuf syncBuffer

	closeOnce sync.Once
	closeErr  error
	waitOnce  sync.Once
	waitDone  chan struct{}
	waitErr   error
}

func startForeignHoldRaw(exe, targetPath string) (*foreignHold, string, error) {
	cmd := exec.Command(exe)
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	cmd.Env = append(os.Environ(),
		fuseHelperOpEnv+"=hold",
		fuseHelperPathEnv+"="+targetPath,
	)
	stdinW, err := cmd.StdinPipe()
	if err != nil {
		return nil, "", err
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdinW.Close()
		return nil, "", err
	}
	fh := &foreignHold{
		cmd:      cmd,
		stdinW:   stdinW,
		stdoutR:  bufio.NewReader(stdoutPipe),
		waitDone: make(chan struct{}),
	}
	cmd.Stderr = &fh.stderrBuf
	if err := cmd.Start(); err != nil {
		_ = stdinW.Close()
		return nil, "", err
	}
	type readyRes struct {
		line string
		err  error
	}
	ch := make(chan readyRes, 1)
	go func() {
		line, rerr := fh.stdoutR.ReadString('\n')
		ch <- readyRes{line: strings.TrimSuffix(line, "\n"), err: rerr}
	}()
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case res := <-ch:
		if res.err != nil || res.line != "held" {
			_ = fh.killAndWait()
			stderr := strings.TrimSpace(fh.stderrBuf.String())
			if res.err != nil {
				return nil, stderr, &cliOpError{op: "hold", path: targetPath, err: res.err}
			}
			return nil, stderr, &cliOpError{op: "hold", path: targetPath, err: errForeignHold}
		}
		return fh, "", nil
	case <-timer.C:
		_ = fh.killAndWait()
		return nil, strings.TrimSpace(fh.stderrBuf.String()), &cliOpError{op: "hold timeout", path: targetPath, err: errForeignHold}
	}
}

func (fh *foreignHold) startWait() <-chan struct{} {
	fh.waitOnce.Do(func() {
		go func() {
			fh.waitErr = fh.cmd.Wait()
			close(fh.waitDone)
		}()
	})
	return fh.waitDone
}

func (fh *foreignHold) killAndWait() error {
	_ = fh.stdinW.Close()
	if fh.cmd.Process != nil {
		_ = fh.cmd.Process.Kill()
	}
	select {
	case <-fh.startWait():
		return fh.waitErr
	case <-time.After(5 * time.Second):
		return errForeignHold
	}
}

func (fh *foreignHold) close() error {
	fh.closeOnce.Do(func() {
		_ = fh.stdinW.Close()
		timer := time.NewTimer(15 * time.Second)
		defer timer.Stop()
		select {
		case <-fh.startWait():
			fh.closeErr = fh.waitErr
		case <-timer.C:
			_ = fh.killAndWait()
			fh.closeErr = errForeignHold
		}
	})
	return fh.closeErr
}

func (fh *foreignHold) readdirnames(t *testing.T) []string {
	t.Helper()
	if _, err := io.WriteString(fh.stdinW, "readdir\n"); err != nil {
		t.Fatalf("send readdir to foreign hold: %v", err)
	}
	type res struct {
		line string
		err  error
	}
	ch := make(chan res, 1)
	go func() {
		line, rerr := fh.stdoutR.ReadString('\n')
		ch <- res{line: line, err: rerr}
	}()
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("read readdir reply from foreign hold: %v (stderr=%s)", r.err, fh.stderrBuf.String())
		}
		var rep foreignReaddirReply
		if err := json.Unmarshal([]byte(r.line), &rep); err != nil {
			t.Fatalf("decode readdir reply %q: %v", r.line, err)
		}
		if rep.Err != "" {
			t.Fatalf("Readdirnames while busy failed: %s", rep.Err)
		}
		return rep.Names
	case <-timer.C:
		t.Fatalf("timed out waiting for foreign Readdirnames (stderr=%s)", fh.stderrBuf.String())
		return nil
	}
}

func startForeignHold(t *testing.T, targetPath string) *foreignHold {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	fh, stderr, err := startForeignHoldRaw(exe, targetPath)
	if err != nil {
		t.Fatalf("hold %s in foreign process: %v (stderr=%s)", targetPath, err, stderr)
	}
	t.Cleanup(func() {
		_ = fh.close()
	})
	return fh
}

func readForeignFile(t *testing.T, targetPath string) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe)
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	cmd.Env = append(os.Environ(),
		fuseHelperOpEnv+"=read",
		fuseHelperPathEnv+"="+targetPath,
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("foreign read %s: %v (stderr=%s)", targetPath, err, stderr.String())
	}
	return stdout.String()
}

func writeForeignFile(t *testing.T, targetPath, body string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe)
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	cmd.Env = append(os.Environ(),
		fuseHelperOpEnv+"=write",
		fuseHelperPathEnv+"="+targetPath,
		fuseHelperBodyEnv+"="+body,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("foreign write %s: %v\n%s", targetPath, err, out)
	}
}

type subprocessMount struct {
	cmd      *exec.Cmd
	stdout   io.ReadCloser
	stderr   syncBuffer
	waitOnce sync.Once
	waitDone chan struct{}
	waitErr  error
}

func startSubprocessMount(t *testing.T, mnt, bin string, args ...string) *subprocessMount {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	sm := &subprocessMount{
		cmd:      cmd,
		stdout:   stdoutPipe,
		waitDone: make(chan struct{}),
	}
	cmd.Stderr = &sm.stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		select {
		case <-sm.waitDone:
		default:
			_ = sm.cmd.Process.Kill()
			select {
			case <-sm.startWait():
			case <-time.After(5 * time.Second):
			}
		}
		_ = scratchtest.ReapMounts(mnt)
	})
	return sm
}

func (sm *subprocessMount) startWait() <-chan struct{} {
	sm.waitOnce.Do(func() {
		go func() {
			sm.waitErr = sm.cmd.Wait()
			close(sm.waitDone)
		}()
	})
	return sm.waitDone
}

func (sm *subprocessMount) awaitExit(t *testing.T, label string) error {
	t.Helper()
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case <-sm.startWait():
		return sm.waitErr
	case <-timer.C:
		t.Fatalf("timed out waiting for %s subprocess exit (stderr=%s)", label, sm.stderr.String())
		return nil
	}
}

type inProcessMount struct {
	cancel   context.CancelFunc
	doneCh   chan int
	exitedCh chan struct{}
}

func startInProcessMount(
	t *testing.T,
	parentCtx context.Context,
	rootDir string,
	env cliEnv,
	args []string,
	onExit func(),
) *inProcessMount {
	t.Helper()
	mountCtx, cancel := context.WithCancel(parentCtx)
	m := &inProcessMount{
		cancel:   cancel,
		doneCh:   make(chan int, 1),
		exitedCh: make(chan struct{}),
	}
	go func() {
		code := runCLI(mountCtx, env, args)
		if onExit != nil {
			onExit()
		}
		m.doneCh <- code
		close(m.exitedCh)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-m.exitedCh:
			return
		case <-time.After(2 * time.Second):
		}
		_ = scratchtest.ReapMounts(rootDir)
		select {
		case <-m.exitedCh:
		case <-time.After(5 * time.Second):
		}
	})
	return m
}

func readReadyLine(t *testing.T, r io.Reader, stderr interface{ String() string }) string {
	t.Helper()
	type result struct {
		line string
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		line, err := bufio.NewReader(r).ReadString('\n')
		ch <- result{line: strings.TrimSuffix(line, "\n"), err: err}
	}()
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case res := <-ch:
		if res.err != nil {
			t.Fatalf("reading mount ready line failed: %v (stderr=%s)", res.err, stderr.String())
		}
		return res.line
	case <-timer.C:
		t.Fatalf("timed out waiting for mount ready line (stderr=%s)", stderr.String())
		return ""
	}
}

func readReadyJSON(t *testing.T, r io.Reader, stderr interface{ String() string }) mountOutputJSON {
	t.Helper()
	type result struct {
		out mountOutputJSON
		err error
	}
	ch := make(chan result, 1)
	go func() {
		var m mountOutputJSON
		err := json.NewDecoder(r).Decode(&m)
		ch <- result{out: m, err: err}
	}()
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case res := <-ch:
		if res.err != nil {
			t.Fatalf("decoding mount ready JSON failed: %v (stderr=%s)", res.err, stderr.String())
		}
		return res.out
	case <-timer.C:
		t.Fatalf("timed out waiting for mount ready JSON (stderr=%s)", stderr.String())
		return mountOutputJSON{}
	}
}

func awaitExitCode(t *testing.T, doneCh <-chan int, label string, stderr interface{ String() string }) int {
	t.Helper()
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case code := <-doneCh:
		return code
	case <-timer.C:
		t.Fatalf("timed out waiting for %s exit (stderr=%s)", label, stderr.String())
		return -1
	}
}

type busyOnWriteFailer struct {
	exe        string
	targetPath string
	err        error

	mu         sync.Mutex
	written    bool
	hold       *foreignHold
	holdStderr string
	holdErr    error
}

func (w *busyOnWriteFailer) Write([]byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.written {
		w.written = true
		w.hold, w.holdStderr, w.holdErr = startForeignHoldRaw(w.exe, w.targetPath)
	}
	return 0, w.err
}

func (w *busyOnWriteFailer) closeHold() error {
	w.mu.Lock()
	h := w.hold
	w.hold = nil
	w.mu.Unlock()
	if h == nil {
		return nil
	}
	return h.close()
}

func (w *busyOnWriteFailer) checkHeld(t *testing.T) {
	t.Helper()
	w.mu.Lock()
	held := w.written && w.hold != nil
	holdStderr := w.holdStderr
	holdErr := w.holdErr
	w.mu.Unlock()
	if holdErr != nil {
		t.Fatalf("hold %s during readiness write: %v (stderr=%s)", w.targetPath, holdErr, holdStderr)
	}
	if !held {
		t.Fatalf("expected %s to remain held during busy broken-stdout retry", w.targetPath)
	}
}

// TestLinuxMountSubprocessReadOnlyInspectReportAndSIGTERM builds the ocifs
// binary, mounts an image with an omitted entry and extra directory,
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
	rootDir := newLinuxScratchDir(t)
	mnt := filepath.Join(rootDir, "mnt")
	work := filepath.Join(rootDir, "work")
	if err := os.MkdirAll(mnt, 0o755); err != nil {
		t.Fatal(err)
	}

	sm := startSubprocessMount(t, mnt, bin, "mount", refStr, mnt, "-w", work, "--id", "ro-live", "-e", "anchor")

	if gotMnt := readReadyLine(t, sm.stdout, &sm.stderr); gotMnt != mnt {
		t.Fatalf("ready mountpoint = %q, want %q", gotMnt, mnt)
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
	lsOut, err := runSubprocess(t, bin, "ls", "mounts", "-w", work, "--json")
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

	repJSONOut, err := runSubprocess(t, bin, "report", "ro-live", "-w", work, "--json")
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

	repHumanOut, err := runSubprocess(t, bin, "report", "ro-live", "-w", work)
	if err != nil || !strings.Contains(string(repHumanOut), "kind-unknown") {
		t.Fatalf("ocifs report human: err=%v out=%s", err, repHumanOut)
	}

	// SIGTERM triggers clean unmount and exit code 0.
	if err := sm.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if werr := sm.awaitExit(t, "read-only mount"); werr != nil {
		t.Fatalf("ocifs mount exited non-zero after SIGTERM: %v (stderr=%s)", werr, sm.stderr.String())
	}

	if _, err := os.Stat(filepath.Join(mnt, "greeting")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("greeting still present after unmount: %v", err)
	}
	if fi, err := os.Stat(mnt); err != nil || !fi.IsDir() {
		t.Fatalf("mountpoint directory missing after unmount: %v", err)
	}

	// Mount row was deregistered cleanly upon exit.
	lsAfterOut, err := runSubprocess(t, bin, "ls", "mounts", "-w", work, "--json")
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
	rootDir := newLinuxScratchDir(t)
	mnt := filepath.Join(rootDir, "mnt-rw")
	work := filepath.Join(rootDir, "work-rw")
	if err := os.MkdirAll(mnt, 0o755); err != nil {
		t.Fatal(err)
	}

	sm := startSubprocessMount(t, mnt, bin, "mount", "--upper", "dev", "--json", refStr, mnt, "-w", work)

	ready := readReadyJSON(t, sm.stdout, &sm.stderr)
	if ready.ID == "" || ready.MountPoint != mnt || ready.UpperPath == "" {
		t.Fatalf("unexpected writable mount ready JSON: %+v", ready)
	}

	// While mounted, `ls uppers --json` reports active: true.
	uppersActiveRaw, err := runSubprocess(t, bin, "ls", "uppers", "-w", work, "--json")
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
	if err := sm.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if werr := sm.awaitExit(t, "writable mount"); werr != nil {
		t.Fatalf("writable mount exited non-zero after SIGTERM: %v (stderr=%s)", werr, sm.stderr.String())
	}

	// After unmount, `ls uppers --json` reports active: false.
	uppersIdleRaw, err := runSubprocess(t, bin, "ls", "uppers", "-w", work, "--json")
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
	commitRaw, err := runSubprocess(t, bin, "commit", "--upper", "dev", refStr, "-w", work, "--json")
	if err != nil {
		t.Fatalf("ocifs commit --upper dev: %v\n%s", err, commitRaw)
	}
	var committed commitOutputJSON
	if err := json.Unmarshal(commitRaw, &committed); err != nil {
		t.Fatal(err)
	}

	exportOut := filepath.Join(rootDir, "committed-export")
	if out, err := runSubprocess(t, bin, "export", "--verify", committed.LocalRef, exportOut, "-w", work); err != nil {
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
	if out, err := runSubprocess(t, bin, "push", committed.LocalRef, pushedTag, "-w", work); err != nil {
		t.Fatalf("push committed image: %v\n%s", err, out)
	}

	rmUpperOut, err := runSubprocess(t, bin, "rm", "upper", "dev", "-w", work)
	if err != nil || !strings.Contains(string(rmUpperOut), "removed upper dev") {
		t.Fatalf("rm upper dev: err=%v out=%s", err, rmUpperOut)
	}
}

// TestLinuxMountInProcessSignalAndBrokenStdout exercises runCLI("mount", ...)
// directly in-process so -coverprofile accounts for the mount RunE path,
// including store-managed mountpoint, --upper-dir, and clean unmount on stdout
// write failure (both idle and EBUSY retry).
func TestLinuxMountInProcessSignalAndBrokenStdout(t *testing.T) {
	skipIfMutationCampaign(t)

	srv, host := startLoopbackRegistry(t)
	refStr := host + "/linux/inproc:v1"
	pushSyntheticImage(t, refStr, "linux", "amd64", []tarEntrySpec{
		{name: "hello.txt", typeflag: tar.TypeReg, mode: 0o644, body: "world"},
		{name: "contig.entry", typeflag: tar.TypeCont, mode: 0o644},
	})

	h := newLinuxHarness(t)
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

	m1 := startInProcessMount(t, t.Context(), h.rootDir, env, []string{
		"mount", refStr,
		"-w", storeDir,
		"--id", "inproc-1",
		"--platform", "linux/amd64",
		"--upper-dir", upperDir,
		"-e", "extra",
	}, func() { _ = readyW.Close() })

	storeMnt := readReadyLine(t, readyR, &inprocStderr)

	if got := readForeignFile(t, filepath.Join(storeMnt, "hello.txt")); got != "world" {
		t.Fatalf("read store-managed mount file = %q, want world", got)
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

	// Hold an open file inside storeMnt from a foreign client process while sending SIGINT
	// (and a second SIGTERM while still busy) so triggerUnmount hits EBUSY, emits the
	// busy-unmount warning, keeps serving reads, and unmounts automatically once closed.
	busyHold := startForeignHold(t, filepath.Join(storeMnt, "hello.txt"))
	defer func() { _ = busyHold.close() }()

	sigs <- syscall.SIGINT
	inprocStderr.waitContains(t, "(retrying until idle)", 10*time.Second)
	sigs <- syscall.SIGTERM
	if got := readForeignFile(t, filepath.Join(storeMnt, "hello.txt")); got != "world" {
		t.Fatalf("mount stopped serving reads while busy: got %q, want world", got)
	}
	select {
	case code := <-m1.doneCh:
		t.Fatalf("mount unexpectedly exited (%d) while busy file was open", code)
	default:
	}
	if err := busyHold.close(); err != nil {
		t.Fatal(err)
	}

	if code := awaitExitCode(t, m1.doneCh, "inproc-1 mount", &inprocStderr); code != 0 {
		t.Fatalf("in-process mount exit = %d, want 0 (stderr=%s)", code, inprocStderr.String())
	}
	close(sigs)

	// 2. In-process writable named-upper mount (--json) -> unmount via context cancel -> ls uppers --json -> commit --upper -> rm upper (--json & human) -> gc human.
	readyR2, readyW2, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer readyR2.Close()
	sigs2 := make(chan os.Signal, 1)
	env2 := h.env
	env2.stdout = readyW2
	var inprocStderr2 syncBuffer
	env2.stderr = &inprocStderr2
	env2.sigCh = sigs2
	m2 := startInProcessMount(t, t.Context(), h.rootDir, env2, []string{
		"mount", refStr,
		"-w", storeDir,
		"--policy", "never",
		"--upper", "named-u1",
		"--json",
	}, func() { _ = readyW2.Close() })

	readyJSON := readReadyJSON(t, readyR2, &inprocStderr2)
	writeForeignFile(t, filepath.Join(readyJSON.MountPoint, "inproc.txt"), "edit")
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
	close(sigs2)
	m2.cancel()
	if code := awaitExitCode(t, m2.doneCh, "named-u1 mount", &inprocStderr2); code != 0 {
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
	readyR3, readyW3, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer readyR3.Close()
	env3 := h.env
	env3.stdout = readyW3
	var inprocStderr3 syncBuffer
	env3.stderr = &inprocStderr3
	env3.sigCh = make(chan os.Signal, 1)
	m3 := startInProcessMount(t, t.Context(), h.rootDir, env3, []string{
		"mount", "--platform", "linux/amd64", localImgRef, extMnt, "-w", storeDir, "--id", "ext-1",
	}, func() { _ = readyW3.Close() })

	_ = readReadyLine(t, readyR3, &inprocStderr3)
	if code, _, _ := h.run("rm", "image", localImgRef, "-w", storeDir); code != 1 {
		t.Fatalf("rm image on live-mounted local image exit = %d, want 1", code)
	}
	if _, err := runSubprocess(t, "fusermount3", "-u", extMnt); err != nil {
		if _, err2 := runSubprocess(t, "fusermount", "-u", extMnt); err2 != nil {
			t.Fatalf("external fusermount -u failed: %v / %v", err, err2)
		}
	}
	if code := awaitExitCode(t, m3.doneCh, "external unmount", &inprocStderr3); code != 0 {
		t.Fatalf("external unmount exit = %d, want 0 (stderr=%s)", code, inprocStderr3.String())
	}

	// 3b. Idle signal unmount in-process triggers immediate unmount on first signal and exits 0.
	readyRIdle, readyWIdle, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer readyRIdle.Close()
	sigsIdle := make(chan os.Signal, 1)
	envIdle := h.env
	envIdle.stdout = readyWIdle
	var inprocStderrIdle syncBuffer
	envIdle.stderr = &inprocStderrIdle
	envIdle.sigCh = sigsIdle
	mIdle := startInProcessMount(t, t.Context(), h.rootDir, envIdle, []string{
		"mount", "--platform", "linux/amd64", localImgRef, extMnt, "-w", storeDir, "--id", "idle-sig-1",
	}, func() { _ = readyWIdle.Close() })
	_ = readReadyLine(t, readyRIdle, &inprocStderrIdle)
	sigsIdle <- syscall.SIGTERM
	if code := awaitExitCode(t, mIdle.doneCh, "idle signal unmount", &inprocStderrIdle); code != 0 {
		t.Fatalf("idle signal unmount exit = %d, want 0 (stderr=%s)", code, inprocStderrIdle.String())
	}

	// 4. In-process mount failure on missing image / incompatible platform returns exit 1 cleanly.
	failCtx, cancelFail := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancelFail()
	if code, _, _ := h.runCtx(failCtx, "mount", refStr, "--platform", "linux/s390x", "-w", storeDir); code != 1 {
		t.Fatalf("incompatible platform mount exit = %d, want 1", code)
	}

	// 5a. Non-busy broken stdout writer during readiness output (with sigCh == nil covering ambient signal hook)
	// unmounts cleanly and returns exit code 1 with zero leaked mount records.
	brokenMnt := filepath.Join(h.rootDir, "broken-mnt")
	if err := os.MkdirAll(brokenMnt, 0o755); err != nil {
		t.Fatal(err)
	}
	brokenCtx, cancelBroken := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancelBroken()
	brokenEnv := h.env
	brokenEnv.stdout = failingWriter{err: errStdoutClosed}
	var brokenStderr syncBuffer
	brokenEnv.stderr = &brokenStderr
	mBroken := startInProcessMount(t, brokenCtx, h.rootDir, brokenEnv, []string{
		"mount", refStr, brokenMnt, "-w", storeDir,
	}, nil)
	if code := awaitExitCode(t, mBroken.doneCh, "broken stdout mount", &brokenStderr); code != 1 {
		t.Fatalf("broken stdout mount exit = %d, want 1 (stderr=%s)", code, brokenStderr.String())
	}
	codeLs, outLs, _ := h.run("ls", "mounts", "-w", storeDir, "--json")
	if codeLs != 0 || strings.TrimSpace(outLs) != "[]" {
		t.Fatalf("broken stdout mount leaked mount record: %s", outLs)
	}

	// 5b. Busy broken stdout writer during readiness output enters the unified busy-retry loop,
	// emits the busy-unmount warning without returning early while still mounted, and unmounts
	// cleanly with exit code 1 and zero leaked mount records once the foreign file hold closes.
	brokenBusyMnt := filepath.Join(h.rootDir, "broken-busy-mnt")
	if err := os.MkdirAll(brokenBusyMnt, 0o755); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	busyWriter := &busyOnWriteFailer{
		exe:        exe,
		targetPath: filepath.Join(brokenBusyMnt, "hello.txt"),
		err:        errStdoutClosed,
	}
	brokenBusyCtx, cancelBrokenBusy := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancelBrokenBusy()
	brokenBusyEnv := h.env
	brokenBusyEnv.stdout = busyWriter
	var brokenBusyStderr syncBuffer
	brokenBusyEnv.stderr = &brokenBusyStderr
	brokenBusyEnv.sigCh = make(chan os.Signal, 1)
	mBrokenBusy := startInProcessMount(t, brokenBusyCtx, h.rootDir, brokenBusyEnv, []string{
		"mount", refStr, brokenBusyMnt, "-w", storeDir,
	}, nil)
	t.Cleanup(func() { _ = busyWriter.closeHold() })

	warned := brokenBusyStderr.waitContains(t, "(retrying until idle)", 10*time.Second)
	if !strings.Contains(warned, "ocifs: warning: unmount "+brokenBusyMnt+": ") {
		t.Fatalf("unexpected broken-stdout busy unmount warning: %q", warned)
	}
	busyWriter.checkHeld(t)
	select {
	case code := <-mBrokenBusy.doneCh:
		t.Fatalf("broken-stdout mount exited early (%d) while mountpoint was still busy", code)
	default:
	}

	if err := busyWriter.closeHold(); err != nil {
		t.Fatalf("close busy hold on broken-stdout mount: %v", err)
	}
	if code := awaitExitCode(t, mBrokenBusy.doneCh, "broken-busy stdout mount", &brokenBusyStderr); code != 1 {
		t.Fatalf("broken-busy stdout mount exit = %d, want 1 (stderr=%s)", code, brokenBusyStderr.String())
	}
	codeLsBusy, outLsBusy, _ := h.run("ls", "mounts", "-w", storeDir, "--json")
	if codeLsBusy != 0 || strings.TrimSpace(outLsBusy) != "[]" {
		t.Fatalf("broken-busy stdout mount leaked mount record: %s", outLsBusy)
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
	h := newLinuxHarness(t)
	h.env.transport = srv.Client().Transport
	work := filepath.Join(h.rootDir, "work-dead")

	createCrashStrandedDeadMount := func(mountID string) {
		mnt := filepath.Join(h.rootDir, "mnt-"+mountID)
		if err := os.MkdirAll(mnt, 0o755); err != nil {
			t.Fatal(err)
		}
		sm := startSubprocessMount(t, mnt, bin, "mount", refStr, mnt, "-w", work, "--id", mountID)
		_ = readReadyLine(t, sm.stdout, &sm.stderr)

		// Abruptly SIGKILL the serving process so DeregisterMount cannot run!
		if err := sm.cmd.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		_ = sm.awaitExit(t, "killed mount "+mountID)
		if err := scratchtest.ReapMounts(mnt); err != nil {
			t.Fatalf("reap dead mount %s: %v", mnt, err)
		}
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

	// Case B: Dead mount reclaimed and reported by `ocifs rm all --gc --json`!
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

	h := newLinuxHarness(t)
	h.env.transport = srv.Client().Transport
	storeDir := filepath.Join(h.rootDir, "busy-dir-store")

	for _, trigger := range []string{"sigint", "cancel"} {
		t.Run(trigger, func(t *testing.T) {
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

			m := startInProcessMount(t, t.Context(), h.rootDir, env, []string{
				"mount", refStr,
				"-w", storeDir,
				"--id", "busy-" + trigger,
			}, func() { _ = readyW.Close() })

			mnt := readReadyLine(t, readyR, &stderrBuf)

			// Hold an open directory descriptor inside the active FUSE mountpoint from a foreign process.
			openDir := startForeignHold(t, filepath.Join(mnt, "dir"))
			defer func() { _ = openDir.close() }()

			if trigger == "sigint" {
				sigs <- syscall.SIGINT
			} else {
				m.cancel()
			}

			warned := stderrBuf.waitContains(t, "(retrying until idle)", 10*time.Second)
			if !strings.Contains(warned, "ocifs: warning: unmount "+mnt+": ") {
				t.Fatalf("unexpected busy unmount warning: %q", warned)
			}

			// Mount continues serving both directory enumeration on the open fd and regular file reads while busy!
			names := openDir.readdirnames(t)
			if len(names) != 1 || names[0] != "inside.txt" {
				t.Fatalf("Readdirnames while busy = %v, want [inside.txt]", names)
			}
			if body := readForeignFile(t, filepath.Join(mnt, "dir", "inside.txt")); body != "still-serving" {
				t.Fatalf("ReadFile while busy = %q, want still-serving", body)
			}
			select {
			case code := <-m.doneCh:
				t.Fatalf("mount exited early (%d) while open directory fd was held", code)
			default:
			}

			// Closing the open directory fd lets the periodic retry ticker unmount cleanly without a 2nd signal.
			if err := openDir.close(); err != nil {
				t.Fatalf("close openDir: %v", err)
			}
			if code := awaitExitCode(t, m.doneCh, "busy-"+trigger+" mount", &stderrBuf); code != 0 {
				t.Fatalf("mount exit = %d, want 0 (stderr=%s)", code, stderrBuf.String())
			}

			codeLs, lsOut, _ := h.run("ls", "mounts", "-w", storeDir, "--json")
			if codeLs != 0 || strings.TrimSpace(lsOut) != "[]" {
				t.Fatalf("mount row not deregistered after auto-retry unmount: %s", lsOut)
			}
		})
	}
}
