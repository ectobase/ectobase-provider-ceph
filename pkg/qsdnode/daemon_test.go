// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// shortDir returns a fresh directory under /tmp, short enough for unix
// socket paths (Decision 6).
func shortDir(t testing.TB) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "qsd-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// fileArgs exports a raw file read-only, the way daemonArgs exports an RBD
// image.
func fileArgs(dir, img string) []string {
	return []string{
		"--blockdev", "driver=file,node-name=disk,filename=" + qemuOpt(img) + ",read-only=on",
		"--export", "type=vhost-user-blk,id=export0,node-name=disk,addr.type=unix,addr.path=" + qemuOpt(filepath.Join(dir, socketFile)) + ",writable=off",
	}
}

func newFileStaging(t *testing.T) (dir string, args []string) {
	t.Helper()
	root := shortDir(t)
	dir = filepath.Join(root, "att-1")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	img := filepath.Join(root, "disk.raw")
	if err := os.WriteFile(img, make([]byte, 1<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir, fileArgs(dir, img)
}

func TestDaemonLifecycle(t *testing.T) {
	dir, args := newFileStaging(t)
	d, err := startDaemon(context.Background(), "qemu-storage-daemon", dir, args, 10*time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.stop(time.Second) })
	if !d.alive() {
		t.Fatal("the started daemon is not alive")
	}
	b, err := os.ReadFile(filepath.Join(dir, pidFile))
	if err != nil || strings.TrimSpace(string(b)) != strconv.Itoa(d.pid) {
		t.Fatalf("pidfile %q (%v), want %d", b, err, d.pid)
	}
	if pgid, err := syscall.Getpgid(d.pid); err != nil || pgid != d.pid {
		t.Fatalf("the daemon's process group is %d (%v), want its own (%d)", pgid, err, d.pid)
	}
	if fi, err := os.Stat(filepath.Join(dir, socketFile)); err != nil || fi.Mode()&os.ModeSocket == 0 {
		t.Fatalf("no socket: %v", err)
	}
	// PATH is the daemon's only environment (Decision 5).
	env, err := os.ReadFile("/proc/" + strconv.Itoa(d.pid) + "/environ")
	if want := "PATH=" + os.Getenv("PATH") + "\x00"; err != nil || string(env) != want {
		t.Fatalf("the daemon's environment is %q (%v), want %q", env, err, want)
	}

	adopted, ok := adopt(dir, qsdExe)
	if !ok || adopted.pid != d.pid || !adopted.alive() {
		t.Fatalf("adopt = %+v, %v; want the running daemon", adopted, ok)
	}
	if err := d.stop(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if d.alive() || adopted.alive() {
		t.Fatal("the stopped daemon is alive")
	}
	if _, ok := adopt(dir, qsdExe); ok {
		t.Fatal("adopt found a stopped daemon")
	}
}

func TestStartDaemonFailure(t *testing.T) {
	dir, _ := newFileStaging(t)
	args := fileArgs(dir, filepath.Join(dir, "missing.raw"))
	// A daemon that exits is noticed at once, long before the timeout.
	start := time.Now()
	d, err := startDaemon(context.Background(), "qemu-storage-daemon", dir, args, time.Minute, nil)
	if err == nil {
		_ = d.stop(time.Second)
		t.Fatal("a daemon for a missing file started")
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Fatalf("a daemon that exited took %v to be noticed", took)
	}
	if !strings.Contains(err.Error(), "missing.raw") {
		t.Fatalf("the error does not carry the daemon's log: %v", err)
	}
}

func TestAdoptChecksTheCommandLine(t *testing.T) {
	dir, _ := newFileStaging(t)
	// A live pid that is not the staging's daemon: this test process.
	if err := os.WriteFile(filepath.Join(dir, pidFile), []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, ok := adopt(dir, qsdExe); ok {
		t.Fatal("adopt took a reused pid for the daemon")
	}
}

func TestStopEscalatesToSIGKILL(t *testing.T) {
	// A process that ignores SIGTERM, in its own group like a daemon.
	cmd := exec.Command("sh", "-c", `trap "" TERM; exec sleep 600`)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) })
	d := &daemon{pid: cmd.Process.Pid, dir: t.TempDir(), exited: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(d.exited) }()
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	if err := d.stop(300 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if d.alive() {
		t.Fatal("the process survived stop")
	}
	if time.Since(start) < 300*time.Millisecond {
		t.Fatal("stop did not wait for SIGTERM first")
	}
}

// helperEnv makes the test binary a stand-in agent (see TestMain): it starts
// the daemon of the staging in the directory the variable names, and dies.
const helperEnv = "QSDNODE_TEST_START_DAEMON"

// helperMain is the stand-in agent: it starts the daemon of the staging in
// dir, exporting dir/../disk.raw, and is SIGKILLed, as a crashed agent.
func helperMain(dir string) {
	args := fileArgs(dir, filepath.Join(filepath.Dir(dir), "disk.raw"))
	if _, err := startDaemon(context.Background(), "qemu-storage-daemon", dir, args, 10*time.Second, nil); err != nil {
		_, _ = os.Stderr.WriteString(err.Error() + "\n")
		os.Exit(1)
	}
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
}

func TestDaemonOutlivesItsAgent(t *testing.T) {
	dir, _ := newFileStaging(t)
	agent := exec.Command(os.Args[0], "-test.run=^$")
	agent.Env = append(os.Environ(), helperEnv+"="+dir)
	out, err := agent.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("the stand-in agent ended with %v, want SIGKILL: %s", err, out)
	}
	d, ok := adopt(dir, qsdExe)
	if !ok || !d.alive() {
		t.Fatal("the daemon did not survive its agent")
	}
	if err := d.stop(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if d.alive() {
		t.Fatal("the adopted daemon survived stop")
	}
}

func TestStopFitsTheDeadline(t *testing.T) {
	cmd := exec.Command("sh", "-c", `trap "" TERM; exec sleep 600`)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) })
	d := &daemon{pid: cmd.Process.Pid, dir: t.TempDir(), exited: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(d.exited) }()
	time.Sleep(100 * time.Millisecond)
	// A caller's deadline far shorter than the stop timeout: SIGKILL comes
	// in time for the caller.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	if err := d.stopCtx(ctx, time.Minute); err != nil {
		t.Fatal(err)
	}
	if d.alive() {
		t.Fatal("the process survived stop")
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("stop took %v, past the caller's 1s deadline", took)
	}
}

// qsdExe is the executable name adoption checks in these tests.
const qsdExe = "qemu-storage-daemon"

// TestFindDaemonWithoutPidfile: an agent that crashed between starting the
// daemon and writing its pidfile left a daemon that only its command line
// names; it is found by its socket.
func TestFindDaemonWithoutPidfile(t *testing.T) {
	dir, args := newFileStaging(t)
	d, err := startDaemon(context.Background(), qsdExe, dir, args, 10*time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.stop(time.Second) })
	if err := os.Remove(filepath.Join(dir, pidFile)); err != nil {
		t.Fatal(err)
	}
	if _, ok := adopt(dir, qsdExe); ok {
		t.Fatal("adopt found a daemon without a pidfile")
	}
	found, ok := findDaemon(dir, qsdExe)
	if !ok || found.pid != d.pid {
		t.Fatalf("findDaemon = %+v, %v; want pid %d", found, ok, d.pid)
	}
	if err := found.stop(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if _, ok := findDaemon(dir, qsdExe); ok {
		t.Fatal("findDaemon found a stopped daemon")
	}
}

// TestAdoptChecksTheExecutable: a live process whose command line names
// the staging's socket but that is not qemu-storage-daemon is no daemon.
func TestAdoptChecksTheExecutable(t *testing.T) {
	dir, _ := newFileStaging(t)
	sock := filepath.Join(dir, socketFile)
	impostor := exec.Command("sh", "-c", "sleep 600; :", "sh", "addr.path="+sock)
	impostor.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := impostor.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(-impostor.Process.Pid, syscall.SIGKILL); _ = impostor.Wait() })
	if err := os.WriteFile(filepath.Join(dir, pidFile), []byte(strconv.Itoa(impostor.Process.Pid)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if _, ok := adopt(dir, qsdExe); ok {
		t.Fatal("adopt took a shell naming the socket for the daemon")
	}
	if d, ok := findDaemon(dir, qsdExe); ok {
		t.Fatalf("findDaemon took pid %d, a shell naming the socket, for the daemon", d.pid)
	}
}

// TestStopWithAnExpiredDeadline: a caller whose deadline has passed still
// gets its daemon killed, and stop waits a small margin for it to go.
func TestStopWithAnExpiredDeadline(t *testing.T) {
	cmd := exec.Command("sh", "-c", `trap "" TERM; exec sleep 600`)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) })
	d := &daemon{pid: cmd.Process.Pid, dir: t.TempDir(), exited: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(d.exited) }()
	time.Sleep(100 * time.Millisecond)
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if err := d.stopCtx(ctx, time.Minute); err != nil {
		t.Fatalf("stop with an expired deadline: %v", err)
	}
	if d.alive() {
		t.Fatal("the process survived stop")
	}
}

// startGroup starts script in its own process group, as a daemon, and
// returns it with the pid its child wrote to the file "child".
func startGroup(t *testing.T, script string) (*daemon, int) {
	t.Helper()
	dir := t.TempDir()
	cmd := exec.Command("sh", "-c", script)
	cmd.Dir = dir
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) })
	d := &daemon{pid: cmd.Process.Pid, dir: dir, exited: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(d.exited) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		b, err := os.ReadFile(filepath.Join(dir, "child"))
		if pid, perr := strconv.Atoi(strings.TrimSpace(string(b))); err == nil && perr == nil {
			t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
			return d, pid
		}
		if time.Now().After(deadline) {
			t.Fatal("the script's child did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// gone reports whether pid has exited (a zombie counts), within a moment.
func gone(pid int) bool {
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil || bytes.Contains(st, []byte(") Z ")) {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

// TestStopSignalsTheProcessGroup: SIGTERM and SIGKILL go to the daemon's
// whole process group, its children too.
func TestStopSignalsTheProcessGroup(t *testing.T) {
	t.Run("SIGTERM", func(t *testing.T) {
		// The leader ignores SIGTERM and waits for its child, which
		// does not: SIGTERM to the group ends both, without SIGKILL.
		d, child := startGroup(t, `sleep 600 & echo $! > child; trap "" TERM; wait; exit 0`)
		start := time.Now()
		if err := d.stop(30 * time.Second); err != nil {
			t.Fatal(err)
		}
		if took := time.Since(start); took > 5*time.Second {
			t.Fatalf("stop took %v: SIGTERM did not reach the child", took)
		}
		if !gone(child) {
			t.Fatal("the child survived")
		}
	})
	t.Run("SIGKILL", func(t *testing.T) {
		// Leader and child ignore SIGTERM: SIGKILL to the group ends both.
		d, child := startGroup(t, `trap "" TERM; sleep 600 & echo $! > child; wait`)
		if err := d.stop(300 * time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if !gone(child) {
			t.Fatal("the child survived SIGKILL")
		}
	})
}
