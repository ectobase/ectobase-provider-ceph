// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ectobase/ectobase-provider-ceph/internal/pinned"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// The files of one staging, in <state>/att/<attachment>/.
const (
	// stagingsDir, in the state directory, holds one directory per
	// staging, apart from the node's own files: an attachment id can be
	// any valid id, "node.json" too.
	stagingsDir = "att"
	confFile    = "ceph.conf"
	keyringFile = "keyring"
	socketFile  = "vhost.sock"
	pidFile     = "qsd.pid"
	logFile     = "qsd.log"
	// maxSocketPath is the longest unix socket path: sun_path holds 108
	// bytes with the NUL (Decision 6).
	maxSocketPath = 107
)

// daemon is one qemu-storage-daemon.
type daemon struct {
	pid int
	dir string
	// exe is exeName of the daemon binary, for an adopted daemon.
	exe string
	// exited is closed when a daemon this process started has exited; nil
	// for an adopted one, which is not this process's child.
	exited chan struct{}
}

// writeFiles creates the staging's directory dir, of o's directory mode,
// and writes its ceph.conf and keyring, mode 0600.
func writeFiles(o *Options, dir, attachmentID string, c rbdconn.Connection) error {
	return writeFilesAs(o, dir, "", attachmentID, c)
}

// writeFilesAs is writeFiles with prefix before the files' names (a
// probe's: probePrefix).
func writeFilesAs(o *Options, dir, prefix, attachmentID string, c rbdconn.Connection) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := o.share(dir, o.dirMode()); err != nil {
		return err
	}
	keyring := fmt.Sprintf("[client.%s]\n\tkey = %s\n", rbdconn.User(attachmentID), c.Key)
	// The attachment's key may not blocklist (rbdconn.Caps): librbd breaks
	// a dead owner's exclusive lock without blocklisting it, and the
	// provider's Fence blocklists a fenced one.
	conf := fmt.Sprintf("[global]\nfsid = %s\nmon_host = %s\nauth_client_required = cephx\nkeyring = %s\nrbd_blocklist_on_break_lock = false\n",
		c.FSID, c.MonHost, filepath.Join(dir, prefix+keyringFile))
	if err := writeFileAtomic(filepath.Join(dir, prefix+keyringFile), []byte(keyring), 0o600); err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(dir, prefix+confFile), []byte(conf), 0o600)
}

// daemonArgs are qemu-storage-daemon's arguments for a staging (spec §4).
func daemonArgs(dir, attachmentID string, c rbdconn.Connection) []string {
	return daemonArgsAt(filepath.Join(dir, confFile), filepath.Join(dir, socketFile), attachmentID, c)
}

// daemonArgsAt is daemonArgs with the conf and the socket at the paths
// given.
func daemonArgsAt(conf, sock, attachmentID string, c rbdconn.Connection) []string {
	blockdev := strings.Join([]string{
		"driver=rbd",
		"node-name=disk",
		"pool=" + qemuOpt(c.Pool),
		"namespace=" + qemuOpt(c.Namespace),
		"image=" + qemuOpt(c.Image),
		"user=" + qemuOpt(rbdconn.User(attachmentID)),
		"conf=" + qemuOpt(conf),
		"cache.direct=on",
	}, ",")
	export := strings.Join([]string{
		"type=vhost-user-blk",
		"id=export0",
		"node-name=disk",
		"addr.type=unix",
		"addr.path=" + qemuOpt(sock),
		"writable=on",
	}, ",")
	return []string{"--blockdev", blockdev, "--export", export}
}

// qemuOpt escapes a qemu option value: a comma is doubled.
func qemuOpt(v string) string { return strings.ReplaceAll(v, ",", ",,") }

// startDaemon starts bin with args for the staging in dir, in its own
// process group with PATH as its only environment (Decision 5), records its
// pid, and waits until it serves dir's socket, which share, if set, then
// gives its mode and group.
func startDaemon(ctx context.Context, bin, dir string, args []string, timeout time.Duration, share func(sock string) error) (*daemon, error) {
	sock := filepath.Join(dir, socketFile)
	if err := os.Remove(sock); err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	logf, err := os.OpenFile(filepath.Join(dir, logFile), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	// Not CommandContext: the daemon outlives the request.
	cmd := exec.Command(bin, args...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	cmd.Stdout, cmd.Stderr = logf, logf
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	err = cmd.Start()
	_ = logf.Close()
	if err != nil {
		return nil, fmt.Errorf("starting %s: %w", bin, err)
	}
	d := &daemon{pid: cmd.Process.Pid, dir: dir, exited: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(d.exited) }()
	if err := writeFileAtomic(filepath.Join(dir, pidFile), []byte(strconv.Itoa(d.pid)+"\n"), 0o600); err != nil {
		_ = d.stop(time.Second)
		return nil, err
	}
	if err := d.waitSocket(ctx, timeout); err != nil {
		_ = d.stop(time.Second)
		return nil, err
	}
	if share != nil {
		if err := share(sock); err != nil {
			_ = d.stop(time.Second)
			return nil, fmt.Errorf("sharing %s: %w", sock, err)
		}
	}
	return d, nil
}

func (d *daemon) waitSocket(ctx context.Context, timeout time.Duration) error {
	sock := filepath.Join(d.dir, socketFile)
	deadline := time.Now().Add(timeout)
	for {
		if fi, err := os.Stat(sock); err == nil && fi.Mode()&fs.ModeSocket != 0 {
			return nil
		}
		if !d.alive() {
			return fmt.Errorf("qemu-storage-daemon exited: %s", logTail(d.dir))
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("qemu-storage-daemon did not serve %s within %v: %s", sock, timeout, logTail(d.dir))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// logTail is the end of a staging's daemon log, for errors.
func logTail(dir string) string {
	b, _ := os.ReadFile(filepath.Join(dir, logFile))
	b = bytes.TrimSpace(b)
	if len(b) > 2048 {
		b = b[len(b)-2048:]
	}
	return string(b)
}

// alive reports whether the daemon runs.
func (d *daemon) alive() bool {
	if d.exited != nil {
		select {
		case <-d.exited:
			return false
		default:
			return true
		}
	}
	return processMatches(d.pid, filepath.Join(d.dir, socketFile), d.exe)
}

// exeName is the executable name processMatches checks for the daemon
// binary bin: the base name of the file it resolves to. Only the base name
// is compared: an upgrade replaces the binary (a new Nix store path, or a
// deleted file), and the daemons started before it must still be adopted.
func exeName(bin string) string {
	if p, err := exec.LookPath(bin); err == nil {
		bin = p
	}
	if p, err := filepath.EvalSymlinks(bin); err == nil {
		bin = p
	}
	return filepath.Base(bin)
}

// processMatches reports whether pid is alive and is the daemon serving
// sock: its command line names the socket and its executable is named exe.
// A reused pid, a zombie (empty command line), or another program naming
// the socket (a shell, a grep) does not match.
func processMatches(pid int, sock, exe string) bool {
	if pid <= 0 || syscall.Kill(pid, 0) != nil {
		return false
	}
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil || !bytes.Contains(b, []byte("addr.path="+qemuOpt(sock))) {
		return false
	}
	target, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil {
		return false
	}
	return filepath.Base(strings.TrimSuffix(target, " (deleted)")) == exe
}

// killWait is how long stop waits for the daemon to exit after SIGKILL;
// killMargin the least it waits, even past the caller's deadline: a
// SIGKILLed process takes a moment to be reaped.
const (
	killWait   = 5 * time.Second
	killMargin = 500 * time.Millisecond
)

// stop sends SIGTERM to the daemon's process group, and SIGKILL when it
// has not exited after timeout.
func (d *daemon) stop(timeout time.Duration) error {
	return d.stopCtx(context.Background(), timeout)
}

// stopCtx is stop within ctx's deadline: SIGKILL follows SIGTERM after
// timeout or half the time left, whichever is shorter, so a caller with a
// deadline (an Unstage, a cleanup) gets its answer in time.
func (d *daemon) stopCtx(ctx context.Context, timeout time.Duration) error {
	if !d.alive() {
		return nil
	}
	kill := killWait
	if dl, ok := ctx.Deadline(); ok {
		left := time.Until(dl)
		timeout = max(0, min(timeout, left/2))
		kill = max(killMargin, min(kill, left/2))
	}
	_ = syscall.Kill(-d.pid, syscall.SIGTERM)
	if d.waitGone(timeout) {
		return nil
	}
	_ = syscall.Kill(-d.pid, syscall.SIGKILL)
	if d.waitGone(kill) {
		return nil
	}
	return fmt.Errorf("qemu-storage-daemon %d did not exit", d.pid)
}

func (d *daemon) waitGone(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for d.alive() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(20 * time.Millisecond)
	}
	return true
}

// adopt returns the running daemon of the staging in dir, from its
// pidfile; exe is exeName of the daemon binary.
func adopt(dir, exe string) (*daemon, bool) {
	b, err := os.ReadFile(filepath.Join(dir, pidFile))
	if err != nil {
		return nil, false
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || !processMatches(pid, filepath.Join(dir, socketFile), exe) {
		return nil, false
	}
	return &daemon{pid: pid, dir: dir, exe: exe}, true
}

// findDaemon returns the running daemon of the staging in dir: from its
// pidfile, or else by scanning /proc for the daemon serving its socket. An
// agent that crashed between starting a daemon and writing its pidfile left
// one only the scan finds.
func findDaemon(dir, exe string) (*daemon, bool) {
	if d, ok := adopt(dir, exe); ok {
		return d, true
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, false
	}
	sock := filepath.Join(dir, socketFile)
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err == nil && processMatches(pid, sock, exe) {
			return &daemon{pid: pid, dir: dir, exe: exe}, true
		}
	}
	return nil, false
}

// A probe's files, in its staging's directory: probePrefix before the
// conf, keyring and log names, and a socket of its own, as long as the
// staging's.
const (
	probePrefix = "probe."
	probeSocket = "probe.sock"
)

// probe checks that c's key opens the volume before a running daemon is
// replaced by one with it: it starts a qemu-storage-daemon with the key on
// a socket of its own, waits until it serves (it opened the image), and
// stops it. The probe dies with the node (Pdeathsig, from a pinned
// thread). Its error never contains the key.
func probe(ctx context.Context, o *Options, dir, attachmentID string, c rbdconn.Connection, timeout time.Duration) error {
	defer func() {
		for _, f := range []string{keyringFile, confFile, logFile} {
			_ = os.Remove(filepath.Join(dir, probePrefix+f))
		}
		_ = os.Remove(filepath.Join(dir, probeSocket))
	}()
	if err := writeFilesAs(o, dir, probePrefix, attachmentID, c); err != nil {
		return err
	}
	sock := filepath.Join(dir, probeSocket)
	if err := os.Remove(sock); err != nil && !os.IsNotExist(err) {
		return err
	}
	logPath := filepath.Join(dir, probePrefix+logFile)
	logf, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	cmd := exec.Command(o.QemuStorageDaemon, daemonArgsAt(filepath.Join(dir, probePrefix+confFile), sock, attachmentID, c)...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	cmd.Stdout, cmd.Stderr = logf, logf
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	wait, err := pinned.Start(cmd)
	_ = logf.Close()
	if err != nil {
		return fmt.Errorf("starting the probe: %w", err)
	}
	exited := make(chan struct{})
	go func() { _ = wait(); close(exited) }()
	// SIGTERM: the probe closes the image, and its watch and lock go with
	// it; a killed one's would hold the image for the watch's timeout.
	defer func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-exited:
		case <-time.After(killWait):
			_ = cmd.Process.Kill()
			<-exited
		}
	}()
	tail := func() string {
		b, _ := os.ReadFile(logPath)
		b = bytes.TrimSpace(b)
		if len(b) > 2048 {
			b = b[len(b)-2048:]
		}
		return string(b)
	}
	deadline := time.Now().Add(timeout)
	for {
		if fi, err := os.Stat(sock); err == nil && fi.Mode()&fs.ModeSocket != 0 {
			return nil
		}
		select {
		case <-exited:
			return fmt.Errorf("the key does not open the volume: %s", tail())
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the probe did not open the volume within %v: %s", timeout, tail())
		}
	}
}
