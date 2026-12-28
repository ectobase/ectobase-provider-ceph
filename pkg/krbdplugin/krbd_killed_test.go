// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
)

// unstagerEnv makes the test binary a plugin that unstages, given its state
// directory, the attachment and the volume.
const unstagerEnv = "ECTOBASE_KRBD_UNSTAGER"

// waitingKernel says when it is about to unmap, and waits for a line.
type waitingKernel struct{ kernel }

func (k waitingKernel) Unmap(id int, busy func()) error {
	fmt.Println("unmaps")
	if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
		return err
	}
	return k.kernel.Unmap(id, busy)
}

// unstager also says when its Unstage has given up, and stays.
func unstager(of string) error {
	args := strings.Split(of, "|")
	if len(args) != 3 {
		return fmt.Errorf("%s=%s", unstagerEnv, of)
	}
	n, err := New(Options{StateDir: args[0], RunDir: runDir(args[0]), drainTimeout: 3 * time.Second, busyGrace: time.Second})
	if err != nil {
		return err
	}
	n.k = waitingKernel{n.k}
	_, err = n.Unstage(context.Background(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: args[1], VolumeId: args[2], Epoch: 1})
	if !errors.Is(err, errNoAnswer) && (err == nil || !strings.Contains(err.Error(), errNoAnswer.Error())) {
		return fmt.Errorf("Unstage: %w, want one that waits", err)
	}
	fmt.Println("waits")
	select {}
}

// TestKrbdKilledWhileItUnmaps: a plugin that is killed while the kernel waits for
// Ceph in its unmap. The next one says nothing while the kernel still has the
// client. Once the volume is released, its next attachment maps it, also if the kill
// ended the request that gives the image's lock back.
func TestKrbdKilledWhileItUnmaps(t *testing.T) {
	for _, knows := range []bool{false, true} {
		t.Run(fmt.Sprintf("its client knows that Ceph does not answer %v", knows), func(t *testing.T) {
			f, _, vr := newProvidedFixture(t)
			before := listed(t)
			if _, err := f.n.Stage(t.Context(), f.req); err != nil {
				t.Fatal(err)
			}
			clients := f.clients(t)
			self, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(self)
			cmd.Env = append(os.Environ(), unstagerEnv+"="+strings.Join([]string{f.dir, f.att(), f.vol}, "|"))
			cmd.Stderr = t.Output()
			in, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			lines := bufio.NewReader(out)
			says := func(want string) {
				t.Helper()
				if got, err := lines.ReadString('\n'); err != nil || got != want+"\n" {
					_ = cmd.Process.Kill()
					t.Fatalf("the plugin says %q, %v; want %s", got, err, want)
				}
			}
			says("unmaps")
			// udev reads the mapping once the dm device is off it. Such a read, waiting
			// for the paused OSDs, would hold the unmap up before it gives anything back.
			settleUdev(t)
			answer := pauseOSDs(t)
			if knows {
				// Else one of its last requests is the one that tells it, and Ceph may have
				// the lock back by then.
				tellThePause(t, f)
			}
			if _, err := in.Write([]byte("\n")); err != nil {
				t.Fatal(err)
			}
			says("waits")
			eventually(t, "the mapping is off the kernel's list", func() bool { ms, err := f.n.mappingsOf(f.att()); return err == nil && len(ms) == 0 })
			f.restart(t)
			f.unavailable(t, "while another plugin's unmap waits")

			if err := cmd.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			died := make(chan struct{})
			go func() { _ = cmd.Wait(); close(died) }()
			select {
			case <-died:
				t.Log("the killed plugin is gone, Ceph still silent")
			case <-time.After(5 * time.Second):
				for _, s := range stacks(cmd.Process.Pid) {
					t.Logf("a thread of the killed plugin: %s", s)
				}
				f.unavailable(t, "while the killed plugin's unmap waits")
			}
			answer()
			<-died
			if owners := lockOwners(t, f.vol); knows && len(owners) == 0 {
				t.Fatal("the kernel gave the image's lock back: the test shows nothing")
			} else {
				t.Logf("the image's lock is owned by %v", owners)
			}
			f.says(t, flushed, true, clients, "after the plugin was killed")
			f.gone(t)
			signed, err := f.unstage(t)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := vr.Unpublish(t.Context(), eritest.Unpublish(f.vol, 11, signed)); err != nil {
				t.Fatal(err)
			}

			next := *f
			next.req = &volumepluginv1alpha1.StageRequest{AttachmentId: eritest.Attachment(f.vol, 12), VolumeId: f.vol, Epoch: 12, Mode: active, Host: eritest.Incarnation("h")}
			pub, err := eritest.PublishBound(t.Context(), vr, eritest.Publish(f.vol, 12, active), "h", eritest.HostAddr(t, cephtest.Shared(t).MonHost))
			if err != nil {
				t.Fatal(err)
			}
			next.req.Connection = pub.GetConnection()
			resp, err := next.n.Stage(t.Context(), next.req)
			if err != nil {
				t.Fatalf("Stage of the volume's next attachment: %v", err)
			}
			next.dev = device(t, resp)
			writeDirect(t, next.dev, 0)
			// Its unmap tells the watchers, and waits for the killed one's until that
			// times out.
			eventually(t, "the next attachment is unstaged", func() bool { _, err := next.unstage(t); return err == nil })
			if again := listed(t); !maps.Equal(again, before) {
				t.Errorf("the blocklist is %v, was %v", again, before)
			}
		})
	}
}

// settleUdev waits until udev has looked at every device.
func settleUdev(t *testing.T) {
	t.Helper()
	udevadm(t, "settle")
}

// udevadm runs udevadm with args, and returns what it says.
func udevadm(t *testing.T, args ...string) string {
	t.Helper()
	return byUdev(t, "", "udevadm", args...)
}

// byUdev runs a command, with in as its input, where udev is, and returns what it says.
// A container (nix/vmtest) has no udev: the one of the machine around it looks at the
// devices.
func byUdev(t *testing.T, in, name string, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 2*time.Minute) // A cleanup calls it too.
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	const machine = "/run/host/proc/1/ns/mnt"
	if _, err := os.Stat(machine); err == nil {
		cmd = exec.CommandContext(ctx, "nsenter", append([]string{"--mount=" + machine, name}, args...)...)
		cmd.Env = append(os.Environ(), "PATH="+os.Getenv("PATH")+":/usr/bin:/bin")
	}
	cmd.Stdin = strings.NewReader(in)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %v: %s", cmd, err, out)
	}
	return string(out)
}

// tellThePause is knowsThePause for a mapping that is unmapped next: it leaves no
// request behind that holds the mapping.
func tellThePause(t *testing.T, f *krbdFixture) {
	t.Helper()
	m := oneMapping(t, f.n, f.att())
	ask := exec.Command("sh", "-c", fmt.Sprintf("echo 1 > /sys/bus/rbd/devices/%d/refresh", m.ID))
	if err := ask.Start(); err != nil {
		t.Fatal(err)
	}
	waitPaused(t, m.ClientID)
	_ = ask.Process.Kill()
	_ = ask.Wait()
}

// stacks are the kernel stacks of the threads of process pid.
func stacks(pid int) (out []string) {
	files, _ := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/stack", pid))
	for _, f := range files {
		if b, err := os.ReadFile(f); err == nil && len(b) > 0 {
			out = append(out, string(b))
		}
	}
	return out
}
