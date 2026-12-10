// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"
)

// qemuImgHelperEnv makes the test binary a stand-in provider: it starts
// a qemu-img (the script the variable names) as the Runtime does, then
// waits to be killed.
const qemuImgHelperEnv = "ECTOBASE_TEST_QEMU_IMG_HELPER"

func qemuImgHelperMain(script string) {
	cmd := qemuImgCmd(context.Background(), "prlimit", script, time.Minute, 1<<30, "info")
	if err := cmd.Start(); err != nil {
		os.Exit(2)
	}
	select {}
}

// TestQemuImgDiesWithTheProvider: a provider killed with qemu-img running
// (SIGKILL, a crash) takes it along, instead of leaving an orphan that
// keeps parsing an untrusted image and holding the volume's image open.
func TestQemuImgDiesWithTheProvider(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "pid")
	script := filepath.Join(dir, "qemu-img")
	body := "#!/bin/sh\necho $$ > " + pidFile + ".tmp && mv " + pidFile + ".tmp " + pidFile + "\nexec sleep 600\n"
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	helper := exec.Command(os.Args[0], "-test.run=^$")
	helper.Env = append(os.Environ(), qemuImgHelperEnv+"="+script)
	if err := helper.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = helper.Process.Kill(); _ = helper.Wait() })
	var pid int
	deadline := time.Now().Add(10 * time.Second)
	for {
		if b, err := os.ReadFile(pidFile); err == nil {
			if pid, err = strconv.Atoi(string(bytes.TrimSpace(b))); err == nil {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("the stand-in qemu-img never started")
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	if err := helper.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = helper.Wait()
	deadline = time.Now().Add(5 * time.Second)
	for syscall.Kill(pid, 0) == nil {
		if b, _ := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat"); bytes.Contains(b, []byte(") Z ")) {
			break // a zombie, waiting for init to reap it
		}
		if time.Now().After(deadline) {
			t.Fatalf("qemu-img (pid %d) outlived the provider", pid)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
