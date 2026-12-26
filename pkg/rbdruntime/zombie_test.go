// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// TestFenceCutsOffALostHostsZombie is the re-review's zombie: a client of
// a lost host read its volume, then froze (SIGSTOP: a partition). Its
// monitor session timed out and its watch expired, so nothing at the cluster
// names it any more, but its tickets still work. After the recovery (a Publish at
// a higher epoch, the new holder writing) it thaws and writes. The zombie, a
// qemu-io, reaches the cluster from an address of its own (testdata/bindaddr.c),
// as a client of another host would.
//
// The Fence names neither the client nor the host's address. It cuts off
// whoever has the credential's address, also a client that nobody ever saw.
func TestFenceCutsOffALostHostsZombie(t *testing.T) {
	preload := buildBindShim(t)
	// Sessions of clients that send nothing for 20 s close: every live
	// client pings its monitor each 10 s (mon_client_ping_interval).
	setConfig(t, "mon", "mon_session_timeout", "20")
	for name, seen := range map[string]bool{"that nobody ever saw": false, "that a repeated AuthorizeHost saw": true} {
		t.Run("a zombie "+name, func(t *testing.T) {
			t.Parallel()
			ip := map[bool]string{false: "127.0.0.3", true: "127.0.0.4"}[seen]
			if err := zombie(t, preload, ip, seen); err == nil {
				t.Fatal("the zombie wrote after the recovery")
			} else {
				t.Logf("the zombie's write: %v", err)
			}
		})
	}
}

// zombie runs the scenario with the zombie on ip, and returns nil if its write after
// the recovery landed. seen: AuthorizeHost is repeated while it is connected, as core
// does at every resync. Else nobody reads the monitors' sessions in that time.
func zombie(t *testing.T, preload, ip string, seen bool) error {
	c := cephtest.Shared(t)
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	att := attachmentOf(id, 11)
	bound := holderAt(t, rt, publishReq(id, 11, active), ip)
	key := authorize(t, rt, bound)
	address := addressOf(t, key).String()
	entity := "client." + rbdconn.User(att, 1)

	dir := t.TempDir()
	keyring, conf := filepath.Join(dir, "keyring"), filepath.Join(dir, "ceph.conf")
	if err := os.WriteFile(keyring, fmt.Appendf(nil, "[%s]\n\tkey = %s\n", entity, secretOf(key)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(conf, fmt.Appendf(nil, "[global]\nfsid = %s\nmon_host = %s\nkeyring = %s\n", c.FSID, c.MonHost, keyring), 0o600); err != nil {
		t.Fatal(err)
	}
	src := fmt.Sprintf(`json:{"driver":"raw","file":{"driver":"rbd","pool":%q,"namespace":%q,"image":%q,"user":%q,"conf":%q}}`,
		c.Pool, id, ImageName, rbdconn.User(att, 1), conf)
	z := startQemuIO(t, src, bindEnv(t, preload, address, ip)...)
	if out := z.do(t, "read -P 0 0 4k", "read 4096/4096", "failed"); !strings.Contains(out, "read 4096/4096") {
		t.Fatalf("the zombie's first read: %s", out)
	}
	// It states its credential's address.
	ss, err := rt.cluster.sessions()
	if err != nil {
		t.Fatal(err)
	}
	if i := slices.IndexFunc(ss, func(s monSession) bool { return s.Entity == entity }); i < 0 || len(ss[i].Addrs) == 0 || !strings.HasPrefix(ss[i].Addrs[0], address+":") {
		t.Fatalf("the zombie's monitor session is not from %s: %v", address, ss)
	}

	if seen {
		rt.sessionCache.forget()
		if again, err := rt.AuthorizeHost(t.Context(), bound); err != nil || string(again.GetCredential()) != key {
			t.Fatalf("a repeated AuthorizeHost beside the running client: %v, want the same credential", err)
		}
	}

	// The partition: its session and its watch go.
	z.signal(t, syscall.SIGSTOP)
	ioctx, err := rt.cluster.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		ss, err := rt.cluster.sessions()
		if err != nil {
			t.Fatal(err)
		}
		ws, err := rt.cluster.watchers(ioctx.IOContext)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(ss, func(s monSession) bool { return s.Entity == entity }) && len(ws) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the frozen zombie kept its session or its watch for 2 min (watchers %v)", ws)
		}
		time.Sleep(time.Second)
	}

	// The recovery: a newer binding or attachment gets nothing without the word
	// of the frozen host.
	next := proto.CloneOf(bound)
	next.Host, next.Addresses, next.BindingRevision = &corev1alpha1.HostIncarnation{Name: "host-b", Uid: "host-b-uid", Generation: "gen-b"}, []string{testHostAddr}, 2
	_, err = rt.AuthorizeHost(t.Context(), next)
	expectReason(t, err, eristatus.ReasonReleaseRequired, "a newer binding beside a frozen host")
	if rec, _ := recordOf(t, rt, id); (len(rec.Attachments[att].Clients) > 0) != seen {
		t.Fatalf("on record are the clients %v; seen %v", rec.Attachments[att].Clients, seen)
	}
	fence(t, rt, id, "HostLost")
	_, nkey := publishKey(t, rt, id, 12)
	img, err := openAs(t, nkey, id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = img.Close() })
	holder := bytes.Repeat([]byte{0x11}, 4096)
	if _, err := img.WriteAt(holder, 0); err != nil {
		t.Fatalf("the new holder's write: %v", err)
	}

	// The zombie thaws and writes.
	z.signal(t, syscall.SIGCONT)
	out := z.do(t, "write -P 0x66 0 4k", "wrote 4096/4096", "failed")
	data := readImage(t, id, 4096)
	switch {
	case strings.Contains(out, "wrote 4096/4096") && bytes.Equal(data, bytes.Repeat([]byte{0x66}, 4096)):
		return nil
	case strings.Contains(out, "wrote 4096/4096"):
		t.Fatalf("the zombie reports its write, but the image does not hold it")
	case !strings.Contains(out, "task.ret -108 "): // ESHUTDOWN: it is blocked.
		t.Fatalf("the zombie's write failed, and not as that of a blocked client: %s", strings.TrimSpace(out))
	case !bytes.Equal(data, holder):
		t.Fatalf("the zombie's write failed (%s), but the new holder's data is gone", strings.TrimSpace(out))
	}
	return fmt.Errorf("%s", strings.TrimSpace(out))
}

// bindEnv is the environment of a client that states client as its address, and
// comes from host.
func bindEnv(t *testing.T, preload, client, host string) []string {
	t.Helper()
	mon := cephtest.Shared(t).MonHost // [v2:127.0.0.1:<port>]
	port := strings.Trim(mon[strings.LastIndex(mon, ":")+1:], "]/0 ")
	return []string{"PATH=" + os.Getenv("PATH"), "LD_PRELOAD=" + preload, "ECTOBASE_TEST_MON_PORT=" + port,
		"ECTOBASE_TEST_CLIENT_ADDR=" + client, "ECTOBASE_TEST_BIND_ADDR=" + host}
}

// buildBindShim compiles testdata/bindaddr.c into an LD_PRELOAD library.
func buildBindShim(t *testing.T) string {
	t.Helper()
	cc := os.Getenv("CC")
	if cc == "" {
		cc = "cc"
	}
	src, err := filepath.Abs("testdata/bindaddr.c")
	if err != nil {
		t.Fatal(err)
	}
	so := filepath.Join(t.TempDir(), "bindaddr.so")
	if out, err := exec.Command(cc, "-shared", "-fPIC", "-o", so, src, "-ldl").CombinedOutput(); err != nil {
		t.Fatalf("building the bind shim: %v: %s", err, out)
	}
	return so
}

// setConfig sets option name of who (mon, osd, osd.0, ...) to value until
// the test ends.
func setConfig(t *testing.T, who, name, value string) {
	t.Helper()
	conn := cephtest.Shared(t).Admin(t)
	run := func(cmd map[string]any) {
		b, _ := json.Marshal(cmd)
		if _, info, err := conn.MonCommand(b); err != nil {
			t.Fatalf("%v: %v (%s)", cmd, err, info)
		}
	}
	run(map[string]any{"prefix": "config set", "who": who, "name": name, "value": value})
	t.Cleanup(func() { run(map[string]any{"prefix": "config rm", "who": who, "name": name}) })
}

// qemuIO is an interactive qemu-io.
type qemuIO struct {
	cmd   *exec.Cmd
	stdin io.Writer
	mu    sync.Mutex
	out   strings.Builder
}

func startQemuIO(t *testing.T, src string, env ...string) *qemuIO {
	t.Helper()
	q := &qemuIO{cmd: exec.Command("qemu-io", src)}
	q.cmd.Env = env
	stdin, err := q.cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	q.stdin = stdin
	stdout, err := q.cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	q.cmd.Stderr = q.cmd.Stdout
	if err := q.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// It quits, closing the image: a killed client's watch would linger
	// for 30 s, and the volume's deletion find it IN_USE.
	t.Cleanup(func() {
		_ = q.cmd.Process.Signal(syscall.SIGCONT)
		_, _ = io.WriteString(stdin, "quit\n")
		done := make(chan struct{})
		go func() { _ = q.cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			_ = q.cmd.Process.Kill()
			<-done
		}
	})
	go func() {
		r := bufio.NewReader(stdout)
		buf := make([]byte, 4096)
		for {
			n, err := r.Read(buf)
			q.mu.Lock()
			q.out.Write(buf[:n])
			q.mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	return q
}

// do sends command, and returns qemu-io's output after it once it holds
// one of until, or after a minute.
func (q *qemuIO) do(t *testing.T, command string, until ...string) string {
	t.Helper()
	q.mu.Lock()
	from := q.out.Len()
	q.mu.Unlock()
	if _, err := io.WriteString(q.stdin, command+"\n"); err != nil {
		t.Fatalf("qemu-io %q: %v", command, err)
	}
	deadline := time.Now().Add(time.Minute)
	for {
		q.mu.Lock()
		out := q.out.String()[from:]
		q.mu.Unlock()
		if slices.ContainsFunc(until, func(s string) bool { return strings.Contains(out, s) }) || time.Now().After(deadline) {
			return out
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (q *qemuIO) signal(t *testing.T, sig syscall.Signal) {
	t.Helper()
	if err := q.cmd.Process.Signal(sig); err != nil {
		t.Fatal(err)
	}
}
