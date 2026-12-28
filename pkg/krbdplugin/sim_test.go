//go:build simtest

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"google.golang.org/grpc"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
	"github.com/ectobase/ectobase/pkg/sim/scenarios"
	"github.com/ectobase/ectobase/pkg/simtest"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/charttest"
	"github.com/ectobase/ectobase-provider-ceph/internal/ctlsock"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

const (
	simPool        = "ceph"
	simProvisioner = "ceph.ectobase.dev"
	simClass       = "ceph"
	simChart       = "../../deploy/helm/ectobase-provider-ceph"
	// simClientRange is where the provider draws the clients' addresses from: this machine has them.
	simClientRange = "127.64.0.0/10"
	simPatience    = 3 * time.Minute
)

// simulation is core's simulator with the real provider, the real volume plugin on every
// host, and a real Ceph cluster of one OSD. The kernel client is simClient.
type simulation struct {
	env     *sim.Env
	ceph    *cephtest.Cluster
	central client.Client
	disks   *disks
	hosts   map[string]*simHost
	// logs has the logs of the provider and the plugins. They stay if the test fails.
	logs string
}

// TestSimClient: the stand-in for the kernel client can do what a credential of the provider
// lets it, and no more: from its own host only, one writer at a time, and nothing after a Fence.
func TestSimClient(t *testing.T) {
	ctx := t.Context()
	c, shim := startSimCeph(t)
	rt, err := rbdruntime.New(rbdruntime.Config{ConfPath: c.ConfPath, KeyringPath: c.KeyringPath, Pool: c.Pool, StateDir: t.TempDir(),
		ClientRange: netip.MustParsePrefix(simClientRange), Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.Close)
	vr := volumeruntimev1alpha1.NewVolumeRuntimeClient(eritest.Serve(t, rt.Register))
	const vol = "vol"
	if _, err := vr.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: vol, SizeBytes: 16 << 20}); err != nil {
		t.Fatal(err)
	}
	if err := eritest.Delegate(ctx, vr, vol); err != nil {
		t.Fatal(err)
	}
	ds := &disks{admin: c.Admin(t), all: map[string]*disk{}}
	start := func(of, from string) (*simClient, error) {
		t.Helper()
		pub, err := eritest.PublishBound(ctx, vr, eritest.Publish(vol, 11, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE), "host", of)
		if err != nil {
			t.Fatal(err)
		}
		conn, err := rbdconn.Parse(pub.GetConnection())
		if err != nil {
			t.Fatal(err)
		}
		return startClient(ds.of(conn), conn, false, hostEnv(shim, c, from)(conn))
	}
	if _, err := start("10.0.0.1", "10.0.0.2"); err == nil {
		t.Error("a client on another host uses the credential of 10.0.0.1")
	}
	old, err := start("10.0.0.1", "10.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	defer old.kill()
	if _, err := start("10.0.0.1", "10.0.0.1"); !errors.Is(err, syscall.EROFS) {
		t.Errorf("a second writer: %v, want EROFS", err)
	}
	if err := errors.Join(old.ask(doProbe, simPatience), old.ask(doLate, simPatience)); err != nil {
		t.Errorf("before the Fence: %v", err)
	}
	if _, err := vr.Fence(ctx, eritest.Fence(vol, 11, "the host is lost")); err != nil {
		t.Fatal(err)
	}
	for _, what := range []string{doProbe, doLate} {
		if err := old.ask(what, simPatience); !errors.Is(err, syscall.ESHUTDOWN) {
			t.Errorf("%s after the Fence: %v, want ESHUTDOWN", what, err)
		}
	}
}

// TestSimulator runs a VM's disk through the loss, the return and the reboot of its host.
// While that goes on, and after each scenario, it reads the disks and looks for a block of an
// older holder over one of a newer one.
func TestSimulator(t *testing.T) {
	s := startSimulation(t)

	t.Run("a lost host writes late", func(t *testing.T) {
		old := s.lostHostWritesLate(t, true)
		if err := s.disks.wrong(); err != nil {
			t.Error(err)
		}
		t.Logf("Ceph refused %d writes of the old holder", old.refused.Load())
	})
	for _, name := range []string{"host-loss", "host-reboot", "host-return"} {
		t.Run("core "+name, func(t *testing.T) {
			before := s.refusals()
			simtest.Run(t, s.env, scenarios.Options{Scenarios: []string{name}, Mandatory: []string{name}, Fixture: scenarios.Fixture{
				Volume: func(context.Context, *sim.Env, string) (string, error) { return simClass, nil }}})
			if err := s.disks.wrong(); err != nil {
				t.Error(err)
			}
			t.Logf("%s: Ceph refused %d writes of cut off clients", name, s.refusals()-before)
		})
	}
	// The last one: the provider finds that a block of its is missing, and serves no
	// more disks before an operator looked at it.
	t.Run("a lost host that is not blocked writes late", func(t *testing.T) {
		s.lostHostWritesLate(t, false)
		err := s.disks.wrong()
		if !errors.Is(err, errOlderHolder) {
			t.Fatalf("the old holder wrote over the new one's block, and the check says %v", err)
		}
		t.Logf("the check found it: %v", err)
	})
	s.disks.mu.Lock()
	defer s.disks.mu.Unlock()
	t.Logf("%d disks, %d blocks compared", len(s.disks.all), s.disks.looks)
}

// lostHostWritesLate has a VM run, and takes its host the network while a write is on its way.
// The VM starts on another host and writes. Then the write of the first one arrives. blocked:
// Ceph still has the block that the provider made, and refuses it. Else the test took it away
// just before.
func (s *simulation) lostHostWritesLate(t *testing.T, blocked bool) *simClient {
	t.Helper()
	ctx, name := t.Context(), fmt.Sprintf("late-%t", blocked)
	meta := metav1.ObjectMeta{Namespace: "default", Name: name}
	volume := &storagev1alpha1.Volume{ObjectMeta: meta, Spec: storagev1alpha1.VolumeSpec{
		VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: simClass}, Size: resource.MustParse("16Mi")}}
	m := &computev1alpha1.Machine{ObjectMeta: meta, Spec: computev1alpha1.MachineSpec{
		Power:           computev1alpha1.PowerOn,
		MachineClassRef: computev1alpha1.LocalObjectReference{Name: sim.MachineClass},
		CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"cell": s.env.Cells()[0].Name()}},
		Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: sim.NetworkClass}}},
		Volumes:         []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: computev1alpha1.LocalObjectReference{Name: name}}},
	}}
	for _, o := range []client.Object{volume, m} {
		if err := s.central.Create(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	// writes waits until the VM runs elsewhere than on not, and wrote every block that it
	// writes once.
	writes := func(not string) (c *simClient) {
		t.Helper()
		await(t, "the Machine "+name+" writes to its disk, not on the host "+not, func() error {
			if err := s.central.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
				return err
			}
			if m.Status.State != computev1alpha1.MachineStateRunning || m.Status.Host == "" || m.Status.Host == not {
				return fmt.Errorf("it is %s on %q: %+v", m.Status.State, m.Status.Host, m.Status.Conditions)
			}
			if c = s.hosts[m.Status.Host].writer(); c == nil || !c.disk.startedBy(c.holder) {
				return errors.New("it did not write to its disk yet")
			}
			return nil
		})
		return c
	}
	old := writes("")
	lost := s.hosts[m.Status.Host].host
	if err := errors.Join(old.loseNetwork(), lost.Kill(ctx)); err != nil {
		t.Fatal(err)
	}
	now := writes(lost.Name())
	if now.disk != old.disk || now.holder <= old.holder {
		t.Fatalf("holder %d of %s followed holder %d of %s", now.holder, now.disk.name, old.holder, old.disk.name)
	}
	late := func() error { return errors.Join(old.findNetwork(), old.ask(doLate, 30*time.Second)) }
	if !blocked && s.unblock(t, old.Addr) == 0 {
		t.Fatalf("the new holder writes, and Ceph has no block of the old one, %s", old.Addr)
	}
	err := late()
	if !blocked && errors.Is(err, syscall.ESHUTDOWN) {
		// The provider looks every minute, and may have blocked it again just then. Or the
		// answer was of the map before.
		t.Logf("refused once more, with %d blocks to take away", s.unblock(t, old.Addr))
		err = late()
	}
	t.Logf("the disk has holder %d, and Ceph answers the write of holder %d: %v", now.holder, old.holder, err)
	if blocked && !errors.Is(err, syscall.ESHUTDOWN) {
		t.Errorf("the write of the lost host was not refused as one of a blocked client: %v", err)
	}
	if !blocked && err != nil {
		t.Fatalf("INCONCLUSIVE: without a block the write of the lost host should have arrived: %v", err)
	}
	if err := lost.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if blocked { // the host gives the disk back, and the disk can be deleted
		await(t, "the host "+lost.Name()+" let go of the disk", func() error {
			if s.hosts[lost.Name()].writer() != nil {
				return errors.New("it has it mapped")
			}
			return nil
		})
		for _, o := range []client.Object{m, volume} {
			if err := s.central.Delete(ctx, o); err != nil {
				t.Fatal(err)
			}
			await(t, fmt.Sprintf("the %T %s is gone", o, name), func() error {
				if err := s.central.Get(ctx, client.ObjectKeyFromObject(o), o); client.IgnoreNotFound(err) != nil || err == nil {
					return fmt.Errorf("it is there (%v)", err)
				}
				return nil
			})
		}
	}
	return old
}

// unblock takes the client with address from Ceph's blocklist, and waits until the OSD knows it.
func (s *simulation) unblock(t *testing.T, address string) (n int) {
	t.Helper()
	ip, _, _ := strings.Cut(address, ":")
	mon := func(cmd map[string]string) []byte {
		b, err := json.Marshal(cmd)
		if err != nil {
			t.Fatal(err)
		}
		out, info, err := s.disks.admin.MonCommand(b)
		if err != nil {
			t.Fatalf("%v: %v: %s", cmd, err, info)
		}
		return out
	}
	for dec := json.NewDecoder(strings.NewReader(string(mon(map[string]string{"prefix": "osd blocklist ls", "format": "json"})))); ; {
		var entries []struct{ Addr, Range string }
		if err := dec.Decode(&entries); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			cmd := map[string]string{"prefix": "osd blocklist", "blocklistop": "rm", "addr": e.Addr}
			if e.Range != "" { // ip:0/bits
				addr, bits, _ := strings.Cut(e.Range, "/")
				addr, _, _ = strings.Cut(addr, ":")
				cmd["range"], cmd["addr"] = "range", addr+"/"+bits
			}
			if strings.HasPrefix(cmd["addr"], ip+"/") || strings.HasPrefix(cmd["addr"], ip+":") {
				mon(cmd)
				n++
			}
		}
	}
	var now struct{ Epoch int }
	if err := json.Unmarshal(mon(map[string]string{"prefix": "osd stat", "format": "json"}), &now); err != nil {
		t.Fatal(err)
	}
	await(t, fmt.Sprintf("the OSD has the map %d", now.Epoch), func() error {
		out, _, err := s.disks.admin.OsdCommand(0, [][]byte{[]byte(`{"prefix":"status","format":"json"}`)})
		if err != nil {
			return err
		}
		var osd struct {
			Newest int `json:"newest_map,string"`
		}
		if err := json.Unmarshal(out, &osd); err != nil || osd.Newest < now.Epoch {
			return fmt.Errorf("it has %d (%v)", osd.Newest, err)
		}
		return nil
	})
	return n
}

func (s *simulation) refusals() (n int64) {
	for _, h := range s.hosts {
		n += h.refusals()
	}
	return n
}

func await(t *testing.T, what string, is func() error) {
	t.Helper()
	var err error
	for end := time.Now().Add(simPatience); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if err = is(); err == nil {
			return
		}
	}
	t.Fatalf("not so after %v: %s: %v", simPatience, what, err)
}

// startSimCeph starts a Ceph cluster that takes a client from 127.1.x.y for one of the host
// 10.0.x.y, and returns the shim that has a client come from there (hostEnv).
func startSimCeph(t *testing.T) (c *cephtest.Cluster, shim string) {
	t.Helper()
	cc := os.Getenv("CC")
	if cc == "" {
		cc = "cc"
	}
	dir := t.TempDir()
	for name, source := range map[string]string{"hostaddr": "../../internal/cephtest/testdata/hostaddr.c", "bindaddr": "../rbdruntime/testdata/bindaddr.c"} {
		if out, err := exec.Command(cc, "-shared", "-fPIC", "-o", filepath.Join(dir, name+".so"), source, "-ldl").CombinedOutput(); err != nil {
			t.Fatalf("building %s: %v: %s", source, err, out)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), simPatience)
	defer cancel()
	c, err := cephtest.StartWith(ctx, cephtest.Options{Preload: filepath.Join(dir, "hostaddr.so")})
	if err != nil {
		t.Fatalf("INCONCLUSIVE: nothing was tested: %v", err)
	}
	t.Cleanup(c.Stop)
	return c, filepath.Join(dir, "bindaddr.so")
}

func startSimulation(t *testing.T) *simulation {
	t.Helper()
	ctrl.SetLogger(logr.Discard())
	ctx, stop := context.WithCancel(context.Background()) // not t.Context(): the cleanups need it
	provider := filepath.Join(t.TempDir(), "provider")
	if out, err := exec.Command("go", "build", "-tags", "tentacle", "-o", provider, "../../cmd/ectobase-ceph-volumeprovider").CombinedOutput(); err != nil {
		t.Fatalf("building the provider: %v: %s", err, out)
	}
	ceph, bindaddr := startSimCeph(t)

	identity := charttest.Release + "-volumeprovider-" + simPool
	env := simtest.Start(t, sim.Options{Storages: []sim.Storage{{Pool: simPool, ServiceAccount: identity}}})
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{computev1alpha1.AddToScheme, runtimev1alpha1.AddToScheme, storagev1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	central, err := client.New(env.Central().Config(), client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	logs, err := os.MkdirTemp(os.Getenv("ECTOBASE_SIM_LOGS"), "cephsim-logs-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the logs of the provider and the plugins are in %s", logs)
		} else {
			_ = os.RemoveAll(logs)
		}
	})
	s := &simulation{env: env, logs: logs, ceph: ceph, central: central, hosts: map[string]*simHost{},
		disks: &disks{admin: ceph.Admin(t), all: map[string]*disk{}}}

	var running sync.WaitGroup
	t.Cleanup(running.Wait)
	t.Cleanup(stop)
	running.Go(func() { s.disks.watch(ctx) })
	for _, cell := range env.Cells() {
		inCell, err := client.New(cell.Config(), client.Options{Scheme: scheme})
		if err != nil {
			t.Fatal(err)
		}
		for _, h := range cell.Hosts() {
			host := &runtimev1alpha1.Host{}
			await(t, "the host "+h.Name()+" reports its address", func() error {
				if err := inCell.Get(ctx, client.ObjectKey{Name: h.Name()}, host); err != nil {
					return err
				}
				if a := host.Status.Addresses; len(a) != 1 || !strings.HasPrefix(a[0], "10.0.") {
					return fmt.Errorf("it has %q, want one in 10.0.0.0/16 (internal/cephtest/testdata/hostaddr.c)", a)
				}
				return nil
			})
			own := newSimHost(t, s.logs, h, s.disks, hostEnv(bindaddr, ceph, host.Status.Addresses[0]))
			s.hosts[h.Name()] = own
			running.Go(func() { own.run(ctx) })
		}
	}
	s.startProvider(t, ctx, &running, provider)
	class := &storagev1alpha1.VolumeClass{ObjectMeta: metav1.ObjectMeta{Name: simClass}, Spec: storagev1alpha1.VolumeClassSpec{Provisioner: simProvisioner}}
	if err := central.Create(ctx, class); err != nil {
		t.Fatal(err)
	}
	return s
}

// startProvider runs the provider's program until ctx ends, with the identity that the simulator
// gave it and the rights of the chart.
func (s *simulation) startProvider(t *testing.T, ctx context.Context, running *sync.WaitGroup, program string) {
	t.Helper()
	for _, o := range charttest.Render(t, simChart, "--set-json", fmt.Sprintf(
		`volumePools=[{"name":%q,"cephConfSecret":"c","keyringSecret":"k","flags":{"pool":%[1]q,"provisioner":%q,"capacity":"1Ti","ceph-pool":%q}}]`,
		simPool, simProvisioner, s.ceph.Pool)) {
		if k := o.GetKind(); (!strings.HasPrefix(k, "ClusterRole") && !strings.HasPrefix(k, "Role")) || o.GetName() == charttest.Release+"-register" {
			continue // the simulator made the identity, and registered the pool with it
		}
		if err := s.central.Create(ctx, o); err != nil {
			t.Fatalf("the chart's %s %s: %v", o.GetKind(), o.GetName(), err)
		}
	}
	dir, err := os.MkdirTemp("/tmp", "cephsim-") // unix socket paths are short
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	cells := s.env.Provider(simPool).Cells()
	cmd := exec.CommandContext(ctx, program, "--kubeconfig="+filepath.Join(s.env.Dir(), "provider-"+simPool+".kubeconfig"), "--pool="+simPool, "--provisioner="+simProvisioner, "--capacity=1Ti",
		"--ceph-conf="+s.ceph.ConfPath, "--ceph-keyring="+s.ceph.KeyringPath, "--ceph-pool="+s.ceph.Pool, "--resync-interval=1s", "--client-range="+simClientRange,
		"--state-dir="+filepath.Join(dir, "state"), "--runtime-endpoint=unix://"+filepath.Join(dir, "rt.sock"),
		"--cell-certificate-dir="+cells.CertificateDir, "--known-cells="+cells.KnownCells, "--known-cells-configmap="+cells.ConfigMap.String())
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 20 * time.Second
	out, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	running.Go(func() {
		log, err := os.Create(filepath.Join(s.logs, "provider.log"))
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = log.Close() }()
		forbidden := 0
		for in := bufio.NewReader(out); ; {
			line, err := in.ReadString('\n')
			_, _ = log.WriteString(line)
			if strings.Contains(line, "is forbidden:") {
				if forbidden++; forbidden == 1 {
					t.Errorf("the provider has not the right that it needs: %s", line)
				}
			}
			if err != nil {
				break
			}
		}
		if err := cmd.Wait(); ctx.Err() == nil {
			t.Errorf("the provider ended by itself: %v", err)
		}
	})
}

// simHost is the volume plugin of one host of the simulator, as its agent runs it.
type simHost struct {
	t     *testing.T
	host  *sim.Host
	dir   string
	log   *slog.Logger
	disks *disks
	env   func(rbdconn.Connection) []string

	mu      sync.Mutex
	kernel  *clientKernel
	refused int64
}

func newSimHost(t *testing.T, logs string, h *sim.Host, ds *disks, env func(rbdconn.Connection) []string) *simHost {
	t.Helper()
	own := &simHost{t: t, host: h, dir: t.TempDir(), disks: ds, env: env}
	log, err := os.Create(filepath.Join(logs, "plugin-"+h.Name()+".log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	own.log = slog.New(slog.NewTextHandler(log, nil))
	return own
}

// run has the plugin share the fate of its host: it starts with each boot, with what is on
// the host's disk, and ends with it, like every client of the kernel.
func (h *simHost) run(ctx context.Context) {
	boot, end := "", func() {}
	for ; ctx.Err() == nil; time.Sleep(10 * time.Millisecond) {
		id, err := h.host.BootID()
		if err != nil {
			h.t.Errorf("the boot of %s: %v", h.host.Name(), err)
			break
		}
		if id == boot {
			continue
		}
		end()
		boot, end = id, func() {}
		if id != "" {
			if end, err = h.boot(id); err != nil {
				h.t.Errorf("the plugin of %s: %v", h.host.Name(), err)
				break
			}
		}
	}
	end()
}

func (h *simHost) boot(id string) (end func(), err error) {
	k := newClientKernel(h.t, h.disks, h.env)
	certFile, keyFile := h.host.VolumePluginCertificate()
	p, err := New(Options{StateDir: filepath.Join(h.dir, "state"), RunDir: filepath.Join(h.dir, "run-"+id), MapTimeout: 20 * time.Second,
		CertFile: certFile, KeyFile: keyFile, Log: h.log.With("boot", id),
		kernel: k, sys: k.sys(), dm: writerDM{k.dm, k}, bootID: func() (string, error) { return id, nil }})
	if err != nil {
		return nil, err
	}
	socket := filepath.Join(h.host.PluginDir(), "ceph.sock")
	lis, err := ctlsock.Listen("unix://" + socket)
	if err != nil {
		return nil, err
	}
	server := grpc.NewServer()
	p.Register(server)
	go func() { _ = server.Serve(lis) }()
	h.mu.Lock()
	h.kernel = k
	h.mu.Unlock()
	return func() {
		k.powerOff()
		server.Stop()
		_ = os.Remove(socket)
		h.mu.Lock()
		defer h.mu.Unlock()
		h.kernel, h.refused = nil, h.refused+k.refusals()
	}, nil
}

func (h *simHost) refusals() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.kernel == nil {
		return h.refused
	}
	return h.refused + h.kernel.refusals()
}

// writer is the client on the host that a VM writes with, if there is one.
func (h *simHost) writer() *simClient {
	h.mu.Lock()
	k := h.kernel
	h.mu.Unlock()
	if k == nil {
		return nil
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, c := range k.clients {
		if c.holder != 0 {
			return c
		}
	}
	return nil
}
