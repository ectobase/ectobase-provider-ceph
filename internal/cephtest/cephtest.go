// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cephtest runs a single-node Ceph cluster for tests: the
// ceph-test-image the flake builds (`make image`), started with Docker on the
// host network. A test package starts one cluster for all its tests:
//
//	func TestMain(m *testing.M) { os.Exit(cephtest.Run(m)) }
//
// and its tests reach it through Shared.
package cephtest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"

	"github.com/ectobase/ectobase-provider-ceph/internal/testreap"
)

const (
	// DefaultImage is the image `make image` loads. Its tag is nixpkgs'
	// ceph version; keep it equal to the Makefile's CEPH_TEST_IMAGE.
	DefaultImage = "localhost/ectobase/ceph-test:20.2.4"
	// ImageEnv overrides DefaultImage, e.g. with an image CI publishes.
	ImageEnv = "ECTOBASE_CEPH_TEST_IMAGE"
	// ConfEnv and KeyringEnv name a running cluster's client conf and
	// admin keyring: set (as the NixOS VM tests do), StartWith uses that
	// cluster and starts no container. StopMon and Container need a
	// container.
	ConfEnv    = "ECTOBASE_CEPH_TEST_CONF"
	KeyringEnv = "ECTOBASE_CEPH_TEST_KEYRING"
	// Pool is the pool the container creates, with the rbd application.
	Pool = "rbd"

	startTimeout  = 3 * time.Minute
	readyTimeout  = 90 * time.Second
	healthTimeout = 60 * time.Second
)

// Cluster is a running test cluster.
type Cluster struct {
	// Dir holds ConfPath and KeyringPath, written by the container.
	Dir string
	// ConfPath is a client ceph.conf: fsid, mon_host, cephx.
	ConfPath string
	// KeyringPath is client.admin's keyring.
	KeyringPath string
	// Pool is the RBD pool.
	Pool string
	// FSID is the cluster's fsid.
	FSID string
	// MonHost is the conf's mon_host, e.g. "[v2:127.0.0.1:33300]".
	MonHost string

	container string
	// unwatch stops the watcher that removes the container and Dir should
	// the test process die without Stop.
	unwatch func()
}

var shared *Cluster

// Run starts a cluster, runs the package's tests against it, stops it, and
// returns m's exit code. Call it from TestMain.
func Run(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	c, err := Start(ctx)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	shared = c
	defer c.Stop()
	return m.Run()
}

// Shared returns the cluster Run started.
func Shared(t testing.TB) *Cluster {
	t.Helper()
	if shared == nil {
		t.Fatal("cephtest: no cluster: call cephtest.Run from TestMain")
	}
	return shared
}

// Options configure StartWith.
type Options struct {
	// Mons is the number of monitors, named a, b, c, ...; default 1. Only
	// mon.a must stay up: StopMon stops the others.
	Mons int
	// Preload, when set, is a library that every daemon loads first (LD_PRELOAD): the
	// shim of testdata/hostaddr.c. The container needs to be this package's own.
	Preload string
}

// Start starts a cluster with one monitor and waits until it is healthy.
func Start(ctx context.Context) (*Cluster, error) { return StartWith(ctx, Options{}) }

// StartWith starts a cluster as o says and waits until it is healthy.
func StartWith(ctx context.Context, o Options) (*Cluster, error) {
	if conf := os.Getenv(ConfEnv); conf != "" {
		if o.Preload != "" {
			return nil, fmt.Errorf("cephtest: the cluster of %s takes no library to preload", ConfEnv)
		}
		return external(ctx, conf, os.Getenv(KeyringEnv))
	}
	if _, err := exec.LookPath("docker"); err != nil {
		return nil, fmt.Errorf("cephtest: docker is required: %w", err)
	}
	image := os.Getenv(ImageEnv)
	if image == "" {
		image = DefaultImage
	}
	if out, err := exec.CommandContext(ctx, "docker", "image", "inspect", "--format", "{{.Id}}", image).CombinedOutput(); err != nil {
		return nil, fmt.Errorf("cephtest: image %s is not loaded; run `nix develop -c make image`: %s", image, bytes.TrimSpace(out))
	}
	ports := make([]string, max(o.Mons, 1))
	for i := range ports {
		port, err := freePort()
		if err != nil {
			return nil, err
		}
		ports[i] = strconv.Itoa(port)
	}
	ReapOrphans()
	dir, err := os.MkdirTemp("", testreap.Prefix("cephtest")+"*")
	if err != nil {
		return nil, err
	}
	c := &Cluster{
		Dir:         dir,
		ConfPath:    filepath.Join(dir, "ceph.conf"),
		KeyringPath: filepath.Join(dir, "ceph.client.admin.keyring"),
		Pool:        Pool,
		container:   testreap.Prefix(containerKind) + ports[0],
	}
	args := []string{"run", "-d", "--rm", "--name", c.container, "--network", "host",
		"-e", "MON_PORTS=" + strings.Join(ports, " "), "-e", "CEPH_POOL=" + Pool,
		"-v", dir + ":/out"}
	if o.Preload != "" {
		args = append(args, "-v", o.Preload+":/preload.so:ro", "-e", "LD_PRELOAD=/preload.so")
	}
	args = append(args, image)
	if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("cephtest: docker run: %w: %s", err, bytes.TrimSpace(out))
	}
	// A test timeout panics, past every deferred Stop.
	if c.unwatch, err = testreap.OnExit("docker rm -f -v " + testreap.Quote(c.container) + " >/dev/null 2>&1; rm -rf " + testreap.Quote(dir)); err != nil {
		c.Stop()
		return nil, err
	}
	if err := c.waitHealthy(ctx); err != nil {
		logs := c.logs()
		c.Stop()
		return nil, fmt.Errorf("cephtest: %w\ncontainer log:\n%s", err, logs)
	}
	return c, nil
}

// waitHealthy waits for the container's ready file, reads the conf, and
// waits until the monitors report HEALTH_OK or HEALTH_WARN.
func (c *Cluster) waitHealthy(ctx context.Context) error {
	deadline := time.Now().Add(readyTimeout)
	for {
		if _, err := os.Stat(filepath.Join(c.Dir, "ready")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the cluster was not ready within %v", readyTimeout)
		}
		if err := sleep(ctx, 250*time.Millisecond); err != nil {
			return err
		}
	}
	if err := c.readConf(); err != nil {
		return err
	}
	conn, err := c.Connect()
	if err != nil {
		return err
	}
	defer conn.Shutdown()
	deadline = time.Now().Add(healthTimeout)
	var last string
	for {
		out, _, err := conn.MonCommand([]byte(`{"prefix":"health","format":"json"}`))
		if err == nil {
			var h struct {
				Status string `json:"status"`
			}
			if json.Unmarshal(out, &h) == nil {
				if h.Status == "HEALTH_OK" || h.Status == "HEALTH_WARN" {
					return nil
				}
				last = h.Status
			}
		} else {
			last = err.Error()
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the cluster was not healthy within %v (last: %s)", healthTimeout, last)
		}
		if err := sleep(ctx, 500*time.Millisecond); err != nil {
			return err
		}
	}
}

// readConf fills FSID and MonHost from the conf.
func (c *Cluster) readConf() error {
	f, err := os.Open(c.ConfPath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	s := bufio.NewScanner(f)
	for s.Scan() {
		key, value, ok := strings.Cut(s.Text(), "=")
		if !ok {
			continue
		}
		switch strings.TrimSpace(key) {
		case "fsid":
			c.FSID = strings.TrimSpace(value)
		case "mon_host":
			c.MonHost = strings.TrimSpace(value)
		}
	}
	if c.FSID == "" || c.MonHost == "" {
		return fmt.Errorf("%s names no fsid or mon_host", c.ConfPath)
	}
	return s.Err()
}

// Connect returns a connection as client.admin. Shut it down.
func (c *Cluster) Connect() (*rados.Conn, error) {
	return c.ConnectAs("admin", "")
}

// ConnectAs returns a connection as client.<user> with key, or with the
// admin keyring when key is empty. Shut it down.
func (c *Cluster) ConnectAs(user, key string) (*rados.Conn, error) {
	conn, err := rados.NewConnWithUser(user)
	if err != nil {
		return nil, err
	}
	opts := [][2]string{{"rados_mon_op_timeout", "30"}, {"rados_osd_op_timeout", "30"}}
	if key == "" {
		opts = append(opts, [2]string{"keyring", c.KeyringPath})
	} else {
		opts = append(opts, [2]string{"key", key})
	}
	err = conn.ReadConfigFile(c.ConfPath)
	for _, o := range opts {
		if err == nil {
			err = conn.SetConfigOption(o[0], o[1])
		}
	}
	if err == nil {
		err = conn.Connect()
	}
	if err != nil {
		conn.Shutdown()
		return nil, fmt.Errorf("connecting as client.%s: %w", user, err)
	}
	return conn, nil
}

// Admin returns a connection as client.admin, shut down when the test ends.
func (c *Cluster) Admin(t testing.TB) *rados.Conn {
	t.Helper()
	conn, err := c.Connect()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Shutdown)
	return conn
}

// Stop removes the container and its files.
func (c *Cluster) Stop() {
	if c.container == "" {
		return // an external cluster: not ours to stop
	}
	// -v: `docker rm -f` does not remove the anonymous /var/lib/ceph volume
	// the way `--rm` does on a normal exit.
	_ = exec.Command("docker", "rm", "-f", "-v", c.container).Run()
	_ = os.RemoveAll(c.Dir)
	if c.unwatch != nil {
		c.unwatch()
	}
}

func (c *Cluster) logs() string {
	out, _ := exec.Command("docker", "logs", "--tail", "60", c.container).CombinedOutput()
	return string(out)
}

// freePort returns a TCP port that was free on 127.0.0.1 a moment ago.
func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return errors.Join(errors.New("cephtest: gave up waiting"), ctx.Err())
	case <-time.After(d):
		return nil
	}
}

// StopMon kills monitor name (b, c, ...; not a, whose exit ends the
// cluster), as a crash would.
func (c *Cluster) StopMon(name string) error {
	if name == "a" || strings.ContainsAny(name, "/ .") {
		return fmt.Errorf("cephtest: cannot stop mon.%s", name)
	}
	out, err := exec.Command("docker", "exec", c.container, "bash", "-c", "kill -9 $(cat /out/mon."+name+".pid)").CombinedOutput()
	if err != nil {
		return fmt.Errorf("cephtest: stopping mon.%s: %w: %s", name, err, bytes.TrimSpace(out))
	}
	return nil
}

// Pause stops every daemon of the cluster where it is, until Resume: connections are
// taken, and nothing answers.
func (c *Cluster) Pause() error { return c.docker("pause") }

// Resume ends a Pause.
func (c *Cluster) Resume() error { return c.docker("unpause") }

func (c *Cluster) docker(command string) error {
	if c.container == "" {
		return fmt.Errorf("cephtest: the cluster of %s is not ours to %s", ConfEnv, command)
	}
	if out, err := exec.Command("docker", command, c.container).CombinedOutput(); err != nil {
		return fmt.Errorf("cephtest: docker %s: %w: %s", command, err, bytes.TrimSpace(out))
	}
	return nil
}

// containerKind names the test clusters' containers:
// ectobase-cephtest-<pid>-<port>.
const containerKind = "ectobase-cephtest"

// ReapOrphans removes the containers and directories of test clusters
// whose test process is gone (a timeout's panic, a SIGKILL) and whose
// watcher did not remove them. StartWith calls it.
func ReapOrphans() {
	out, err := exec.Command("docker", "ps", "-a", "--filter", "name="+containerKind+"-", "--format", "{{.Names}}").Output()
	if err == nil {
		for _, name := range strings.Fields(string(out)) {
			if testreap.Orphaned(containerKind, name) {
				_ = exec.Command("docker", "rm", "-f", "-v", name).Run()
			}
		}
	}
	for _, d := range testreap.OrphanedDirs("cephtest") {
		_ = os.RemoveAll(d)
	}
}

// external is the running cluster of conf and keyring (ConfEnv).
func external(ctx context.Context, conf, keyring string) (*Cluster, error) {
	if keyring == "" {
		return nil, fmt.Errorf("cephtest: %s is set, %s is not", ConfEnv, KeyringEnv)
	}
	c := &Cluster{ConfPath: conf, KeyringPath: keyring, Pool: Pool}
	if err := c.readConf(); err != nil {
		return nil, err
	}
	conn, err := c.Connect()
	if err != nil {
		return nil, fmt.Errorf("cephtest: the cluster of %s: %w", conf, err)
	}
	conn.Shutdown()
	return c, ctx.Err()
}
