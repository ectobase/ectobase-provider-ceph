// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"context"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// timesEnv, a number, runs TestKrbdStepTimes with that many rounds.
const timesEnv = "ECTOBASE_HANDOVER_TIMES"

// stepTimes are how long each step of the plugin took.
type stepTimes struct {
	mu    sync.Mutex
	names []string
	took  map[string][]time.Duration
	// prefix names the call under way; empty: not measured.
	prefix string
}

func (s *stepTimes) begin(prefix string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prefix = prefix
}

func (s *stepTimes) add(step string, start time.Time) {
	d := time.Since(start)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.prefix == "" {
		return
	}
	step = s.prefix + step
	if s.took[step] == nil {
		s.names = append(s.names, step)
	}
	s.took[step] = append(s.took[step], d)
}

type timedKernel struct {
	kernel
	s *stepTimes
}

func (k timedKernel) Map(ctx context.Context, spec mapSpec) (int, error) {
	defer k.s.add("map", time.Now())
	return k.kernel.Map(ctx, spec)
}

func (k timedKernel) Unmap(id int, busy func()) error {
	defer k.s.add("unmap", time.Now())
	return k.kernel.Unmap(id, busy)
}

func (k timedKernel) Probe(id int) error {
	defer k.s.add("probe", time.Now())
	return k.kernel.Probe(id)
}

func (k timedKernel) Flush(dev string) error {
	defer k.s.add("flush", time.Now())
	return k.kernel.Flush(dev)
}

type timedMapper struct {
	devMapper
	s *stepTimes
}

func (m timedMapper) Suspend(name string, timeout time.Duration) error {
	defer m.s.add("suspend", time.Now())
	return m.devMapper.Suspend(name, timeout)
}

func (m timedMapper) Load(name string, t dmTarget) error {
	defer m.s.add("load the table", time.Now())
	return m.devMapper.Load(name, t)
}

func (m timedMapper) Resume(name string) error {
	defer m.s.add("resume", time.Now())
	return m.devMapper.Resume(name)
}

func (m timedMapper) Remove(name string) error {
	defer m.s.add("remove the dm device", time.Now())
	return m.devMapper.Remove(name)
}

// TestKrbdStepTimes measures the steps of a source's Unstage and of a target's
// Promote, both in the pause of a live migration.
func TestKrbdStepTimes(t *testing.T) {
	requireKrbd(t)
	rounds, _ := strconv.Atoi(os.Getenv(timesEnv))
	if rounds == 0 {
		t.Skip(timesEnv + " is not set")
	}
	s := &stepTimes{took: map[string][]time.Duration{}}
	host, dir := newTestHost(t), t.TempDir()
	n, err := New(Options{StateDir: dir, RunDir: runDir(dir), Log: slog.New(slog.DiscardHandler), CertFile: host.certFile, KeyFile: host.keyFile,
		kernel: timedKernel{&sysfsKernel{bus: "/sys/bus/rbd", dev: "/dev", clients: cephDebugfs, mapTimeout: 30 * time.Second, mknod: mknod, log: slog.New(slog.DiscardHandler)}, s},
		dm:     timedMapper{&ioctlMapper{dev: "/dev", mknod: mknod}, s}})
	if err != nil {
		t.Fatal(err)
	}
	vol := newVolume(t, nil)
	for i := range rounds {
		req := stageReq(t, vol, newID("att"), int64(i+1), target, false)
		resp, err := n.Stage(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		s.begin("Promote: ")
		start := time.Now()
		_, err = n.Promote(t.Context(), &volumepluginv1alpha1.PromoteRequest{AttachmentId: req.GetAttachmentId(), VolumeId: vol, Epoch: req.GetEpoch()})
		s.add("all", start)
		s.begin("")
		if err != nil {
			t.Fatal(err)
		}
		n.background.Wait()
		d := openDev(t, device(t, resp), false)
		if _, err := d.WriteAt(pattern(byte(i)), 0); err != nil {
			t.Fatal(err)
		}
		_ = d.Close()
		s.begin("Unstage: ")
		start = time.Now()
		_, err = n.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: req.GetAttachmentId(), VolumeId: vol, Epoch: req.GetEpoch(), Host: host.incarnation, BindingRevision: 1})
		s.add("all", start)
		s.begin("")
		if err != nil {
			t.Fatal(err)
		}
		s.begin("one durable write of the state, ")
		start = time.Now()
		err = n.update(func() {})
		s.add("outside", start)
		s.begin("")
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range s.names {
		all := s.took[name]
		// The halves show whether the machine drifted.
		for n, ds := range [][]time.Duration{all, all[:len(all)/2], all[len(all)/2:]} {
			if len(ds) == 0 {
				continue
			}
			ds = slices.Sorted(slices.Values(ds))
			at := func(p int) float64 { return float64(ds[(len(ds)-1)*p/100].Microseconds()) / 1000 }
			t.Logf("TIME %-45s %-8s median %7.1f ms  p95 %7.1f ms  max %7.1f ms  (%d)", name, []string{"", "1st half", "2nd half"}[n], at(50), at(95), at(100), len(ds))
		}
	}
}
