// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package endtoend

import (
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
)

// timesEnv, a number, runs TestHandoverTimes with that many hops.
const timesEnv = "ECTOBASE_HANDOVER_TIMES"

// TestHandoverTimes measures what the storage adds to a live migration's pause:
// the source's Unstage, the provider's Unpublish and Promote, and the target's.
func TestHandoverTimes(t *testing.T) {
	hops, _ := strconv.Atoi(os.Getenv(timesEnv))
	if hops == 0 {
		t.Skip(timesEnv + " is not set")
	}
	p := newProvider(t)
	hosts := []*host{newHost(t, "host-A"), newHost(t, "host-B")}
	vol := p.volume(t, 64<<20)
	g := &guest{}
	cur := p.attach(t, hosts[0], vol, 1, active)
	g.resume(cur.disk)
	steps := []string{"Unstage", "Unpublish", "Promote, the provider", "Promote, the plugin", "all"}
	times := map[string][]time.Duration{}
	for i := range hops {
		h, epoch := hosts[(i+1)%2], int64(i+2)
		dst := p.attach(t, h, vol, epoch, target)
		time.Sleep(200 * time.Millisecond)
		g.pause(t)
		_ = cur.disk.Close()
		cur.disk = nil
		start := time.Now()
		last := start
		for n, f := range []func() error{
			func() error { return cur.letGo(t.Context()) },
			func() error { return p.unpublish(t.Context(), cur) },
			func() error {
				_, err := p.vr.Promote(t.Context(), eritest.Promote(dst.id, vol, epoch, h.name))
				return err
			},
			func() error {
				_, err := h.vn.Promote(t.Context(), &volumepluginv1alpha1.PromoteRequest{AttachmentId: dst.id, VolumeId: vol, Epoch: epoch})
				return err
			},
		} {
			if err := f(); err != nil {
				t.Fatalf("hop %d: %s: %v", i, steps[n], err)
			}
			now := time.Now()
			times[steps[n]] = append(times[steps[n]], now.Sub(last))
			last = now
		}
		times["all"] = append(times["all"], last.Sub(start))
		g.resume(dst.disk)
		h.settled(t, dst)
		cur = dst
	}
	g.pause(t)
	report(t, steps, times)
}

func report(t *testing.T, steps []string, times map[string][]time.Duration) {
	t.Helper()
	for _, s := range steps {
		all := times[s]
		// The halves show whether the machine drifted.
		for n, ds := range [][]time.Duration{all, all[:len(all)/2], all[len(all)/2:]} {
			if len(ds) == 0 {
				continue
			}
			ds = slices.Sorted(slices.Values(ds))
			t.Logf("TIME %-24s %-8s median %8.1f ms  p95 %8.1f ms  max %8.1f ms  (%d)", s, []string{"", "1st half", "2nd half"}[n], ms(ds[len(ds)/2]), ms(ds[len(ds)*95/100]), ms(ds[len(ds)-1]), len(ds))
		}
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
