// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// loggedSteps is what steps.log writes.
type loggedSteps struct {
	Level, Msg, Call, Attachment string
	Took                         time.Duration
	Steps                        map[string]time.Duration
	Busy                         map[string]int
}

// stepsIn are the calls in log.
func stepsIn(t *testing.T, log *bytes.Buffer) []loggedSteps {
	t.Helper()
	var calls []loggedSteps
	for _, line := range bytes.Split(bytes.TrimSpace(log.Bytes()), []byte("\n")) {
		var c loggedSteps
		if err := json.Unmarshal(line, &c); err != nil {
			continue // another line, whose fields have other types
		}
		if c.Msg == "how long the call took" {
			calls = append(calls, c)
		}
	}
	return calls
}

// An Unstage and a Promote say how long each of their steps took, and how often the kernel
// said that the device is in use. The steps add up to the call.
func TestCallsSayHowLongTheirStepsTook(t *testing.T) {
	f := newUnstageFixture(t)
	var log bytes.Buffer
	f.n.log = slog.New(slog.NewJSONHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug}))
	f.n.opts.busyGrace = 10 * time.Second
	f.k.dm.setOpen(dmName(f.att()), true)
	time.AfterFunc(slowCall+20*time.Millisecond, func() { f.k.dm.setOpen(dmName(f.att()), false) })
	f.says(t, flushed, true, f.clients(t), "of a device that is closed late")

	next := fakeReq(newID("vol"), newID("att"), 1, target)
	next.Host = f.req.GetHost()
	if _, err := f.n.Stage(t.Context(), next); err != nil {
		t.Fatal(err)
	}
	promote := &volumepluginv1alpha1.PromoteRequest{AttachmentId: next.GetAttachmentId(), VolumeId: next.GetVolumeId(), Epoch: 1}
	if _, err := f.n.Promote(t.Context(), promote); err != nil {
		t.Fatal(err)
	}
	f.n.background.Wait()

	calls := stepsIn(t, &log)
	if len(calls) != 2 {
		t.Fatalf("%d calls in the log, want 2:\n%s", len(calls), &log)
	}
	for i, want := range []struct {
		call, attachment string
		steps            []string
	}{
		{"Unstage", f.att(), []string{"check", "close", "flush", "locks", "look", "probe", "remove", "save", "sign", "suspend", "unmap"}},
		{"Promote", next.GetAttachmentId(), []string{"load", "locks", "look", "map", "resume", "save", "suspend"}},
	} {
		got := calls[i]
		if got.Call != want.call || got.Attachment != want.attachment || !slices.Equal(slices.Sorted(maps.Keys(got.Steps)), want.steps) {
			t.Errorf("the log has %+v, want the steps %v of the %s of %s", got, want.steps, want.call, want.attachment)
		}
		sum := time.Duration(0)
		for _, d := range got.Steps {
			sum += d
		}
		if missing := got.Took - sum; missing.Abs() > 5*time.Millisecond {
			t.Errorf("the steps of the %s make %v of %v", want.call, sum, got.Took)
		}
	}
	if u := calls[0]; u.Level != "INFO" || u.Steps["close"] < slowCall/2 || u.Busy["close"] < 2 || len(u.Busy) != 1 {
		t.Errorf("the log has %+v, want at Info that the device was open for long", u)
	}
	if p := calls[1]; len(p.Busy) != 0 {
		t.Errorf("the log has %+v, want nothing busy", p)
	}
}

// Only a call that took long is worth a line at Info, whether it worked or not.
func TestOnlySlowCallsAreLoggedAtInfo(t *testing.T) {
	for _, tc := range []struct {
		took  time.Duration
		err   error
		level string
	}{{0, nil, "DEBUG"}, {0, errors.New("x"), "DEBUG"}, {2 * slowCall, nil, "INFO"}, {2 * slowCall, errors.New("x"), "INFO"}} {
		var log bytes.Buffer
		s := newSteps()
		s.last = s.last.Add(-tc.took)
		s.began = s.last
		s.log(slog.New(slog.NewJSONHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug})), "Unstage", "att", tc.err)
		calls := stepsIn(t, &log)
		if len(calls) != 1 || calls[0].Level != tc.level {
			t.Fatalf("after %v: %s, want a line at %s", tc.took, &log, tc.level)
		}
		if _, failed := calls[0].Steps["failed"]; failed != (tc.err != nil) {
			t.Errorf("after %v and the error %v: %s", tc.took, tc.err, &log)
		}
	}
}

// The host promotes and unstages many disks of a VM at the same time.
func TestManyDisksAtTheSameTime(t *testing.T) {
	const disks = 24
	f := newUnstageFixture(t)
	reqs := make([]*volumepluginv1alpha1.StageRequest, disks)
	for i := range reqs {
		reqs[i] = fakeReq(newID("vol"+strconv.Itoa(i)), newID("att"+strconv.Itoa(i)), 1, target)
		reqs[i].Host = f.req.GetHost()
		if _, err := f.n.Stage(t.Context(), reqs[i]); err != nil {
			t.Fatal(err)
		}
	}
	each := func(what string, do func(req *volumepluginv1alpha1.StageRequest) error) {
		t.Helper()
		var all sync.WaitGroup
		for _, req := range reqs {
			all.Go(func() {
				if err := do(req); err != nil {
					t.Errorf("%s of %s: %v", what, req.GetAttachmentId(), err)
				}
			})
		}
		all.Wait()
	}
	each("Promote", func(req *volumepluginv1alpha1.StageRequest) error {
		_, err := f.n.Promote(t.Context(), &volumepluginv1alpha1.PromoteRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: 1})
		return err
	})
	each("Unstage", func(req *volumepluginv1alpha1.StageRequest) error {
		resp, err := f.n.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: 1, Host: f.host.incarnation, BindingRevision: 1})
		if err == nil && resp.GetStatement() == nil {
			return errors.New("no statement")
		}
		return err
	})
	if t.Failed() {
		return
	}
	// A restart reads the state that the calls left together.
	f.n.background.Wait()
	f.restart(t)
	for _, req := range reqs {
		if rec := f.n.records[req.GetAttachmentId()]; rec == nil || !rec.Ended || !rec.Drained || rec.Unsure || rec.Unsettled || len(rec.Clients) == 0 {
			t.Errorf("the record of %s after a restart: %+v", req.GetAttachmentId(), rec)
		}
	}
	if n := f.k.count(); n != 1 {
		t.Errorf("%d mappings left, want that of the disk that stays", n)
	}
}
