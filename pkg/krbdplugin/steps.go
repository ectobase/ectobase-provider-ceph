// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// slowCall is how long an Unstage or a Promote may take before its steps are logged at
// Info. A guest that moves stands still for both.
const slowCall = 100 * time.Millisecond

// steps are how long the steps of one Unstage or Promote took. A step lasts from the end of
// the one before, so that they add up to the whole call. It includes the wait for the
// plugin's state while another call saves that. A nil *steps measures nothing.
type steps struct {
	mu          sync.Mutex
	began, last time.Time
	took, busy  tally
}

// tally adds up values by name, in the order in which the names came first.
type tally struct {
	names  []string
	values map[string]int64
}

func (t *tally) add(name string, v int64) {
	if t.values == nil {
		t.values = map[string]int64{}
	}
	if _, ok := t.values[name]; !ok {
		t.names = append(t.names, name)
	}
	t.values[name] += v
}

func newSteps() *steps {
	now := time.Now()
	return &steps{began: now, last: now}
}

// done ends the step name. One that comes again adds to the first.
func (s *steps) done(name string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	s.took.add(name, int64(now.Sub(s.last)))
	s.last = now
}

// inUse counts that the kernel said in the step name that the device is in use. An unmap
// that nobody waits for any more may still call it.
func (s *steps) inUse(name string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.busy.add(name, 1)
}

// log says how long the call of attachment att took, which ended with err, and where. The
// step that failed is "failed".
func (s *steps) log(l *slog.Logger, call, att string, err error) {
	if err != nil {
		s.done("failed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	short := func(d time.Duration) time.Duration { return d.Round(100 * time.Microsecond) }
	var took, busy []any
	for _, name := range s.took.names {
		took = append(took, slog.Duration(name, short(time.Duration(s.took.values[name]))))
	}
	for _, name := range s.busy.names {
		busy = append(busy, slog.Int64(name, s.busy.values[name]))
	}
	all, level := time.Since(s.began), slog.LevelDebug
	if all > slowCall {
		level = slog.LevelInfo
	}
	// A group without attributes is left out.
	l.Log(context.Background(), level, "how long the call took", "call", call, "attachment", att, "took", short(all), slog.Group("steps", took...), slog.Group("busy", busy...))
}
