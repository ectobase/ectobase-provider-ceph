// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package faults injects failures at named points, for the crash tests of
// the writer handoff (rbdruntime's Promote, krbdplugin's Promote): a test
// sets a point, and the code that passes it fails there, as a crash at that
// point would leave things. Nothing sets a point in production: Hit is then
// a map lookup that finds nothing.
package faults

import "sync"

var (
	mu     sync.Mutex
	points = map[string]func() error{}
)

// Set makes Hit(name) return f's error, until the returned reset.
func Set(name string, f func() error) (reset func()) {
	mu.Lock()
	defer mu.Unlock()
	points[name] = f
	return func() {
		mu.Lock()
		defer mu.Unlock()
		delete(points, name)
	}
}

// Hit returns the error of the point name, nil when none is set.
func Hit(name string) error {
	mu.Lock()
	f := points[name]
	mu.Unlock()
	if f == nil {
		return nil
	}
	return f()
}
