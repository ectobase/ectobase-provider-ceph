// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ocitest

// Pid is the registry process's pid; Dir its storage.
func (r *Registry) Pid() int    { return r.cmd.Process.Pid }
func (r *Registry) Dir() string { return r.dir }
