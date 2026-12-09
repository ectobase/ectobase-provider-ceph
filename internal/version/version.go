// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package version names the provider and its build.
package version

// Provider is the name every ERI endpoint of this provider reports through
// Identity.
const Provider = "ceph.ectobase.dev"

// Version is the build's version, set at link time with
// -ldflags "-X github.com/ectobase/ectobase-provider-ceph/internal/version.Version=<v>".
var Version = "dev"
