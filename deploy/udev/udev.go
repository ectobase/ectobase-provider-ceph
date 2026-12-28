// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package udev has the udev rule that the volumeplugin installs on its host
// (krbdplugin.InstallUdevRule).
package udev

import _ "embed"

// DisksFile is the name of the rule Disks.
const DisksFile = "59-ectobase-disks.rules"

// Disks keeps a host off the content of the guests' disks.
//
//go:embed 59-ectobase-disks.rules
var Disks string
