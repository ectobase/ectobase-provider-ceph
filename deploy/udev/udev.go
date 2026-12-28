// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package udev has the udev rules for a host, for the tests.
package udev

import _ "embed"

// DisksFile is the name of the rule Disks.
const DisksFile = "59-ectobase-disks.rules"

// Disks keeps a host off the content of the guests' disks.
//
//go:embed 59-ectobase-disks.rules
var Disks string
