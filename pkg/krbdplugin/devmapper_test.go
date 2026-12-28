// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"encoding/binary"
	"testing"
)

// TestAResumeTellsUdevToLeaveTheDeviceAlone: the only request with an event that udev
// goes by. The kernel takes the flags from event_nr, which is the number of an event in
// every other request.
func TestAResumeTellsUdevToLeaveTheDeviceAlone(t *testing.T) {
	const eventNr = 32 // in struct dm_ioctl
	for what, c := range map[string]struct {
		nr   uintptr
		flag uint32
		want uint32
	}{
		"resume":  {dmDevSuspend, 0, 0x004e0000},
		"suspend": {dmDevSuspend, dmSuspendFlag, 0},
		"load":    {dmTableLoad, 0, 0},
		"remove":  {dmDevRemove, 0, 0},
	} {
		if got := binary.LittleEndian.Uint32(dmRequest(c.nr, "ectobase-a", "", c.flag, nil, 0)[eventNr:]); got != c.want {
			t.Errorf("%s: event_nr %#x, want %#x", what, got, c.want)
		}
	}
}
