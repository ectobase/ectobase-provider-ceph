// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/sys/unix"
)

// Hosts put devices of their own on a guest's disk: a map for each partition, a volume
// group that the guest has there. Such a device has the disk open for as long as it
// exists. Nobody on the host needs it once the VM is over, so Unstage removes it.
//
// It is removed only if everything below it, all the way down, is the attachment's: a
// guest writes on its disk what it likes, also that a volume group goes on on a disk of
// the host. And only while nobody has it open: the kernel refuses else. So it has no
// write under way.
//
// And only if it is of a type that keeps nothing in memory (plainTypes). The kernel writes
// that out when such a device goes: the metadata of a cache, say, as it was when the host
// started it, over what the guest wrote since.
//
// Whatever else holds the disk is named in the error, for an operator.

// plainTypes are the types of targets that only pass requests on. LVM makes its usual
// volumes, and every host its maps of partitions, of these.
var plainTypes = []string{"linear", "striped"}

// blockDevs is what the kernel says of block devices. A device goes by its name in
// /sys/class/block.
type blockDevs struct {
	sys string // /sys
	dm  devMapper
	// remove runs the removal of a device-mapper device, which may wait in the kernel.
	// what names the device for good.
	remove func(what string, call func() error) error
}

// dmDevice is the name of the device-mapper device with number dev.
func dmDevice(dev uint64) string { return fmt.Sprintf("dm-%d", unix.Minor(dev)) }

func (b *blockDevs) path(dev string, elem ...string) string {
	return filepath.Join(append([]string{b.sys, "class/block", dev}, elem...)...)
}

func (b *blockDevs) read(dev string, elem ...string) string {
	s, _ := os.ReadFile(b.path(dev, elem...))
	return strings.TrimSpace(string(s))
}

// list is the devices in dev's directory dir. None if dev is gone.
func (b *blockDevs) list(dev, dir string) (devs []string, err error) {
	entries, err := os.ReadDir(b.path(dev, dir))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	for _, e := range entries {
		devs = append(devs, e.Name())
	}
	return devs, nil
}

// parts is dev and its partitions.
func (b *blockDevs) parts(dev string) []string {
	parts := []string{dev}
	files, _ := filepath.Glob(b.path(dev, dev+"*", "partition"))
	for _, f := range files {
		parts = append(parts, filepath.Base(filepath.Dir(f)))
	}
	return parts
}

// disk is the disk of dev, if that is a partition.
func (b *blockDevs) disk(dev string) (string, bool) {
	if b.read(dev, "partition") == "" {
		return "", false
	}
	real, err := filepath.EvalSymlinks(b.path(dev))
	return filepath.Base(filepath.Dir(real)), err == nil
}

// holders are the devices on dev, or on one of its partitions.
func (b *blockDevs) holders(dev string) (hs []string, err error) {
	for _, p := range b.parts(dev) {
		on, err := b.list(p, "holders")
		if err != nil {
			return nil, err
		}
		hs = append(hs, on...)
	}
	slices.Sort(hs)
	return slices.Compact(hs), nil
}

// other is a device at the bottom of dev that is none of ours; "" if there is none.
func (b *blockDevs) other(dev string, ours []string) (string, error) {
	if slices.Contains(ours, dev) {
		return "", nil
	}
	if disk, ok := b.disk(dev); ok {
		o, err := b.other(disk, ours)
		if o == disk {
			o = dev
		}
		return o, err
	}
	below, err := b.list(dev, "slaves")
	if err != nil {
		return "", err
	}
	if len(below) == 0 {
		return dev, nil
	}
	for _, d := range below {
		if o, err := b.other(d, ours); err != nil || o != "" {
			return o, err
		}
	}
	return "", nil
}

// clear removes what others put on dev, the topmost first, and says of each device that
// stays why. ours are the attachment's own devices.
func (b *blockDevs) clear(dev string, ours []string) (stays []string) {
	hs, err := b.holders(dev)
	if err != nil {
		return []string{err.Error()}
	}
	for _, h := range hs {
		if slices.Contains(ours, h) {
			continue
		}
		for _, s := range b.take(h, ours) {
			if !slices.Contains(stays, s) { // It may stand on two of them.
				stays = append(stays, s)
			}
		}
	}
	return stays
}

// take removes dev, and what is on it.
func (b *blockDevs) take(dev string, ours []string) (stays []string) {
	name, uuid := b.read(dev, "dm/name"), b.read(dev, "dm/uuid")
	what := dev
	if name != "" {
		what = fmt.Sprintf("%s %q", dev, name) // A guest may have chosen it.
	}
	switch other, err := b.other(dev, ours); {
	case err != nil:
		return []string{fmt.Sprintf("%s: %v", what, err)}
	case other == dev:
		return nil // It went meanwhile: a device on another has one below it.
	case other != "":
		return []string{fmt.Sprintf("%s, which is also on %s", what, other)}
	}
	if stays := b.clear(dev, ours); len(stays) > 0 {
		return stays
	}
	if name == "" {
		return []string{what + ", which is not of device-mapper"}
	}
	types, err := b.dm.Types(name)
	if err != nil {
		return []string{fmt.Sprintf("%s: %v", what, err)}
	}
	for _, t := range types {
		if !slices.Contains(plainTypes, t) {
			return []string{fmt.Sprintf("%s, which is of type %s", what, t)}
		}
	}
	// The number, and what is below it, may be another device's by now. A UUID is no
	// two devices' at a time, and stays with one.
	if b.read(dev, "dm/name") != name || b.read(dev, "dm/uuid") != uuid {
		return nil
	}
	err = b.remove(name+"/"+uuid, func() error {
		if uuid == "" {
			return b.dm.Remove(name)
		}
		return b.dm.RemoveUUID(uuid)
	})
	switch {
	case errors.Is(err, errBusy):
		return []string{strings.Join(append([]string{what + ", which is open"}, b.users(dev)...), ", ")}
	case err != nil:
		return []string{fmt.Sprintf("%s: %v", what, err)}
	}
	return nil
}

// users is who has dev or one of its partitions open, of those that the kernel names: a
// loop device, or a mount that the plugin sees. In a pod it sees none of the host's.
func (b *blockDevs) users(dev string) (us []string) {
	numbers := map[string]bool{}
	for _, p := range b.parts(dev) {
		if n := b.read(p, "dev"); n != "" {
			numbers[n] = true
		}
	}
	loops, _ := filepath.Glob(filepath.Join(b.sys, "block/loop*/loop/backing_file"))
	for _, l := range loops {
		file, _ := os.ReadFile(l)
		if n, err := nodeDev(strings.TrimSpace(string(file))); err == nil && numbers[fmt.Sprintf("%d:%d", unix.Major(n), unix.Minor(n))] {
			us = append(us, "used by "+filepath.Base(filepath.Dir(filepath.Dir(l))))
		}
	}
	mounts, _ := os.ReadFile("/proc/self/mountinfo")
	for line := range strings.Lines(string(mounts)) {
		// "<id> <parent> <major>:<minor> <root> <mount point> ..."
		if f := strings.Fields(line); len(f) > 4 && numbers[f[2]] {
			us = append(us, "mounted at "+f[4])
		}
	}
	return us
}

// foreign is clear for attachment att, whose dm device is d: on is d's device, or the
// mapping, that is to be let go of.
func (n *Plugin) foreign(on string, att string, d *dmState) []string {
	ms, err := n.mappingsOf(att)
	if err != nil {
		return []string{err.Error()}
	}
	var ours []string
	for _, m := range ms {
		ours = append(ours, filepath.Base(n.k.Device(m.ID)))
	}
	info, err := n.verifyDM(d)
	if err != nil {
		return []string{err.Error()}
	}
	if info.Exists {
		ours = append(ours, dmDevice(info.Dev))
	}
	return n.blocks.clear(on, ours)
}

// busy is errBusy that names what holds the device dev: stays, or who has it open.
func (n *Plugin) busy(dev string, stays []string) error {
	if len(stays) == 0 {
		stays = n.blocks.users(dev)
	}
	if len(stays) == 0 {
		return errBusy
	}
	return fmt.Errorf("%w: %s", errBusy, strings.Join(stays, "; "))
}
