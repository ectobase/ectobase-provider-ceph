// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package krbdplugin is ectobase's ERI VolumePlugin for Ceph RBD (spec §11): it
// stages a published ceph-rbd volume on its host as a block
// device that the hypervisor opens as a block_path. Each
// staging is one krbd mapping, made as the attachment's own cephx user
// with its own kernel client (noshare), so a Fence of one attachment never
// cuts off another. A read-write mapping is exclusive: it takes the
// image's exclusive lock when made and never gives it up on request. The
// hypervisor gets a device-mapper device over it (dm.go), of a read-only
// staging the mapping itself, /dev/rbd<N>.
//
// Unstage flushes the device, waits until Ceph has answered its every request,
// removes it, and signs how that went (unstage.go): on that word the backend
// gives the volume to another host.
//
// The key reaches the kernel through a keyring, never a command line: the
// agent adds it as a "ceph" key to the keyring of the OS thread that writes
// the mapping (the goroutine locked to it), names it in the mapping's
// options, and invalidates it as soon as the write returns, a timeout of a
// few seconds its backstop; the kernel client keeps its copy. Nothing on
// disk holds it. A migration target's key is held in root's user keyring
// until its Promote (keyring.go).
//
// The state directory holds node.json: the node-tier tracker, the
// staging requests without their credentials, each staging's device id,
// and a record of every attachment ever staged, which outlives its staging: a
// repeated Unstage says the same. Mappings outlive the agent and are re-adopted
// from sysfs. A reboot of the host takes the mappings and leaves the state, so
// that the plugin then says that it does not know how a guest's last writes
// ended. A state that is lost is not a new host's: until somebody says that the
// host is new (InitState), nothing is staged and no release is clean. The
// directory must be on a disk (CheckStateDir).
//
// The agent needs root (CAP_SYS_ADMIN) to map and unmap.
package krbdplugin
