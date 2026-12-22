// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package krbdplugin is ectobase's ERI VolumePlugin for Ceph RBD (spec §11): it
// stages a published ceph-rbd volume on its host as a kernel RBD block
// device, /dev/rbd<N>, that the hypervisor opens as a block_path. Each
// staging is one krbd mapping, made as the attachment's own cephx user
// with its own kernel client (noshare), so a Fence of one attachment never
// cuts off another. A read-write mapping is exclusive: it takes the
// image's exclusive lock when made and never gives it up on request. A
// read-write live migration target is staged read-only under a
// device-mapper device, which its Promote swaps onto an exclusive
// read-write mapping (target.go).
//
// The key reaches the kernel through a keyring, never a command line: the
// agent adds it as a "ceph" key to the keyring of the OS thread that writes
// the mapping (the goroutine locked to it), names it in the mapping's
// options, and invalidates it as soon as the write returns, a timeout of a
// few seconds its backstop; the kernel client keeps its copy. Nothing on
// disk holds it. A migration target's key is held in root's user keyring
// until its Promote (keyring.go).
//
// The state directory holds node.json only: the node-tier tracker, the
// staging requests without their credentials, each staging's device id,
// and the released stagings. Mappings outlive the agent and are re-adopted
// from sysfs. The default state directory is on /run, a tmpfs: a host
// reboot clears the node-tier tombstones and active epochs together with
// the mappings. The central tier's fencing still holds.
//
// The agent needs root (CAP_SYS_ADMIN) to map and unmap.
package krbdplugin
