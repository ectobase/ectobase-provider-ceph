// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package qsdnode is ectobase's ERI VolumeNode for Ceph RBD (spec §4): it
// stages a published ceph-rbd volume on its host as a vhost-user-blk socket
// that cloud-hypervisor opens. Each staging is one qemu-storage-daemon, which
// opens the image with librbd as the attachment's cephx user.
//
// Everything lives in the state directory: node.json (the node-tier
// tracker, the staging requests and the released stagings) and, under att/,
// one directory per attachment with ceph.conf, keyring, vhost.sock, qsd.pid
// and qsd.log. The subdirectory keeps an attachment id from colliding with
// the node's own files. node.json holds no credential: the key is only in the
// staging's keyring, while the staging lives.
//
// The default state directory is on /run, a tmpfs: a host reboot clears the
// node-tier tombstones and active epochs together with the daemons, which
// die with the host. That is acceptable: no staging survives to be
// confused, and the central tier's fencing still holds. Daemons run in
// their own process groups and outlive the node agent, which re-adopts them
// when it starts.
package qsdnode
