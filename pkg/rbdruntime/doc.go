// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package rbdruntime is ectobase's ERI VolumeRuntime on Ceph RBD (spec §3).
//
// Each volume is an RBD namespace, named by the volume id, in the pool of
// its VolumePool, holding the image "disk". The volume's record (its first
// size, its source, its import state, its attachments and the state of its
// ERI subject.Record) is the RADOS object "volume.<id>" in the provider's own
// namespace "_ectobase-system", as JSON: no attachment's key reaches it.
// Every call that reads or changes a record holds the record's advisory
// exclusive cls_lock, so updates are serialized per volume and survive
// restarts. The RBD image's own exclusive lock is the staging's kernel
// client's (krbd, mapped exclusive) while the volume is in use: the
// provider breaks it only for a holder it cut off (Fence).
//
// A holder ends in one of two ways (statement.go). Its host lets go of the
// volume and says so, signed: it is released, and leaves nothing behind in Ceph.
// Or a Fence cuts it off, and what does that stays until Ceph shows that the client can
// write no more (blockend.go), or an operator ends it. So does a release of a host that
// says that it has restarted since, or was cut off. No planned operation blocklists a
// client.
//
// Every verb of an attachment is judged by the subject.Record first, with the
// request as it was received, and the record's new state is stored in the same
// write as the volume's, before the call is OK. This is where a delegation is
// enforced: whose call it is, and up to which epoch. delegation.go has what the
// provider adds, clientaddr.go the address that each credential comes with, limit.go
// how many obligations one cell may have outstanding.
//
// A sourced volume is imported asynchronously from an OCI disk artifact
// (package ocidisk). Each attachment gets its own cephx user
// client.ecto-<attachment> whose caps cover only the objects of its
// volume's image, and no monitor command but reads (rbdconn.Caps). It also has an
// address made up for it, which every client that uses it states. Fence takes the
// fenced holders' caps and blocklists their addresses, until 2106 (the
// latest expiry Ceph represents): each entry is a fence obligation,
// recorded in the Ceph cluster's one fence record (home.go), checked by
// an auditor, and removed only on evidence: Ceph's own, or an operator's
// (blockend.go, obligations.go, release.go).
// DeleteVolume purges the namespace (every object, and the snapshots its
// images' headers name) without librbd, within each call's deadline, over
// as many calls as it takes. ectobase makes no snapshots: the provider
// removes those holders make.
package rbdruntime
