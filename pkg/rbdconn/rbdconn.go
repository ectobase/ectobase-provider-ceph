// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package rbdconn is the ceph-rbd VolumeConnection rbdruntime publishes and
// qsdnode stages (spec §3): driver "ceph-rbd", handle
// <pool>/<namespace>/<image>, attributes mon_host and cluster_fsid, and the
// attachment's cephx key as the credential. The cephx user is not in the
// connection: it is derived from the attachment id (User).
package rbdconn

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

const (
	// Driver is the VolumeConnection driver.
	Driver = "ceph-rbd"
	// AttrMonHost is the attribute with the cluster's mon_host.
	AttrMonHost = "mon_host"
	// AttrClusterFSID is the attribute with the cluster's fsid.
	AttrClusterFSID = "cluster_fsid"

	userPrefix = "ecto-"
)

var idPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)

// ValidID reports whether id can name a volume or an attachment: it becomes
// an RBD namespace, part of a cephx user name and a directory name.
func ValidID(id string) bool { return idPattern.MatchString(id) }

// User is attachment id's cephx user, without "client.".
func User(attachmentID string) string { return userPrefix + attachmentID }

// AttachmentOf returns the attachment id of a cephx entity name
// ("client.ecto-<id>"), and false for any other entity.
func AttachmentOf(entity string) (string, bool) {
	id, ok := strings.CutPrefix(entity, "client."+userPrefix)
	return id, ok && id != ""
}

// Connection is a decoded ceph-rbd VolumeConnection.
type Connection struct {
	Pool, Namespace, Image string
	MonHost, FSID          string
	// Key is the attachment's cephx key. Never log it.
	Key string
}

// Handle is <pool>/<namespace>/<image>.
func (c Connection) Handle() string { return c.Pool + "/" + c.Namespace + "/" + c.Image }

// Proto encodes c.
func (c Connection) Proto() *corev1alpha1.VolumeConnection {
	return &corev1alpha1.VolumeConnection{
		Driver:     Driver,
		Handle:     c.Handle(),
		Attributes: map[string]string{AttrMonHost: c.MonHost, AttrClusterFSID: c.FSID},
		Credential: []byte(c.Key),
	}
}

// Parse decodes a ceph-rbd connection. Its errors never contain the
// credential.
func Parse(vc *corev1alpha1.VolumeConnection) (Connection, error) {
	if vc == nil {
		return Connection{}, errors.New("no connection")
	}
	if vc.GetDriver() != Driver {
		return Connection{}, fmt.Errorf("connection driver %q, want %s", vc.GetDriver(), Driver)
	}
	parts := strings.Split(vc.GetHandle(), "/")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return Connection{}, fmt.Errorf("handle %q is not <pool>/<namespace>/<image>", vc.GetHandle())
	}
	c := Connection{
		Pool: parts[0], Namespace: parts[1], Image: parts[2],
		MonHost: vc.GetAttributes()[AttrMonHost],
		FSID:    vc.GetAttributes()[AttrClusterFSID],
		Key:     string(vc.GetCredential()),
	}
	if c.MonHost == "" {
		return Connection{}, fmt.Errorf("the connection has no %s attribute", AttrMonHost)
	}
	if c.Key == "" {
		return Connection{}, errors.New("the connection has no credential")
	}
	// The values end up in a ceph.conf, a keyring and qemu options.
	for name, v := range map[string]string{"handle": vc.GetHandle(), AttrMonHost: c.MonHost, AttrClusterFSID: c.FSID, "credential": c.Key} {
		if strings.ContainsAny(v, "\r\n") {
			return Connection{}, fmt.Errorf("the connection's %s contains a line break", name)
		}
	}
	return c, nil
}
