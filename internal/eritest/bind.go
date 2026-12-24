// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package eritest

import (
	"context"
	"net"
	"os"
	"regexp"
	"strings"
	"testing"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// v4 is an IPv4 address with its port, as a mon_host lists it.
var v4 = regexp.MustCompile(`\d+\.\d+\.\d+\.\d+:\d+`)

var v6 = regexp.MustCompile(`\[[0-9a-f:]+\]:\d+`)

func firstAddr(monHost string) string {
	if a := v4.FindString(monHost); a != "" {
		return a
	}
	return v6.FindString(monHost)
}

// HostAddr is the address this host reaches the cluster of monHost from:
// the storage address its kernel's and its processes' clients have.
func HostAddr(t testing.TB, monHost string) string {
	t.Helper()
	conn, err := net.Dial("udp", firstAddr(monHost)) // sends nothing
	if err != nil {
		t.Fatalf("finding the address toward %s: %v", monHost, err)
	}
	defer func() { _ = conn.Close() }()
	return conn.LocalAddr().(*net.UDPAddr).IP.String()
}

// bootID is the id of this machine's boot, which every plugin of the tests reads too.
var bootID = func() string {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		panic(err)
	}
	return strings.TrimSpace(string(b))
}()

// Incarnation is host in one generation of this machine's boot, always the same.
func Incarnation(host string) *corev1alpha1.HostIncarnation {
	return &corev1alpha1.HostIncarnation{Name: host, Uid: host + "-uid", Generation: bootID + "." + host}
}

// Bind is the first host binding of the attachment pub publishes, to host
// at addr, as core's volumeprovider authorizes it.
func Bind(pub *volumeruntimev1alpha1.PublishRequest, host, addr string) *volumeruntimev1alpha1.AuthorizeHostRequest {
	return &volumeruntimev1alpha1.AuthorizeHostRequest{
		AttachmentId: pub.GetAttachmentId(), VolumeId: pub.GetVolumeId(), Epoch: pub.GetEpoch(), Mode: pub.GetMode(), ReadOnly: pub.GetReadOnly(),
		Host: Incarnation(host), Addresses: []string{addr},
		CellUid: "cell-uid", InstanceUid: "instance-uid", MachineEpoch: 1, BindingRevision: 1,
	}
}

// PublishBound publishes pub, authorizes host at addr for it, and returns
// the connection the host stages: the published one, with the credential.
func PublishBound(ctx context.Context, vr volumeruntimev1alpha1.VolumeRuntimeClient, pub *volumeruntimev1alpha1.PublishRequest, host, addr string) (*volumeruntimev1alpha1.PublishResponse, error) {
	resp, err := vr.Publish(ctx, pub)
	if err != nil {
		return nil, err
	}
	auth, err := vr.AuthorizeHost(ctx, Bind(pub, host, addr))
	if err != nil {
		return nil, err
	}
	resp.Connection.Credential = auth.GetCredential()
	return resp, nil
}

// Promote is the Promote of attachment att on the binding of Bind.
func Promote(att, vol string, epoch int64, host string) *volumeruntimev1alpha1.PromoteRequest {
	return &volumeruntimev1alpha1.PromoteRequest{AttachmentId: att, VolumeId: vol, Epoch: epoch,
		Host: Incarnation(host), BindingRevision: 1}
}
