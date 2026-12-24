// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package endtoend

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// v2Addr is a monitor's msgr2 address in a mon_host.
var v2Addr = regexp.MustCompile(`v2:(\[[0-9a-f:]+\]:\d+|[\d.]+:\d+)`)

// mapByHand maps pub's image with everything that the credential pub carries, no
// part of the provider involved, and unmaps it. Through sysfs, as the rbd CLI
// states no address of its own: the monitors do not serve it. It returns the
// kernel's error.
func mapByHand(t *testing.T, pub *volumeruntimev1alpha1.PublishResponse) error {
	t.Helper()
	conn, err := rbdconn.Parse(pub.GetConnection())
	if err != nil {
		t.Fatal(err)
	}
	keyfile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyfile, []byte(conn.Key), 0o600); err != nil {
		t.Fatal(err)
	}
	var mons []string
	for _, m := range v2Addr.FindAllStringSubmatch(conn.MonHost, -1) {
		mons = append(mons, m[1])
	}
	ip := conn.Address.String()
	if conn.Address.Is6() {
		ip = "[" + ip + "]"
	}
	add := fmt.Sprintf("%s name=%s,key=client.%[2]s,noshare,ms_mode=prefer-crc,mount_timeout=10,_pool_ns=%s,ip=%s %s %s -", strings.Join(mons, ","), conn.User, conn.Namespace, ip, conn.Pool, conn.Image)
	out, err := exec.CommandContext(t.Context(), "keyctl", "session", "by-hand", "sh", "-c",
		`base64 -d < "$0" | keyctl padd ceph "client.$1" @s > /dev/null && echo "$2" > /sys/bus/rbd/add_single_major`, keyfile, conn.User, add).CombinedOutput()
	if err != nil {
		return fmt.Errorf("mapping by hand: %w: %s", err, out)
	}
	infos, err := filepath.Glob("/sys/bus/rbd/devices/*/config_info")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range infos {
		if info, err := os.ReadFile(path); err == nil && strings.Contains(string(info), "name="+conn.User+",") {
			err := error(unix.EBUSY)
			for deadline := time.Now().Add(time.Minute); errors.Is(err, unix.EBUSY) && time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
				err = os.WriteFile("/sys/bus/rbd/remove_single_major", []byte(filepath.Base(filepath.Dir(path))), 0) // udev may still look at the device.
			}
			if err != nil {
				t.Fatalf("unmapping %s: %v", path, err)
			}
			return nil
		}
	}
	t.Fatalf("no mapping of %s among %v", conn.User, infos)
	return nil
}

// TestIncidentBetweenBindingAndStage is M4's decisive test (plan §5.3): a
// volume is published and its host bound, and a fence integrity incident
// opens before the host stages it. The host has no backend access, whether
// or not it was authorized before the incident: not through the plugin, and
// not by hand with everything that was delivered to it. A workload that runs
// writes on, and the host is authorized anew once an operator acknowledged
// the incident.
func TestIncidentBetweenBindingAndStage(t *testing.T) {
	p := newProvider(t)
	h := newHost(t, "host-A")
	addr := eritest.HostAddr(t, cephtest.Shared(t).MonHost)
	publish := func(vol string) *volumeruntimev1alpha1.PublishRequest {
		t.Helper()
		req := &volumeruntimev1alpha1.PublishRequest{AttachmentId: id("att"), VolumeId: vol, Epoch: 1, Mode: active}
		pub, err := p.vr.Publish(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		if len(pub.GetConnection().GetCredential()) != 0 {
			t.Fatal("Publish answered a credential")
		}
		return req
	}
	running := p.attach(t, h, p.volume(t, 64<<20), 1, active)
	bound := publish(p.volume(t, 64<<20))
	authorized := publish(p.volume(t, 64<<20))
	control := publish(p.volume(t, 64<<20))
	delivered, err := eritest.PublishBound(t.Context(), p.vr, authorized, h.name, addr)
	if err != nil {
		t.Fatal(err)
	}
	// The same steps by hand reach the backend while there is no incident.
	if c, err := eritest.PublishBound(t.Context(), p.vr, control, h.name, addr); err != nil {
		t.Fatal(err)
	} else if err := mapByHand(t, c); err != nil {
		t.Fatalf("an authorized host's map by hand: %v", err)
	}

	// The incident: a fenced client's blocklist entry is removed out of
	// band, so the provider cannot prove the client stayed excluded.
	fenced := p.attach(t, h, p.volume(t, 64<<20), 1, active)
	if _, err := p.vr.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: fenced.vol, UpToEpoch: 1, Reason: "Manual"}); err != nil {
		t.Fatal(err)
	}
	obs, _, err := p.rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	removed := 0
	for _, o := range obs {
		if o.Holder != "attachment/"+fenced.id {
			continue
		}
		cmd, err := json.Marshal(map[string]string{"prefix": "osd blocklist", "blocklistop": "rm", "addr": strings.TrimPrefix(o.Entry, "addr ")})
		if err != nil {
			t.Fatal(err)
		}
		if _, info, err := cephtest.Shared(t).Admin(t).MonCommand(cmd); err != nil {
			t.Fatalf("removing %s: %v (%s)", o.Entry, err, info)
		}
		removed++
	}
	if removed == 0 {
		t.Fatalf("the Fence left no obligation of attachment %s: %+v", fenced.id, obs)
	}
	if _, err := p.rt.AuditFences(t.Context()); err != nil {
		t.Fatal(err)
	}
	fi, err := p.rt.FenceIntegrity(t.Context())
	if err != nil || fi.Healthy || len(fi.Open) == 0 {
		t.Fatalf("FenceIntegrity %+v, %v; want an open incident", fi, err)
	}

	// Bound, not authorized before the incident: nothing is issued.
	auth, err := p.vr.AuthorizeHost(t.Context(), eritest.Bind(bound, h.name, addr))
	if eristatus.Reason(err) != eristatus.ReasonIntegrityIncident || len(auth.GetCredential()) != 0 {
		t.Fatalf("AuthorizeHost under the incident: %v, want INTEGRITY_INCIDENT", err)
	}
	// Authorized before it: what was delivered is useless.
	if _, err := h.vn.Stage(t.Context(), &volumepluginv1alpha1.StageRequest{AttachmentId: authorized.AttachmentId, VolumeId: authorized.VolumeId, Epoch: 1, Mode: active, Connection: delivered.GetConnection(), Host: eritest.Incarnation(h.name)}); err == nil {
		t.Fatal("the host staged the volume after the incident")
	}
	if err := mapByHand(t, delivered); err == nil {
		t.Fatal("the delivered credential maps the volume by hand after the incident")
	}
	if err := tryWrite(running.disk, block(1), blockSize); err != nil {
		t.Fatalf("a running workload's write under the incident: %v", err)
	}

	var open []string
	for _, i := range fi.Open {
		open = append(open, i.ID)
	}
	if _, err := p.rt.AcknowledgeIncident(t.Context(), open, "checked by the test"); err != nil {
		t.Fatal(err)
	}
	again, err := eritest.PublishBound(t.Context(), p.vr, authorized, h.name, addr)
	if err != nil {
		t.Fatalf("authorizing the host after the incident: %v", err)
	}
	st, err := h.vn.Stage(t.Context(), &volumepluginv1alpha1.StageRequest{AttachmentId: authorized.AttachmentId, VolumeId: authorized.VolumeId, Epoch: 1, Mode: active, Connection: again.GetConnection(), Host: eritest.Incarnation(h.name)})
	if err != nil || st.GetDevice().GetBlockPath() == "" {
		t.Fatalf("Stage after the incident: %v", err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		_, err := h.vn.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: authorized.AttachmentId, VolumeId: authorized.VolumeId, Epoch: 1})
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
	}
}
