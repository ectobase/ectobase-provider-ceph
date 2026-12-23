// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package endtoend

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// mapByHand maps pub's image with the rbd CLI and the credential pub
// carries, no part of the provider involved, and unmaps it. It returns the
// CLI's error.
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
	image := fmt.Sprintf("%s/%s/%s", conn.Pool, conn.Namespace, conn.Image)
	out, err := exec.CommandContext(t.Context(), "rbd", "map", image, "--id", conn.User, "--keyfile", keyfile, "--mon-host", conn.MonHost,
		"--options", "noshare,ms_mode=prefer-crc,mount_timeout=10").CombinedOutput()
	if err != nil {
		return fmt.Errorf("rbd map: %w: %s", err, out)
	}
	dev := strings.TrimSpace(string(out[strings.LastIndex(strings.TrimSpace(string(out)), "\n")+1:]))
	info, err := os.ReadFile("/sys/bus/rbd/devices/" + strings.TrimPrefix(filepath.Base(dev), "rbd") + "/config_info")
	if err != nil || !strings.Contains(string(info), "name="+conn.User+",") {
		t.Fatalf("%q is not the mapping just made (%v): refusing to unmap it", dev, err)
	}
	if out, err := exec.Command("rbd", "unmap", dev).CombinedOutput(); err != nil {
		t.Fatalf("rbd unmap %s: %v: %s", dev, err, out)
	}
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
	if _, err := h.vn.Stage(t.Context(), &volumepluginv1alpha1.StageRequest{AttachmentId: authorized.AttachmentId, VolumeId: authorized.VolumeId, Epoch: 1, Mode: active, Connection: delivered.GetConnection()}); err == nil {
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
	st, err := h.vn.Stage(t.Context(), &volumepluginv1alpha1.StageRequest{AttachmentId: authorized.AttachmentId, VolumeId: authorized.VolumeId, Epoch: 1, Mode: active, Connection: again.GetConnection()})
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
