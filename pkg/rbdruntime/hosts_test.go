// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"
	"google.golang.org/protobuf/proto"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
)

// The tests' hosts: they let go of an attachment by a signed statement.

const (
	flushed     = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED
	neverStaged = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED
	unsure      = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE
)

// testCAs makes up the CA of every cell a test names, and its hosts'
// certificates.
type testCAs struct {
	mu      sync.Mutex
	cas     map[string]*testCA
	signers map[[2]string]*statement.Signer
}

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

var cellCAs = &testCAs{cas: map[string]*testCA{}, signers: map[[2]string]*statement.Signer{}}

// newCert makes a certificate signed by ca, or by itself without one.
func newCert(tmpl *x509.Certificate, ca *testCA) (*testCA, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	tmpl.SerialNumber = big.NewInt(time.Now().UnixNano())
	tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(24*time.Hour)
	if ca == nil {
		ca = &testCA{cert: tmpl, key: key}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	return &testCA{cert: cert, key: key}, err
}

// ca returns cell's CA. The caller holds c.mu.
func (c *testCAs) ca(cell string) (*testCA, error) {
	if ca := c.cas[cell]; ca != nil {
		return ca, nil
	}
	ca, err := newCert(&x509.Certificate{Subject: pkix.Name{CommonName: "cell " + cell}, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}, nil)
	if err == nil {
		c.cas[cell] = ca
	}
	return ca, err
}

// roots is a Config.CellCA.
func (c *testCAs) roots(cell string) (*x509.CertPool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ca, err := c.ca(cell)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	return pool, nil
}

// sign signs st as the plugin of its host, in cell.
func (c *testCAs) sign(cell string, st *corev1alpha1.ReleaseStatement) (*corev1alpha1.SignedStatement, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	who := [2]string{cell, st.GetHost().GetName()}
	if c.signers[who] == nil {
		ca, err := c.ca(cell)
		if err != nil {
			return nil, err
		}
		leaf, err := newCert(&x509.Certificate{Subject: pkix.Name{CommonName: statement.UserPrefix + who[1], Organization: []string{statement.Group}},
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{statement.KeyUsage}}, ca)
		if err != nil {
			return nil, err
		}
		key, err := x509.MarshalPKCS8PrivateKey(leaf.key)
		if err != nil {
			return nil, err
		}
		if c.signers[who], err = statement.NewSigner(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.cert.Raw}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})); err != nil {
			return nil, err
		}
	}
	return c.signers[who].Sign(st)
}

// recordRead reads volume id's record, nil if there is none.
func recordRead(rt *Runtime, id string) (*record, error) {
	_, end, err := rt.calls.enter(context.Background())
	if err != nil {
		return nil, err
	}
	defer end()
	ns, oid := recordRef(id)
	ioctx, err := rt.cluster.ioctx(ns)
	if err != nil {
		return nil, err
	}
	defer ioctx.Destroy()
	rec, _, err := readRecord(ioctx.IOContext, oid)
	return rec, err
}

// says is what the host on record of attachment att says: outcome, settled, of
// clients. It is nil if no host was given a credential.
func says(rt *Runtime, att, id string, outcome corev1alpha1.ReleaseOutcome, settled bool, clients ...string) ([]*corev1alpha1.SignedStatement, error) {
	return saysOf(rt, att, id, &corev1alpha1.ReleaseStatement{Outcome: outcome, Settled: settled, Clients: clients})
}

// saysOf signs st as the host on record of attachment att, about its binding.
func saysOf(rt *Runtime, att, id string, st *corev1alpha1.ReleaseStatement) ([]*corev1alpha1.SignedStatement, error) {
	rec, err := recordRead(rt, id)
	if err != nil || rec == nil || rec.Attachments[att] == nil || !rec.Attachments[att].given() {
		return nil, err
	}
	a := rec.Attachments[att]
	st.VolumeId, st.AttachmentId, st.Epoch, st.BindingRevision, st.BootId = id, att, a.Epoch, a.Binding.Revision, "test"
	st.Host = &corev1alpha1.HostIncarnation{Name: a.Binding.HostName, Uid: a.Binding.HostUID, Generation: a.Binding.Generation}
	signed, err := cellCAs.sign(a.Binding.CellUID, st)
	return []*corev1alpha1.SignedStatement{signed}, err
}

// clientsOf are the clients of attachment att that its host knows: those on
// record, and those with a session of its user.
func clientsOf(rt *Runtime, att, id string) ([]string, error) {
	rec, err := recordRead(rt, id)
	if err != nil || rec == nil || rec.Attachments[att] == nil {
		return nil, err
	}
	a := rec.Attachments[att]
	ss, err := rt.cluster.sessions()
	if err != nil {
		return nil, err
	}
	clients := slices.Clone(a.Clients)
	for _, s := range ss {
		if s.Entity == a.entity(att) {
			clients = mergeAddrs(clients, s.Addrs)
		}
	}
	return clients, nil
}

// letsGo is the statement of attachment att's host that every client of it is
// gone, flushed.
func letsGo(rt *Runtime, att, id string) ([]*corev1alpha1.SignedStatement, error) {
	clients, err := clientsOf(rt, att, id)
	if err != nil {
		return nil, err
	}
	return says(rt, att, id, flushed, true, clients...)
}

// unpublish releases attachment att on its host's word, or after a Fence without
// it: then its obligations stay.
func unpublish(rt *Runtime, att, id string) error {
	rec, err := recordRead(rt, id)
	if err != nil {
		return err
	}
	req := &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: att, VolumeId: id, Epoch: epochOf(att), Delegation: refIn(rec, id, att)}
	if rec != nil && rec.Attachments[att] != nil && rec.Attachments[att].Epoch > rec.Tracker.FencedUpTo {
		if req.Statements, err = letsGo(rt, att, id); err != nil {
			return err
		}
	}
	_, err = rt.Unpublish(context.Background(), req)
	return err
}

// rebind authorizes req, a newer binding, once the host of the one on record let
// go.
func rebind(t testing.TB, rt *Runtime, req *volumeruntimev1alpha1.AuthorizeHostRequest) string {
	t.Helper()
	return authorize(t, rt, letGoFor(t, rt, req))
}

// letGoFor is req with the statement of the host on record.
func letGoFor(t testing.TB, rt *Runtime, req *volumeruntimev1alpha1.AuthorizeHostRequest) *volumeruntimev1alpha1.AuthorizeHostRequest {
	t.Helper()
	signed, err := letsGo(rt, req.GetAttachmentId(), req.GetVolumeId())
	if err != nil {
		t.Fatal(err)
	}
	req = proto.CloneOf(req)
	req.Statements = signed
	return req
}

// blocklistOf is the OSD blocklist, sorted: what a test compares to show that a
// call added nothing.
func blocklistOf(t testing.TB) []string {
	t.Helper()
	listed := append(blocklisted(t), blocklistedRanges(t)...)
	slices.Sort(listed)
	return listed
}

// connectAs connects a client with credential that writes the volume's image, if
// it may, and returns its name once the monitors list its session.
func connectAs(t *testing.T, rt *Runtime, credential, id string) string {
	t.Helper()
	_, name := connectClient(t, rt, credential, id)
	return name
}

func connectClient(t *testing.T, rt *Runtime, credential, id string) (*rados.Conn, string) {
	t.Helper()
	conn, err := cephtest.Shared(t).ConnectWith(credential)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Shutdown)
	if user, _, _ := splitCredential(t, credential); strings.Contains(osdCapsOf(t, user), "rwx") {
		newWriter(t, conn, id)
	}
	var name string
	waitSession(t, rt, int64(conn.GetInstanceID()), func(s *monSession) bool { //nolint:gosec // A global id.
		if s == nil || len(s.Addrs) == 0 {
			return false
		}
		name, err = canonAddr(s.Addrs[0])
		return err == nil
	})
	return conn, name
}

// waitSession waits until ok holds of the monitors' session of the client gid, or
// of nil while they list none.
func waitSession(t testing.TB, rt *Runtime, gid int64, ok func(*monSession) bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		ss, err := rt.cluster.sessions()
		if err != nil {
			t.Fatal(err)
		}
		var s *monSession
		if i := slices.IndexFunc(ss, func(s monSession) bool { return s.GID == gid }); i >= 0 {
			s = &ss[i]
		}
		if ok(s) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("client.%d: the monitors list %+v", gid, s)
		}
	}
}
