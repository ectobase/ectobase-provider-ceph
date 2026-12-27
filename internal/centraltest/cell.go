// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centraltest

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// Cell is a running cell-apiserver, core's, with a CA of its own. Another CA, the
// providers', vouches for the providers there.
type Cell struct {
	Server    string
	CA        []byte        // its own, PEM
	CellAgent client.Client // the cell's agent
	Provider  string        // a directory with the provider's tls.crt and tls.key
}

// StartCell boots the API of cell, with a certificate for the provider that is called
// enforcer on a Fence. It stops with the test.
func StartCell(t *testing.T, cell runtimev1alpha1.CellObjectReference, enforcer string) *Cell {
	t.Helper()
	etcd := &envtest.Etcd{}
	if err := etcd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := etcd.Stop(); err != nil {
			t.Error(err)
		}
	})
	own, providers := newAuthority(t, "cell-ca"), newAuthority(t, "provider-ca")
	dir := t.TempDir()
	serving, agent, provider := filepath.Join(dir, "serving"), filepath.Join(dir, "cell-agent"), filepath.Join(dir, "provider")
	own.issue(t, serving, pkix.Name{CommonName: "ectobase-cell-apiserver"}, x509.ExtKeyUsageServerAuth)
	own.issue(t, agent, pkix.Name{CommonName: "ectobase:cell-agent", Organization: []string{"ectobase:cell-agent"}}, x509.ExtKeyUsageClientAuth)
	providers.issue(t, provider, pkix.Name{CommonName: "system:provider:" + enforcer, Organization: []string{"ectobase:cell-providers"}}, x509.ExtKeyUsageClientAuth)
	for name, ca := range map[string]*authority{"ca.crt": own, "provider-ca.crt": providers} {
		if err := os.WriteFile(filepath.Join(dir, name), ca.pem, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	command, remove, err := apiServerCommand()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(remove)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := l.Addr().String()
	_ = l.Close()
	_, port, _ := net.SplitHostPort(address)
	cmd := exec.Command(command[0], append(command[1:], "--mode=cell", "--etcd-servers="+etcd.URL.String(), "--bind-address=127.0.0.1", "--secure-port="+port,
		"--tls-cert-file="+filepath.Join(serving, "tls.crt"), "--tls-private-key-file="+filepath.Join(serving, "tls.key"),
		"--client-ca-file="+filepath.Join(dir, "ca.crt"), "--provider-client-ca-file="+filepath.Join(dir, "provider-ca.crt"))...)
	// A cell-apiserver reaches no Kubernetes.
	cmd.Dir, cmd.Env = dir, []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "KUBERNETES_SERVICE_HOST=127.0.0.1", "KUBERNETES_SERVICE_PORT=1"}
	var out strings.Builder
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		_ = cmd.Wait()
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-exited:
		case <-time.After(10 * time.Second): // it waits for open watches
			_ = cmd.Process.Kill()
			<-exited
		}
		if t.Failed() {
			t.Logf("the cell-apiserver: %s", out.String())
		}
	})

	c := &Cell{Server: "https://" + address, CA: own.pem, Provider: provider}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(own.pem)
	probe := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}, DisableKeepAlives: true}}
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		resp, err := probe.Get(c.Server + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
			err = fmt.Errorf("/readyz: %s", resp.Status)
		}
		if time.Now().After(deadline) {
			t.Fatalf("the cell-apiserver is not ready: %v", err)
		}
	}
	if c.CellAgent, err = client.New(&rest.Config{Host: c.Server, TLSClientConfig: rest.TLSClientConfig{CAData: own.pem,
		CertFile: filepath.Join(agent, "tls.crt"), KeyFile: filepath.Join(agent, "tls.key")}}, client.Options{Scheme: Scheme()}); err != nil {
		t.Fatal(err)
	}
	// What a provider asks a cell's API first: whose it is.
	if err := c.CellAgent.Create(context.Background(), &runtimev1alpha1.CellIdentity{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName},
		Spec: runtimev1alpha1.CellIdentitySpec{ComputeCellRef: cell,
			Central: runtimev1alpha1.CentralEndpoint{Server: "https://central.example:6443", TrustAnchors: []string{strings.Repeat("a", 64)}}},
		Status: runtimev1alpha1.CellIdentityStatus{Registration: runtimev1alpha1.CellRegistrationPending}}); err != nil {
		t.Fatal(err)
	}
	return c
}

// Report has the cell agent deliver the report of the provider p on a host at address.
func (c *Cell) Report(ctx context.Context, cell types.UID, p runtimev1alpha1.ProviderReference, address string) (*runtimev1alpha1.HostProviderStatus, error) {
	r := &runtimev1alpha1.HostProviderStatus{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName(cell, "h1-uid", p.Kind, p.UID)},
		Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: runtimev1alpha1.HostReference{Name: "h1", UID: "h1-uid", Generation: "h1-uid-1"}, ProviderRef: p, Addresses: []string{address}}}
	return r, c.CellAgent.Create(ctx, r)
}

// authority is a certificate authority.
type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newAuthority(t *testing.T, name string) *authority {
	t.Helper()
	a := &authority{cert: &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, BasicConstraintsValid: true, IsCA: true}}
	var err error
	if a.key, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader); err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificate(rand.Reader, a.cert, a.cert, a.key.Public(), a.key)
	if err != nil {
		t.Fatal(err)
	}
	if a.cert, err = x509.ParseCertificate(der); err != nil {
		t.Fatal(err)
	}
	a.pem = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return a
}

// issue puts a certificate for subject, valid at 127.0.0.1, into dir as a Secret has it.
func (a *authority) issue(t *testing.T, dir string, subject pkix.Name, usage x509.ExtKeyUsage) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: subject, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(12 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}}, a.cert, key.Public(), a.key)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, block := range map[string]*pem.Block{"tls.crt": {Type: "CERTIFICATE", Bytes: der}, "tls.key": {Type: "PRIVATE KEY", Bytes: private}} {
		if err := os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
