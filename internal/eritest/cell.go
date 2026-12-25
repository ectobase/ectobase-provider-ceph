// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package eritest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ectobase/ectobase/eri/statement"
)

// Cell is a cell's CA, which issues its hosts' volume plugins the certificates
// they sign release statements with.
type Cell struct {
	Roots *x509.CertPool
	cert  *x509.Certificate
	key   *ecdsa.PrivateKey
}

// NewCell makes a cell's CA.
func NewCell(t testing.TB) *Cell {
	t.Helper()
	c := &Cell{Roots: x509.NewCertPool()}
	c.cert, c.key = c.issue(t, &x509.Certificate{Subject: pkix.Name{CommonName: "cell"}, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign})
	c.Roots.AddCert(c.cert)
	return c
}

// issue makes a certificate signed by the CA, or by itself before there is one.
func (c *Cell) issue(t testing.TB, tmpl *x509.Certificate) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl.SerialNumber = big.NewInt(time.Now().UnixNano())
	tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(24*time.Hour)
	parent, signer := c.cert, c.key
	if parent == nil {
		parent, signer = tmpl, key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, signer)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key
}

// WriteCA writes the CA into dir, and returns the file.
func (c *Cell) WriteCA(t testing.TB, dir string) string {
	t.Helper()
	file := filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.cert.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

// IssuePlugin writes a new certificate of host's volume plugin into dir, as its
// Secret's files are mounted, and returns them.
func (c *Cell) IssuePlugin(t testing.TB, host, dir string) (certFile, keyFile string) {
	t.Helper()
	cert, key := c.issue(t, &x509.Certificate{Subject: pkix.Name{CommonName: statement.UserPrefix + host, Organization: []string{statement.Group}},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{statement.KeyUsage}})
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certFile, keyFile = filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	for file, block := range map[string]*pem.Block{certFile: {Type: "CERTIFICATE", Bytes: cert.Raw}, keyFile: {Type: "PRIVATE KEY", Bytes: der}} {
		if err := os.WriteFile(file, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return certFile, keyFile
}
