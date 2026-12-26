// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

func TestConfigAttachmentKeyType(t *testing.T) {
	for _, kt := range []string{"", "aes", "aes256k"} {
		cfg := Config{ConfPath: "c", KeyringPath: "k", Pool: "p", StateDir: "s", AttachmentKeyType: kt}
		if err := cfg.complete(); err != nil {
			t.Errorf("AttachmentKeyType %q: %v", kt, err)
		}
	}
	for _, kt := range []string{"AES", "none", "aes128", "preferred", " aes"} {
		cfg := Config{ConfPath: "c", KeyringPath: "k", Pool: "p", StateDir: "s", AttachmentKeyType: kt}
		if err := cfg.complete(); err == nil {
			t.Errorf("AttachmentKeyType %q was accepted", kt)
		}
	}
}

// keyTypeOf is the type of a published connection's key.
func keyTypeOf(t testing.TB, key string) (typ, secretLen int) {
	t.Helper()
	raw, err := base64.StdEncoding.DecodeString(secretOf(key))
	if err != nil {
		t.Fatal(err)
	}
	typ, secretLen, ok := rbdconn.KeyType(raw)
	if !ok {
		t.Fatal("the published key is no cephx key")
	}
	return typ, secretLen
}

// connKey is the credential of a publishBound answer.
func connKey(t testing.TB, pub *volumeruntimev1alpha1.PublishResponse) string {
	t.Helper()
	conn, err := rbdconn.Parse(pub.GetConnection())
	if err != nil {
		t.Fatal(err)
	}
	return string(conn.Credential())
}

// setAllowedCiphers sets the monitors' auth_allowed_ciphers.
func setAllowedCiphers(t testing.TB, ciphers string) {
	t.Helper()
	cmd, _ := json.Marshal(map[string]any{"prefix": "mon set", "name": "auth_allowed_ciphers", "value": ciphers})
	if _, info, err := cephtest.Shared(t).Admin(t).MonCommand(cmd); err != nil {
		t.Fatalf("mon set auth_allowed_ciphers %s: %v (%s)", ciphers, err, info)
	}
}

// TestPublishAttachmentKeyType: by default an attachment's user has the
// monitors' preferred key type (aes256k on the test cluster). With
// AttachmentKeyType "aes", AuthorizeHost is PROVIDER_NOT_READY while the
// monitors refuse aes keys, and the provider's log names auth_allowed_ciphers;
// once they allow them, its user has an aes key, which opens the image.
func TestPublishAttachmentKeyType(t *testing.T) {
	// Restored last, after the users are gone: cleanups run in reverse.
	t.Cleanup(func() { setAllowedCiphers(t, "aes256k") })
	def := newRuntime(t)
	id := newReadyVolume(t, def)
	pub, err := publish(t, def, publishReq(id, 11, active))
	if err != nil {
		t.Fatal(err)
	}
	if typ, n := keyTypeOf(t, connKey(t, pub)); typ != rbdconn.KeyTypeAES256K || n != 32 {
		t.Fatalf("the default attachment key: type %d, %d bytes; want the cluster's aes256k", typ, n)
	}

	cfg := testConfig(t)
	cfg.AttachmentKeyType = "aes"
	rt := newRuntimeWith(t, cfg)
	id = newReadyVolume(t, rt)
	_, err = publish(t, rt, publishReq(id, 11, active))
	expectReason(t, err, eristatus.ReasonProviderNotReady, "AuthorizeHost with aes keys the monitors refuse")
	if why := whyRefused(); !strings.Contains(why, "ceph mon set auth_allowed_ciphers aes256k,aes") {
		t.Fatalf("the provider's log says %q; want it to name auth_allowed_ciphers, and what to do", why)
	}
	t.Logf("refused: %v; the log: %s", err, whyRefused())

	setAllowedCiphers(t, "aes256k,aes")
	// The monitors allow creating keys of a type they allow (insecure:
	// mon_auth_allow_insecure_key) from their next health check.
	deadline := time.Now().Add(30 * time.Second)
	for {
		pub, err = publishBound(rt, publishReq(id, 11, active))
		if err == nil || status.Code(err) != codes.FailedPrecondition || time.Now().After(deadline) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("AuthorizeHost with aes keys allowed: %v", err)
	}
	key := connKey(t, pub)
	if typ, n := keyTypeOf(t, key); typ != rbdconn.KeyTypeAES || n != 16 {
		t.Fatalf("the attachment key: type %d, %d bytes; want aes, 16", typ, n)
	}
	img, err := openAs(t, key, id)
	if err != nil {
		t.Fatalf("opening the image with the aes key: %v", err)
	}
	_ = img.Close()
}

// cephErr is a rados error with Ceph's errno.
type cephErr int

func (e cephErr) Error() string  { return fmt.Sprintf("rados: ret=%d", int(e)) }
func (e cephErr) ErrorCode() int { return int(e) }

// TestGetOrCreateError pins what Ceph 20.2.4's monitors answer to a
// get-or-create whose key_type they refuse (AuthMonitor::get_cipher_type,
// all with EINVAL) against a caps conflict (prepare_command), and that an
// unknown EINVAL of a user that does not exist is the key type too.
func TestGetOrCreateError(t *testing.T) {
	monErr := func(errno int, info string) error {
		return fmt.Errorf("mon command auth get-or-create: %w (%s)", cephErr(errno), info)
	}
	exists := func(ok bool) func() (bool, error) { return func() (bool, error) { return ok, nil } }
	lookupFailed := errors.New("lookup failed")
	for _, tc := range []struct {
		name    string
		keyType string
		err     error
		exists  func() (bool, error)
		want    error
	}{
		{"insecure key type", "aes", monErr(-22, `creating key with insecure key type ("aes") not allowed`), exists(true), errKeyTypeRefused},
		{"not in auth_allowed_ciphers", "aes", monErr(-22, "refusing to create key with type (aes) that cannot be used for auth (auth_allowed_ciphers)"), exists(true), errKeyTypeRefused},
		{"monitors without AES256KRB5", "aes256k", monErr(-22, "all monitors must support FEATURE_CEPHX_AUTH_AES256K to use AES256KRB5 keys"), exists(true), errKeyTypeRefused},
		{"the preferred type not allowed", "", monErr(-22, "refusing to create key with type (`preferred' AKA aes256k) that cannot be used for auth (auth_allowed_ciphers)"), exists(true), errKeyTypeRefused},
		{"caps conflict", "aes", monErr(-22, "key for client.ecto-a exists but cap osd does not match"), exists(true), errCapsConflict},
		{"caps conflict, no key type", "", monErr(-22, "key for client.ecto-a exists but cap osd does not match"), exists(true), errCapsConflict},
		{"another EINVAL, the user missing", "aes", monErr(-22, "something new"), exists(false), errKeyTypeRefused},
		{"another EINVAL, the user there", "aes", monErr(-22, "something new"), exists(true), errCapsConflict},
		{"another EINVAL, the lookup failed", "aes", monErr(-22, "something new"), func() (bool, error) { return false, lookupFailed }, lookupFailed},
		{"not EINVAL", "aes", monErr(-13, "access denied"), exists(false), cephErr(-13)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := getOrCreateError("client.ecto-a", tc.keyType, tc.err, tc.exists); !errors.Is(err, tc.want) {
				t.Fatalf("getOrCreateError = %v; want %v", err, tc.want)
			}
		})
	}
}

func TestKeyTypeHint(t *testing.T) {
	for kt, want := range map[string]string{"aes": "auth_allowed_ciphers aes256k,aes", "aes256k": "allow aes256k", "": "auth_preferred_cipher"} {
		if got := keyTypeHint(kt); !strings.Contains(got, want) {
			t.Errorf("keyTypeHint(%q) = %q; want it to say %q", kt, got, want)
		}
	}
}
