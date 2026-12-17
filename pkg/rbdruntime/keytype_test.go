// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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
	raw, err := base64.StdEncoding.DecodeString(key)
	if err != nil {
		t.Fatal(err)
	}
	typ, secretLen, ok := rbdconn.KeyType(raw)
	if !ok {
		t.Fatal("the published key is no cephx key")
	}
	return typ, secretLen
}

// connKey is the key of a Publish answer.
func connKey(t testing.TB, pub *volumeruntimev1alpha1.PublishResponse) string {
	t.Helper()
	conn, err := rbdconn.Parse(pub.GetConnection())
	if err != nil {
		t.Fatal(err)
	}
	return conn.Key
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
// AttachmentKeyType "aes", Publish is FAILED_PRECONDITION, naming
// auth_allowed_ciphers, while the monitors refuse aes keys; once they allow
// them, its user has an aes key, which opens the image.
func TestPublishAttachmentKeyType(t *testing.T) {
	ctx := context.Background()
	def := newRuntime(t)
	id := newReadyVolume(t, def)
	pub, err := publish(t, def, publishReq(newAttachmentID(), id, 1, active))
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
	att := newAttachmentID()
	_, err = publish(t, rt, publishReq(att, id, 1, active))
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "auth_allowed_ciphers") {
		t.Fatalf("Publish with aes keys the monitors refuse: %v; want FailedPrecondition naming auth_allowed_ciphers", err)
	}
	t.Logf("refused: %v", err)

	// Restored last, after the users are gone (cleanups run in reverse).
	t.Cleanup(func() { setAllowedCiphers(t, "aes256k") })
	setAllowedCiphers(t, "aes256k,aes")
	// The monitors allow creating keys of a type they allow (insecure:
	// mon_auth_allow_insecure_key) from their next health check.
	deadline := time.Now().Add(30 * time.Second)
	for {
		pub, err = rt.Publish(ctx, publishReq(att, id, 1, active))
		if err == nil || status.Code(err) != codes.FailedPrecondition || time.Now().After(deadline) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("Publish with aes keys allowed: %v", err)
	}
	key := connKey(t, pub)
	if typ, n := keyTypeOf(t, key); typ != rbdconn.KeyTypeAES || n != 16 {
		t.Fatalf("the attachment key: type %d, %d bytes; want aes, 16", typ, n)
	}
	img, err := openAs(t, att, key, id)
	if err != nil {
		t.Fatalf("opening the image with the aes key: %v", err)
	}
	_ = img.Close()
}
