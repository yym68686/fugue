package appsshidentity

import (
	"bytes"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"fugue/internal/sshidentity"
	"fugue/internal/testkit"
)

func testKeyring(t *testing.T) sshidentity.Keyring {
	t.Helper()
	keys := testkit.Must(sshidentity.NewKeyring("fixture", map[string][]byte{"fixture": bytes.Repeat([]byte{21}, 32)}))(t)
	return keys
}

func TestIdentityKeyFileOverridesMemoryWithoutFallback(t *testing.T) {
	var r Repository
	keys := testKeyring(t)
	r.ConfigureKeyring(keys)
	if loaded, err := r.keyring(); err != nil || !loaded.Configured() {
		t.Fatalf("load in-memory keyring: %v", err)
	}
	r.ConfigureKeyFile(filepath.Join(t.TempDir(), "absent.json"))
	if loaded, err := r.keyring(); err == nil || loaded.Configured() {
		t.Fatal("missing file silently fell back to in-memory keys")
	}
	r.ConfigureKeyring(keys)
	if loaded, err := r.keyring(); err != nil || !loaded.Configured() {
		t.Fatalf("restoring in-memory keyring did not clear file override: %v", err)
	}
}

func TestAnchoredIdentityRejectsAnotherTenantOrMismatchedPublicRecord(t *testing.T) {
	keys := testKeyring(t)
	record := testkit.Must(keys.Create("tenant-a", "app-a", time.Now()))(t)
	encode := func(value any) []byte {
		t.Helper()
		raw := testkit.Must(json.Marshal(value))(t)
		return raw
	}
	testkit.NoErr(t, testkit.Err(decodeAnchoredSSHIdentity(encode(record), encode(record.Identity), "tenant-a", "app-a")), "matching anchor rejected")
	if _, err := decodeAnchoredSSHIdentity(encode(record), encode(record.Identity), "tenant-b", "app-a"); !errors.Is(err, sshidentity.ErrIntegrity) {
		t.Fatalf("wrong tenant returned %v", err)
	}
	anchor := record.Identity
	anchor.Generation++
	if _, err := decodeAnchoredSSHIdentity(encode(record), encode(anchor), "tenant-a", "app-a"); !errors.Is(err, sshidentity.ErrIntegrity) {
		t.Fatalf("mismatched generation returned %v", err)
	}
}
