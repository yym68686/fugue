package entryfailover

import (
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCredentialVaultEncryptsRotatesAndScopesToken(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "key")
	testkit.NoErr(t, NewVaultKey(keyPath))
	testkit.Require(t, NewVaultKey(keyPath) != nil, "vault key overwritten")
	key, err := LoadVaultKey(keyPath)
	testkit.NoErr(t, err)
	vault := CredentialVault{StateDir: filepath.Join(dir, "state"), Key: key}
	p := testPolicy()
	if n, err := vault.Put(p, "secret-one"); err != nil || n != 1 {
		t.Fatalf("initial import %d %v", n, err)
	}
	raw, err := os.ReadFile(vault.path())
	testkit.NoErr(t, err)
	testkit.Require(t, !strings.Contains(string(raw), "secret-one"), "token stored in plaintext")
	if n, err := vault.Put(p, "secret-two"); err != nil || n != 2 {
		t.Fatalf("rotation %d %v", n, err)
	}
	got, err := vault.Token(p)
	testkit.Requiref(t, !(err != nil || got != "secret-two"), "token after rotation %q %v", got, err)
	other := p
	other.TenantID = "another-tenant"
	testkit.WantErr(t, testkit.Err(vault.Token(other)), "cross-tenant credential read allowed")
	wrong := vault
	wrong.Key = make([]byte, 32)
	testkit.WantErr(t, testkit.Err(wrong.Token(p)), "wrong key decrypted credential")
}
