package edgehost

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPinnedLaunchDoesNotReopenDispatch(t *testing.T) {
	old, secret, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	active, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	r := Release{Schema: ReleaseSchema, Machine: "machine", Boot: "boot", Role: "edge", Generation: 7, Engine: "haproxy", Revision: strings.Repeat("b", 40), Manifest: digest([]byte("package")), Configuration: digest([]byte("settings")), Predecessor: digest([]byte("previous")), Withdrawal: digest([]byte("withdrawn")), Issued: now, Expires: now.Add(time.Minute)}
	r.Signature = hex.EncodeToString(ed25519.Sign(secret, r.message()))
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	h := digest(raw)
	pin := filepath.Join(dir, "edge-launch-"+h+".pem")
	der, err := x509.MarshalPKIXPublicKey(old)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pin, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}), 0644); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ role, hash string }{{"dns", h}, {"edge", digest(append(raw, ' '))}} {
		pub, err := launchKey(c.role, dir, c.hash, active)
		if err != nil || !active.Equal(pub) {
			t.Fatalf("retired key leaked to %s or another authorization: %v", c.role, err)
		}
	}
	key, err := launchKey("edge", dir, h, active)
	if os.Geteuid() != 0 {
		if err == nil {
			t.Fatal("unprivileged operator enrolled a key")
		}
		return
	}
	if err != nil || !old.Equal(key) {
		t.Fatalf("lost enrolled predecessor: %v", err)
	}
	if err := r.verifyStage(active, r.Machine, r.Boot, now); err == nil {
		t.Fatal("retired signer authorized staging")
	}
	j := Journal{Before: Observation{Machine: r.Machine, Role: "edge"}, After: r.target(), Transaction: digest(r.message()), Phase: Committed}
	if err := j.permits(r, key, r.Machine); err != nil {
		t.Fatalf("committed restart: %v", err)
	}
	j = Journal{Before: Observation{Machine: r.Machine, Role: "edge", Current: r.target()}, After: Selection{Generation: 8}, Transaction: digest([]byte("new")), Phase: Reverted}
	if err := j.permits(r, key, r.Machine); err != nil {
		t.Fatalf("restored restart: %v", err)
	}
	j.Phase = Committed
	if err := j.permits(r, key, r.Machine); err == nil {
		t.Fatal("old receiver launched after replacement committed")
	}
	if err := os.Chmod(pin, 0666); err != nil {
		t.Fatal(err)
	}
	if _, err := launchKey("edge", dir, h, active); err == nil {
		t.Fatal("writable public key accepted")
	}
	dnsPin := filepath.Join(dir, "dns-launch-"+h+".pem")
	if err := os.Rename(pin, dnsPin); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dnsPin, 0644); err != nil {
		t.Fatal(err)
	}
	if pub, err := launchKey("dns", dir, h, active); err != nil || !pub.Equal(old) {
		t.Fatalf("lost independent DNS enrollment: %v", err)
	}
	if pub, err := launchKey("edge", dir, h, active); err != nil || !pub.Equal(active) {
		t.Fatalf("DNS enrollment changed Edge: %v", err)
	}
	if err := os.Remove(dnsPin); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("missing", pin); err != nil {
		t.Fatal(err)
	}
	if _, err := launchKey("edge", dir, h, active); err == nil {
		t.Fatal("linked public key accepted")
	}
}
