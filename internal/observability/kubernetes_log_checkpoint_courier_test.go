//go:build linux || darwin

package observability

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestCheckpointCourierRequiresExactPeersAndCommitsOnlyVerifiedCapsule(t *testing.T) {
	now := time.Now()
	_, owner, _, b := cohortSeedFixture(t, now.UTC())
	raw, err := owner.makeCohortSeed(t.Context(), b)
	if err != nil {
		t.Fatal(err)
	}
	configs := courierFixtureTLS(t, now)
	serverTLS, err := configs[0].config(true)
	if err != nil {
		t.Fatal(err)
	}
	clientTLS, err := configs[1].config(false)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(courierServer(serverTLS, b, raw).Handler)
	server.TLS = serverTLS
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	defer server.Close()
	addr := strings.TrimPrefix(server.URL, "https://")
	got, err := fetchCourierCapsule(t.Context(), clientTLS, b, addr)
	if err != nil || !bytes.Equal(raw, got) {
		t.Fatalf("exact courier failed: %v", err)
	}
	if _, err := fetchCourierCapsule(t.Context(), clientTLS, logCheckpointSeedBinding{
		LeaseUID: b.LeaseUID, ResourceVersion: b.ResourceVersion + "-other", Pointer: b.Pointer, NodeName: b.NodeName, NodeUID: b.NodeUID,
	}, addr); err == nil {
		t.Fatal("courier returned a different capsule")
	}
	foreign, err := configs[2].config(false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fetchCourierCapsule(t.Context(), foreign, b, addr); err == nil {
		t.Fatal("courier accepted a different client with a signed leaf")
	}
	withoutCert := clientTLS.Clone()
	withoutCert.Certificates = nil
	if _, err := fetchCourierCapsule(t.Context(), withoutCert, b, addr); err == nil {
		t.Fatal("courier accepted a client without a certificate")
	}
	var followed atomic.Int32
	redirect := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/unexpected" {
			http.Redirect(w, r, "/unexpected", http.StatusTemporaryRedirect)
			return
		}
		followed.Add(1)
	}))
	redirect.TLS = serverTLS
	redirect.StartTLS()
	defer redirect.Close()
	if _, err := fetchCourierCapsule(t.Context(), clientTLS, b, strings.TrimPrefix(redirect.URL, "https://")); err == nil || followed.Load() != 0 {
		t.Fatal("courier followed a redirect")
	}
	dir := privateLogSpoolDir(t)
	for i := 0; i < 2; i++ {
		if err := installCourierCapsule(t.Context(), dir, b, got); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(dir, cohortSeedFilename(b))
	info, err := os.Lstat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("capsule is not private: %v", err)
	}
	if err := installCourierCapsule(t.Context(), dir, b, append(bytes.Clone(got), '\n')); err == nil {
		t.Fatal("installed altered capsule")
	}
	if err := os.WriteFile(path, []byte("different"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := installCourierCapsule(t.Context(), dir, b, got); err == nil {
		t.Fatal("overwrote an existing different capsule")
	}
	for _, addr := range []string{"0.0.0.0:19000", "127.0.0.1:19000", "1.1.1.1:19000", "10.1.2.3:443", "fixture.test:19000"} {
		if privateCourierAddress(addr) == nil {
			t.Fatalf("courier accepted unsafe address %s", addr)
		}
	}
	if err := privateCourierAddress("10.1.2.3:19000"); err != nil {
		t.Fatal(err)
	}
}

func courierFixtureTLS(t *testing.T, now time.Time) []LogCheckpointCourierTLS {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	base := func(sn int64) x509.Certificate {
		return x509.Certificate{SerialNumber: big.NewInt(sn), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour)}
	}
	ca := base(1)
	ca.IsCA, ca.BasicConstraintsValid, ca.KeyUsage = true, true, x509.KeyUsageCertSign
	der, err := x509.CreateCertificate(rand.Reader, &ca, &ca, caKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	const serverName, clientName = "sender.fixture.test", "receiver.fixture.test"
	build := func(sn int64, name, peer string, usage x509.ExtKeyUsage) LogCheckpointCourierTLS {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		leaf := base(sn)
		leaf.DNSNames, leaf.ExtKeyUsage, leaf.KeyUsage = []string{name}, []x509.ExtKeyUsage{usage}, x509.KeyUsageDigitalSignature
		cert, err := x509.CreateCertificate(rand.Reader, &leaf, &ca, key.Public(), caKey)
		if err != nil {
			t.Fatal(err)
		}
		material, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		for path, data := range map[string][]byte{
			"tls.crt":     pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert}),
			"tls.key":     pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: material}),
			"peer-ca.crt": caPEM,
		} {
			if err := os.WriteFile(filepath.Join(dir, path), data, 0600); err != nil {
				t.Fatal(err)
			}
		}
		return LogCheckpointCourierTLS{Directory: dir, LocalName: name, PeerName: peer}
	}
	return []LogCheckpointCourierTLS{
		build(2, serverName, clientName, x509.ExtKeyUsageServerAuth),
		build(3, clientName, serverName, x509.ExtKeyUsageClientAuth),
		build(4, "other.fixture.test", serverName, x509.ExtKeyUsageClientAuth),
	}
}
