package observationdiagnostics

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func renewedLeaf(t *testing.T, a testAuthority, csrDER []byte, name string, usage []x509.ExtKeyUsage, ttl time.Duration, useWrongKey bool) []byte {
	t.Helper()
	csr, err := x509.ParseCertificateRequest(csrDER)
	if err != nil || csr.CheckSignature() != nil || len(csr.Subject.Names) != 0 || len(csr.Extensions) != 0 {
		t.Fatal("renewal must submit an identity-free CSR with proof of possession")
	}
	key := csr.PublicKey
	if useWrongKey {
		key = a.key.Public()
	}
	now := time.Now().Truncate(time.Second)
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(2), DNSNames: []string{name},
		NotBefore: now.Add(-time.Second), NotAfter: now.Add(ttl - time.Second),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: usage,
	}, a.cert, key, a.key)
	if err != nil {
		t.Fatal(err)
	}
	return der
}

func TestRenewalRetainsUsableBundleUntilVerifiedReplacement(t *testing.T) {
	a := newTestAuthority(t)
	dir := a.issue(t, WorkerName, x509.ExtKeyUsageClientAuth)
	client, err := NewClient(dir)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, credentialBundle)
	initial, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	validUsage := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	foreign := newTestAuthority(t)
	for _, test := range []struct {
		name  string
		fetch FetchCertificate
	}{
		{"issuer down", func(context.Context, []byte) ([]byte, error) { return nil, errors.New("upstream") }},
		{"wrong identity", func(_ context.Context, csr []byte) ([]byte, error) {
			return renewedLeaf(t, a, csr, "wrong.example", validUsage, 9*time.Minute, false), nil
		}},
		{"wrong key", func(_ context.Context, csr []byte) ([]byte, error) {
			return renewedLeaf(t, a, csr, WorkerName, validUsage, 9*time.Minute, true), nil
		}},
		{"extra use", func(_ context.Context, csr []byte) ([]byte, error) {
			return renewedLeaf(t, a, csr, WorkerName, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}, 9*time.Minute, false), nil
		}},
		{"untrusted issuer", func(_ context.Context, csr []byte) ([]byte, error) {
			return renewedLeaf(t, foreign, csr, WorkerName, validUsage, 9*time.Minute, false), nil
		}},
		{"overlong validity", func(_ context.Context, csr []byte) ([]byte, error) {
			return renewedLeaf(t, a, csr, WorkerName, validUsage, 11*time.Minute, false), nil
		}},
		{"too little validity left", func(_ context.Context, csr []byte) ([]byte, error) {
			return renewedLeaf(t, a, csr, WorkerName, validUsage, 2*time.Minute, false), nil
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			renewal, err := NewWorkerRenewal(dir, test.fetch)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := renewal.Refresh(t.Context()); err == nil {
				t.Fatal("invalid renewal accepted")
			}
			current, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(initial, current) || client.Ready() != nil {
				t.Fatal("failed renewal changed or invalidated the previous keypair")
			}
		})
	}

	requests := 0
	renewal, err := NewWorkerRenewal(dir, func(ctx context.Context, csr []byte) ([]byte, error) {
		requests++
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 8*time.Second {
			t.Fatal("issuer request was not bounded")
		}
		return renewedLeaf(t, a, csr, WorkerName, validUsage, 9*time.Minute, false), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	expires, err := renewal.Refresh(t.Context())
	if err != nil || client.Ready() != nil || time.Until(expires) < 8*time.Minute {
		t.Fatalf("existing client did not load replacement: %v", err)
	}
	current, err := os.ReadFile(path)
	if err != nil || bytes.Equal(initial, current) {
		t.Fatal("new keypair not published")
	}
	stat, err := os.Stat(path)
	if err != nil || stat.Mode().Perm() != 0600 {
		t.Fatal("renewed private key is not private")
	}
	if reused, err := renewal.Refresh(t.Context()); err != nil || !reused.Equal(expires) || requests != 1 {
		t.Fatal("fresh certificate should be reused")
	}
}
