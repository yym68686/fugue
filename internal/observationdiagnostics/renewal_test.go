package observationdiagnostics

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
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

func TestServerBundleGroupSharingRequiresDedicatedSetgidDirectory(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, credentialBundle)
	old, next := []byte("previous"), []byte("next")
	if err := commitBundle(directory, old, false); err != nil {
		t.Fatal(err)
	}
	if err := commitBundle(directory, next, true); err == nil {
		t.Fatal("shared a bundle without setgid inheritance")
	}
	if err := os.Chmod(directory, os.ModeSetgid|0777); err != nil {
		t.Fatal(err)
	}
	if err := commitBundle(directory, next, true); err == nil {
		t.Fatal("shared a bundle in a world-writable directory")
	}
	if original, err := os.ReadFile(path); err != nil || !bytes.Equal(original, old) {
		t.Fatal("refused writes must preserve the original bundle")
	}
	if err := os.Chmod(directory, os.ModeSetgid|0750); err != nil {
		t.Fatal(err)
	}
	if err := commitBundle(directory, next, true); err != nil {
		t.Fatal(err)
	}
	if current, err := os.ReadFile(path); err != nil || !sharedBundleMode(directory) || !bytes.Equal(current, next) {
		t.Fatal("expected atomically replaced bundle readable only by owner and group")
	}
	if _, err := NewSharedServerRenewalWithTrust(directory, "", "fixture", "example-uid", DNS,
		func(context.Context, []byte) ([]byte, error) { return nil, nil }); err == nil {
		t.Fatal("group sharing must require an independent trust source")
	}
}

func TestPreparePrivateGroupBundleBelowKubeletVolumeRoot(t *testing.T) {
	volume := t.TempDir()
	directory := filepath.Join(volume, SharedServerBundleSubdir)
	if err := prepareSharedBundleDirectory(directory); err == nil {
		t.Fatal("accepted a volume without group inheritance")
	}
	if err := os.Chmod(volume, os.ModeSetgid|0777); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), directory); err != nil {
		t.Fatal(err)
	}
	if err := prepareSharedBundleDirectory(directory); err == nil {
		t.Fatal("accepted a symlink as the private bundle directory")
	}
	if err := os.Remove(directory); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := prepareSharedBundleDirectory(directory); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSharedServerRenewalPublishesOnlyTheVerifiedPodKeypair(t *testing.T) {
	authority := newTestAuthority(t)
	volume := t.TempDir()
	if err := os.Chmod(volume, os.ModeSetgid|0770); err != nil {
		t.Fatal(err)
	}
	directory := filepath.Join(volume, SharedServerBundleSubdir)
	trust := filepath.Join(authority.issue(t, WorkerName, x509.ExtKeyUsageClientAuth), "ca.crt")
	const namespace, uid = "fixture", "11111111-2222-4333-8444-555555555555"
	name, err := ServerName(namespace, uid, Front)
	if err != nil {
		t.Fatal(err)
	}
	requests := 0
	r, err := NewSharedServerRenewalWithTrust(directory, trust, namespace, uid, Front,
		func(_ context.Context, csr []byte) ([]byte, error) {
			requests++
			return renewedLeaf(t, authority, csr, name, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, 9*time.Minute, false), nil
		})
	if err != nil {
		t.Fatal(err)
	}
	validity, err := r.Refresh(t.Context())
	if err != nil || !sharedBundleMode(directory) {
		t.Fatalf("shared server credential was not published as 0640: %v", err)
	}
	if _, _, err := r.files.verified(name, x509.ExtKeyUsageServerAuth); err != nil {
		t.Fatal(err)
	}
	if reused, err := r.Refresh(t.Context()); err != nil || !reused.Equal(validity) || requests != 1 {
		t.Fatal("valid shared server credential should be reused")
	}
}

func TestRenewalAndClientUseSeparateReadOnlyTrust(t *testing.T) {
	trusted, wrong := newTestAuthority(t), newTestAuthority(t)
	bundleDir := wrong.issue(t, WorkerName, x509.ExtKeyUsageClientAuth)
	trustFile := filepath.Join(t.TempDir(), "diagnostic-ca.crt")
	if err := os.WriteFile(trustFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: trusted.raw}), 0400); err != nil {
		t.Fatal(err)
	}
	if _, err := NewClientWithTrust(bundleDir, trustFile); err == nil {
		t.Fatal("used the CA file from the writable bundle volume")
	}
	if _, err := NewClientWithTrust(bundleDir, filepath.Join(bundleDir, "ca.crt")); err == nil {
		t.Fatal("explicit trust must not be inside the writable bundle volume")
	}
	usage := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	original, err := os.ReadFile(filepath.Join(bundleDir, credentialBundle))
	if err != nil {
		t.Fatal(err)
	}
	authority := wrong
	renewal, err := NewWorkerRenewalWithTrust(bundleDir, trustFile, func(_ context.Context, csr []byte) ([]byte, error) {
		return renewedLeaf(t, authority, csr, WorkerName, usage, 9*time.Minute, false), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := renewal.Refresh(t.Context()); err == nil {
		t.Fatal("renewed against the writable bundle's CA")
	}
	if current, err := os.ReadFile(filepath.Join(bundleDir, credentialBundle)); err != nil || !bytes.Equal(original, current) {
		t.Fatal("rejected certificate replaced the original bundle")
	}
	authority = trusted
	if _, err := renewal.Refresh(t.Context()); err != nil {
		t.Fatalf("renewal failed against the mounted CA: %v", err)
	}
	if _, err := NewClientWithTrust(bundleDir, trustFile); err != nil {
		t.Fatalf("could not verify the renewed certificate: %v", err)
	}
	if _, err := NewClientWithTrust(bundleDir, filepath.Join(t.TempDir(), "missing.crt")); err == nil {
		t.Fatal("missing mounted trust should fail closed")
	}
}
