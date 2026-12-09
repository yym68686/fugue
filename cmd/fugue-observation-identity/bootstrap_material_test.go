package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fugue/internal/testkit"
	"io"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestBootstrapDiagnosticMaterialSeparatesServingTrustAndSigner(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "issuer-material")
	args := []string{"bootstrap-material", "--output=" + dir, "--service=enrollment", "--namespace=diagnostics"}
	var output bytes.Buffer
	if err := run(t.Context(), args, log.New(&output, "", 0)); err != nil || output.Len() != 0 {
		t.Fatalf("generate private key material without logging: %v", err)
	}
	st, err := os.Stat(dir)
	testkit.Require(t, !(err != nil || st.Mode().Perm() != 0700), "issuer material directory must be private")
	entries, err := os.ReadDir(dir)
	testkit.Require(t, !(err != nil || len(entries) != 5), "only the runtime keys and public trust may be written")
	for _, entry := range entries {
		f, err := entry.Info()
		testkit.Require(t, !(err != nil || !f.Mode().IsRegular() || f.Mode().Perm() != 0600), "issuer material is not private and regular")
	}
	load := func(name string) []byte {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(dir, name))
		testkit.NoErr(t, err)
		return b
	}
	cert := func(name string) *x509.Certificate {
		t.Helper()
		block, tail := pem.Decode(load(name))
		testkit.Require(t, !(block == nil || block.Type != "CERTIFICATE" || len(tail) != 0), "expected one public certificate")
		return mustParseLeaf(t, block.Bytes)
	}
	issuerTLS, err := readTLSPair(filepath.Join(dir, "issuer-tls.crt"), filepath.Join(dir, "issuer-tls.key"))
	testkit.NoErr(t, err)
	signer, signingKey, err := readSigner(filepath.Join(dir, "diagnostic-ca.crt"), filepath.Join(dir, "diagnostic-ca.key"))
	testkit.NoErr(t, err)
	trust := cert("issuer-tls-ca.crt")
	testkit.Require(t, !(!trust.IsCA || !trust.MaxPathLenZero || !signer.IsCA || !signer.MaxPathLenZero ||
		bytes.Equal(issuerTLS.Leaf.RawSubjectPublicKeyInfo, signer.RawSubjectPublicKeyInfo) ||
		bytes.Equal(trust.RawSubjectPublicKeyInfo, signer.RawSubjectPublicKeyInfo) || !independentTLSLeaf(signer, issuerTLS.Leaf)), "identity material shares a key or can issue subordinate CAs")
	roots := x509.NewCertPool()
	roots.AddCert(trust)
	trustedName := "enrollment.diagnostics.svc"
	if _, err := issuerTLS.Leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: trustedName}); err != nil {
		t.Fatal("issuer HTTPS is unavailable under its own dedicated trust", err)
	}
	for _, option := range []x509.VerifyOptions{
		{Roots: roots, DNSName: "another.diagnostics.svc"},
		{Roots: roots, DNSName: trustedName, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		{Roots: roots, DNSName: trustedName, CurrentTime: time.Now().Add(31 * 24 * time.Hour)},
	} {
		if _, err := issuerTLS.Leaf.Verify(option); err == nil {
			t.Fatal("issuer HTTPS is trusted outside its intended name, use or lifetime")
		}
	}
	diagnostics := x509.NewCertPool()
	diagnostics.AddCert(signer)
	if _, err := issuerTLS.Leaf.Verify(x509.VerifyOptions{Roots: diagnostics, DNSName: trustedName}); err == nil {
		t.Fatal("diagnostic clients would trust the issuer HTTPS leaf as workload identity")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	testkit.NoErr(t, err)
	// Separate keys with the same trust root are not an independent issuer.
	bad, err := x509.CreateCertificate(rand.Reader, issuerTLS.Leaf, signer, key.Public(), signingKey)
	testkit.Require(t, !(err != nil || independentTLSLeaf(signer, mustParseLeaf(t, bad))), "diagnostic root was accepted as the HTTPS signing root")
	before := load("issuer-tls.key")
	if err := run(t.Context(), args, log.New(io.Discard, "", 0)); err == nil || !bytes.Equal(before, load("issuer-tls.key")) {
		t.Fatal("bootstrap may not overwrite a prior identity")
	}
}

func TestBootstrapDiagnosticMaterialRejectsInvalidDestinationAndName(t *testing.T) {
	base := t.TempDir()
	for _, tt := range []struct{ dir, service, namespace string }{
		{"relative", "issuer", "diagnostics"},
		{filepath.Join(base, "unused"), "*.diagnostics.svc", "diagnostics"},
		{filepath.Join(base, "unused"), "issuer", "other.diagnostics"},
	} {
		if err := bootstrapMaterial(tt.dir, tt.service, tt.namespace, time.Now()); err == nil {
			t.Fatal("unexpectedly admitted unbound issuer material")
		}
	}
	if _, err := os.Stat(filepath.Join(base, "unused")); !os.IsNotExist(err) {
		t.Fatal("invalid input created material")
	}
}
