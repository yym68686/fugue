package edgecontrolsupport

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fugue/internal/testkit"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestProjectedServerCertificateLoadsOneAtomicGenerationAndRotates(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	now := time.Date(2026, 8, 4, 11, 0, 0, 0, time.UTC)
	writeTLSGeneration(t, directory, "..2026_08_04_11_00_00.1", "fugue-api-tls.fugue-system.svc", 11, now)
	testkit.NoErr(t, os.Symlink("..2026_08_04_11_00_00.1", filepath.Join(directory, "..data")))
	source := ProjectedServerCertificate{
		Directory: directory, CertificateFile: "tls.crt", PrivateKeyFile: "tls.key", CAFile: "ca.crt",
		ServerName: "fugue-api-tls.fugue-system.svc", Now: func() time.Time { return now },
	}
	first, err := source.Load()
	testkit.NoErrf(t, err, "load first generation: %v", err)
	if first.Leaf == nil || first.Leaf.SerialNumber.Int64() != 11 {
		t.Fatalf("unexpected first certificate: %+v", first.Leaf)
	}

	writeTLSGeneration(t, directory, "..2026_08_04_11_05_00.2", "fugue-api-tls.fugue-system.svc", 12, now)
	testkit.NoErr(t, os.Symlink("..2026_08_04_11_05_00.2", filepath.Join(directory, "..data-next")))
	testkit.NoErr(t, os.Rename(filepath.Join(directory, "..data-next"), filepath.Join(directory, "..data")))
	second, err := source.Load()
	testkit.NoErrf(t, err, "load rotated generation: %v", err)
	if second.Leaf == nil || second.Leaf.SerialNumber.Int64() != 12 {
		t.Fatalf("rotation did not load the new exact generation: %+v", second.Leaf)
	}

	tlsConfig, err := source.TLSConfig()
	testkit.NoErrf(t, err, "build TLS config: %v", err)
	testkit.Requiref(t, !(tlsConfig.MinVersion != tls.VersionTLS13 || len(tlsConfig.NextProtos) != 1 || tlsConfig.NextProtos[0] != "http/1.1"), "TLS policy is not TLS1.3/H1-only: %+v", tlsConfig)
	testkit.WantErr(t, testkit.Err(tlsConfig.GetCertificate(&tls.ClientHelloInfo{ServerName: "other.fugue-system.svc"})), "wrong SNI must fail closed")
}

func TestProjectedServerCertificateRejectsWrongSANAndEscapingGeneration(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 8, 4, 11, 0, 0, 0, time.UTC)
	directory := t.TempDir()
	writeTLSGeneration(t, directory, "..2026_08_04_11_00_00.1", "wrong.fugue-system.svc", 21, now)
	testkit.NoErr(t, os.Symlink("..2026_08_04_11_00_00.1", filepath.Join(directory, "..data")))
	source := ProjectedServerCertificate{Directory: directory, CertificateFile: "tls.crt", PrivateKeyFile: "tls.key", CAFile: "ca.crt", ServerName: "fugue-api-tls.fugue-system.svc", Now: func() time.Time { return now }}
	testkit.WantErr(t, testkit.Err(source.Load()), "certificate without the exact Service SAN must fail closed")
	testkit.NoErr(t, os.Remove(filepath.Join(directory, "..data")))
	testkit.NoErr(t, os.Symlink("../outside", filepath.Join(directory, "..data")))
	testkit.WantErr(t, testkit.Err(source.Load()), "escaping Kubernetes projection generation must fail closed")
}

func writeTLSGeneration(t *testing.T, directory, generation, serverName string, serial int64, now time.Time) {
	t.Helper()
	generationDirectory := filepath.Join(directory, generation)
	testkit.NoErr(t, os.Mkdir(generationDirectory, 0o755))
	caPublic, caPrivate := testkit.Must2(ed25519.GenerateKey(rand.Reader))(t)
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(serial * 100), Subject: pkix.Name{CommonName: "Fugue test CA"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour), IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER := testkit.Must(x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, caPublic, caPrivate))(t)
	serverPublic, serverPrivate := testkit.Must2(ed25519.GenerateKey(rand.Reader))(t)
	serverTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: serverName}, DNSNames: []string{serverName},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(12 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	serverDER := testkit.Must(x509.CreateCertificate(rand.Reader, serverTemplate, caTemplate, serverPublic, caPrivate))(t)
	privateDER := testkit.Must(x509.MarshalPKCS8PrivateKey(serverPrivate))(t)
	files := map[string][]byte{
		"ca.crt":  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		"tls.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverDER}),
		"tls.key": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privateDER}),
	}
	for name, data := range files {
		testkit.NoErr(t, os.WriteFile(filepath.Join(generationDirectory, name), data, 0o400))
	}
}
