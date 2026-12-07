package nodefile

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func fileTLSFixture(t *testing.T) (*x509.CertPool, func(int64, string, x509.ExtKeyUsage) tls.Certificate) {
	t.Helper()
	caPublic, caKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "node file test"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	raw, err := x509.CreateCertificate(rand.Reader, ca, ca, caPublic, caKey)
	if err != nil {
		t.Fatal(err)
	}
	certCA, err := x509.ParseCertificate(raw)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(certCA)
	issue := func(serial int64, name string, use x509.ExtKeyUsage) tls.Certificate {
		t.Helper()
		public, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		template := &x509.Certificate{
			SerialNumber: big.NewInt(serial), DNSNames: []string{name},
			NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{use},
		}
		raw, err := x509.CreateCertificate(rand.Reader, template, certCA, public, caKey)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{raw}, PrivateKey: key}
	}
	return roots, issue
}

func TestNodeFileTransportVerifiesBothPeerIdentities(t *testing.T) {
	const api = "files-api.fixture.invalid"
	const node = "files-node.fixture.invalid"
	roots, issue := fileTLSFixture(t)
	_, request, dispatcher := dispatchFixture(Read)
	var calls atomic.Int32
	dispatcher.Executor = executeFunc(func(context.Context, Binding) ([]byte, error) {
		calls.Add(1)
		return []byte("accepted receipt"), nil
	})
	server, err := FileHTTPServer(&tls.Config{
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots,
		Certificates: []tls.Certificate{issue(2, node, x509.ExtKeyUsageServerAuth)},
	}, api, dispatcher, 1)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.ServeTLS(listener, "", "") }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
		<-done
	})
	valid := issue(3, api, x509.ExtKeyUsageClientAuth)
	wrong := issue(4, "another-api.fixture.invalid", x509.ExtKeyUsageClientAuth)
	input := FileEnvelope{Grant: []byte("fixture grant"), Request: request}
	for _, tc := range []struct {
		name, target string
		cert         tls.Certificate
		want         error
	}{
		{"wrong API SAN", node, wrong, ErrUnauthorized},
		{"wrong node SAN", "another-node.fixture.invalid", valid, ErrNodeFileUnavailable},
		{"exact peers", node, valid, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, err := NewFileClient(listener.Addr().String(), tc.target, &tls.Config{
				RootCAs: roots, Certificates: []tls.Certificate{tc.cert},
			})
			if err != nil {
				t.Fatal(err)
			}
			got, err := client.Execute(t.Context(), input)
			if !errors.Is(err, tc.want) || tc.want != nil && len(got) != 0 || tc.want == nil && string(got) != "accepted receipt" {
				t.Fatalf("unexpected receipt %q or error %v", got, err)
			}
		})
	}
	if calls.Load() != 1 {
		t.Fatalf("executor dispatched %d times", calls.Load())
	}
}
