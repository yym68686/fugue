package observationdiagnostics

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/frontnetwork"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type testAuthority struct {
	key  *ecdsa.PrivateKey
	cert *x509.Certificate
	raw  []byte
}

func newTestAuthority(t *testing.T) testAuthority {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "fixture"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	raw, err := x509.CreateCertificate(rand.Reader, cert, cert, &k.PublicKey, k)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(raw)
	if err != nil {
		t.Fatal(err)
	}
	return testAuthority{k, parsed, raw}
}

func (a testAuthority) issue(t *testing.T, name string, usage x509.ExtKeyUsage) string {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{SerialNumber: serial, DNSNames: []string{name},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Minute),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}}
	der, err := x509.CreateCertificate(rand.Reader, cert, a.cert, &k.PublicKey, a.key)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.MarshalPKCS8PrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for file, data := range map[string][]byte{
		"ca.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.raw}),
		credentialBundle: append(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}),
			pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...),
	} {
		if err := os.WriteFile(filepath.Join(dir, file), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestDiagnosticListenerMutualIdentityAndScope(t *testing.T) {
	a := newTestAuthority(t)
	name, err := serverName("system", "uid-a", DNS)
	if err != nil {
		t.Fatal(err)
	}
	backend := a.issue(t, name, x509.ExtKeyUsageServerAuth)
	worker := a.issue(t, WorkerName, x509.ExtKeyUsageClientAuth)
	wrongWorker := a.issue(t, "other.observation.fugue.internal", x509.ExtKeyUsageClientAuth)
	untrusted := newTestAuthority(t).issue(t, WorkerName, x509.ExtKeyUsageClientAuth)
	var calls atomic.Int32
	server, listener, err := Listen("127.0.0.1:0", backend, "system", "uid-a", DNS, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	go server.Serve(listener)
	roots, good, err := credentials(worker)
	if err != nil {
		t.Fatal(err)
	}
	_, other, err := credentials(wrongWorker)
	if err != nil {
		t.Fatal(err)
	}
	_, foreign, err := credentials(untrusted)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, serverName, method, path string
		certs                          []tls.Certificate
		code                           int
	}{
		{"worker", name, "GET", "/decisions?limit=16", []tls.Certificate{good}, 200},
		{"no client", name, "GET", "/decisions?limit=16", nil, 0},
		{"wrong client", name, "GET", "/decisions?limit=16", []tls.Certificate{other}, 0},
		{"untrusted client", name, "GET", "/decisions?limit=16", []tls.Certificate{foreign}, 0},
		{"wrong backend", strings.Replace(name, "uid-a", "uid-b", 1), "GET", "/decisions?limit=16", []tls.Certificate{good}, 0},
		{"other endpoint", name, "GET", "/metrics", []tls.Certificate{good}, 404},
		{"other query", name, "GET", "/decisions?limit=100", []tls.Certificate{good}, 404},
		{"post", name, "POST", "/decisions?limit=16", []tls.Certificate{good}, 404},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: tc.serverName, Certificates: tc.certs}}
			defer transport.CloseIdleConnections()
			client := &http.Client{Transport: transport, Timeout: 3 * time.Second}
			req, err := http.NewRequestWithContext(t.Context(), tc.method, "https://"+listener.Addr().String()+tc.path, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Do(req)
			if tc.code == 0 {
				if err == nil {
					resp.Body.Close()
					t.Fatal("unexpected authenticated connection")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.code {
				t.Fatalf("status %d, want %d", resp.StatusCode, tc.code)
			}
		})
	}
	if calls.Load() != 1 {
		t.Fatalf("diagnostic handler called %d times", calls.Load())
	}
	if _, _, err := verifiedCredentials(backend, strings.Replace(name, "uid-a", "uid-b", 1), x509.ExtKeyUsageServerAuth); err == nil {
		t.Fatal("accepted mismatched serving certificate")
	}
	if _, err := NewClient(wrongWorker); err == nil {
		t.Fatal("accepted mismatched worker certificate")
	}
}

func TestListenerRefusesBeforeEnrollmentAndLoadsFirstBundleWithoutRestart(t *testing.T) {
	a := newTestAuthority(t)
	name, err := serverName("system", "uid-a", Front)
	if err != nil {
		t.Fatal(err)
	}
	source := a.issue(t, name, x509.ExtKeyUsageServerAuth)
	trustFile := filepath.Join(source, "ca.crt")
	directory := t.TempDir()
	roots, cert, err := credentials(a.issue(t, WorkerName, x509.ExtKeyUsageClientAuth))
	if err != nil {
		t.Fatal(err)
	}
	server, listener, err := ListenWithTrust("127.0.0.1:0", directory, trustFile, "system", "uid-a", Front,
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	if err != nil {
		t.Fatalf("missing diagnostic leaf prevented starting the isolated listener: %v", err)
	}
	defer server.Close()
	go func() { _ = server.Serve(listener) }()
	transport := &http.Transport{DisableKeepAlives: true, TLSClientConfig: &tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: name, Certificates: []tls.Certificate{cert},
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 3 * time.Second}
	target := "https://" + listener.Addr().String() + frontnetwork.PassivePath + "?" + frontnetwork.PassiveStatsQuery
	if resp, err := client.Get(target); err == nil {
		resp.Body.Close()
		t.Fatal("accepted a request before a server leaf was issued")
	}
	initial, err := os.ReadFile(filepath.Join(source, credentialBundle))
	if err != nil {
		t.Fatal(err)
	}
	if err := commitBundle(directory, initial, false); err != nil {
		t.Fatal(err)
	}
	resp, err := client.Get(target)
	if err != nil {
		t.Fatalf("could not authenticate after bundle publication without restarting the listener: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("unexpected diagnostic status: %d", resp.StatusCode)
	}
}

func TestDiagnosticSelectEndpointRejectsAmbiguousPorts(t *testing.T) {
	pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "system", UID: "uid-a"},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "dns", Ports: []corev1.ContainerPort{{Name: PortName, Protocol: corev1.ProtocolTCP, ContainerPort: 9443}}}}},
		Status: corev1.PodStatus{PodIP: "10.0.0.7"}}
	ep, err := SelectEndpoint(pod, "dns", DNS)
	if err != nil || ep.Address != pod.Status.PodIP || ep.Port != 9443 || ep.PodUID != "uid-a" {
		t.Fatalf("bad selected endpoint: %+v %v", ep, err)
	}
	pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: "sidecar", Ports: []corev1.ContainerPort{{Name: PortName, Protocol: corev1.ProtocolTCP, ContainerPort: 9444}}})
	if _, err := SelectEndpoint(pod, "dns", DNS); err == nil {
		t.Fatal("accepted competing diagnostic port")
	}
}

func TestDiagnosticClientReadsSelectedNetworkIdentity(t *testing.T) {
	// Use a non-loopback local address to exercise the same direct connection
	// policy as a Pod address without weakening production validation.
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatal(err)
	}
	var address string
	for _, a := range addrs {
		ip, _, err := net.ParseCIDR(a.String())
		if err == nil && ip.IsGlobalUnicast() && ip.To4() != nil {
			address = ip.String()
			break
		}
	}
	if address == "" {
		t.Skip("no local non-loopback IPv4")
	}
	a := newTestAuthority(t)
	name, _ := serverName("system", "uid-a", Front)
	serverDir := a.issue(t, name, x509.ExtKeyUsageServerAuth)
	clientDir := a.issue(t, WorkerName, x509.ExtKeyUsageClientAuth)
	var mode atomic.Int32
	server, listener, err := Listen(net.JoinHostPort(address, "0"), serverDir, "system", "uid-a", Front, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 1:
			_, _ = io.WriteString(w, `{"ok":true} {}`)
		case 2:
			_, _ = io.WriteString(w, `{"ok":true,"extra":1}`)
		case 3:
			_, _ = io.WriteString(w, `{"ok":true}`+strings.Repeat(" ", 600<<10))
		case 4:
			http.Redirect(w, r, "/metrics", http.StatusTemporaryRedirect)
		default:
			_, _ = io.WriteString(w, `{"ok":true}`)
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	go server.Serve(listener)
	client, err := NewClient(clientDir)
	if err != nil {
		t.Fatal(err)
	}
	ep := Endpoint{Namespace: "system", PodUID: "uid-a", Role: Front, Address: address, Port: int32(listener.Addr().(*net.TCPAddr).Port)}
	var got struct{ OK bool }
	if err := client.ReadFront(t.Context(), ep, &got); err != nil || !got.OK {
		t.Fatalf("diagnostic read failed: %v", err)
	}
	stale := ep
	stale.PodUID = "uid-b"
	if err := client.ReadFront(t.Context(), stale, &got); err == nil {
		t.Fatal("accepted replacement backend identity")
	}
	for _, value := range []int32{1, 2, 3, 4} {
		mode.Store(value)
		if err := client.ReadFront(t.Context(), ep, &got); err == nil {
			t.Fatalf("accepted invalid response mode %d", value)
		}
	}
	mode.Store(0)
	// Credentials may disappear while the projected volume is replaced. An
	// existing listener must fail closed and recover without being restarted.
	original := filepath.Join(serverDir, credentialBundle)
	held := filepath.Join(serverDir, "held.pem")
	if err := os.Rename(original, held); err != nil {
		t.Fatal(err)
	}
	if err := client.ReadFront(t.Context(), ep, &got); err == nil {
		t.Fatal("accepted unavailable serving credentials")
	}
	if err := os.Rename(held, original); err != nil {
		t.Fatal(err)
	}
	if err := client.ReadFront(t.Context(), ep, &got); err != nil {
		t.Fatalf("serving credential recovery: %v", err)
	}
	original = filepath.Join(clientDir, credentialBundle)
	held = filepath.Join(clientDir, "held.pem")
	if err := os.Rename(original, held); err != nil {
		t.Fatal(err)
	}
	if err := client.Ready(); err == nil {
		t.Fatal("missing worker credential reported ready")
	}
	if err := client.ReadFront(t.Context(), ep, &got); err == nil {
		t.Fatal("used stale worker credentials")
	}
	if err := os.Rename(held, original); err != nil {
		t.Fatal(err)
	}
	if err := client.ReadFront(t.Context(), ep, &got); err != nil {
		t.Fatalf("worker credential recovery: %v", err)
	}

	replaceBundle := func(destination string, bundle []byte) {
		t.Helper()
		replacement := filepath.Join(destination, "next.pem")
		if err := os.WriteFile(replacement, bundle, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(replacement, filepath.Join(destination, credentialBundle)); err != nil {
			t.Fatal(err)
		}
	}
	loadBundle := func(dir string) []byte {
		t.Helper()
		bundle, err := os.ReadFile(filepath.Join(dir, credentialBundle))
		if err != nil {
			t.Fatal(err)
		}
		return bundle
	}
	nextServer := loadBundle(a.issue(t, name, x509.ExtKeyUsageServerAuth))
	nextWorker := loadBundle(a.issue(t, WorkerName, x509.ExtKeyUsageClientAuth))
	_, nextServerChain := pem.Decode(nextServer)
	nextWorkerKey, _ := pem.Decode(nextWorker)
	replaceBundle(serverDir, append(pem.EncodeToMemory(nextWorkerKey), nextServerChain...))
	if err := client.ReadFront(t.Context(), ep, &got); err == nil {
		t.Fatal("accepted the key from a different credential generation")
	}
	replaceBundle(serverDir, nextServer)
	replaceBundle(clientDir, nextWorker)
	if err := client.ReadFront(t.Context(), ep, &got); err != nil {
		t.Fatalf("rotation did not recover without restarting either process: %v", err)
	}
}
