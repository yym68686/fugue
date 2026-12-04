package sshnode

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/managedssh"
	cri "k8s.io/cri-api/pkg/apis/runtime/v1"
)

const nodeIdentity = "node.ssh.example.test"

type authority struct {
	dir, path string
	cert      *x509.Certificate
	key       ed25519.PrivateKey
}

func newAuthority(t *testing.T) authority {
	t.Helper()
	dir := t.TempDir()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "SSH test CA"},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "ca.pem")
	writePEM(t, path, "CERTIFICATE", der)
	return authority{dir, path, cert, private}
}

func (ca authority) issue(t *testing.T, name string, serial int64, use x509.ExtKeyUsage) (Files, string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(serial), DNSNames: []string{name}, NotBefore: time.Now().Add(-time.Minute),
		NotAfter: time.Now().Add(10 * time.Minute), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{use}}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, pub, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	files := Files{ca.path, filepath.Join(ca.dir, name+".cert"), filepath.Join(ca.dir, name+".key")}
	writePEM(t, files.Certificate, "CERTIFICATE", der)
	writePEM(t, files.Key, "PRIVATE KEY", key)
	sum := sha256.Sum256(der)
	return files, hex.EncodeToString(sum[:])
}

func writePEM(t *testing.T, path, kind string, value []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: value}), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestNodeAdmissionAndExistingStreamAreIndependent(t *testing.T) {
	ca := newAuthority(t)
	nodeFiles, _ := ca.issue(t, nodeIdentity, 2, x509.ExtKeyUsageServerAuth)
	gateway, pin := ca.issue(t, "gateway", 3, x509.ExtKeyUsageClientAuth)
	otherGateway, _ := ca.issue(t, "other-gateway", 4, x509.ExtKeyUsageClientAuth)
	target := managedssh.Target{AppID: "app", TenantID: "tenant", PodUID: "uid", ContainerID: "container"}
	policy := Policy{Schema: protocol, Bindings: []Binding{{pin, target, time.Now().Add(time.Minute)}}}
	var down, revoked atomic.Bool
	var opens atomic.Int32
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, stop := context.WithTimeout(context.Background(), 8*time.Second)
	defer stop()
	server := Server{Files: nodeFiles,
		Policy: func() (Policy, error) {
			if revoked.Load() {
				return Policy{Schema: protocol}, nil
			}
			return policy, nil
		},
		Open: func(ctx, setup context.Context, target managedssh.Target) (io.ReadWriteCloser, error) {
			opens.Add(1)
			if down.Load() {
				return nil, managedssh.RuntimeCheckFailure("bound_before", "service_unavailable", managedssh.ErrUnavailable)
			}
			a, b := net.Pipe()
			go func() { defer b.Close(); _, _ = io.Copy(b, b) }()
			return a, nil
		}}
	done := make(chan error, 1)
	go func() { done <- server.Serve(ctx, listener) }()
	connect, err := Dialer(listener.Addr().String(), nodeIdentity, gateway)
	if err != nil {
		t.Fatal(err)
	}
	for _, attempt := range []struct {
		name   string
		files  Files
		target managedssh.Target
	}{
		{"wrong-node", gateway, target},
		{nodeIdentity, otherGateway, target},
		{nodeIdentity, gateway, managedssh.Target{AppID: "other"}},
	} {
		dial, err := Dialer(listener.Addr().String(), attempt.name, attempt.files)
		if err != nil {
			t.Fatal(err)
		}
		if conn, err := dial(ctx, ctx, attempt.target); err == nil {
			conn.Close()
			t.Fatal("wrong node, gateway or target authenticated")
		}
	}
	if opens.Load() != 0 {
		t.Fatal("unauthorized request reached the runtime")
	}
	stream, err := connect(ctx, ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	heartbeat := func(value string) {
		t.Helper()
		if _, err := io.WriteString(stream, value+"\n"); err != nil {
			t.Fatal(err)
		}
		if reply, err := bufio.NewReader(stream).ReadString('\n'); err != nil || reply != value+"\n" {
			t.Fatalf("heartbeat=%q: %v", reply, err)
		}
	}
	heartbeat("healthy")
	down.Store(true)
	if conn, err := connect(ctx, ctx, target); managedssh.RuntimeFailureReason(err) != "bound_before:service_unavailable" {
		if conn != nil {
			conn.Close()
		}
		t.Fatalf("new request must fail closed: %v", err)
	}
	heartbeat("control plane unavailable")
	revoked.Store(true)
	if _, err := stream.Read(make([]byte, 1)); err == nil || ctx.Err() != nil {
		t.Fatal("revocation did not close the stream independently of client timeout")
	}
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestCRIExecIsExactAndLocal(t *testing.T) {
	target := managedssh.Target{PodUID: "uid", PodName: "app", Namespace: "tenant", Container: "main"}
	status := &cri.ContainerStatus{Id: strings.Repeat("a", 64), State: cri.ContainerState_CONTAINER_RUNNING, Metadata: &cri.ContainerMetadata{Name: "main"},
		Labels: map[string]string{"io.kubernetes.pod.uid": "uid", "io.kubernetes.pod.name": "app", "io.kubernetes.pod.namespace": "tenant"}}
	if !boundContainer(status, target, status.Id) || boundContainer(status, target, strings.Repeat("b", 64)) {
		t.Fatal("container ID check is not exact")
	}
	status.Labels["io.kubernetes.pod.uid"] = "otra"
	if boundContainer(status, target, status.Id) || boundContainer(nil, target, status.Id) {
		t.Fatal("replacement or invalid CRI status accepted")
	}
	for _, raw := range []string{"http://127.0.0.1:5555/exec/fixture1", "http://[::1]:5555/exec/fixture2"} {
		if _, err := localExecURL(raw); err != nil {
			t.Fatal(err)
		}
	}
	for _, raw := range []string{"http://127.0.0.1:5555/exec/fixture1?x", "http://127.0.0.1:5555/exec/%66ixture1", "http://127.0.0.1:5555/exec/../anything", "http://localhost:5555/exec/fixture1", "http://192.0.2.1:5555/exec/fixture1", "http://x@127.0.0.1:5555/exec/fixture1"} {
		if _, err := localExecURL(raw); err == nil {
			t.Fatal("nonlocal or ambiguous runtime URL accepted")
		}
	}
}
