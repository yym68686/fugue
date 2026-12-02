// Package kubeadmission starts disposable loopback Kubernetes admission fixtures.
package kubeadmission

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// Start never uses kubeconfig, an existing cluster, a
// Docker daemon, or a remote network. Both child servers bind only to loopback
// with private temporary state and a randomly generated client token.
func Start(t *testing.T, identities ...string) (*rest.Config, map[string]*rest.Config) {
	t.Helper()
	assets := os.Getenv("FUGUE_TEST_ENVTEST_ASSETS")
	if assets == "" {
		t.Skip("set FUGUE_TEST_ENVTEST_ASSETS to a directory with kube-apiserver and etcd")
	}
	for _, name := range []string{"kube-apiserver", "etcd"} {
		if info, err := os.Stat(filepath.Join(assets, name)); err != nil || !info.Mode().IsRegular() {
			t.Fatalf("envtest asset %s is missing: %v", name, err)
		}
	}
	data := t.TempDir()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	saKey := filepath.Join(data, "serviceaccount.pem")
	if err := os.WriteFile(saKey, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	public, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	saPub := filepath.Join(data, "serviceaccount.pub")
	if err := os.WriteFile(saPub, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: public}), 0o600); err != nil {
		t.Fatal(err)
	}
	token := rand.Text()
	tokenFile := filepath.Join(data, "token.csv")
	tokens := make(map[string]string, len(identities))
	entries := token + ",fixture-owner,fixture-owner\n"
	for _, identity := range identities {
		if identity == "" || strings.ContainsAny(identity, ",\r\n") || tokens[identity] != "" {
			t.Fatalf("invalid or duplicate isolated API test identity")
		}
		credential := rand.Text()
		tokens[identity] = credential
		entries += credential + "," + identity + "," + identity + "\n"
	}
	if err := os.WriteFile(tokenFile, []byte(entries), 0o600); err != nil {
		t.Fatal(err)
	}
	const dnsName = "127.0.0.1"
	ca, tlsCert, tlsKey := servingTLS(t, data, net.ParseIP(dnsName))
	var cfg *rest.Config
	for attempt := range 3 {
		var collision bool
		cfg, collision, err = startLoopbackServers(t, assets, token, ca, []string{
			"--tls-cert-file=" + tlsCert, "--tls-private-key-file=" + tlsKey,
			"--service-cluster-ip-range=198.19.0.0/16", "--disable-admission-plugins=ServiceAccount",
			"--authorization-mode=AlwaysAllow", "--anonymous-auth=false", "--token-auth-file=" + tokenFile,
			"--service-account-issuer=https://identity.invalid", "--service-account-key-file=" + saPub, "--service-account-signing-key-file=" + saKey,
		})
		if err == nil {
			break
		}
		if !collision || attempt == 2 {
			t.Fatalf("isolated Kubernetes API server did not start: %v", err)
		}
		t.Log("isolated Kubernetes port was taken during startup; selecting new ports")
	}
	clients := make(map[string]*rest.Config, len(tokens))
	for identity, credential := range tokens {
		client := rest.CopyConfig(cfg)
		client.BearerToken = credential
		clients[identity] = client
	}
	return cfg, clients
}

func startLoopbackServers(t *testing.T, assets, token string, ca []byte, flags []string) (*rest.Config, bool, error) {
	t.Helper()
	data := t.TempDir()
	// Reserve all three simultaneously. In particular etcd must not pick a
	// random peer port after we released the reservation for its client port.
	etcdListener, peerListener, apiListener := reserveLoopback(t), reserveLoopback(t), reserveLoopback(t)
	etcdAddress := "http://" + etcdListener.Addr().String()
	peerAddress := "http://" + peerListener.Addr().String()
	apiAddress := apiListener.Addr().String()
	_, apiPort, err := net.SplitHostPort(apiAddress)
	if err != nil {
		return nil, false, err
	}
	_ = etcdListener.Close()
	_ = peerListener.Close()
	etcd := startTestBinary(t, data, assets, "etcd",
		"--data-dir="+filepath.Join(data, "etcd"), "--listen-client-urls="+etcdAddress, "--advertise-client-urls="+etcdAddress,
		"--listen-peer-urls="+peerAddress, "--initial-advertise-peer-urls="+peerAddress,
		"--initial-cluster=default="+peerAddress, "--unsafe-no-fsync=true")
	_ = apiListener.Close()
	const dnsName = "127.0.0.1"
	api := startTestBinary(t, data, assets, "kube-apiserver", append([]string{
		"--bind-address=" + dnsName, "--advertise-address=" + dnsName, "--secure-port=" + apiPort, "--etcd-servers=" + etcdAddress,
	}, flags...)...)
	cfg := &rest.Config{Host: "https://" + apiAddress, BearerToken: token, Timeout: 3 * time.Second,
		QPS: 100, Burst: 200, TLSClientConfig: rest.TLSClientConfig{CAData: ca}}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, false, err
	}
	if err := wait.PollUntilContextTimeout(context.Background(), 100*time.Millisecond, 45*time.Second, true, func(ctx context.Context) (bool, error) {
		select {
		case <-api.done:
			return false, errors.New("kube-apiserver exited before readiness")
		case <-etcd.done:
			return false, errors.New("etcd exited before readiness")
		default:
		}
		_, err := client.CoreV1().RESTClient().Get().AbsPath("/readyz").DoRaw(ctx)
		return err == nil, nil
	}); err != nil {
		// Only retry a confirmed bind failure from an already-exited child,
		// never an assertion or the timeout of an otherwise running fixture.
		collision := api.portCollision() || etcd.portCollision()
		api.stop()
		etcd.stop()
		return nil, collision, err
	}
	return cfg, false, nil
}

func servingTLS(t *testing.T, dir string, ip net.IP) ([]byte, string, string) {
	t.Helper()
	key := func() *ecdsa.PrivateKey {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	caKey, serverKey := key(), key()
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "isolated Kubernetes CA"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	server := &x509.Certificate{
		SerialNumber: big.NewInt(2), IPAddresses: []net.IP{ip}, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, server, ca, &serverKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	rawKey, err := x509.MarshalPKCS8PrivateKey(serverKey)
	if err != nil {
		t.Fatal(err)
	}
	write := func(name, kind string, der []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		write("apiserver.crt", "CERTIFICATE", serverDER), write("apiserver.key", "PRIVATE KEY", rawKey)
}

type testBinary struct {
	cmd  *exec.Cmd
	done <-chan struct{}
	log  *os.File
}

func (b testBinary) stop() {
	_ = b.cmd.Process.Kill()
	<-b.done
}

func (b testBinary) portCollision() bool {
	select {
	case <-b.done:
		raw, err := os.ReadFile(b.log.Name())
		return err == nil && isLoopbackBindCollision(string(raw))
	default:
		return false
	}
}

func isLoopbackBindCollision(log string) bool {
	for line := range strings.SplitSeq(log, "\n") {
		if strings.Contains(line, "listen tcp 127.0.0.1:") && strings.Contains(line, "bind: address already in use") {
			return true
		}
	}
	return false
}

func startTestBinary(t *testing.T, data, assets, name string, args ...string) testBinary {
	t.Helper()
	logFile, err := os.Create(filepath.Join(data, name+".log"))
	if err != nil {
		t.Fatal(err)
	}
	binary, err := filepath.Abs(filepath.Join(assets, name))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binary, args...)
	cmd.Dir, cmd.Stdout, cmd.Stderr = data, logFile, logFile
	if err := cmd.Start(); err != nil {
		logFile.Close()
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(done)
	}()
	b := testBinary{cmd, done, logFile}
	t.Cleanup(func() {
		b.stop()
		_ = logFile.Close()
		if t.Failed() {
			if data, err := os.ReadFile(logFile.Name()); err == nil {
				if len(data) > 12<<10 {
					data = data[len(data)-(12<<10):]
				}
				t.Logf("%s log:\n%s", name, data)
			}
		}
	})
	return b
}

func reserveLoopback(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}
