package sshnode

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/managedssh"
	"fugue/internal/sshidentity"
	"fugue/internal/sshkube"

	"golang.org/x/crypto/ssh"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type discardAudit struct{}

func (discardAudit) Record(context.Context, managedssh.AuditEvent) error { return nil }

type failingTransport struct {
	next http.RoundTripper
	down *atomic.Bool
}

func (transport failingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if transport.down.Load() {
		return nil, fmt.Errorf("isolated Kubernetes API link unavailable")
	}
	return transport.next.RoundTrip(req)
}

func TestNodeSSHIsolatedContainerd(t *testing.T) {
	helperPath := os.Getenv("FUGUE_SSH_NODE_LAB_HELPER")
	if helperPath == "" {
		t.Skip("requires a task-owned kind node and Linux helper")
	}
	nodeName, err := os.Hostname()
	if err != nil || !strings.HasPrefix(nodeName, "fugue-ssh-") || !strings.HasSuffix(nodeName, "-control-plane") {
		t.Fatal("requires a task-owned isolated kind control plane node")
	}
	config, err := clientcmd.BuildConfigFromFlags("https://127.0.0.1:6443", "/etc/kubernetes/admin.conf")
	if err != nil {
		t.Fatal(err)
	}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 125*time.Second)
	defer cancel()
	namespace, err := client.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "fugue-ssh-direct-"}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CoreV1().Namespaces().Delete(context.Background(), namespace.Name, metav1.DeleteOptions{})
	pods := client.CoreV1().Pods(namespace.Name)
	pod, err := pods.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "sandbox", Labels: map[string]string{"fugue.pro/tenant-id": "tenant_fixture", "fugue.pro/app-id": "app_fixture"}},
		Spec: corev1.PodSpec{NodeName: nodeName, Containers: []corev1.Container{{
			Name: "workspace", Image: "alpine:3.22", ImagePullPolicy: corev1.PullNever, Command: []string{"sleep", "3600"},
		}}},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for len(pod.Status.ContainerStatuses) == 0 || pod.Status.ContainerStatuses[0].State.Running == nil {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
		pod, err = pods.Get(ctx, pod.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
	}
	target := managedssh.Target{TenantID: "tenant_fixture", AppID: "app_fixture", Namespace: namespace.Name,
		PodName: pod.Name, PodUID: string(pod.UID), Container: "workspace", ContainerID: pod.Status.ContainerStatuses[0].ContainerID,
		User: "root", WorkingDirectory: "/root"}
	helper, err := os.ReadFile(helperPath)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(helper)
	var down atomic.Bool
	scoped := rest.CopyConfig(config)
	scoped.Wrap(func(next http.RoundTripper) http.RoundTripper { return failingTransport{next, &down} })
	runtime, conn, err := OpenRuntime(scoped, helper, "sha256:"+hex.EncodeToString(sum[:]), "/bin/sh", "/run/containerd/containerd.sock", nodeName)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ca := newAuthority(t)
	nodeFiles, _ := ca.issue(t, nodeIdentity, 2, x509.ExtKeyUsageServerAuth)
	gateway, pin := ca.issue(t, "gateway", 3, x509.ExtKeyUsageClientAuth)
	socket := filepath.Join(t.TempDir(), "exec.sock")
	nodeListener, err := ListenLocal(socket)
	if err != nil {
		t.Fatal(err)
	}
	defer nodeListener.Close()
	bindings := Policy{Schema: protocol, Bindings: []Binding{{pin, target, time.Now().Add(3 * time.Minute)}}}
	node := Server{Files: nodeFiles, Policy: func() (Policy, error) { return bindings, nil }, Open: func(ctx, setup context.Context, target managedssh.Target) (io.ReadWriteCloser, error) {
		stream, err := runtime.Open(ctx, setup, target)
		if err != nil {
			t.Logf("node runtime rejected: %s", managedssh.RuntimeFailureReason(err))
		}
		return stream, err
	}}
	go func() { _ = node.Serve(ctx, nodeListener) }()
	open, err := dialer("unix", socket, nodeIdentity, gateway)
	if err != nil {
		t.Fatal(err)
	}
	server, err := managedssh.NewServer(sshkube.NewDirectExecutor(open), discardAudit{})
	if err != nil {
		t.Fatal(err)
	}
	keyring, err := sshidentity.NewKeyring("fixture", map[string][]byte{"fixture": bytes.Repeat([]byte{42}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	host, err := keyring.Create(target.TenantID, target.AppID, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	userKey, err := keyring.Create(target.TenantID, "ssh_user_fixture", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	hostSigner, err := keyring.Signer(host)
	if err != nil {
		t.Fatal(err)
	}
	userSigner, err := keyring.Signer(userKey)
	if err != nil {
		t.Fatal(err)
	}
	policy := managedssh.Configuration{Schema: "fugue.managed-ssh/v1", Generation: 1, Identity: host.Identity, Target: target,
		Keys:       []managedssh.KeyGrant{{ID: "fixture", PublicKey: userKey.Identity.PublicKey, ExpiresAt: time.Now().Add(3 * time.Minute)}},
		ValidUntil: time.Now().Add(4 * time.Minute), MaxConnections: 4, MaxConnectionsPerIP: 4, MaxChannels: 4}
	if err := server.Activate(ctx, policy, hostSigner); err != nil {
		t.Fatal("direct runtime probe failed", err)
	}
	sshListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sshListener.Close()
	go func() { _ = server.Serve(ctx, sshListener) }()
	sshClient, err := ssh.Dial("tcp", sshListener.Addr().String(), &ssh.ClientConfig{User: "root", Auth: []ssh.AuthMethod{ssh.PublicKeys(userSigner)}, HostKeyCallback: ssh.FixedHostKey(hostSigner.PublicKey()), Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer sshClient.Close()
	session, err := sshClient.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	input, err := session.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := session.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := session.Start("cat"); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(output)
	heartbeat := func(sequence string) {
		t.Helper()
		if _, err := io.WriteString(input, sequence+"\n"); err != nil {
			t.Fatal(err)
		}
		type response struct {
			line string
			err  error
		}
		done := make(chan response, 1)
		go func() { line, err := reader.ReadString('\n'); done <- response{line, err} }()
		select {
		case got := <-done:
			if got.line != sequence+"\n" || got.err != nil {
				t.Fatalf("heartbeat %s: %q %v", sequence, got.line, got.err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("heartbeat timed out")
		}
	}
	heartbeat("before")
	down.Store(true)
	unavailable, err := sshClient.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	if err := unavailable.Run("true"); err == nil {
		t.Fatal("fresh session used stale binding during API outage")
	}
	_ = unavailable.Close()
	for i := 0; i <= 12; i++ {
		heartbeat(fmt.Sprint("outage-", i))
		if i != 12 {
			time.Sleep(5 * time.Second)
		}
	}
	policy.Generation++
	policy.Keys = nil
	if err := server.Activate(ctx, policy, hostSigner); err != nil {
		t.Fatal("revocation must not need the Kubernetes API", err)
	}
	closed := make(chan error, 1)
	go func() { closed <- session.Wait() }()
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("revocation did not close direct runtime stream")
	}
	t.Log("verified existing SSH I/O across 60 seconds of unavailable API reads, denied new exec, and revoked old SSH during outage")
	t.Log("node-local Unix mTLS transport verified")
}
