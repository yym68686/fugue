//go:build linux

// fugue-node-file serves typed read operations for one enrolled CSI mount.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"fugue/internal/nodefile"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	cri "k8s.io/cri-api/pkg/apis/runtime/v1"
)

func privateBind(address string) bool {
	endpoint, err := netip.ParseAddrPort(address)
	return err == nil && endpoint.Port() != 0 && endpoint.Addr().Zone() == "" &&
		(endpoint.Addr().IsPrivate() || endpoint.Addr().IsLoopback())
}

func main() {
	var listen, socket, kubeletRoot, namespace, enrollmentName, enrollmentUID string
	var signingKeyPath, certificatePath, tlsKeyPath, clientCAPath string
	var service nodefile.CSIReadService
	flag.StringVar(&listen, "listen", "", "Exact private IP and port")
	flag.StringVar(&service.Node, "node", "", "Exact Kubernetes node name")
	flag.StringVar(&service.Identity, "identity", "", "Exact server certificate DNS SAN and grant audience")
	flag.StringVar(&service.ClientIdentity, "client-identity", "", "Exact authorized client certificate DNS SAN")
	flag.StringVar(&socket, "containerd-socket", "", "Node's local containerd CRI Unix socket")
	flag.StringVar(&kubeletRoot, "kubelet-root", "", "Node's kubelet root mounted read-only at the original path")
	flag.StringVar(&namespace, "policy-namespace", "", "Namespace of the control-owned enrollment")
	flag.StringVar(&enrollmentName, "policy-name", "", "Exact name of the enrollment ConfigMap")
	flag.StringVar(&enrollmentUID, "policy-uid", "", "Pinned UID of the enrollment ConfigMap")
	flag.StringVar(&service.SigningKeyID, "signing-key-id", "", "Accepted grant-signing key ID")
	flag.StringVar(&signingKeyPath, "signing-public-key", "", "Raw 32-byte Ed25519 grant verifier key")
	flag.StringVar(&certificatePath, "cert", "", "Server certificate chain")
	flag.StringVar(&tlsKeyPath, "key", "", "Server private key")
	flag.StringVar(&clientCAPath, "client-ca", "", "Dedicated client CA bundle")
	flag.IntVar(&service.Parallel, "parallel", 4, "Maximum concurrent requests")
	flag.Parse()
	if flag.NArg() != 0 || !privateBind(listen) || !filepath.IsAbs(socket) || filepath.Clean(socket) != socket {
		log.Fatal("invalid node file address, socket or arguments")
	}
	socketInfo, err := os.Lstat(socket)
	if err != nil || socketInfo.Mode()&os.ModeSocket == 0 {
		log.Fatal("node file CRI path is not a local socket")
	}
	key, err := os.ReadFile(signingKeyPath)
	if err != nil || len(key) != ed25519.PublicKeySize {
		log.Fatal("node file grant verifier key unavailable")
	}
	service.SigningKey = key
	certificate, err := tls.LoadX509KeyPair(certificatePath, tlsKeyPath)
	if err != nil || certificate.Leaf == nil || !hasExactServerSAN(certificate.Leaf, service.Identity) {
		log.Fatal("node file identity certificate unavailable or mismatched")
	}
	ca, err := os.ReadFile(clientCAPath)
	clientRoots := x509.NewCertPool()
	if err != nil || !clientRoots.AppendCertsFromPEM(ca) {
		log.Fatal("node file client CA unavailable")
	}
	cfg, err := rest.InClusterConfig()
	if err != nil {
		log.Fatal("node file scoped in-cluster credentials unavailable")
	}
	cfg.QPS, cfg.Burst, cfg.Timeout = 10, 10, 5*time.Second
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		log.Fatal("node file Kubernetes client unavailable")
	}
	connection, err := grpc.NewClient("passthrough:///local-cri", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		}))
	if err != nil {
		log.Fatal("node file CRI client unavailable")
	}
	defer connection.Close()
	service.Enrollment = nodefile.ExactCSIVolumeEnrollment{
		Policies: client.CoreV1().ConfigMaps(namespace), Namespace: namespace,
		Name: enrollmentName, UID: types.UID(enrollmentUID),
	}
	service.Resolver = nodefile.CSIReadMountResolver{
		Node: service.Node, KubeletRoot: kubeletRoot, Runtime: cri.NewRuntimeServiceClient(connection),
		Source: nodefile.KubernetesCSIVolumeSource{
			Core: client.CoreV1(), Storage: client.StorageV1(), Enrollment: service.Enrollment,
		},
	}
	server, err := service.HTTPServer(&tls.Config{
		Certificates: []tls.Certificate{certificate}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clientRoots,
	})
	if err != nil {
		log.Fatal("invalid node file service policy")
	}
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		log.Fatal("cannot bind node file service")
	}
	defer listener.Close()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		drain, cancel := context.WithTimeout(context.Background(), nodefile.MaxGrantLifetime+6*time.Second)
		defer cancel()
		if server.Shutdown(drain) != nil {
			_ = server.Close()
		}
	}()
	err = server.ServeTLS(listener, "", "")
	stop()
	<-done
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal("node file service stopped unexpectedly")
	}
}

func hasExactServerSAN(certificate *x509.Certificate, identity string) bool {
	for _, name := range certificate.DNSNames {
		if name == identity {
			return true
		}
	}
	return false
}
