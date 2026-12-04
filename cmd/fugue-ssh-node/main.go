package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"fugue/internal/sshnode"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	var listen, policyPath, socket, node, kubeconfig, helperPath, helperDigest string
	var files sshnode.Files
	flag.StringVar(&listen, "listen", "", "Explicit private node-side TLS address")
	flag.StringVar(&policyPath, "policy", "", "Platform-owned exact target bindings")
	flag.StringVar(&socket, "containerd-socket", "", "Local containerd CRI Unix socket")
	flag.StringVar(&node, "node-name", "", "Exact Kubernetes node name")
	flag.StringVar(&kubeconfig, "kubeconfig", "", "Scoped credentials for live Pod reads")
	flag.StringVar(&helperPath, "helper", "/usr/local/bin/fugue-ssh-helper", "Static Linux helper")
	flag.StringVar(&helperDigest, "helper-digest", "", "Expected helper digest from image receipt")
	flag.StringVar(&files.CA, "ca", "", "Private node transport CA")
	flag.StringVar(&files.Certificate, "cert", "", "Node certificate")
	flag.StringVar(&files.Key, "key", "", "Node private key")
	flag.Parse()
	if listen == "" || policyPath == "" || socket == "" || node == "" || helperDigest == "" {
		log.Fatal("node address, policy, local CRI, node identity and pinned helper are required")
	}
	var configuration *rest.Config
	var err error
	if kubeconfig == "" {
		configuration, err = rest.InClusterConfig()
	} else {
		configuration, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	if err != nil {
		log.Fatal("node admission credentials unavailable")
	}
	helper, err := os.ReadFile(helperPath)
	if err != nil {
		log.Fatal("node runtime helper unavailable")
	}
	runtime, connection, err := sshnode.OpenRuntime(configuration, helper, helperDigest, "/bin/sh", socket, node)
	if err != nil {
		log.Fatal("node runtime configuration rejected")
	}
	defer connection.Close()
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		log.Fatal("cannot listen for node-side SSH transport")
	}
	defer listener.Close()
	ctx, done := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer done()
	server := sshnode.Server{Files: files, Policy: func() (sshnode.Policy, error) { return sshnode.ReadPolicy(policyPath) }, Open: runtime.Open}
	if server.Serve(ctx, listener) != nil {
		log.Fatal("node-side SSH transport stopped")
	}
}
