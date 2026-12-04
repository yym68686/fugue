package sshnode

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"fugue/internal/managedssh"
	"fugue/internal/sshkube"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/transport/spdy"
	cri "k8s.io/cri-api/pkg/apis/runtime/v1"
)

type Runtime struct {
	containerd cri.RuntimeServiceClient
	kube       *sshkube.Kubernetes
	nodeName   string
}

func OpenRuntime(configuration *rest.Config, helper []byte, helperDigest, shell, path, nodeName string) (*Runtime, io.Closer, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || nodeName == "" {
		return nil, nil, managedssh.ErrConfiguration
	}
	kube, err := sshkube.NewKubernetes(configuration, helper, helperDigest, shell)
	if err != nil {
		return nil, nil, err
	}
	// Local Unix domain socket; no listener or forwarding for CRI itself.
	connection, err := grpc.NewClient("passthrough:///runtime", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", path)
		}))
	if err != nil {
		return nil, nil, err
	}
	return &Runtime{containerd: cri.NewRuntimeServiceClient(connection), kube: kube, nodeName: nodeName}, connection, nil
}

var containerID = regexp.MustCompile(`^[a-f0-9]{64}$`)
var streamPath = regexp.MustCompile(`^/exec/[A-Za-z0-9_-]{6,256}$`)

func (runtime *Runtime) Open(lifetime, setup context.Context, target managedssh.Target) (io.ReadWriteCloser, error) {
	id, ok := strings.CutPrefix(target.ContainerID, "containerd://")
	if !ok || !containerID.MatchString(id) {
		return nil, managedssh.ErrUnauthorized
	}
	return runtime.kube.OpenNodeHelper(lifetime, setup, target, runtime.nodeName, func(ctx context.Context, command []string, input io.Reader, output io.Writer) error {
		admission, cancel := context.WithTimeout(ctx, 4*time.Second)
		status, err := runtime.containerd.ContainerStatus(admission, &cri.ContainerStatusRequest{ContainerId: id})
		if err != nil {
			cancel()
			return err
		}
		if !boundContainer(status.GetStatus(), target, id) {
			cancel()
			return managedssh.ErrUnauthorized
		}
		result, err := runtime.containerd.Exec(admission, &cri.ExecRequest{ContainerId: id, Cmd: command, Stdin: true, Stdout: true, Stderr: true})
		cancel()
		if err != nil {
			return err
		}
		address, err := localExecURL(result.GetUrl())
		if err != nil {
			return err
		}
		transport, upgrader, err := spdy.RoundTripperFor(&rest.Config{Proxy: func(*http.Request) (*url.URL, error) { return nil, nil }})
		if err != nil {
			return err
		}
		executor, err := remotecommand.NewSPDYExecutorRejectRedirects(transport, upgrader, http.MethodPost, address)
		if err != nil {
			return err
		}
		return executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: input, Stdout: output, Stderr: io.Discard})
	})
}

func boundContainer(status *cri.ContainerStatus, target managedssh.Target, id string) bool {
	labels := status.GetLabels()
	return status.GetId() == id && status.GetState() == cri.ContainerState_CONTAINER_RUNNING &&
		status.GetMetadata().GetName() == target.Container && labels["io.kubernetes.pod.uid"] == target.PodUID &&
		labels["io.kubernetes.pod.namespace"] == target.Namespace && labels["io.kubernetes.pod.name"] == target.PodName
}

func localExecURL(raw string) (*url.URL, error) {
	address, err := url.Parse(raw)
	if err != nil || address.Scheme != "http" || address.User != nil || address.RawQuery != "" ||
		address.ForceQuery || address.Fragment != "" || address.RawPath != "" || !streamPath.MatchString(address.Path) {
		return nil, managedssh.ErrUnauthorized
	}
	host := net.ParseIP(address.Hostname())
	port, err := strconv.Atoi(address.Port())
	if host == nil || !host.IsLoopback() || err != nil || port < 1 || port > 65535 {
		return nil, managedssh.ErrUnauthorized
	}
	return address, nil
}
