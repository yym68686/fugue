package sshkube

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"debug/elf"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"fugue/internal/managedssh"
	"fugue/internal/sshexecutor"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"
)

const helperReady = "FUGUE_SSH_HELPER_READY_v1\n"

// The target can lack gzip. Select the representation before sending any
// helper bytes and never persist a reusable executable in the tenant.
// Both paths verify the original artifact before starting the protocol.
const helperBootstrap = `set -eu
umask 077
directory=$(mktemp -d /tmp/fugue-ssh.XXXXXXXX)
cleanup() { rm -f "$directory/helper"; rmdir "$directory" 2>/dev/null || true; }
trap cleanup EXIT
# Check the actual decoder on a two-byte gzip member before requesting Z.
if [ "$3" -gt 0 ] && [ "$(printf '\037\213\010\000\000\000\000\000\000\377\313\317\006\000\107\335\334\171\002\000\000\000' | gzip -dc 2>/dev/null)" = ok ]; then
  printf Z
  head -c "$3" | gzip -dc | head -c "$(($1 + 1))" > "$directory/helper"
else
  printf R
  head -c "$1" > "$directory/helper"
fi
actual=$(sha256sum "$directory/helper")
actual=${actual%% *}
test "$actual" = "$2"
chmod 700 "$directory/helper"
printf 'FUGUE_SSH_HELPER_READY_v1\n'
shift 3
"$directory/helper" "$@"
`

type Kubernetes struct {
	configuration *rest.Config
	client        kubernetes.Interface
	helper        []byte
	compressed    []byte
	digest        string
	shell         string
	preparing     chan struct{}
	direct        OpenRuntime
}

// OpenRuntime starts a stream without using the Kubernetes exec path.
// setup bounds only establishment; lifetime owns the established stream.
type OpenRuntime func(lifetime, setup context.Context, target managedssh.Target) (io.ReadWriteCloser, error)

func NewDirectExecutor(open OpenRuntime) *Kubernetes {
	return &Kubernetes{direct: open, preparing: make(chan struct{}, 2)}
}

func NewKubernetes(configuration *rest.Config, helper []byte, expectedDigest, shell string) (*Kubernetes, error) {
	if configuration == nil || configuration.TLSClientConfig.Insecure || !strings.HasPrefix(configuration.Host, "https://") || len(helper) == 0 || len(helper) > 32*1024*1024 || shell == "" || !strings.HasPrefix(shell, "/") {
		return nil, managedssh.ErrConfiguration
	}
	digest := sha256.Sum256(helper)
	if "sha256:"+hex.EncodeToString(digest[:]) != expectedDigest {
		return nil, managedssh.ErrConfiguration
	}
	image, err := elf.NewFile(bytes.NewReader(helper))
	if err != nil {
		return nil, managedssh.ErrConfiguration
	}
	defer image.Close()
	switch image.Machine {
	case elf.EM_X86_64, elf.EM_AARCH64:
	default:
		return nil, managedssh.ErrCapabilities
	}
	for _, program := range image.Progs {
		if program.Type == elf.PT_INTERP {
			return nil, managedssh.ErrCapabilities
		}
	}
	client, err := kubernetes.NewForConfig(configuration)
	if err != nil {
		return nil, err
	}
	return &Kubernetes{configuration: rest.CopyConfig(configuration), client: client, helper: bytes.Clone(helper),
		compressed: compressHelper(helper), digest: hex.EncodeToString(digest[:]), shell: shell, preparing: make(chan struct{}, 2)}, nil
}

func compressHelper(helper []byte) []byte {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(helper); err != nil {
		return nil
	}
	if err := w.Close(); err != nil || buf.Len() >= len(helper) {
		return nil
	}
	return buf.Bytes()
}

func (executor *Kubernetes) boundPod(ctx context.Context, target managedssh.Target) (*corev1.Pod, error) {
	var pod corev1.Pod
	err := executor.client.CoreV1().RESTClient().Get().Namespace(target.Namespace).Resource("pods").Name(target.PodName).
		MaxRetries(0).VersionedParams(&metav1.GetOptions{}, scheme.ParameterCodec).Do(ctx).Into(&pod)
	if err != nil {
		return nil, err
	}
	if err := validatePodTarget(&pod, target); err != nil {
		return nil, err
	}
	return &pod, nil
}

func validatePodTarget(pod *corev1.Pod, target managedssh.Target) error {
	if pod == nil || pod.Namespace != target.Namespace || pod.Name != target.PodName || string(pod.UID) != target.PodUID || pod.DeletionTimestamp != nil || pod.Labels["fugue.pro/app-id"] != target.AppID || pod.Labels["fugue.pro/tenant-id"] != target.TenantID || pod.Spec.HostNetwork || pod.Spec.HostPID || pod.Spec.HostIPC {
		return managedssh.ErrUnauthorized
	}
	for _, container := range pod.Spec.Containers {
		if container.Name != target.Container {
			continue
		}
		if container.SecurityContext != nil && container.SecurityContext.Privileged != nil && *container.SecurityContext.Privileged {
			return managedssh.ErrUnauthorized
		}
		for _, status := range pod.Status.ContainerStatuses {
			if status.Name == target.Container && status.ContainerID == target.ContainerID && status.State.Running != nil {
				return nil
			}
		}
	}
	return managedssh.ErrUnavailable
}

func (executor *Kubernetes) Validate(ctx context.Context, target managedssh.Target) (managedssh.Capabilities, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	stream, err := executor.openHelper(ctx, ctx, target)
	if err != nil {
		return managedssh.Capabilities{}, err
	}
	capabilities, err := sshexecutor.ProbeHelper(ctx, stream, target, "")
	if err != nil {
		return managedssh.Capabilities{}, runtimeCheckFailure("helper_probe", err)
	}
	return capabilities, nil
}

func (executor *Kubernetes) Prepare(ctx context.Context, target managedssh.Target) (managedssh.PreparedExecution, error) {
	select {
	case executor.preparing <- struct{}{}:
		defer func() { <-executor.preparing }()
	default:
		return nil, managedssh.RuntimeCheckFailure("helper_prepare", "busy", managedssh.ErrUnavailable)
	}
	setup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return prepareWithRetry(setup, func(attempt context.Context) (managedssh.PreparedExecution, error) {
		stream, err := executor.openHelper(ctx, attempt, target)
		if err != nil {
			return nil, err
		}
		stop := context.AfterFunc(attempt, func() { _ = stream.Close() })
		capabilities, err := sshexecutor.PrepareHelper(stream, target)
		if !stop() || attempt.Err() != nil {
			err = attempt.Err()
		}
		if err != nil {
			_ = stream.Close()
			return nil, runtimeCheckFailure("helper_prepare", err)
		}
		return &preparedHelper{stream: stream, target: target, capabilities: capabilities}, nil
	})
}

func prepareWithRetry(ctx context.Context, prepare func(context.Context) (managedssh.PreparedExecution, error)) (managedssh.PreparedExecution, error) {
	var last error
	for attempt := 0; attempt < 2; attempt++ {
		if ctx.Err() != nil {
			break
		}
		probe, cancel := context.WithTimeout(ctx, 4*time.Second)
		result, err := prepare(probe)
		cancel()
		if err == nil {
			return result, nil
		}
		last = err
		delay := time.Duration(150+rand.IntN(251)) * time.Millisecond
		if seconds, retryAfter := apierrors.SuggestsClientDelay(err); retryAfter {
			if seconds > 1 {
				break // Respect a server-directed delay outside our retry budget.
			}
			delay += time.Duration(seconds) * time.Second
		}
		if attempt == 1 || !retryablePreparation(err) {
			break
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, last
		case <-timer.C:
		}
	}
	if last == nil {
		last = runtimeCheckFailure("helper_prepare", ctx.Err())
	}
	return nil, last
}

func retryablePreparation(err error) bool {
	err = upgradeCause(err)
	var networkError net.Error
	var transient interface{ TransientBeforeDispatch() bool }
	return apierrors.IsTooManyRequests(err) || apierrors.IsServiceUnavailable(err) || apierrors.IsTimeout(err) ||
		apierrors.IsServerTimeout(err) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) || errors.As(err, &networkError) && networkError.Timeout() ||
		errors.As(err, &transient) && transient.TransientBeforeDispatch()
}

func upgradeCause(err error) error {
	var upgrade *httpstream.UpgradeFailureError
	if errors.As(err, &upgrade) {
		return upgrade.Cause
	}
	return err
}

func runtimeCheckFailure(stage string, err error) error {
	err = upgradeCause(err)
	reason := "unavailable"
	var exitError utilexec.ExitError
	var networkError net.Error
	switch {
	case apierrors.IsTooManyRequests(err):
		reason = "throttled"
	case apierrors.IsServiceUnavailable(err):
		reason = "service_unavailable"
	case apierrors.IsTimeout(err), apierrors.IsServerTimeout(err), errors.Is(err, context.DeadlineExceeded), errors.As(err, &networkError) && networkError.Timeout():
		reason = "deadline"
	case errors.Is(err, context.Canceled):
		reason = "canceled"
	case apierrors.IsForbidden(err), apierrors.IsUnauthorized(err):
		reason = "forbidden"
	case apierrors.IsNotFound(err):
		reason = "not_found"
	case errors.Is(err, managedssh.ErrUnauthorized), errors.Is(err, managedssh.ErrUnavailable):
		reason = "binding"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		reason = "eof"
	case stage == "execution" && (errors.Is(err, io.ErrClosedPipe) || errors.Is(err, net.ErrClosed) || errors.Is(err, syscall.ECONNRESET)):
		reason = "transport_lost"
	case errors.As(err, &exitError):
		reason = "exit_" + strconv.Itoa(exitError.ExitStatus())
	}
	return managedssh.RuntimeCheckFailure(stage, reason, errors.Join(managedssh.ErrCapabilities, err))
}

func (executor *Kubernetes) Run(ctx context.Context, target managedssh.Target, request managedssh.SessionRequest, streams managedssh.SessionIO) (managedssh.Exit, error) {
	prepared, err := executor.Prepare(ctx, target)
	if err != nil {
		return managedssh.Exit{}, err
	}
	defer prepared.Close()
	return prepared.Run(ctx, request, streams)
}

func (executor *Kubernetes) Forward(ctx context.Context, target managedssh.Target, host string, port uint32) (net.Conn, error) {
	address := net.ParseIP(host)
	if address == nil || !address.IsLoopback() || port == 0 || port > 65535 {
		return nil, managedssh.ErrUnauthorized
	}
	prepared, err := executor.Prepare(ctx, target)
	if err != nil {
		return nil, err
	}
	conn, err := prepared.Forward(ctx, host, port)
	if err != nil {
		_ = prepared.Close()
	}
	return conn, err
}

type preparedHelper struct {
	stream       io.ReadWriteCloser
	target       managedssh.Target
	capabilities managedssh.Capabilities
	used         atomic.Bool
}

func (prepared *preparedHelper) Capabilities() managedssh.Capabilities { return prepared.capabilities }
func (prepared *preparedHelper) Close() error                          { return prepared.stream.Close() }

func (prepared *preparedHelper) Run(ctx context.Context, request managedssh.SessionRequest, streams managedssh.SessionIO) (managedssh.Exit, error) {
	if !prepared.used.CompareAndSwap(false, true) {
		return managedssh.Exit{}, managedssh.ErrUnauthorized
	}
	invocation := sshexecutor.Invocation{Schema: "fugue.ssh-execution/v1", Target: prepared.target, Kind: request.Kind, Command: request.Command, Terminal: request.Terminal, Environment: request.Environment}
	exit, err := sshexecutor.ExecuteHelper(ctx, prepared.stream, invocation, request, streams)
	if err != nil {
		err = runtimeCheckFailure("execution", err)
	}
	return exit, err
}

func (prepared *preparedHelper) Forward(ctx context.Context, host string, port uint32) (net.Conn, error) {
	address := net.ParseIP(host)
	if address == nil || !address.IsLoopback() || port == 0 || port > 65535 || !prepared.capabilities.Forward || !prepared.used.CompareAndSwap(false, true) {
		return nil, managedssh.ErrUnauthorized
	}
	client, backend := net.Pipe()
	result := &forwardConnection{Conn: client}
	go func() {
		defer backend.Close()
		invocation := sshexecutor.Invocation{Schema: "fugue.ssh-execution/v1", Target: prepared.target, Kind: "forward", ForwardHost: host, ForwardPort: port}
		_, err := sshexecutor.ExecuteHelper(ctx, prepared.stream, invocation, managedssh.SessionRequest{Kind: "forward"}, managedssh.SessionIO{Stdin: backend, Stdout: backend, Stderr: io.Discard})
		if err != nil {
			err = runtimeCheckFailure("execution", err)
		}
		result.mutex.Lock()
		result.failure = err
		result.mutex.Unlock()
	}()
	return result, nil
}

type forwardConnection struct {
	net.Conn
	mutex   sync.Mutex
	failure error
}

func (connection *forwardConnection) Read(value []byte) (int, error) {
	count, err := connection.Conn.Read(value)
	if err != nil {
		connection.mutex.Lock()
		failure := connection.failure
		connection.mutex.Unlock()
		if failure != nil {
			return count, failure
		}
	}
	return count, err
}

type helperStream struct {
	reader   *io.PipeReader
	writer   *io.PipeWriter
	cancel   context.CancelFunc
	once     sync.Once
	finished chan struct{}
}

func (stream *helperStream) Read(value []byte) (int, error)  { return stream.reader.Read(value) }
func (stream *helperStream) Write(value []byte) (int, error) { return stream.writer.Write(value) }
func (stream *helperStream) Close() error {
	stream.once.Do(func() {
		_ = stream.writer.Close()
		select {
		case <-stream.finished:
		case <-time.After(time.Second):
		}
		stream.cancel()
		_ = stream.reader.Close()
	})
	return nil
}

func (stream *helperStream) abort() {
	stream.cancel()
	_ = stream.writer.Close()
	_ = stream.reader.Close()
}

func (executor *Kubernetes) openHelper(ctx, setup context.Context, target managedssh.Target) (io.ReadWriteCloser, error) {
	if executor.direct != nil {
		return executor.direct(ctx, setup, target)
	}
	if _, err := executor.boundPod(setup, target); err != nil {
		return nil, runtimeCheckFailure("bound_before", err)
	}
	return executor.startHelper(ctx, setup, target, false, func(ctx context.Context, command []string, input io.Reader, output io.Writer) error {
		return executor.stream(ctx, target, command, input, output, io.Discard)
	})
}

// OpenNodeHelper is called only by a trusted node agent. stream must execute
// the bootstrap against the exact runtime container ID, never by Pod name.
func (executor *Kubernetes) OpenNodeHelper(ctx, setup context.Context, target managedssh.Target, nodeName string, stream StreamBootstrap) (io.ReadWriteCloser, error) {
	pod, err := executor.boundPod(setup, target)
	if err != nil {
		return nil, runtimeCheckFailure("bound_before", err)
	}
	if nodeName == "" || pod.Spec.NodeName != nodeName {
		return nil, runtimeCheckFailure("bound_before", managedssh.ErrUnauthorized)
	}
	return executor.startHelper(ctx, setup, target, true, stream)
}

type StreamBootstrap func(context.Context, []string, io.Reader, io.Writer) error

func (executor *Kubernetes) startHelper(ctx, setup context.Context, target managedssh.Target, direct bool, bootstrap StreamBootstrap) (*helperStream, error) {
	// The direct executor is already on the workload node.
	compressed := executor.compressed
	if direct {
		compressed = nil
	}
	command := []string{executor.shell, "-c", helperBootstrap, "fugue-ssh", strconv.Itoa(len(executor.helper)), executor.digest, strconv.Itoa(len(compressed))}
	if direct {
		payload, err := json.Marshal(target)
		if err != nil {
			return nil, err
		}
		command = append(command, "--bound-target="+string(payload))
	}
	ctx, cancel := context.WithCancel(ctx)
	input, writer := io.Pipe()
	reader, output := io.Pipe()
	stream := &helperStream{reader: reader, writer: writer, cancel: cancel, finished: make(chan struct{})}
	transportFailure := make(chan error, 1)
	go func() {
		defer close(stream.finished)
		defer input.Close()
		defer output.Close()
		err := bootstrap(ctx, command, input, output)
		if err != nil {
			transportFailure <- err
			_ = output.CloseWithError(err)
		}
	}()
	stop := context.AfterFunc(setup, stream.abort)
	defer stop()
	failure := func(err error) (*helperStream, error) {
		stream.abort()
		if setup.Err() != nil {
			err = setup.Err()
		} else {
			select {
			case upstream := <-transportFailure:
				err = upstream
			default:
			}
		}
		return nil, runtimeCheckFailure("transport_open", err)
	}
	if err := transferHelper(stream, executor.helper, compressed); err != nil {
		return failure(err)
	}
	if !direct {
		if _, err := executor.boundPod(setup, target); err != nil {
			stream.abort()
			return nil, runtimeCheckFailure("bound_after", err)
		}
	}
	if !stop() || setup.Err() != nil {
		return failure(setup.Err())
	}
	return stream, nil
}

// The bootstrap may select only an offered representation. Do not let a
// failed transfer consume any bytes of the subsequent session protocol.
func transferHelper(stream io.ReadWriter, raw, compressed []byte) error {
	var encoding [1]byte
	if _, err := io.ReadFull(stream, encoding[:]); err != nil {
		return err
	}
	var payload []byte
	switch encoding[0] {
	case 'R':
		payload = raw
	case 'Z':
		payload = compressed
	}
	if len(payload) == 0 {
		return managedssh.ErrCapabilities
	}
	if n, err := stream.Write(payload); err != nil {
		return err
	} else if n != len(payload) {
		return io.ErrShortWrite
	}
	var marker [len(helperReady)]byte
	if _, err := io.ReadFull(stream, marker[:]); err != nil {
		return err
	}
	if string(marker[:]) != helperReady {
		return managedssh.ErrCapabilities
	}
	return nil
}

func (executor *Kubernetes) stream(ctx context.Context, target managedssh.Target, command []string, input io.Reader, output, diagnostic io.Writer) error {
	request := executor.client.CoreV1().RESTClient().Post().Resource("pods").Namespace(target.Namespace).Name(target.PodName).SubResource("exec").VersionedParams(&corev1.PodExecOptions{Container: target.Container, Command: command, Stdin: input != nil, Stdout: true, Stderr: true, TTY: false}, scheme.ParameterCodec)
	websocket, err := remotecommand.NewWebSocketExecutor(executor.configuration, http.MethodGet, request.URL().String())
	if err != nil {
		return err
	}
	spdy, err := remotecommand.NewSPDYExecutor(executor.configuration, http.MethodPost, request.URL())
	if err != nil {
		return err
	}
	transport, err := remotecommand.NewFallbackExecutor(websocket, spdy, func(err error) bool {
		cause := upgradeCause(err)
		return !retryablePreparation(cause) && !apierrors.IsForbidden(cause) && !apierrors.IsUnauthorized(cause) && !apierrors.IsNotFound(cause) &&
			(httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err))
	})
	if err != nil {
		return err
	}
	return transport.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: input, Stdout: output, Stderr: diagnostic})
}
