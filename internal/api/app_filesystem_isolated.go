package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"debug/elf"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/workspacefs"

	corev1 "k8s.io/api/core/v1"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"
)

const (
	defaultFilesystemHelperPath = "/usr/local/bin/fugue-fs-helper"
	filesystemHelperFetchMarker = "FUGUE_FS_HELPER_FETCH_v1\n"
	filesystemHelperReadyMarker = "FUGUE_FS_HELPER_READY_v1\n"
)

// Keep at most one helper on the platform sidecar's writable layer. Even
// /tmp can be a workspace mount. Never execute the shared name. Verify a
// bounded private snapshot before releasing any request bytes. Concurrent
// publications (including mixed API revisions) only affect the next lookup.
const isolatedFilesystemBootstrap = `set -eu
umask 077
slot=/.fugue-fs-helper-v1
if ! dir=$(mktemp -d /.fugue-fs.XXXXXX 2>/dev/null); then
  dir=$(mktemp -d /tmp/fugue-fs.XXXXXX)
  slot=
fi
cleanup() { rm -f "$dir/helper"; rmdir "$dir" 2>/dev/null || true; }
trap cleanup EXIT
verified() {
  actual=$(sha256sum "$dir/helper") && test "${actual%% *}" = "$1"
}
if [ -L "$slot" ] || { [ -e "$slot" ] && [ ! -f "$slot" ]; } ||
   ! awk -v slot="$slot" '$5 == slot { exit 1 }' /proc/self/mountinfo 2>/dev/null; then
  slot=
fi
if [ -f "$slot" ] && head -c "$(($1 + 1))" "$slot" > "$dir/helper" && verified "$2"; then
  slot=
else
  printf '` + filesystemHelperFetchMarker + `'
  head -c "$1" > "$dir/helper"
  verified "$2"
fi
chmod 500 "$dir/helper"
printf '` + filesystemHelperReadyMarker + `'
"$dir/helper"
# Publish only after the private executable exits. Never give the running
# file a second name, even briefly. A full or unwritable cache is optional.
if [ -n "$slot" ] && [ ! -d "$slot" ]; then
  (chmod 400 "$dir/helper" && mv -f "$dir/helper" "$slot") 2>/dev/null || true
fi
`

type isolatedFilesystemOperation struct {
	Namespace     string
	PodName       string
	PodUID        string
	ContainerName string
	Request       workspacefs.HelperRequest
	Data          []byte
	Mutation      bool
}

type isolatedFilesystemExecutor interface {
	ExecuteIsolatedFilesystem(ctx context.Context, op isolatedFilesystemOperation) (workspacefs.HelperResponse, []byte, error)
}

type kubeIsolatedFilesystemExecutor struct {
	helper []byte
	digest string
	reused atomic.Uint64
	sent   atomic.Uint64
	bytes  atomic.Uint64
}

func (e *kubeIsolatedFilesystemExecutor) writeTransferMetrics(w io.Writer) {
	observability.WriteCounterMetric(w, "fugue_filesystem_helper_reused_total", "Verified filesystem helper snapshots reused.", nil, float64(e.reused.Load()))
	observability.WriteCounterMetric(w, "fugue_filesystem_helper_uploads_total", "Filesystem helper uploads requested by the workspace.", nil, float64(e.sent.Load()))
	observability.WriteCounterMetric(w, "fugue_filesystem_helper_upload_bytes_total", "Helper bytes written to exec stdin, excluding request data.", nil, float64(e.bytes.Load()))
}

// loadIsolatedFilesystemExecutor loads and validates the static Linux ELF
// helper binary packaged with fugue-api. Returns nil when the helper binary is
// not present (for example in local unit tests or non-Linux builds).
func loadIsolatedFilesystemExecutor(binaryPath string) (*kubeIsolatedFilesystemExecutor, error) {
	binaryPath = strings.TrimSpace(binaryPath)
	if binaryPath == "" {
		binaryPath = defaultFilesystemHelperPath
	}
	raw, err := os.ReadFile(binaryPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	return newKubeIsolatedFilesystemExecutor(raw)
}

func newKubeIsolatedFilesystemExecutor(helper []byte) (*kubeIsolatedFilesystemExecutor, error) {
	if len(helper) == 0 || len(helper) > 32*1024*1024 {
		return nil, errors.New("invalid filesystem helper binary size")
	}
	image, err := elf.NewFile(bytes.NewReader(helper))
	if err != nil {
		return nil, fmt.Errorf("filesystem helper is not a valid ELF binary: %w", err)
	}
	defer image.Close()
	switch image.Machine {
	case elf.EM_X86_64, elf.EM_AARCH64:
	default:
		return nil, fmt.Errorf("unsupported filesystem helper ELF architecture: %v", image.Machine)
	}
	for _, prog := range image.Progs {
		if prog.Type == elf.PT_INTERP {
			return nil, errors.New("filesystem helper binary must be statically linked")
		}
	}
	sum := sha256.Sum256(helper)
	return &kubeIsolatedFilesystemExecutor{
		helper: append([]byte(nil), helper...),
		digest: hex.EncodeToString(sum[:]),
	}, nil
}

func (e *kubeIsolatedFilesystemExecutor) ExecuteIsolatedFilesystem(ctx context.Context, op isolatedFilesystemOperation) (workspacefs.HelperResponse, []byte, error) {
	if e == nil || len(e.helper) == 0 {
		return workspacefs.HelperResponse{}, nil, errKubeFilesystemExecUnavailable
	}
	if op.ContainerName != runtime.AppWorkspaceContainerName {
		return workspacefs.HelperResponse{}, nil, &filesystemAPIError{
			StatusCode: http.StatusServiceUnavailable,
			Message:    filesystemIsolationUnavailableMessage,
		}
	}
	if !workspacefs.ValidMountRoot(op.Request.RootPath) {
		return workspacefs.HelperResponse{}, nil, &filesystemAPIError{
			StatusCode: http.StatusForbidden,
			Message:    "protected filesystem path",
		}
	}

	reqHeader, err := json.Marshal(op.Request)
	if err != nil {
		return workspacefs.HelperResponse{}, nil, err
	}
	reqHeader = append(reqHeader, '\n')

	command := []string{
		"sh",
		"-c",
		isolatedFilesystemBootstrap,
		"fugue-fs",
		strconv.Itoa(len(e.helper)),
		e.digest,
	}

	config, client, err := newKubeFilesystemExecRESTClient()
	if err != nil {
		return workspacefs.HelperResponse{}, nil, err
	}
	request := client.Post().
		Namespace(strings.TrimSpace(op.Namespace)).
		Resource("pods").
		Name(strings.TrimSpace(op.PodName)).
		SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: op.ContainerName,
			Command:   command,
			Stdin:     true,
			Stdout:    true,
			Stderr:    true,
			TTY:       false,
		}, clientgoscheme.ParameterCodec)

	executor, err := newKubeFilesystemExecExecutor(config, request.URL(), op.Mutation)
	if err != nil {
		return workspacefs.HelperResponse{}, nil, fmt.Errorf("create isolated filesystem exec stream for pod %s: %w", op.PodName, err)
	}

	return e.runHelperStream(ctx, op.PodName, op.Mutation, reqHeader, op.Data, func(streamCtx context.Context, stdin io.Reader, stdout, stderr io.Writer) error {
		return executor.StreamWithContext(streamCtx, remotecommand.StreamOptions{
			Stdin:  stdin,
			Stdout: stdout,
			Stderr: stderr,
			Tty:    false,
		})
	})
}

func (e *kubeIsolatedFilesystemExecutor) runHelperStream(
	ctx context.Context,
	podName string,
	mutation bool,
	reqHeader, data []byte,
	streamFn func(ctx context.Context, stdin io.Reader, stdout, stderr io.Writer) error,
) (workspacefs.HelperResponse, []byte, error) {
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	stdinReader, stdinWriter := io.Pipe()
	stdoutReader, stdoutWriter := io.Pipe()
	var stderr bytes.Buffer

	streamErrCh := make(chan error, 1)
	go func() {
		defer stdinReader.Close()
		defer stdoutWriter.Close()
		err := streamFn(streamCtx, stdinReader, stdoutWriter, &stderr)
		streamErrCh <- err
	}()

	// Only one FETCH is valid. READY separates the binary from the request
	// so head cannot over-read a mutation and no failed write is replayed.
	marker := make([]byte, len(filesystemHelperReadyMarker))
	_, err := io.ReadFull(stdoutReader, marker)
	fetch := err == nil && string(marker) == filesystemHelperFetchMarker
	if fetch {
		e.sent.Add(1)
		var n int
		n, err = stdinWriter.Write(e.helper)
		e.bytes.Add(uint64(n))
		if err == nil {
			_, err = io.ReadFull(stdoutReader, marker)
		}
	}
	if err != nil {
		_ = stdinWriter.Close()
		_ = stdoutReader.Close()
		cancel()
		streamErr := <-streamErrCh
		if streamErr != nil {
			err = streamErr
		}
		combined := strings.TrimSpace(stderr.String())
		if combined != "" {
			return workspacefs.HelperResponse{}, nil, fmt.Errorf("isolated filesystem helper bootstrap in pod %s failed: %s: %w", podName, combined, err)
		}
		return workspacefs.HelperResponse{}, nil, fmt.Errorf("isolated filesystem helper bootstrap in pod %s failed: %w", podName, err)
	}
	if string(marker) != filesystemHelperReadyMarker {
		_ = stdinWriter.Close()
		_ = stdoutReader.Close()
		cancel()
		<-streamErrCh
		return workspacefs.HelperResponse{}, nil, errors.New("filesystem helper emitted unexpected ready marker")
	}
	if !fetch {
		e.reused.Add(1)
	}

	// Phase 2: send typed request header + optional mutation payload, then close stdin.
	writeErrCh := make(chan error, 1)
	go func() {
		defer stdinWriter.Close()
		if _, err := stdinWriter.Write(reqHeader); err != nil {
			writeErrCh <- err
			return
		}
		if len(data) > 0 {
			if _, err := stdinWriter.Write(data); err != nil {
				writeErrCh <- err
				return
			}
		}
		writeErrCh <- nil
	}()

	responseBytes, readErr := io.ReadAll(io.LimitReader(stdoutReader, workspacefs.MaxReadBytes+2*1024*1024))
	_ = stdoutReader.Close()
	writeErr := <-writeErrCh
	streamErr := <-streamErrCh

	// Reconstruct full stdout with ready marker for unified parsing.
	fullOut := make([]byte, 0, len(marker)+len(responseBytes))
	fullOut = append(fullOut, marker...)
	fullOut = append(fullOut, responseBytes...)

	if streamErr != nil {
		var exit utilexec.ExitError
		if mutation && !errors.As(streamErr, &exit) {
			return workspacefs.HelperResponse{}, nil, filesystemOutcomeUnknown{cause: streamErr}
		}
		if resp, body, parseErr := parseIsolatedFilesystemOutput(fullOut); parseErr == nil {
			return resp, body, nil
		}
		combined := strings.TrimSpace(stderr.String())
		if combined == "" {
			return workspacefs.HelperResponse{}, nil, fmt.Errorf("isolated filesystem helper in pod %s failed: %w", podName, streamErr)
		}
		return workspacefs.HelperResponse{}, nil, fmt.Errorf("isolated filesystem helper in pod %s failed: %s: %w", podName, combined, streamErr)
	}
	if readErr != nil || writeErr != nil {
		combinedErr := errors.Join(writeErr, readErr)
		if mutation {
			return workspacefs.HelperResponse{}, nil, filesystemOutcomeUnknown{cause: combinedErr}
		}
		return workspacefs.HelperResponse{}, nil, combinedErr
	}

	resp, body, err := parseIsolatedFilesystemOutput(fullOut)
	if err != nil {
		if mutation {
			return workspacefs.HelperResponse{}, nil, filesystemOutcomeUnknown{cause: err}
		}
		return workspacefs.HelperResponse{}, nil, err
	}
	return resp, body, nil
}

func parseIsolatedFilesystemOutput(raw []byte) (workspacefs.HelperResponse, []byte, error) {
	if !bytes.HasPrefix(raw, []byte(filesystemHelperReadyMarker)) {
		return workspacefs.HelperResponse{}, nil, errors.New("filesystem helper did not emit ready marker")
	}
	payload := raw[len(filesystemHelperReadyMarker):]
	nl := bytes.IndexByte(payload, '\n')
	if nl < 0 {
		return workspacefs.HelperResponse{}, nil, errors.New("filesystem helper response missing header newline")
	}
	var resp workspacefs.HelperResponse
	dec := json.NewDecoder(bytes.NewReader(payload[:nl]))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&resp); err != nil {
		return workspacefs.HelperResponse{}, nil, fmt.Errorf("decode filesystem helper response: %w", err)
	}
	if err := dec.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return workspacefs.HelperResponse{}, nil, errors.New("unexpected trailing data in filesystem helper response header")
	}
	body := append([]byte(nil), payload[nl+1:]...)
	if resp.OK && resp.ContentLen > 0 && int64(len(body)) != resp.ContentLen {
		return workspacefs.HelperResponse{}, nil, fmt.Errorf("filesystem helper content length mismatch: got %d want %d", len(body), resp.ContentLen)
	}
	return resp, body, nil
}

type isolatedFilesystemTarget struct {
	namespace     string
	component     string
	podName       string
	podUID        string
	containerName string
	rootPath      string
	rootIsFile    bool
	requestPath   string
	relativePath  string
}

func (s *Server) resolveIsolatedFilesystemTarget(
	ctx context.Context,
	app model.App,
	component,
	requestedPod,
	rawPath string,
	allowRoot bool,
) (isolatedFilesystemTarget, error) {
	if component != "app" {
		return isolatedFilesystemTarget{}, &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "component must be app"}
	}

	requestPath, rootPath, rootIsFile, err := resolveIsolatedBusinessPath(app, rawPath, allowRoot)
	if err != nil {
		return isolatedFilesystemTarget{}, err
	}
	if filesystemProtectedPath(app, requestPath, true) || filesystemProtectedPath(app, rootPath, true) {
		return isolatedFilesystemTarget{}, &filesystemAPIError{StatusCode: http.StatusForbidden, Message: "protected filesystem path"}
	}

	runtimeObj, err := s.store.GetRuntime(app.Spec.RuntimeID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return isolatedFilesystemTarget{}, &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "app runtime is not available"}
		}
		return isolatedFilesystemTarget{}, err
	}
	if !model.RuntimeSupportsPersistentWorkspace(runtimeObj.Type) {
		return isolatedFilesystemTarget{}, &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "persistent storage requires a managed-shared or managed-owned runtime"}
	}

	listerFactory := s.newFilesystemPodLister
	if listerFactory == nil {
		listerFactory = func(namespace string) (filesystemPodLister, error) {
			return newKubeLogsClient(namespace)
		}
	}

	namespace := runtime.NamespaceForTenant(app.TenantID)
	lister, err := listerFactory(namespace)
	if err != nil {
		return isolatedFilesystemTarget{}, &filesystemAPIError{StatusCode: http.StatusServiceUnavailable, Message: "filesystem access is not available", Err: err}
	}

	selector, _, err := runtimeLogTarget(app, "app")
	if err != nil {
		return isolatedFilesystemTarget{}, &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: err.Error()}
	}

	pods, err := lister.listPodsBySelector(ctx, namespace, selector)
	if err != nil {
		return isolatedFilesystemTarget{}, &filesystemAPIError{StatusCode: http.StatusInternalServerError, Message: "list app pods", Err: err}
	}
	sortPodsByCreation(pods)
	pods = filterPodsByName(pods, requestedPod)
	if len(pods) == 0 {
		if strings.TrimSpace(requestedPod) != "" {
			return isolatedFilesystemTarget{}, &filesystemAPIError{StatusCode: http.StatusNotFound, Message: "no matching pods found"}
		}
		if app.Spec.Replicas <= 0 || app.Status.CurrentReplicas <= 0 {
			return isolatedFilesystemTarget{}, &filesystemAPIError{StatusCode: http.StatusConflict, Message: "app has no running pod for filesystem access"}
		}
		return isolatedFilesystemTarget{}, &filesystemAPIError{StatusCode: http.StatusNotFound, Message: "no running app pods found"}
	}

	pod, podIssue := chooseFilesystemPod(pods, runtime.AppWorkspaceContainerName)
	if pod.Metadata.Name == "" {
		if podIssue != "" {
			return isolatedFilesystemTarget{}, &filesystemAPIError{StatusCode: http.StatusConflict, Message: podIssue}
		}
		return isolatedFilesystemTarget{}, &filesystemAPIError{StatusCode: http.StatusNotFound, Message: "no running app pods found"}
	}

	rel := "."
	if requestPath != rootPath {
		rel = strings.TrimPrefix(strings.TrimPrefix(requestPath, rootPath), "/")
	}
	if !workspacefs.BusinessRelativePath(rel, filesystemReservedTopDirs()) {
		return isolatedFilesystemTarget{}, &filesystemAPIError{StatusCode: http.StatusForbidden, Message: "protected filesystem path"}
	}

	return isolatedFilesystemTarget{
		namespace:     namespace,
		component:     component,
		podName:       pod.Metadata.Name,
		podUID:        pod.Metadata.UID,
		containerName: runtime.AppWorkspaceContainerName,
		rootPath:      rootPath,
		rootIsFile:    rootIsFile,
		requestPath:   requestPath,
		relativePath:  rel,
	}, nil
}

func resolveIsolatedBusinessPath(app model.App, rawPath string, allowRoot bool) (requestPath, rootPath string, rootIsFile bool, err error) {
	if spec := app.Spec.PersistentStorage; spec != nil {
		if model.AppPersistentStorageSpecUsesDirectSharedProjectDirectoryMount(spec) {
			return "", "", false, &filesystemAPIError{
				StatusCode: http.StatusServiceUnavailable,
				Message:    filesystemIsolationUnavailableMessage,
			}
		}
		mounts, normErr := normalizePersistentFilesystemMounts(spec)
		if normErr != nil {
			return "", "", false, &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "app persistent_storage is invalid", Err: normErr}
		}
		visibleMounts := make([]model.AppPersistentStorageMount, 0, len(mounts))
		for _, m := range mounts {
			if !m.Secret && !filesystemProtectedPath(app, m.Path, true) {
				visibleMounts = append(visibleMounts, m)
			}
		}
		if len(visibleMounts) == 0 {
			return "", "", false, &filesystemAPIError{
				StatusCode: http.StatusServiceUnavailable,
				Message:    "app has no non-secret persistent business storage mount available for isolated filesystem access",
			}
		}
		if strings.TrimSpace(rawPath) == "" {
			if !allowRoot {
				return "", "", false, &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "path must be absolute"}
			}
			if len(visibleMounts) == 1 && strings.EqualFold(visibleMounts[0].Kind, model.AppPersistentStorageMountKindDirectory) {
				return visibleMounts[0].Path, visibleMounts[0].Path, false, nil
			}
			// When multiple mounts or file-only mounts exist, return a synthetic
			// virtual root listing of all non-secret business storage mounts.
			return "/", "/", false, nil
		}
		cleaned, cleanErr := model.NormalizeAbsolutePath(rawPath)
		if cleanErr != nil {
			return "", "", false, &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "path must be absolute"}
		}
		if cleaned == "/" && allowRoot {
			if len(visibleMounts) == 1 && strings.EqualFold(visibleMounts[0].Kind, model.AppPersistentStorageMountKindDirectory) {
				return visibleMounts[0].Path, visibleMounts[0].Path, false, nil
			}
			return "/", "/", false, nil
		}
		selected, found := findPersistentFilesystemMount(mounts, cleaned)
		if !found {
			return "", "", false, &filesystemAPIError{
				StatusCode: http.StatusForbidden,
				Message:    "path is outside the app's persistent business storage mounts",
			}
		}
		if selected.Secret {
			return "", "", false, &filesystemAPIError{StatusCode: http.StatusForbidden, Message: "protected filesystem path"}
		}
		isFile := strings.EqualFold(selected.Kind, model.AppPersistentStorageMountKindFile)
		normalized, normPathErr := normalizeFilesystemPath(selected.Path, cleaned, allowRoot, "", isFile, false)
		if normPathErr != nil {
			return "", "", false, &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: normPathErr.Error()}
		}
		return normalized, selected.Path, isFile, nil
	}

	if spec := app.Spec.Workspace; spec != nil {
		wsRoot, wsErr := model.NormalizeAppWorkspaceMountPath(spec.MountPath)
		if wsErr != nil {
			return "", "", false, &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "app workspace mount_path is invalid", Err: wsErr}
		}
		if strings.TrimSpace(rawPath) != "" {
			cleaned, cleanErr := model.NormalizeAbsolutePath(rawPath)
			if cleanErr != nil {
				return "", "", false, &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "path must be absolute"}
			}
			if !isPathWithinFilesystemRoot(wsRoot, cleaned) {
				return "", "", false, &filesystemAPIError{
					StatusCode: http.StatusForbidden,
					Message:    "path is outside the app's persistent business storage mounts",
				}
			}
		}
		reservedRoot := model.AppWorkspaceInternalPath(wsRoot)
		normalized, normPathErr := normalizeFilesystemPath(wsRoot, rawPath, allowRoot, reservedRoot, false, true)
		if normPathErr != nil {
			return "", "", false, &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: normPathErr.Error()}
		}
		return normalized, wsRoot, false, nil
	}

	return "", "", false, &filesystemAPIError{
		StatusCode: http.StatusServiceUnavailable,
		Message:    "app has no isolated persistent business storage; container rootfs access is disabled",
	}
}

func filesystemReservedTopDirs() []string {
	return []string{
		model.AppWorkspaceInternalDirName,
		model.AppPersistentStorageInternalDirName,
	}
}

func (s *Server) executeIsolatedFilesystemRead(ctx context.Context, target isolatedFilesystemTarget, req workspacefs.HelperRequest) (workspacefs.HelperResponse, []byte, error) {
	if s.isolatedFilesystem == nil {
		return workspacefs.HelperResponse{}, nil, &filesystemAPIError{
			StatusCode: http.StatusServiceUnavailable,
			Message:    filesystemIsolationUnavailableMessage,
		}
	}
	cmdCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	op := isolatedFilesystemOperation{
		Namespace:     target.namespace,
		PodName:       target.podName,
		PodUID:        target.podUID,
		ContainerName: target.containerName,
		Request:       req,
		Mutation:      false,
	}

	var lastErr error
	for attempt := 0; attempt < filesystemExecMaxAttempts; attempt++ {
		resp, body, err := s.isolatedFilesystem.ExecuteIsolatedFilesystem(cmdCtx, op)
		if err == nil {
			if !resp.OK {
				return workspacefs.HelperResponse{}, nil, mapIsolatedFilesystemHelperError(resp, false)
			}
			return resp, body, nil
		}
		lastErr = err
		if !isTransientFilesystemExecError(err) || attempt == filesystemExecMaxAttempts-1 {
			return workspacefs.HelperResponse{}, nil, mapFilesystemExecError(err)
		}
		retryDelay := time.Duration(attempt+1) * 250 * time.Millisecond
		timer := time.NewTimer(retryDelay)
		select {
		case <-cmdCtx.Done():
			timer.Stop()
			return workspacefs.HelperResponse{}, nil, mapFilesystemExecError(lastErr)
		case <-timer.C:
		}
	}
	return workspacefs.HelperResponse{}, nil, mapFilesystemExecError(lastErr)
}

func (s *Server) executeIsolatedFilesystemMutation(ctx context.Context, target isolatedFilesystemTarget, req workspacefs.HelperRequest, data []byte) (workspacefs.HelperResponse, error) {
	if s.isolatedFilesystem == nil {
		return workspacefs.HelperResponse{}, &filesystemAPIError{
			StatusCode: http.StatusServiceUnavailable,
			Message:    filesystemIsolationUnavailableMessage,
		}
	}
	cmdCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := cmdCtx.Err(); err != nil {
		return workspacefs.HelperResponse{}, filesystemUnknownMutationError(err)
	}
	op := isolatedFilesystemOperation{
		Namespace:     target.namespace,
		PodName:       target.podName,
		PodUID:        target.podUID,
		ContainerName: target.containerName,
		Request:       req,
		Data:          data,
		Mutation:      true,
	}
	resp, _, err := s.isolatedFilesystem.ExecuteIsolatedFilesystem(cmdCtx, op)
	if err != nil {
		return workspacefs.HelperResponse{}, filesystemUnknownMutationError(err)
	}
	if !resp.OK {
		return workspacefs.HelperResponse{}, mapIsolatedFilesystemHelperError(resp, true)
	}
	return resp, nil
}

func mapIsolatedFilesystemHelperError(resp workspacefs.HelperResponse, mutation bool) error {
	switch resp.ErrorCode {
	case workspacefs.ErrorCodeProtected:
		return &filesystemAPIError{StatusCode: http.StatusForbidden, Message: "protected filesystem path"}
	case workspacefs.ErrorCodeNotFound:
		return &filesystemAPIError{StatusCode: http.StatusNotFound, Message: "path not found"}
	case workspacefs.ErrorCodeNotDirectory:
		return &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "path must reference a directory"}
	case workspacefs.ErrorCodeIsDirectory:
		return &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "path must reference a file"}
	case workspacefs.ErrorCodeParentMissing:
		return &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "parent directory does not exist"}
	case workspacefs.ErrorCodeInvalidInput:
		msg := strings.TrimSpace(resp.Error)
		if msg == "" {
			msg = "invalid filesystem request"
		}
		return &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: msg}
	case workspacefs.ErrorCodeConflict:
		msg := strings.TrimSpace(resp.Error)
		if msg == "" {
			msg = "filesystem path conflict"
		}
		return &filesystemAPIError{StatusCode: http.StatusConflict, Message: msg}
	default:
		if mutation {
			return filesystemUnknownMutationError(errors.New(resp.Error))
		}
		return &filesystemAPIError{StatusCode: http.StatusInternalServerError, Message: "filesystem operation failed"}
	}
}

// useIsolatedFilesystem selects the fugue-workspace openat2 executor.
// Workload identities always require the isolated business-storage executor and
// never fall back to main-container exec. Non-workload principals (tenant
// owners and platform admins) use the isolated executor when configured and the
// requested path resolves inside non-secret persistent business storage mounts;
// stateless apps and explicit container rootfs paths outside persistent mounts
// fall through to the main-container path with protected-path and link guards.
func (s *Server) useIsolatedFilesystem(principal model.Principal, app model.App, rawPath string, allowRoot bool) bool {
	if principal.ActorType == model.ActorTypeWorkload {
		return true
	}
	if s.isolatedFilesystem == nil {
		return false
	}
	_, _, _, err := resolveIsolatedBusinessPath(app, rawPath, allowRoot)
	return err == nil
}

func (s *Server) serveIsolatedFilesystemTree(w http.ResponseWriter, r *http.Request, audit *filesystemAudit, app model.App) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.verifyActiveWorkloadFilesystemIdentity(w, r, audit.principal, app) {
		return
	}
	component, err := parseFilesystemComponent(r.URL.Query().Get("component"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	depth, err := parseFilesystemDepth(r.URL.Query().Get("depth"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	target, err := s.resolveIsolatedFilesystemTarget(r.Context(), app, component, r.URL.Query().Get("pod"), r.URL.Query().Get("path"), true)
	if err != nil {
		writeFilesystemError(w, err)
		return
	}
	audit.setTarget(target.requestPath)
	if target.rootPath == "/" && app.Spec.PersistentStorage != nil {
		mounts, normErr := normalizePersistentFilesystemMounts(app.Spec.PersistentStorage)
		if normErr != nil {
			httpx.WriteError(w, http.StatusBadRequest, "app persistent_storage is invalid")
			return
		}
		entries := make([]appFilesystemEntry, 0, len(mounts))
		for _, m := range mounts {
			if m.Secret || filesystemProtectedPath(app, m.Path, true) {
				continue
			}
			kind := "dir"
			if strings.EqualFold(m.Kind, model.AppPersistentStorageMountKindFile) {
				kind = "file"
			}
			entries = append(entries, appFilesystemEntry{
				Name:        strings.TrimPrefix(m.Path, "/"),
				Path:        m.Path,
				Kind:        kind,
				Mode:        m.Mode,
				HasChildren: kind == "dir",
			})
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]any{
			"component":      component,
			"pod":            target.podName,
			"path":           "/",
			"depth":          depth,
			"workspace_root": "/",
			"entries":        entries,
		})
		return
	}

	resp, _, err := s.executeIsolatedFilesystemRead(r.Context(), target, workspacefs.HelperRequest{
		Operation:    workspacefs.OpTree,
		RootPath:     target.rootPath,
		RootIsFile:   target.rootIsFile,
		RelativePath: target.relativePath,
		Reserved:     filesystemReservedTopDirs(),
	})
	if err != nil {
		writeFilesystemError(w, err)
		return
	}

	visible := make([]appFilesystemEntry, 0, len(resp.Entries))
	for _, entry := range resp.Entries {
		if entry.Name == "" || entry.Name == "." || entry.Name == ".." || strings.ContainsAny(entry.Name, "/\\\x00") {
			continue
		}
		entryPath := path.Join(target.requestPath, entry.Name)
		if entry.Kind != "file" && entry.Kind != "dir" {
			continue
		}
		if filesystemProtectedPath(app, entryPath, true) {
			continue
		}
		visible = append(visible, appFilesystemEntry{
			Name:        entry.Name,
			Path:        entryPath,
			Kind:        entry.Kind,
			Size:        entry.Size,
			Mode:        int32(entry.Mode & 0o777),
			ModifiedAt:  entry.ModifiedAt.UTC(),
			HasChildren: entry.Kind == "dir",
		})
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"component":      component,
		"pod":            target.podName,
		"path":           target.requestPath,
		"depth":          depth,
		"workspace_root": target.rootPath,
		"entries":        visible,
	})
}

func (s *Server) serveIsolatedFilesystemFileRead(w http.ResponseWriter, r *http.Request, audit *filesystemAudit, app model.App) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.verifyActiveWorkloadFilesystemIdentity(w, r, audit.principal, app) {
		return
	}
	component, err := parseFilesystemComponent(r.URL.Query().Get("component"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	maxBytes, err := parseFilesystemReadMaxBytes(r.URL.Query().Get("max_bytes"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	target, err := s.resolveIsolatedFilesystemTarget(r.Context(), app, component, r.URL.Query().Get("pod"), r.URL.Query().Get("path"), false)
	if err != nil {
		writeFilesystemError(w, err)
		return
	}
	audit.setTarget(target.requestPath)

	resp, contentBytes, err := s.executeIsolatedFilesystemRead(r.Context(), target, workspacefs.HelperRequest{
		Operation:    workspacefs.OpRead,
		RootPath:     target.rootPath,
		RootIsFile:   target.rootIsFile,
		RelativePath: target.relativePath,
		Reserved:     filesystemReservedTopDirs(),
		MaxBytes:     int64(maxBytes),
	})
	if err != nil {
		writeFilesystemError(w, err)
		return
	}

	encoding, content := encodeFilesystemContent(contentBytes)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"component":      component,
		"pod":            target.podName,
		"path":           target.requestPath,
		"workspace_root": target.rootPath,
		"content":        content,
		"encoding":       encoding,
		"size":           resp.Size,
		"mode":           int32(resp.Mode & 0o777),
		"modified_at":    resp.ModifiedAt.UTC(),
		"truncated":      resp.Truncated || resp.Size > int64(maxBytes),
	})
}

func (s *Server) serveIsolatedFilesystemFileWrite(w http.ResponseWriter, r *http.Request, audit *filesystemAudit, app model.App, component string, req putAppFilesystemFileRequest) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.verifyActiveWorkloadFilesystemIdentity(w, r, audit.principal, app) {
		return
	}
	if req.Mode < 0 || req.Mode > 0o777 {
		httpx.WriteError(w, http.StatusBadRequest, "mode must be between 0 and 0777")
		return
	}
	contentBytes, err := decodeFilesystemContent(req.Content, req.Encoding)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if int64(len(contentBytes)) > workspacefs.MaxWriteBytes {
		httpx.WriteError(w, http.StatusBadRequest, fmt.Sprintf("file content exceeds maximum size of %d bytes", workspacefs.MaxWriteBytes))
		return
	}
	target, err := s.resolveIsolatedFilesystemTarget(r.Context(), app, component, r.URL.Query().Get("pod"), req.Path, false)
	if err != nil {
		writeFilesystemError(w, err)
		return
	}
	audit.setTarget(target.requestPath)
	if !audit.beginMutation() {
		return
	}

	resp, err := s.executeIsolatedFilesystemMutation(r.Context(), target, workspacefs.HelperRequest{
		Operation:    workspacefs.OpWrite,
		RootPath:     target.rootPath,
		RootIsFile:   target.rootIsFile,
		RelativePath: target.relativePath,
		Reserved:     filesystemReservedTopDirs(),
		Mode:         uint32(req.Mode),
		MkdirParents: req.MkdirParents,
		DataLength:   int64(len(contentBytes)),
	}, contentBytes)
	if err != nil {
		if !isUnknownFilesystemOutcome(err) {
			audit.outcomeKnown = true
		}
		writeFilesystemError(w, err)
		return
	}

	audit.outcomeKnown = true
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"component":      component,
		"pod":            target.podName,
		"path":           target.requestPath,
		"workspace_root": target.rootPath,
		"size":           resp.Size,
		"mode":           int32(resp.Mode & 0o777),
		"modified_at":    resp.ModifiedAt.UTC(),
	})
}

func (s *Server) serveIsolatedFilesystemMkdir(w http.ResponseWriter, r *http.Request, audit *filesystemAudit, app model.App, component string, req createAppFilesystemDirectoryRequest) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.verifyActiveWorkloadFilesystemIdentity(w, r, audit.principal, app) {
		return
	}
	if req.Mode < 0 || req.Mode > 0o777 {
		httpx.WriteError(w, http.StatusBadRequest, "mode must be between 0 and 0777")
		return
	}
	target, err := s.resolveIsolatedFilesystemTarget(r.Context(), app, component, r.URL.Query().Get("pod"), req.Path, false)
	if err != nil {
		writeFilesystemError(w, err)
		return
	}
	audit.setTarget(target.requestPath)
	if !audit.beginMutation() {
		return
	}

	resp, err := s.executeIsolatedFilesystemMutation(r.Context(), target, workspacefs.HelperRequest{
		Operation:    workspacefs.OpMkdir,
		RootPath:     target.rootPath,
		RootIsFile:   target.rootIsFile,
		RelativePath: target.relativePath,
		Reserved:     filesystemReservedTopDirs(),
		Mode:         uint32(req.Mode),
		MkdirParents: req.Parents,
	}, nil)
	if err != nil {
		if !isUnknownFilesystemOutcome(err) {
			audit.outcomeKnown = true
		}
		writeFilesystemError(w, err)
		return
	}

	audit.outcomeKnown = true
	httpx.WriteJSON(w, http.StatusCreated, map[string]any{
		"component":      component,
		"pod":            target.podName,
		"path":           target.requestPath,
		"workspace_root": target.rootPath,
		"kind":           "dir",
		"size":           resp.Size,
		"mode":           int32(resp.Mode & 0o777),
		"modified_at":    resp.ModifiedAt.UTC(),
	})
}

func (s *Server) serveIsolatedFilesystemDelete(w http.ResponseWriter, r *http.Request, audit *filesystemAudit, app model.App) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.verifyActiveWorkloadFilesystemIdentity(w, r, audit.principal, app) {
		return
	}
	component, err := parseFilesystemComponent(r.URL.Query().Get("component"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	recursive, err := parseBoolQuery(r.URL.Query().Get("recursive"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	target, err := s.resolveIsolatedFilesystemTarget(r.Context(), app, component, r.URL.Query().Get("pod"), r.URL.Query().Get("path"), false)
	if err != nil {
		writeFilesystemError(w, err)
		return
	}
	audit.setTarget(target.requestPath)
	if !audit.beginMutation() {
		return
	}

	_, err = s.executeIsolatedFilesystemMutation(r.Context(), target, workspacefs.HelperRequest{
		Operation:    workspacefs.OpDelete,
		RootPath:     target.rootPath,
		RootIsFile:   target.rootIsFile,
		RelativePath: target.relativePath,
		Reserved:     filesystemReservedTopDirs(),
		Recursive:    recursive,
	}, nil)
	if err != nil {
		if !isUnknownFilesystemOutcome(err) {
			audit.outcomeKnown = true
		}
		writeFilesystemError(w, err)
		return
	}

	audit.outcomeKnown = true
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"component":      component,
		"pod":            target.podName,
		"path":           target.requestPath,
		"workspace_root": target.rootPath,
		"deleted":        true,
	})
}

func (s *Server) verifyActiveWorkloadFilesystemIdentity(w http.ResponseWriter, r *http.Request, p model.Principal, app model.App) bool {
	if p.ActorType != model.ActorTypeWorkload {
		return true
	}
	current, err := s.store.ReadWorkloadIdentity(r.Context(), p.AppID)
	if err != nil || current.AppID != p.AppID || current.TenantID != p.TenantID || current.ProjectID != p.ProjectID ||
		current.Generation != p.WorkloadGeneration || current.Mode != p.WorkloadMode {
		httpx.WriteError(w, http.StatusForbidden, "workload identity is no longer active")
		return false
	}
	if app.ID == p.AppID {
		return true
	}
	allowed, err := s.store.WorkloadControlsChild(r.Context(), p, app.ID)
	if err != nil || !allowed {
		httpx.WriteError(w, http.StatusForbidden, "workload identity cannot access this application's files")
		return false
	}
	return true
}

func isUnknownFilesystemOutcome(err error) bool {
	var apiErr *filesystemAPIError
	var unknown filesystemOutcomeUnknown
	return errors.As(err, &apiErr) && errors.As(apiErr.Err, &unknown)
}
