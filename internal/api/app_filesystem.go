package api

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/httpstream"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/transport/spdy"
	utilexec "k8s.io/client-go/util/exec"
)

const (
	defaultFilesystemReadMaxBytes = 256 * 1024
	filesystemExecMaxAttempts     = 3

	filesystemMarkerNotFound      = "__FUGUE_NOT_FOUND__"
	filesystemMarkerNotDirectory  = "__FUGUE_NOT_DIRECTORY__"
	filesystemMarkerIsDirectory   = "__FUGUE_IS_DIRECTORY__"
	filesystemMarkerParentMissing = "__FUGUE_PARENT_MISSING__"
	filesystemMarkerProtected     = "__FUGUE_PATH_PROTECTED__"
)

type filesystemPodLister interface {
	listPodsBySelector(ctx context.Context, namespace, selector string) ([]kubePodInfo, error)
}

type filesystemPodExecRunner interface {
	Run(ctx context.Context, namespace, podName, containerName string, stdin []byte, command ...string) ([]byte, error)
}

// isolatedFilesystemPodExecRunner is an explicit capability required by the
// app filesystem API. The generic Kubernetes exec runner is intentionally not
// considered safe because it runs commands in a workload container.
type isolatedFilesystemPodExecRunner interface {
	filesystemPodExecRunner
	IsolatedFilesystemAccessAvailable() bool
}

type kubeFilesystemExecRunner struct{}

type filesystemMutationContextKey struct{}

type filesystemOutcomeUnknown struct{ cause error }

func (e filesystemOutcomeUnknown) Error() string { return e.cause.Error() }
func (e filesystemOutcomeUnknown) Unwrap() error { return e.cause }

type filesystemAPIError struct {
	StatusCode int
	Message    string
	Err        error
}

type appFilesystemTarget struct {
	namespace     string
	component     string
	podName       string
	containerName string
	rootPath      string
}

type appFilesystemEntry struct {
	Name        string    `json:"name"`
	Path        string    `json:"path"`
	Kind        string    `json:"kind"`
	Size        int64     `json:"size"`
	Mode        int32     `json:"mode,omitempty"`
	ModifiedAt  time.Time `json:"modified_at"`
	HasChildren bool      `json:"has_children"`
}

var errKubeFilesystemExecUnavailable = errors.New("kubernetes filesystem exec is unavailable")

const filesystemIsolationUnavailableMessage = "app filesystem access is disabled until an isolated, link-safe executor is available"

type putAppFilesystemFileRequest struct {
	Path         string `json:"path"`
	Content      string `json:"content"`
	Encoding     string `json:"encoding"`
	Mode         int32  `json:"mode"`
	MkdirParents bool   `json:"mkdir_parents"`
}

type createAppFilesystemDirectoryRequest struct {
	Path    string `json:"path"`
	Mode    int32  `json:"mode"`
	Parents bool   `json:"parents"`
}

func (s *Server) filesystemAccessAvailable(principal model.Principal) bool {
	if s.isolatedFilesystem != nil {
		return true
	}
	if principal.ActorType == model.ActorTypeWorkload {
		return false
	}
	runner, ok := s.filesystemExecRunner.(isolatedFilesystemPodExecRunner)
	return ok && runner.IsolatedFilesystemAccessAvailable()
}

func (s *Server) rejectUnisolatedFilesystemAccess(w http.ResponseWriter, principal model.Principal) bool {
	if s.filesystemAccessAvailable(principal) {
		return false
	}
	httpx.WriteError(w, http.StatusServiceUnavailable, filesystemIsolationUnavailableMessage)
	return true
}

func (e *filesystemAPIError) Error() string {
	if e == nil {
		return ""
	}
	if e.Err != nil {
		return e.Message + ": " + e.Err.Error()
	}
	return e.Message
}

func (r kubeFilesystemExecRunner) Run(ctx context.Context, namespace, podName, containerName string, stdin []byte, command ...string) ([]byte, error) {
	config, client, err := newKubeFilesystemExecRESTClient()
	if err != nil {
		return nil, err
	}
	useStdin := stdin != nil

	request := client.Post().
		Namespace(strings.TrimSpace(namespace)).
		Resource("pods").
		Name(strings.TrimSpace(podName)).
		SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: strings.TrimSpace(containerName),
			Command:   append([]string(nil), command...),
			Stdin:     useStdin,
			Stdout:    true,
			Stderr:    true,
			TTY:       false,
		}, clientgoscheme.ParameterCodec)

	mutation, _ := ctx.Value(filesystemMutationContextKey{}).(bool)
	executor, err := newKubeFilesystemExecExecutor(config, request.URL(), mutation)
	if err != nil {
		return nil, fmt.Errorf("create kubernetes exec stream for pod %s container %s: %w", podName, containerName, err)
	}

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	streamOptions := remotecommand.StreamOptions{
		Stdout: &stdout,
		Stderr: &stderr,
		Tty:    false,
	}
	if useStdin {
		streamOptions.Stdin = bytes.NewReader(stdin)
	}

	if err := executor.StreamWithContext(ctx, streamOptions); err != nil {
		var exit utilexec.ExitError
		if mutation && !errors.As(err, &exit) {
			// A transport error is not an acknowledgement from the remote process.
			// Do not infer success or a retryable rejection from partial stdout.
			return nil, filesystemOutcomeUnknown{cause: err}
		}
		parts := make([]string, 0, 2)
		if text := strings.TrimSpace(stdout.String()); text != "" {
			parts = append(parts, text)
		}
		if text := strings.TrimSpace(stderr.String()); text != "" {
			parts = append(parts, text)
		}
		combined := strings.TrimSpace(strings.Join(parts, "\n"))
		if combined == "" {
			return nil, fmt.Errorf("kubernetes exec pod %s container %s failed: %w", podName, containerName, err)
		}
		return nil, fmt.Errorf("kubernetes exec pod %s container %s failed: %s: %w", podName, containerName, combined, err)
	}

	return append([]byte(nil), stdout.Bytes()...), nil
}

func newKubeFilesystemExecExecutor(config *rest.Config, requestURL *url.URL, mutation bool) (remotecommand.Executor, error) {
	if mutation {
		// A mutating command is sent by one transport only. Never switch
		// transport or follow a redirect after a potentially accepted request.
		transport, upgrader, err := spdy.RoundTripperFor(config)
		if err != nil {
			return nil, err
		}
		return remotecommand.NewSPDYExecutorRejectRedirects(transport, upgrader, http.MethodPost, requestURL)
	}
	websocketExecutor, err := remotecommand.NewWebSocketExecutor(config, http.MethodPost, requestURL.String())
	if err != nil {
		return nil, fmt.Errorf("create websocket executor: %w", err)
	}

	spdyExecutor, err := remotecommand.NewSPDYExecutor(config, http.MethodPost, requestURL)
	if err != nil {
		return nil, fmt.Errorf("create spdy executor: %w", err)
	}

	return remotecommand.NewFallbackExecutor(websocketExecutor, spdyExecutor, func(err error) bool {
		return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
	})
}

func newKubeFilesystemExecRESTClient() (*rest.Config, rest.Interface, error) {
	baseConfig, err := rest.InClusterConfig()
	if err != nil {
		return nil, nil, fmt.Errorf("%w: load in-cluster kubernetes config: %w", errKubeFilesystemExecUnavailable, err)
	}

	clientConfig := rest.CopyConfig(baseConfig)
	clientConfig.APIPath = "/api"
	groupVersion := corev1.SchemeGroupVersion
	clientConfig.GroupVersion = &groupVersion
	clientConfig.NegotiatedSerializer = clientgoscheme.Codecs.WithoutConversion()
	clientConfig.UserAgent = "fugue-api-filesystem-exec"

	client, err := rest.RESTClientFor(clientConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: create kubernetes exec client: %w", errKubeFilesystemExecUnavailable, err)
	}
	return baseConfig, client, nil
}

func (s *Server) handleGetAppFilesystemTree(w http.ResponseWriter, r *http.Request) {
	audit := s.newFilesystemAudit(w, r, "app.filesystem.tree.read")
	w = audit
	principal := audit.principal
	app, allowed := s.loadAuthorizedAppMetadata(w, r, principal)
	if !allowed {
		return
	}
	audit.authorized(app)
	w.Header().Set("Cache-Control", "no-store")
	if s.useIsolatedFilesystem(principal, app, r.URL.Query().Get("path"), true) {
		if s.isolatedFilesystem == nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, filesystemIsolationUnavailableMessage)
			return
		}
		s.serveIsolatedFilesystemTree(w, r, audit, app)
		return
	}
	if s.rejectUnisolatedFilesystemAccess(w, principal) {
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

	target, requestPath, err := s.resolveAppFilesystemTarget(
		r.Context(),
		app,
		component,
		r.URL.Query().Get("pod"),
		r.URL.Query().Get("path"),
		true,
	)
	if err != nil {
		writeFilesystemError(w, err)
		return
	}

	audit.setTarget(requestPath)
	out, err := s.runAppFilesystemCommand(r.Context(), target, nil, filesystemTreeCommand(requestPath)...)
	if err != nil {
		writeFilesystemError(w, err)
		return
	}

	entries, err := parseFilesystemTreeEntries(out)
	if err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	visible := entries[:0]
	for _, entry := range entries {
		if !filesystemProtectedPath(app, entry.Path, true) && entry.Kind != "symlink" {
			visible = append(visible, entry)
		}
	}

	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"component":      component,
		"pod":            target.podName,
		"path":           requestPath,
		"depth":          depth,
		"workspace_root": target.rootPath,
		"entries":        visible,
	})
}

func (s *Server) handleGetAppFilesystemFile(w http.ResponseWriter, r *http.Request) {
	audit := s.newFilesystemAudit(w, r, "app.filesystem.file.read")
	w = audit
	principal := audit.principal
	app, allowed := s.loadAuthorizedAppMetadata(w, r, principal)
	if !allowed {
		return
	}
	audit.authorized(app)
	w.Header().Set("Cache-Control", "no-store")
	if s.useIsolatedFilesystem(principal, app, r.URL.Query().Get("path"), false) {
		if s.isolatedFilesystem == nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, filesystemIsolationUnavailableMessage)
			return
		}
		s.serveIsolatedFilesystemFileRead(w, r, audit, app)
		return
	}
	if s.rejectUnisolatedFilesystemAccess(w, principal) {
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

	target, requestPath, err := s.resolveAppFilesystemTarget(
		r.Context(),
		app,
		component,
		r.URL.Query().Get("pod"),
		r.URL.Query().Get("path"),
		false,
	)
	if err != nil {
		writeFilesystemError(w, err)
		return
	}

	audit.setTarget(requestPath)
	out, err := s.runAppFilesystemCommand(r.Context(), target, nil, filesystemReadFileCommand(requestPath, maxBytes)...)
	if err != nil {
		writeFilesystemError(w, err)
		return
	}

	size, mode, modifiedAt, contentBytes, err := parseFilesystemReadFileOutput(out)
	if err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	encoding, content := encodeFilesystemContent(contentBytes)

	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"component":      component,
		"pod":            target.podName,
		"path":           requestPath,
		"workspace_root": target.rootPath,
		"content":        content,
		"encoding":       encoding,
		"size":           size,
		"mode":           mode,
		"modified_at":    modifiedAt,
		"truncated":      size > int64(maxBytes),
	})
}

func (s *Server) handlePutAppFilesystemFile(w http.ResponseWriter, r *http.Request) {
	audit := s.newFilesystemAudit(w, r, "app.filesystem.file.write")
	w = audit
	principal := audit.principal
	if !principal.IsPlatformAdmin() && !principal.HasScope("app.write") && !principal.HasScope("app.deploy") {
		httpx.WriteError(w, http.StatusForbidden, "missing app.write or app.deploy scope")
		return
	}
	app, allowed := s.loadAuthorizedAppMetadata(w, r, principal)
	if !allowed {
		return
	}
	audit.authorized(app)
	w.Header().Set("Cache-Control", "no-store")
	if s.rejectUnisolatedFilesystemAccess(w, principal) {
		return
	}

	component, err := parseFilesystemComponent(r.URL.Query().Get("component"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	var req putAppFilesystemFileRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if s.useIsolatedFilesystem(principal, app, req.Path, false) {
		s.serveIsolatedFilesystemFileWrite(w, r, audit, app, component, req)
		return
	}

	target, requestPath, err := s.resolveAppFilesystemTarget(
		r.Context(),
		app,
		component,
		r.URL.Query().Get("pod"),
		req.Path,
		false,
	)
	if err != nil {
		writeFilesystemError(w, err)
		return
	}
	contentBytes, err := decodeFilesystemContent(req.Content, req.Encoding)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	audit.setTarget(requestPath)
	if !audit.beginMutation() {
		return
	}

	out, err := s.runAppFilesystemMutation(r.Context(), target, contentBytes, filesystemWriteFileCommand(requestPath, req.MkdirParents, req.Mode)...)
	if err != nil {
		if !isUnknownFilesystemOutcome(err) {
			audit.outcomeKnown = true
		}
		writeFilesystemError(w, err)
		return
	}
	size, mode, modifiedAt, err := parseFilesystemMetadataLine(out)
	if err != nil {
		writeFilesystemError(w, &filesystemAPIError{StatusCode: http.StatusConflict, Message: "filesystem mutation could not be confirmed; inspect before retrying", Err: filesystemOutcomeUnknown{cause: err}})
		return
	}

	audit.outcomeKnown = true
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"component":      component,
		"pod":            target.podName,
		"path":           requestPath,
		"workspace_root": target.rootPath,
		"size":           size,
		"mode":           mode,
		"modified_at":    modifiedAt,
	})
}

func (s *Server) handleCreateAppFilesystemDirectory(w http.ResponseWriter, r *http.Request) {
	audit := s.newFilesystemAudit(w, r, "app.filesystem.directory.create")
	w = audit
	principal := audit.principal
	if !principal.IsPlatformAdmin() && !principal.HasScope("app.write") && !principal.HasScope("app.deploy") {
		httpx.WriteError(w, http.StatusForbidden, "missing app.write or app.deploy scope")
		return
	}
	app, allowed := s.loadAuthorizedAppMetadata(w, r, principal)
	if !allowed {
		return
	}
	audit.authorized(app)
	w.Header().Set("Cache-Control", "no-store")
	if s.rejectUnisolatedFilesystemAccess(w, principal) {
		return
	}

	component, err := parseFilesystemComponent(r.URL.Query().Get("component"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	var req createAppFilesystemDirectoryRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if s.useIsolatedFilesystem(principal, app, req.Path, false) {
		s.serveIsolatedFilesystemMkdir(w, r, audit, app, component, req)
		return
	}

	target, requestPath, err := s.resolveAppFilesystemTarget(
		r.Context(),
		app,
		component,
		r.URL.Query().Get("pod"),
		req.Path,
		false,
	)
	if err != nil {
		writeFilesystemError(w, err)
		return
	}

	audit.setTarget(requestPath)
	if !audit.beginMutation() {
		return
	}

	out, err := s.runAppFilesystemMutation(r.Context(), target, nil, filesystemCreateDirectoryCommand(requestPath, req.Parents, req.Mode)...)
	if err != nil {
		if !isUnknownFilesystemOutcome(err) {
			audit.outcomeKnown = true
		}
		writeFilesystemError(w, err)
		return
	}
	size, mode, modifiedAt, err := parseFilesystemMetadataLine(out)
	if err != nil {
		writeFilesystemError(w, &filesystemAPIError{StatusCode: http.StatusConflict, Message: "filesystem mutation could not be confirmed; inspect before retrying", Err: filesystemOutcomeUnknown{cause: err}})
		return
	}

	audit.outcomeKnown = true
	httpx.WriteJSON(w, http.StatusCreated, map[string]any{
		"component":      component,
		"pod":            target.podName,
		"path":           requestPath,
		"workspace_root": target.rootPath,
		"kind":           "dir",
		"size":           size,
		"mode":           mode,
		"modified_at":    modifiedAt,
	})
}

func (s *Server) handleDeleteAppFilesystemPath(w http.ResponseWriter, r *http.Request) {
	audit := s.newFilesystemAudit(w, r, "app.filesystem.path.delete")
	w = audit
	principal := audit.principal
	if !principal.IsPlatformAdmin() && !principal.HasScope("app.write") && !principal.HasScope("app.deploy") {
		httpx.WriteError(w, http.StatusForbidden, "missing app.write or app.deploy scope")
		return
	}
	app, allowed := s.loadAuthorizedAppMetadata(w, r, principal)
	if !allowed {
		return
	}
	audit.authorized(app)
	w.Header().Set("Cache-Control", "no-store")
	if s.useIsolatedFilesystem(principal, app, r.URL.Query().Get("path"), false) {
		if s.isolatedFilesystem == nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, filesystemIsolationUnavailableMessage)
			return
		}
		s.serveIsolatedFilesystemDelete(w, r, audit, app)
		return
	}
	if s.rejectUnisolatedFilesystemAccess(w, principal) {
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

	target, requestPath, err := s.resolveAppFilesystemTarget(
		r.Context(),
		app,
		component,
		r.URL.Query().Get("pod"),
		r.URL.Query().Get("path"),
		false,
	)
	if err != nil {
		writeFilesystemError(w, err)
		return
	}

	audit.setTarget(requestPath)
	if !audit.beginMutation() {
		return
	}

	if _, err := s.runAppFilesystemMutation(r.Context(), target, nil, filesystemDeletePathCommand(requestPath, recursive)...); err != nil {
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
		"path":           requestPath,
		"workspace_root": target.rootPath,
		"deleted":        true,
	})
}

func (s *Server) resolveAppFilesystemTarget(
	ctx context.Context,
	app model.App,
	component,
	requestedPod,
	rawPath string,
	allowRoot bool,
) (appFilesystemTarget, string, error) {
	if component != "app" {
		return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "component must be app"}
	}

	workspaceRoot := ""
	if app.Spec.Workspace != nil {
		var err error
		workspaceRoot, err = model.NormalizeAppWorkspaceMountPath(app.Spec.Workspace.MountPath)
		if err != nil {
			return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "app workspace mount_path is invalid", Err: err}
		}
	}

	requestPath := ""
	rootPath := "/"
	usePersistentStorage := false
	var err error
	switch {
	case app.Spec.PersistentStorage != nil:
		var mounts []model.AppPersistentStorageMount
		mounts, err = normalizePersistentFilesystemMounts(app.Spec.PersistentStorage)
		if err != nil {
			return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "app persistent_storage is invalid", Err: err}
		}
		requestPath, rootPath, usePersistentStorage, err = resolvePersistentFilesystemPath(rawPath, allowRoot, mounts)
	default:
		requestPath, rootPath, usePersistentStorage, err = resolveFilesystemPath(rawPath, allowRoot, workspaceRoot)
	}
	if err != nil {
		return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: err.Error()}
	}
	if filesystemProtectedPath(app, requestPath, true) {
		return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusForbidden, Message: "protected filesystem path"}
	}
	if usePersistentStorage {
		runtimeObj, err := s.store.GetRuntime(app.Spec.RuntimeID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "app runtime is not available"}
			}
			return appFilesystemTarget{}, "", err
		}
		if !model.RuntimeSupportsPersistentWorkspace(runtimeObj.Type) {
			return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "persistent storage requires a managed-shared or managed-owned runtime"}
		}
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
		return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusServiceUnavailable, Message: "filesystem access is not available", Err: err}
	}

	selector, appContainerName, err := runtimeLogTarget(app, "app")
	if err != nil {
		return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: err.Error()}
	}

	pods, err := lister.listPodsBySelector(ctx, namespace, selector)
	if err != nil {
		return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusInternalServerError, Message: "list app pods", Err: err}
	}
	sortPodsByCreation(pods)
	pods = filterPodsByName(pods, requestedPod)
	if len(pods) == 0 {
		if strings.TrimSpace(requestedPod) != "" {
			return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusNotFound, Message: "no matching pods found"}
		}
		if app.Spec.Replicas <= 0 || app.Status.CurrentReplicas <= 0 {
			return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusConflict, Message: "app has no running pod for filesystem access"}
		}
		return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusNotFound, Message: "no running app pods found"}
	}

	containerName := appContainerName
	if usePersistentStorage && !model.AppPersistentStorageSpecUsesDirectSharedProjectDirectoryMount(app.Spec.PersistentStorage) {
		containerName = runtime.AppWorkspaceContainerName
	}
	pod, podIssue := chooseFilesystemPod(pods, containerName)
	if pod.Metadata.Name == "" {
		if podIssue != "" {
			return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusConflict, Message: podIssue}
		}
		return appFilesystemTarget{}, "", &filesystemAPIError{StatusCode: http.StatusNotFound, Message: "no running app pods found"}
	}
	return appFilesystemTarget{
		namespace:     namespace,
		component:     component,
		podName:       pod.Metadata.Name,
		containerName: containerName,
		rootPath:      rootPath,
	}, requestPath, nil
}

func chooseFilesystemPod(pods []kubePodInfo, containerName string) (kubePodInfo, string) {
	containerName = strings.TrimSpace(containerName)
	lastIssue := ""
	for index := len(pods) - 1; index >= 0; index-- {
		pod := pods[index]
		if !strings.EqualFold(strings.TrimSpace(pod.Status.Phase), "Running") {
			continue
		}
		if containerName == "" {
			return pod, ""
		}
		present, ready, detail := filesystemContainerAvailability(pod, containerName)
		if !present {
			lastIssue = fmt.Sprintf(
				"pod %s does not include container %s for filesystem access",
				strings.TrimSpace(pod.Metadata.Name),
				containerName,
			)
			continue
		}
		if !ready {
			if detail == "" {
				detail = "container is not ready"
			}
			lastIssue = fmt.Sprintf(
				"pod %s container %s is not ready for filesystem access (%s)",
				strings.TrimSpace(pod.Metadata.Name),
				containerName,
				detail,
			)
			continue
		}
		return pod, ""
	}
	if len(pods) == 0 {
		return kubePodInfo{}, ""
	}
	return kubePodInfo{}, lastIssue
}

func filesystemContainerAvailability(pod kubePodInfo, containerName string) (bool, bool, string) {
	containerName = strings.TrimSpace(containerName)
	if containerName == "" {
		return false, false, ""
	}
	if len(pod.Spec.InitContainers) == 0 &&
		len(pod.Spec.Containers) == 0 &&
		len(pod.Status.InitContainerStatuses) == 0 &&
		len(pod.Status.ContainerStatuses) == 0 {
		return true, true, ""
	}

	hasContainer := false
	for _, container := range pod.Spec.InitContainers {
		if strings.TrimSpace(container.Name) == containerName {
			hasContainer = true
			break
		}
	}
	if !hasContainer {
		for _, container := range pod.Spec.Containers {
			if strings.TrimSpace(container.Name) == containerName {
				hasContainer = true
				break
			}
		}
	}

	statuses := append([]kubeContainerStatus(nil), pod.Status.InitContainerStatuses...)
	statuses = append(statuses, pod.Status.ContainerStatuses...)
	for _, status := range statuses {
		if strings.TrimSpace(status.Name) != containerName {
			continue
		}
		hasContainer = true
		if status.Ready {
			return true, true, ""
		}
		state, reason, message := podContainerStateFromLogStatus(status)
		parts := make([]string, 0, 3)
		if state != "" {
			parts = append(parts, "state="+state)
		}
		if reason != "" {
			parts = append(parts, "reason="+reason)
		}
		if message != "" {
			parts = append(parts, "message="+message)
		}
		if len(parts) == 0 {
			return true, false, "container status is not ready"
		}
		return true, false, strings.Join(parts, " ")
	}

	if hasContainer {
		return true, false, "container status is not available yet"
	}
	return false, false, ""
}

func (s *Server) runAppFilesystemMutation(ctx context.Context, target appFilesystemTarget, stdin []byte, command ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	runner := s.filesystemExecRunner
	if runner == nil {
		runner = kubeFilesystemExecRunner{}
	}
	if err := ctx.Err(); err != nil {
		return nil, filesystemUnknownMutationError(err)
	}
	out, err := runner.Run(context.WithValue(ctx, filesystemMutationContextKey{}, true), target.namespace, target.podName, target.containerName, stdin, command...)
	if err == nil {
		return out, nil
	}
	if isMissingContainerShellExecError(err.Error()) {
		return nil, missingContainerShellAPIError(err)
	}
	// An unsuccessful command might have changed a file or made some
	// parent directories before it failed. Only successful completion (or
	// a structured, independently proven pre-dispatch failure) can resolve it.
	return nil, filesystemUnknownMutationError(err)
}

func filesystemUnknownMutationError(err error) error {
	return &filesystemAPIError{StatusCode: http.StatusConflict, Message: "filesystem mutation outcome is unknown; inspect the target before retrying", Err: filesystemOutcomeUnknown{cause: err}}
}

func (s *Server) runAppFilesystemCommand(ctx context.Context, target appFilesystemTarget, stdin []byte, command ...string) ([]byte, error) {
	runner := s.filesystemExecRunner
	if runner == nil {
		runner = kubeFilesystemExecRunner{}
	}

	commandCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	var lastErr error
	for attempt := 0; attempt < filesystemExecMaxAttempts; attempt++ {
		out, err := runner.Run(commandCtx, target.namespace, target.podName, target.containerName, stdin, command...)
		if err == nil {
			return out, nil
		}
		lastErr = err
		if !isTransientFilesystemExecError(err) || attempt == filesystemExecMaxAttempts-1 {
			return nil, mapFilesystemExecError(err)
		}
		retryDelay := time.Duration(attempt+1) * 250 * time.Millisecond
		timer := time.NewTimer(retryDelay)
		select {
		case <-commandCtx.Done():
			timer.Stop()
			return nil, mapFilesystemExecError(lastErr)
		case <-timer.C:
		}
	}
	return nil, mapFilesystemExecError(lastErr)
}

func writeFilesystemError(w http.ResponseWriter, err error) {
	var apiErr *filesystemAPIError
	var unknown filesystemOutcomeUnknown
	switch {
	case errors.As(err, &apiErr) && errors.As(apiErr.Err, &unknown):
		httpx.WriteJSON(w, http.StatusConflict, httpx.ErrorResponse{
			Error: apiErr.Message, Code: "filesystem_outcome_unknown", Category: "conflict",
		})
	case errors.As(err, &apiErr):
		httpx.WriteError(w, apiErr.StatusCode, apiErr.Message)
	case errors.Is(err, errKubeFilesystemExecUnavailable):
		httpx.WriteError(w, http.StatusServiceUnavailable, "filesystem access is not available in the api runtime")
	case errors.Is(err, store.ErrNotFound):
		httpx.WriteError(w, http.StatusNotFound, "resource not found")
	default:
		httpx.WriteError(w, http.StatusInternalServerError, "filesystem operation failed")
	}
}

func mapFilesystemExecError(err error) error {
	if err == nil {
		return nil
	}
	message := err.Error()
	switch {
	case strings.Contains(message, filesystemMarkerProtected):
		return &filesystemAPIError{StatusCode: http.StatusForbidden, Message: "protected filesystem path", Err: err}
	case strings.Contains(message, filesystemMarkerNotFound):
		return &filesystemAPIError{StatusCode: http.StatusNotFound, Message: "path not found", Err: err}
	case strings.Contains(message, filesystemMarkerNotDirectory):
		return &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "path must reference a directory", Err: err}
	case strings.Contains(message, filesystemMarkerIsDirectory):
		return &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "path must reference a file", Err: err}
	case strings.Contains(message, filesystemMarkerParentMissing):
		return &filesystemAPIError{StatusCode: http.StatusBadRequest, Message: "parent directory does not exist", Err: err}
	case isMissingContainerShellExecError(message):
		return missingContainerShellAPIError(err)
	}
	if statusCode, ok := transientFilesystemExecStatus(message); ok {
		apiMessage := "filesystem access is temporarily unavailable; retry shortly"
		if statusCode == http.StatusConflict {
			apiMessage = "filesystem target is not ready; retry shortly"
		}
		return &filesystemAPIError{StatusCode: statusCode, Message: apiMessage, Err: err}
	}
	return err
}

func isMissingContainerShellExecError(message string) bool {
	lower := strings.ToLower(strings.TrimSpace(message))
	if lower == "" {
		return false
	}
	if strings.Contains(lower, "executable file not found") && strings.Contains(lower, "sh") {
		return true
	}
	if strings.Contains(lower, "exec: \"sh\"") || strings.Contains(lower, "stat /bin/sh: no such file or directory") {
		return true
	}
	return strings.Contains(lower, "oci runtime exec failed") &&
		(strings.Contains(lower, "no such file or directory") || strings.Contains(lower, "executable file not found"))
}

func missingContainerShellAPIError(err error) error {
	return &filesystemAPIError{
		StatusCode: http.StatusUnprocessableEntity,
		Message:    "container image does not include a POSIX shell (sh) for live container filesystem access",
		Err:        err,
	}
}

func isTransientFilesystemExecError(err error) bool {
	if err == nil {
		return false
	}
	_, ok := transientFilesystemExecStatus(err.Error())
	return ok
}

func transientFilesystemExecStatus(message string) (int, bool) {
	lowerMessage := strings.ToLower(strings.TrimSpace(message))
	switch {
	case lowerMessage == "":
		return 0, false
	case strings.Contains(lowerMessage, "container not found"),
		strings.Contains(lowerMessage, "pod not found"),
		strings.Contains(lowerMessage, "containercreating"),
		strings.Contains(lowerMessage, "is waiting to start"),
		strings.Contains(lowerMessage, "container status is not available yet"):
		return http.StatusConflict, true
	case strings.Contains(lowerMessage, "unexpected eof"),
		strings.Contains(lowerMessage, "unable to upgrade connection"),
		strings.Contains(lowerMessage, "apiserver not ready"),
		strings.Contains(lowerMessage, "connection reset by peer"),
		strings.Contains(lowerMessage, "connection refused"),
		strings.Contains(lowerMessage, "i/o timeout"),
		strings.Contains(lowerMessage, "tls handshake timeout"):
		return http.StatusServiceUnavailable, true
	default:
		return 0, false
	}
}

func parseFilesystemComponent(raw string) (string, error) {
	component := strings.TrimSpace(strings.ToLower(raw))
	if component == "" {
		component = "app"
	}
	if component != "app" {
		return "", fmt.Errorf("component must be app")
	}
	return component, nil
}

func parseFilesystemDepth(raw string) (int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 1, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("depth must be an integer")
	}
	if value != 1 {
		return 0, fmt.Errorf("only depth=1 is currently supported")
	}
	return value, nil
}

func parseFilesystemReadMaxBytes(raw string) (int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return defaultFilesystemReadMaxBytes, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("max_bytes must be an integer")
	}
	if value < 1 || value > 10*1024*1024 {
		return 0, fmt.Errorf("max_bytes must be between 1 and 10485760")
	}
	return value, nil
}

func resolveFilesystemPath(rawPath string, allowRoot bool, workspaceRoot string) (string, string, bool, error) {
	rootPath := "/"
	useWorkspace := false
	if strings.TrimSpace(rawPath) == "" && workspaceRoot != "" {
		rootPath = workspaceRoot
		useWorkspace = true
	}
	if strings.TrimSpace(rawPath) != "" {
		cleaned, err := model.NormalizeAbsolutePath(rawPath)
		if err != nil {
			return "", "", false, fmt.Errorf("path must be absolute")
		}
		if workspaceRoot != "" && isPathWithinFilesystemRoot(workspaceRoot, cleaned) {
			rootPath = workspaceRoot
			useWorkspace = true
		}
	}

	reservedRoot := ""
	if useWorkspace && workspaceRoot != "" {
		reservedRoot = model.AppWorkspaceInternalPath(workspaceRoot)
	}

	requestPath, err := normalizeFilesystemPath(rootPath, rawPath, allowRoot, reservedRoot, false, useWorkspace)
	if err != nil {
		return "", "", false, err
	}
	return requestPath, rootPath, useWorkspace, nil
}

func resolvePersistentFilesystemPath(rawPath string, allowRoot bool, mounts []model.AppPersistentStorageMount) (string, string, bool, error) {
	if strings.TrimSpace(rawPath) == "" {
		requestPath, err := normalizeFilesystemPath("/", rawPath, allowRoot, "", false, false)
		if err != nil {
			return "", "", false, err
		}
		return requestPath, "/", false, nil
	}

	cleaned, err := model.NormalizeAbsolutePath(rawPath)
	if err != nil {
		return "", "", false, fmt.Errorf("path must be absolute")
	}
	selected, found := findPersistentFilesystemMount(mounts, cleaned)
	if !found {
		requestPath, err := normalizeFilesystemPath("/", cleaned, allowRoot, "", false, false)
		if err != nil {
			return "", "", false, err
		}
		return requestPath, "/", false, nil
	}
	requestPath, err := normalizeFilesystemPath(selected.Path, cleaned, allowRoot, "", strings.EqualFold(selected.Kind, model.AppPersistentStorageMountKindFile), false)
	if err != nil {
		return "", "", false, err
	}
	return requestPath, selected.Path, true, nil
}

func normalizePersistentFilesystemMounts(spec *model.AppPersistentStorageSpec) ([]model.AppPersistentStorageMount, error) {
	if spec == nil || len(spec.Mounts) == 0 {
		return nil, nil
	}
	mounts := make([]model.AppPersistentStorageMount, 0, len(spec.Mounts))
	for _, mount := range spec.Mounts {
		kind, err := model.NormalizeAppPersistentStorageMountKind(mount.Kind)
		if err != nil {
			return nil, err
		}
		pathValue, err := model.NormalizeAppPersistentStorageMountPath(kind, mount.Path)
		if err != nil {
			return nil, err
		}
		normalized := mount
		normalized.Kind = kind
		normalized.Path = pathValue
		mounts = append(mounts, normalized)
	}
	sort.Slice(mounts, func(i, j int) bool {
		if len(mounts[i].Path) == len(mounts[j].Path) {
			return mounts[i].Path < mounts[j].Path
		}
		return len(mounts[i].Path) > len(mounts[j].Path)
	})
	return mounts, nil
}

func findPersistentFilesystemMount(mounts []model.AppPersistentStorageMount, targetPath string) (model.AppPersistentStorageMount, bool) {
	for _, mount := range mounts {
		switch strings.TrimSpace(strings.ToLower(mount.Kind)) {
		case model.AppPersistentStorageMountKindFile:
			if mount.Path == targetPath {
				return mount, true
			}
		case model.AppPersistentStorageMountKindDirectory:
			if model.PathWithinBase(mount.Path, targetPath) {
				return mount, true
			}
		}
	}
	return model.AppPersistentStorageMount{}, false
}

func isPathWithinFilesystemRoot(rootPath, targetPath string) bool {
	rootPath = path.Clean(strings.TrimSpace(rootPath))
	targetPath = path.Clean(strings.TrimSpace(targetPath))
	if rootPath == "" || targetPath == "" || rootPath == "." || targetPath == "." {
		return false
	}
	if rootPath == "/" {
		return path.IsAbs(targetPath)
	}
	return model.PathWithinBase(rootPath, targetPath)
}

func normalizeFilesystemPath(rootPath, rawPath string, allowRoot bool, reservedRoot string, rootIsFile bool, isWorkspaceRoot bool) (string, error) {
	if strings.TrimSpace(rawPath) == "" {
		rawPath = rootPath
	}
	cleaned, err := model.NormalizeAbsolutePath(rawPath)
	if err != nil {
		return "", fmt.Errorf("path must be absolute")
	}
	if !isPathWithinFilesystemRoot(rootPath, cleaned) {
		return "", fmt.Errorf("path must be inside the app filesystem root %s", rootPath)
	}
	if !allowRoot && cleaned == path.Clean(rootPath) && !rootIsFile {
		if path.Clean(rootPath) == "/" {
			return "", fmt.Errorf("path must not be the filesystem root")
		}
		if isWorkspaceRoot {
			return "", fmt.Errorf("path must not be the workspace root")
		}
		return "", fmt.Errorf("path must not be the persistent storage root")
	}
	if reservedRoot != "" && isPathWithinFilesystemRoot(reservedRoot, cleaned) {
		return "", fmt.Errorf("path is reserved for fugue workspace metadata")
	}
	return cleaned, nil
}

func decodeFilesystemContent(content, encoding string) ([]byte, error) {
	switch strings.TrimSpace(strings.ToLower(encoding)) {
	case "", "utf-8", "utf8", "text":
		return []byte(content), nil
	case "base64":
		decoded, err := base64.StdEncoding.DecodeString(content)
		if err != nil {
			return nil, fmt.Errorf("decode base64 content: %w", err)
		}
		return decoded, nil
	default:
		return nil, fmt.Errorf("encoding must be utf-8 or base64")
	}
}

func encodeFilesystemContent(content []byte) (string, string) {
	if utf8.Valid(content) {
		return "utf-8", string(content)
	}
	return "base64", base64.StdEncoding.EncodeToString(content)
}

func parseFilesystemTreeEntries(out []byte) ([]appFilesystemEntry, error) {
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) == 1 && lines[0] == "" {
		return []appFilesystemEntry{}, nil
	}
	entries := make([]appFilesystemEntry, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) != 7 {
			return nil, fmt.Errorf("unexpected filesystem tree entry %q", line)
		}
		nameBytes, err := base64.StdEncoding.DecodeString(parts[0])
		if err != nil {
			return nil, fmt.Errorf("decode filesystem entry name: %w", err)
		}
		pathBytes, err := base64.StdEncoding.DecodeString(parts[1])
		if err != nil {
			return nil, fmt.Errorf("decode filesystem entry path: %w", err)
		}
		size, err := strconv.ParseInt(parts[3], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("parse filesystem entry size: %w", err)
		}
		mode, err := parseFilesystemMode(parts[4])
		if err != nil {
			return nil, fmt.Errorf("parse filesystem entry mode: %w", err)
		}
		modifiedAt, err := parseFilesystemTimestamp(parts[5])
		if err != nil {
			return nil, fmt.Errorf("parse filesystem entry modified_at: %w", err)
		}
		hasChildren, err := strconv.ParseBool(parts[6])
		if err != nil {
			return nil, fmt.Errorf("parse filesystem entry has_children: %w", err)
		}
		entryPath := string(pathBytes)
		if path.Base(entryPath) == model.AppWorkspaceInternalDirName {
			continue
		}
		entries = append(entries, appFilesystemEntry{
			Name:        string(nameBytes),
			Path:        entryPath,
			Kind:        parts[2],
			Size:        size,
			Mode:        mode,
			ModifiedAt:  modifiedAt,
			HasChildren: hasChildren,
		})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Kind != entries[j].Kind {
			if entries[i].Kind == "dir" {
				return true
			}
			if entries[j].Kind == "dir" {
				return false
			}
		}
		return entries[i].Name < entries[j].Name
	})
	if len(entries) == 0 {
		return []appFilesystemEntry{}, nil
	}
	return entries, nil
}

func parseFilesystemReadFileOutput(out []byte) (int64, int32, time.Time, []byte, error) {
	index := bytes.IndexByte(out, '\n')
	if index < 0 {
		return 0, 0, time.Time{}, nil, fmt.Errorf("filesystem read output missing metadata")
	}
	size, mode, modifiedAt, err := parseFilesystemMetadataLine(out[:index])
	if err != nil {
		return 0, 0, time.Time{}, nil, err
	}
	content := append([]byte(nil), out[index+1:]...)
	return size, mode, modifiedAt, content, nil
}

func parseFilesystemMetadataLine(out []byte) (int64, int32, time.Time, error) {
	line := strings.TrimSpace(string(out))
	parts := strings.Split(line, "\t")
	if len(parts) != 3 {
		return 0, 0, time.Time{}, fmt.Errorf("unexpected filesystem metadata %q", line)
	}
	size, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, 0, time.Time{}, fmt.Errorf("parse filesystem size: %w", err)
	}
	mode, err := parseFilesystemMode(parts[1])
	if err != nil {
		return 0, 0, time.Time{}, fmt.Errorf("parse filesystem mode: %w", err)
	}
	modifiedAt, err := parseFilesystemTimestamp(parts[2])
	if err != nil {
		return 0, 0, time.Time{}, fmt.Errorf("parse filesystem modified_at: %w", err)
	}
	return size, mode, modifiedAt, nil
}

func parseFilesystemMode(raw string) (int32, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.ParseInt(raw, 8, 32)
	if err != nil {
		return 0, err
	}
	return int32(value), nil
}

func parseFilesystemTimestamp(raw string) (time.Time, error) {
	value, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(value, 0).UTC(), nil
}

func filesystemTreeCommand(targetPath string) []string {
	return []string{
		"sh",
		"-c",
		"set -eu\n" + filesystemNoLinksGuard() + filesystemTreeScript(),
		"sh",
		targetPath,
	}
}

func filesystemReadFileCommand(targetPath string, maxBytes int) []string {
	return []string{
		"sh",
		"-c",
		"set -eu\n" + filesystemNoLinksGuard() + filesystemReadFileScript(),
		"sh",
		targetPath,
		strconv.Itoa(maxBytes),
	}
}

func filesystemWriteFileCommand(targetPath string, mkdirParents bool, mode int32) []string {
	modeValue := ""
	if mode > 0 {
		modeValue = strconv.FormatInt(int64(mode), 8)
	}
	return []string{
		"sh",
		"-c",
		"set -eu\n" + filesystemNoLinksGuard() + filesystemWriteFileScript(),
		"sh",
		targetPath,
		strconv.FormatBool(mkdirParents),
		modeValue,
	}
}

func filesystemCreateDirectoryCommand(targetPath string, parents bool, mode int32) []string {
	modeValue := ""
	if mode > 0 {
		modeValue = strconv.FormatInt(int64(mode), 8)
	}
	return []string{
		"sh",
		"-c",
		"set -eu\n" + filesystemNoLinksGuard() + filesystemCreateDirectoryScript(),
		"sh",
		targetPath,
		strconv.FormatBool(parents),
		modeValue,
	}
}

func filesystemDeletePathCommand(targetPath string, recursive bool) []string {
	return []string{
		"sh",
		"-c",
		"set -eu\n" + filesystemNoLinksGuard() + filesystemDeletePathScript(),
		"sh",
		targetPath,
		strconv.FormatBool(recursive),
	}
}

func filesystemTreeScript() string {
	return `target="$1"
if [ ! -e "$target" ]; then
  printf '` + filesystemMarkerNotFound + `'
  exit 44
fi
if [ ! -d "$target" ]; then
  printf '` + filesystemMarkerNotDirectory + `'
  exit 45
fi
find "$target" -mindepth 1 -maxdepth 1 -exec sh -c '
  for entry do
    base="${entry##*/}"
    if [ "$base" = "` + model.AppWorkspaceInternalDirName + `" ]; then
      continue
    fi
    kind=file
    if [ -L "$entry" ]; then
      kind=symlink
    elif [ -d "$entry" ]; then
      kind=dir
    fi
    meta="$(stat -c "%s	%a	%Y" "$entry" 2>/dev/null || printf "0		0")"
    IFS="$(printf "\t")" read -r size mode modified <<EOF
$meta
EOF
    has_children=false
    if [ "$kind" = dir ]; then
      has_children=true
    fi
    printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\n" \
      "$(printf %s "$base" | base64 | tr -d "\n")" \
      "$(printf %s "$entry" | base64 | tr -d "\n")" \
      "$kind" "$size" "$mode" "$modified" "$has_children"
  done
' sh {} +`
}

func filesystemReadFileScript() string {
	return `target="$1"
limit="$2"
if [ ! -e "$target" ]; then
  printf '` + filesystemMarkerNotFound + `'
  exit 44
fi
if [ ! -f "$target" ]; then
  printf '` + filesystemMarkerIsDirectory + `'
  exit 46
fi
size="$(stat -c %s "$target" 2>/dev/null || wc -c < "$target")"
mode="$(stat -c %a "$target" 2>/dev/null || printf "")"
modified="$(stat -c %Y "$target" 2>/dev/null || printf 0)"
printf "%s\t%s\t%s\n" "$size" "$mode" "$modified"
head -c "$limit" "$target"`
}

func filesystemWriteFileScript() string {
	return `target="$1"
mkdir_parents="$2"
mode="$3"
if [ -d "$target" ]; then
  printf '` + filesystemMarkerIsDirectory + `'
  exit 46
fi
dir="$(dirname "$target")"
if [ "$mkdir_parents" = true ]; then
  mkdir -p "$dir"
elif [ ! -d "$dir" ]; then
  printf '` + filesystemMarkerParentMissing + `'
  exit 47
fi
cat > "$target"
if [ -n "$mode" ]; then
  chmod "$mode" "$target"
fi
size="$(stat -c %s "$target" 2>/dev/null || wc -c < "$target")"
mode_out="$(stat -c %a "$target" 2>/dev/null || printf "")"
modified="$(stat -c %Y "$target" 2>/dev/null || printf 0)"
printf "%s\t%s\t%s" "$size" "$mode_out" "$modified"`
}

func filesystemCreateDirectoryScript() string {
	return `target="$1"
parents="$2"
mode="$3"
if [ -e "$target" ] && [ ! -d "$target" ]; then
  printf '` + filesystemMarkerNotDirectory + `'
  exit 45
fi
if [ "$parents" = true ]; then
  mkdir -p "$target"
else
  mkdir "$target"
fi
if [ -n "$mode" ]; then
  chmod "$mode" "$target"
fi
size="$(stat -c %s "$target" 2>/dev/null || printf 0)"
mode_out="$(stat -c %a "$target" 2>/dev/null || printf "")"
modified="$(stat -c %Y "$target" 2>/dev/null || printf 0)"
printf "%s\t%s\t%s" "$size" "$mode_out" "$modified"`
}

func filesystemDeletePathScript() string {
	return `target="$1"
recursive="$2"
if [ ! -e "$target" ] && [ ! -L "$target" ]; then
  printf '` + filesystemMarkerNotFound + `'
  exit 44
fi
if [ -L "$target" ]; then
  rm -f -- "$target"
elif [ -d "$target" ]; then
  if [ "$recursive" = true ]; then
    rm -rf -- "$target"
  else
    rmdir "$target"
  fi
else
  rm -f -- "$target"
fi`
}
