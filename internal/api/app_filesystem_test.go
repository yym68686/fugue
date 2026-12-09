package api

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
)

type fakeFilesystemPodLister struct {
	pods []kubePodInfo
	err  error
}

func (f fakeFilesystemPodLister) listPodsBySelector(_ context.Context, _, _ string) ([]kubePodInfo, error) {
	if f.err != nil {
		return nil, f.err
	}
	out := make([]kubePodInfo, len(f.pods))
	copy(out, f.pods)
	return out, nil
}

type fakeFilesystemExecCall struct {
	namespace string
	podName   string
	container string
	stdin     []byte
	command   []string
	mutation  bool
}

type fakeFilesystemExecRunner struct {
	outputs [][]byte
	errs    []error
	calls   []fakeFilesystemExecCall
}

func (f *fakeFilesystemExecRunner) Run(ctx context.Context, namespace, podName, containerName string, stdin []byte, command ...string) ([]byte, error) {
	mutation, _ := ctx.Value(filesystemMutationContextKey{}).(bool)
	call := fakeFilesystemExecCall{
		namespace: namespace,
		podName:   podName,
		container: containerName,
		stdin:     append([]byte(nil), stdin...),
		command:   append([]string(nil), command...),
		mutation:  mutation,
	}
	f.calls = append(f.calls, call)

	if len(f.errs) > 0 {
		err := f.errs[0]
		f.errs = f.errs[1:]
		return nil, err
	}
	if len(f.outputs) == 0 {
		return nil, errors.New("unexpected filesystem exec call")
	}
	out := f.outputs[0]
	f.outputs = f.outputs[1:]
	return append([]byte(nil), out...), nil
}

func (f *fakeFilesystemExecRunner) IsolatedFilesystemAccessAvailable() bool { return true }

func TestAppFilesystemFailsClosedWithoutIsolationCapability(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppFilesystemTestServer(t, true)
	server.filesystemExecRunner = kubeFilesystemExecRunner{}
	server.newFilesystemPodLister = func(string) (filesystemPodLister, error) {
		t.Fatal("filesystem access reached pod discovery without an isolated executor")
		return nil, errors.New("unexpected pod discovery")
	}
	tests := []struct {
		method, suffix string
		body           any
	}{
		{http.MethodGet, "/filesystem/tree?path=/workspace", nil},
		{http.MethodGet, "/filesystem/file?path=/workspace/secret.txt", nil},
		{http.MethodPut, "/filesystem/file", map[string]string{"path": "/workspace/secret.txt", "content": "private-request-content"}},
		{http.MethodPost, "/filesystem/directory", map[string]string{"path": "/workspace/new"}},
		{http.MethodDelete, "/filesystem?path=/workspace/old", nil},
	}
	for _, tc := range tests {
		t.Run(tc.method+tc.suffix, func(t *testing.T) {
			response := performJSONRequest(t, server, tc.method, "/v1/apps/"+app.ID+tc.suffix, apiKey, tc.body)
			if response.Code != http.StatusServiceUnavailable || !strings.Contains(response.Body.String(), filesystemIsolationUnavailableMessage) {
				t.Fatalf("unsafe filesystem request was not rejected: %d %s", response.Code, response.Body.String())
			}
			requestID := response.Header().Get("X-Request-ID")
			testkit.Require(t, validAuditRequestID(requestID), "rejected request did not include a valid audit request ID")
			testkit.Require(t, !strings.Contains(response.Body.String(), "private-request-content"), "filesystem response disclosed request file content")
			lookup := mustJSONRequest(t, server, http.MethodGet, "/v1/audit-events?request_id="+url.QueryEscape(requestID), apiKey, nil, http.StatusOK)
			var result struct {
				Events []model.AuditEvent `json:"audit_events"`
			}
			mustDecodeJSON(t, lookup, &result)
			testkit.Requiref(t, !(len(result.Events) != 1 || result.Events[0].TargetID != app.ID ||
				result.Events[0].Metadata["request_id"] != requestID ||
				result.Events[0].Metadata["outcome"] != "failed" ||
				result.Events[0].Metadata["http_status"] != strconv.Itoa(http.StatusServiceUnavailable)), "rejected request was not completely audited: %+v", result.Events)
			testkit.Require(t, !strings.Contains(lookup.Body.String(), "private-request-content"), "filesystem request content was written to audit")
		})
	}
}

func TestAppFilesystemTreeAndReadUseWorkspaceSidecar(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppFilesystemTestServer(t, true)

	pod := kubePodInfo{}
	pod.Metadata.Name = "demo-pod"
	pod.Metadata.CreationTimestamp = time.Now().UTC()
	pod.Status.Phase = "Running"

	server.newFilesystemPodLister = func(namespace string) (filesystemPodLister, error) {
		testkit.Require(t, namespace != "", "expected namespace")
		return fakeFilesystemPodLister{pods: []kubePodInfo{pod}}, nil
	}

	treeOutput := strings.Join([]string{
		encodeFilesystemTreeLine("dir", "/workspace/dir", "dir", 0, 0o755, time.Unix(1700000000, 0).UTC(), true),
		encodeFilesystemTreeLine("file.txt", "/workspace/file.txt", "file", 5, 0o644, time.Unix(1700000001, 0).UTC(), false),
	}, "\n")
	runner := &fakeFilesystemExecRunner{
		outputs: [][]byte{
			[]byte(treeOutput),
			[]byte("5\t644\t1700000001\nhello"),
		},
	}
	server.filesystemExecRunner = runner

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/filesystem/tree?path=/workspace", apiKey, nil, http.StatusOK)

	var treeResponse struct {
		Pod     string               `json:"pod"`
		Path    string               `json:"path"`
		Entries []appFilesystemEntry `json:"entries"`
	}
	mustDecodeJSON(t, recorder, &treeResponse)
	testkit.Requiref(t, treeResponse.Pod == "demo-pod", "expected pod demo-pod, got %q", treeResponse.Pod)
	testkit.Requiref(t, treeResponse.Path == "/workspace", "expected workspace root path, got %q", treeResponse.Path)
	testkit.Requiref(t, len(treeResponse.Entries) == 2, "expected 2 filesystem entries, got %d", len(treeResponse.Entries))
	if treeResponse.Entries[0].Kind != "dir" || treeResponse.Entries[0].Path != "/workspace/dir" {
		t.Fatalf("unexpected first tree entry: %+v", treeResponse.Entries[0])
	}
	if treeResponse.Entries[1].Kind != "file" || treeResponse.Entries[1].Path != "/workspace/file.txt" {
		t.Fatalf("unexpected second tree entry: %+v", treeResponse.Entries[1])
	}

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/filesystem/file?path=/workspace/file.txt", apiKey, nil, http.StatusOK)

	var fileResponse struct {
		Pod      string `json:"pod"`
		Content  string `json:"content"`
		Encoding string `json:"encoding"`
		Size     int64  `json:"size"`
		Mode     int32  `json:"mode"`
	}
	mustDecodeJSON(t, recorder, &fileResponse)
	testkit.Requiref(t, fileResponse.Content == "hello", "expected file content hello, got %q", fileResponse.Content)
	testkit.Requiref(t, fileResponse.Encoding == "utf-8", "expected utf-8 encoding, got %q", fileResponse.Encoding)
	testkit.Requiref(t, fileResponse.Size == 5, "expected file size 5, got %d", fileResponse.Size)
	testkit.Requiref(t, fileResponse.Mode == 0o644, "expected file mode 0644, got %o", fileResponse.Mode)
	testkit.Requiref(t, len(runner.calls) == 2, "expected 2 filesystem exec calls, got %d", len(runner.calls))
	if runner.calls[0].container != runtime.AppWorkspaceContainerName {
		t.Fatalf("expected workspace sidecar container %q, got %q", runtime.AppWorkspaceContainerName, runner.calls[0].container)
	}
}

func TestAppFilesystemAllowsWorkspaceOnManagedSharedRuntime(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppFilesystemTestServerForRuntime(t, true, "runtime_managed_shared")

	pod := kubePodInfo{}
	pod.Metadata.Name = "demo-pod"
	pod.Metadata.CreationTimestamp = time.Now().UTC()
	pod.Status.Phase = "Running"

	server.newFilesystemPodLister = func(string) (filesystemPodLister, error) {
		return fakeFilesystemPodLister{pods: []kubePodInfo{pod}}, nil
	}
	runner := &fakeFilesystemExecRunner{
		outputs: [][]byte{
			[]byte("4\t644\t1700000001\ntest"),
		},
	}
	server.filesystemExecRunner = runner

	mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/filesystem/file?path=/workspace/file.txt", apiKey, nil, http.StatusOK)
	testkit.Requiref(t, len(runner.calls) == 1, "expected 1 filesystem exec call, got %d", len(runner.calls))
	if runner.calls[0].container != runtime.AppWorkspaceContainerName {
		t.Fatalf("expected workspace sidecar container %q, got %q", runtime.AppWorkspaceContainerName, runner.calls[0].container)
	}
}

func TestAppFilesystemWriteDirectoryAndDelete(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppFilesystemTestServer(t, true)

	pod := kubePodInfo{}
	pod.Metadata.Name = "demo-pod"
	pod.Metadata.CreationTimestamp = time.Now().UTC()
	pod.Status.Phase = "Running"

	server.newFilesystemPodLister = func(string) (filesystemPodLister, error) {
		return fakeFilesystemPodLister{pods: []kubePodInfo{pod}}, nil
	}
	runner := &fakeFilesystemExecRunner{
		outputs: [][]byte{
			[]byte("2\t640\t1700000002"),
			[]byte("0\t755\t1700000003"),
			[]byte(""),
		},
	}
	server.filesystemExecRunner = runner

	recorder := performJSONRequest(t, server, http.MethodPut, "/v1/apps/"+app.ID+"/filesystem/file", apiKey, map[string]any{
		"path":          "/workspace/notes/hello.txt",
		"content":       base64.StdEncoding.EncodeToString([]byte("hi")),
		"encoding":      "base64",
		"mode":          0o640,
		"mkdir_parents": true,
	})
	mustStatus(t, recorder, http.StatusOK)

	var writeResponse struct {
		Path string `json:"path"`
		Mode int32  `json:"mode"`
	}
	mustDecodeJSON(t, recorder, &writeResponse)
	testkit.Requiref(t, writeResponse.Path == "/workspace/notes/hello.txt", "unexpected written path %q", writeResponse.Path)
	testkit.Requiref(t, writeResponse.Mode == 0o640, "expected written file mode 0640, got %o", writeResponse.Mode)

	recorder = performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/filesystem/directory", apiKey, map[string]any{
		"path":    "/workspace/assets",
		"parents": true,
		"mode":    0o755,
	})
	mustStatus(t, recorder, http.StatusCreated)

	recorder = mustJSONRequest(t, server, http.MethodDelete, "/v1/apps/"+app.ID+"/filesystem?path=/workspace/assets&recursive=true", apiKey, nil, http.StatusOK)

	testkit.Requiref(t, len(runner.calls) == 3, "expected 3 filesystem exec calls, got %d", len(runner.calls))
	if string(runner.calls[0].stdin) != "hi" {
		t.Fatalf("expected write stdin hi, got %q", string(runner.calls[0].stdin))
	}
	if got := runner.calls[0].command[len(runner.calls[0].command)-3:]; strings.Join(got, ",") != "/workspace/notes/hello.txt,true,640" {
		t.Fatalf("unexpected write command args: %v", got)
	}
	if got := runner.calls[1].command[len(runner.calls[1].command)-3:]; strings.Join(got, ",") != "/workspace/assets,true,755" {
		t.Fatalf("unexpected mkdir command args: %v", got)
	}
	if got := runner.calls[2].command[len(runner.calls[2].command)-2:]; strings.Join(got, ",") != "/workspace/assets,true" {
		t.Fatalf("unexpected delete command args: %v", got)
	}
}

func TestAppFilesystemMutationAuditLookupAndFailure(t *testing.T) {
	t.Parallel()
	st, server, apiKey, app := setupAppFilesystemTestServer(t, true)
	pod := kubePodInfo{}
	pod.Metadata.Name = "storage-pod"
	pod.Status.Phase = "Running"
	server.newFilesystemPodLister = func(string) (filesystemPodLister, error) {
		return fakeFilesystemPodLister{pods: []kubePodInfo{pod}}, nil
	}
	endpoint := "/v1/apps/" + app.ID + "/filesystem/file"
	body := map[string]string{"path": "/workspace/example.txt", "content": "fixture-content-not-for-audit"}
	lookup := func(response *httptest.ResponseRecorder) []model.AuditEvent {
		t.Helper()
		id := response.Header().Get("X-Request-ID")
		testkit.Require(t, validAuditRequestID(id), "response did not include a valid audit request ID")
		result := mustJSONRequest(t, server, http.MethodGet, "/v1/audit-events?request_id="+url.QueryEscape(id), apiKey, nil, http.StatusOK)
		testkit.Require(t, !(strings.Contains(result.Body.String(), body["content"]) || strings.Contains(result.Body.String(), apiKey)), "sensitive content written to audit")
		var found struct {
			Events []model.AuditEvent `json:"audit_events"`
		}
		mustDecodeJSON(t, result, &found)
		for _, event := range found.Events {
			testkit.Requiref(t, !(event.TargetID != app.ID || event.ActorID == "" || event.Metadata["authorization"] != "tenant_scope:app.write" || event.Metadata["request_id"] != id), "incorrect audit context: %+v", event)
		}
		return found.Events
	}
	storeDown := errors.New("test audit storage unavailable")
	runner := &fakeFilesystemExecRunner{outputs: [][]byte{[]byte("1\t644\t1700000000")}}
	server.filesystemExecRunner = runner
	server.filesystemAuditAppend = func(event model.AuditEvent) error {
		testkit.Require(t, len(runner.calls) == 0, "dispatch began before audit start was persisted")
		return storeDown
	}
	response := performJSONRequest(t, server, http.MethodPut, endpoint, apiKey, body)
	testkit.Requiref(t, !(response.Code != http.StatusServiceUnavailable || len(runner.calls) != 0), "mutation was not blocked on failed audit start: %d %+v", response.Code, runner.calls)
	server.filesystemAuditAppend = func(event model.AuditEvent) error {
		if strings.HasSuffix(event.Action, ".started") {
			testkit.Require(t, len(runner.calls) == 0, "dispatch began before audit start was persisted")
			return st.AppendAuditEvent(event)
		}
		return storeDown
	}
	response = performJSONRequest(t, server, http.MethodPut, endpoint, apiKey, body)
	var unknown httpx.ErrorResponse
	mustDecodeJSON(t, response, &unknown)
	testkit.Requiref(t, !(response.Code != http.StatusConflict || unknown.Code != "filesystem_outcome_unknown" || unknown.Retryable || len(runner.calls) != 1), "unexpected result when terminal audit failed: %d %+v", response.Code, unknown)
	if events := lookup(response); len(events) != 1 || events[0].Metadata["outcome"] != "pending" {
		t.Fatalf("missing unresolved start event: %+v", events)
	}
	server.filesystemAuditAppend = nil
	runner.outputs = [][]byte{[]byte("1\t644\t1700000000")}
	response = mustJSONRequest(t, server, http.MethodPut, endpoint, apiKey, body, http.StatusOK)
	if events := lookup(response); len(events) != 2 || events[0].Metadata["outcome"] != "succeeded" || events[1].Metadata["outcome"] != "pending" {
		t.Fatalf("missing correlated audit events: %+v", events)
	}
}

func TestAppFilesystemUsesAppContainerOutsideWorkspace(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppFilesystemTestServer(t, true)

	pod := kubePodInfo{}
	pod.Metadata.Name = "demo-pod"
	pod.Metadata.CreationTimestamp = time.Now().UTC()
	pod.Status.Phase = "Running"

	server.newFilesystemPodLister = func(string) (filesystemPodLister, error) {
		return fakeFilesystemPodLister{pods: []kubePodInfo{pod}}, nil
	}
	runner := &fakeFilesystemExecRunner{
		outputs: [][]byte{
			[]byte("10\t644\t1700000004\nroot-entry"),
		},
	}
	server.filesystemExecRunner = runner

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/filesystem/file?path=/etc/passwd", apiKey, nil, http.StatusOK)

	var response struct {
		Content       string `json:"content"`
		Path          string `json:"path"`
		WorkspaceRoot string `json:"workspace_root"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Path == "/etc/passwd", "unexpected path %q", response.Path)
	testkit.Requiref(t, response.WorkspaceRoot == "/", "expected filesystem root /, got %q", response.WorkspaceRoot)
	testkit.Requiref(t, response.Content == "root-entry", "unexpected file content %q", response.Content)
	testkit.Requiref(t, len(runner.calls) == 1, "expected 1 filesystem exec call, got %d", len(runner.calls))
	_, appContainerName, err := runtimeLogTarget(app, "app")
	mustNoErr(t, err)
	if runner.calls[0].container != appContainerName {
		t.Fatalf("expected app container %q, got %q", appContainerName, runner.calls[0].container)
	}
}

func TestAppFilesystemSupportsAppsWithoutPersistentWorkspace(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppFilesystemTestServer(t, false)

	pod := kubePodInfo{}
	pod.Metadata.Name = "demo-pod"
	pod.Metadata.CreationTimestamp = time.Now().UTC()
	pod.Status.Phase = "Running"

	server.newFilesystemPodLister = func(string) (filesystemPodLister, error) {
		return fakeFilesystemPodLister{pods: []kubePodInfo{pod}}, nil
	}
	runner := &fakeFilesystemExecRunner{
		outputs: [][]byte{
			[]byte(encodeFilesystemTreeLine("app", "/app", "dir", 0, 0o755, time.Unix(1700000005, 0).UTC(), true)),
		},
	}
	server.filesystemExecRunner = runner

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/filesystem/tree", apiKey, nil, http.StatusOK)

	var response struct {
		Path          string               `json:"path"`
		WorkspaceRoot string               `json:"workspace_root"`
		Entries       []appFilesystemEntry `json:"entries"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Path == "/", "expected root path /, got %q", response.Path)
	testkit.Requiref(t, response.WorkspaceRoot == "/", "expected filesystem root /, got %q", response.WorkspaceRoot)
	testkit.Requiref(t, !(len(response.Entries) != 1 || response.Entries[0].Path != "/app"), "unexpected filesystem entries %#v", response.Entries)
	testkit.Requiref(t, len(runner.calls) == 1, "expected 1 filesystem exec call, got %d", len(runner.calls))
	_, appContainerName, err := runtimeLogTarget(app, "app")
	mustNoErr(t, err)
	if runner.calls[0].container != appContainerName {
		t.Fatalf("expected app container %q, got %q", appContainerName, runner.calls[0].container)
	}
}

func TestAppFilesystemRejectsReservedWorkspaceMetadata(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppFilesystemTestServer(t, true)

	pod := kubePodInfo{}
	pod.Metadata.Name = "demo-pod"
	pod.Metadata.CreationTimestamp = time.Now().UTC()
	pod.Status.Phase = "Running"

	server.newFilesystemPodLister = func(string) (filesystemPodLister, error) {
		return fakeFilesystemPodLister{pods: []kubePodInfo{pod}}, nil
	}
	runner := &fakeFilesystemExecRunner{}
	server.filesystemExecRunner = runner

	mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/filesystem/file?path=/workspace/.fugue-workspace-state/token", apiKey, nil, http.StatusBadRequest)
	testkit.Requiref(t, len(runner.calls) == 0, "expected no filesystem exec calls, got %d", len(runner.calls))
}

func TestAppFilesystemExecUnavailableReturnsServiceUnavailable(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppFilesystemTestServer(t, true)

	pod := kubePodInfo{}
	pod.Metadata.Name = "demo-pod"
	pod.Metadata.CreationTimestamp = time.Now().UTC()
	pod.Status.Phase = "Running"

	server.newFilesystemPodLister = func(string) (filesystemPodLister, error) {
		return fakeFilesystemPodLister{pods: []kubePodInfo{pod}}, nil
	}
	server.filesystemExecRunner = &fakeFilesystemExecRunner{
		errs: []error{errKubeFilesystemExecUnavailable},
	}

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/filesystem/file?path=/workspace/file.txt", apiKey, nil, http.StatusServiceUnavailable)

	var response struct {
		Error string `json:"error"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Error == "filesystem access is not available in the api runtime", "unexpected error message %q", response.Error)
}

func TestAppFilesystemPrefersReadyFilesystemContainer(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppFilesystemTestServer(t, true)

	olderPod := kubePodInfo{}
	olderPod.Metadata.Name = "older-ready"
	olderPod.Metadata.CreationTimestamp = time.Now().UTC().Add(-2 * time.Minute)
	olderPod.Status.Phase = "Running"
	olderPod.Status.ContainerStatuses = []kubeContainerStatus{{
		Name:  runtime.AppWorkspaceContainerName,
		Ready: true,
		State: kubeRuntimeState{Running: &struct{}{}},
	}}

	newerPod := kubePodInfo{}
	newerPod.Metadata.Name = "newer-pending"
	newerPod.Metadata.CreationTimestamp = time.Now().UTC().Add(-1 * time.Minute)
	newerPod.Status.Phase = "Running"
	newerPod.Status.ContainerStatuses = []kubeContainerStatus{{
		Name:  runtime.AppWorkspaceContainerName,
		Ready: false,
		State: kubeRuntimeState{Waiting: &kubeStateDetail{Reason: "ContainerCreating", Message: "workspace sidecar is starting"}},
	}}

	server.newFilesystemPodLister = func(string) (filesystemPodLister, error) {
		return fakeFilesystemPodLister{pods: []kubePodInfo{olderPod, newerPod}}, nil
	}
	runner := &fakeFilesystemExecRunner{
		outputs: [][]byte{
			[]byte("4\t644\t1700000001\ntest"),
		},
	}
	server.filesystemExecRunner = runner

	mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/filesystem/file?path=/workspace/file.txt", apiKey, nil, http.StatusOK)
	testkit.Requiref(t, len(runner.calls) == 1, "expected 1 filesystem exec call, got %d", len(runner.calls))
	if runner.calls[0].podName != olderPod.Metadata.Name {
		t.Fatalf("expected ready pod %q, got %q", olderPod.Metadata.Name, runner.calls[0].podName)
	}
}

func TestAppFilesystemReturnsConflictWhenFilesystemContainerIsNotReady(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppFilesystemTestServer(t, true)

	pod := kubePodInfo{}
	pod.Metadata.Name = "demo-pod"
	pod.Metadata.CreationTimestamp = time.Now().UTC()
	pod.Status.Phase = "Running"
	pod.Status.ContainerStatuses = []kubeContainerStatus{{
		Name:  runtime.AppWorkspaceContainerName,
		Ready: false,
		State: kubeRuntimeState{Waiting: &kubeStateDetail{Reason: "ContainerCreating", Message: "sidecar is booting"}},
	}}

	server.newFilesystemPodLister = func(string) (filesystemPodLister, error) {
		return fakeFilesystemPodLister{pods: []kubePodInfo{pod}}, nil
	}
	server.filesystemExecRunner = &fakeFilesystemExecRunner{}

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/filesystem/file?path=/workspace/file.txt", apiKey, nil, http.StatusConflict)

	var response struct {
		Error string `json:"error"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, strings.Contains(strings.ToLower(response.Error), "not ready"), "expected not ready error, got %q", response.Error)
}

func TestRunAppFilesystemMutationDoesNotReplay(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{name: "write", data: []byte("content")},
		{name: "mkdir"},
		{name: "recursive delete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lost := filesystemOutcomeUnknown{cause: errors.New("execution acknowledgement lost")}
			runner := &fakeFilesystemExecRunner{errs: []error{lost}, outputs: [][]byte{[]byte("would run twice")}}
			server := &Server{filesystemExecRunner: runner}
			_, err := server.runAppFilesystemMutation(context.Background(), appFilesystemTarget{}, tc.data, tc.name)
			var apiError *filesystemAPIError
			testkit.Requiref(t, !(!errors.As(err, &apiError) || !strings.Contains(apiError.Message, "outcome is unknown")), "want explicit unknown outcome, got %v", err)
			testkit.Requiref(t, !(len(runner.calls) != 1 || !runner.calls[0].mutation), "want one mutation dispatch, got %+v", runner.calls)
			response := httptest.NewRecorder()
			writeFilesystemError(response, err)
			var body httpx.ErrorResponse
			mustDecodeJSON(t, response, &body)
			testkit.Requiref(t, !(response.Code != http.StatusConflict || body.Code != "filesystem_outcome_unknown" || body.Retryable), "must not advertise the unknown operation as retryable: %d %+v", response.Code, body)
		})
	}
}

func TestFilesystemMutationTransportDoesNotFollowRedirect(t *testing.T) {
	t.Parallel()
	var source, redirect atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/other" {
			redirect.Add(1)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		source.Add(1)
		http.Redirect(w, r, "/other", http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	dest, err := url.Parse(server.URL)
	mustNoErr(t, err)
	stream, err := newKubeFilesystemExecExecutor(&rest.Config{Host: server.URL}, dest, true)
	mustNoErr(t, err)
	testkit.Require(t, stream.StreamWithContext(t.Context(), remotecommand.StreamOptions{}) != nil, "redirect must not be accepted")
	if source.Load() != 1 || redirect.Load() != 0 {
		t.Fatalf("want a single POST and no redirect, got %d POST and %d redirects", source.Load(), redirect.Load())
	}
}

func TestRunAppFilesystemCommandRetriesTransientErrors(t *testing.T) {
	t.Parallel()

	runner := &fakeFilesystemExecRunner{
		errs: []error{
			errors.New("kubernetes exec pod demo-pod container fugue-workspace failed: unexpected EOF"),
			errors.New("kubernetes exec pod demo-pod container fugue-workspace failed: apiserver not ready"),
		},
		outputs: [][]byte{
			[]byte("ok"),
		},
	}
	server := &Server{filesystemExecRunner: runner}

	out, err := server.runAppFilesystemCommand(
		context.Background(),
		appFilesystemTarget{
			namespace:     "tenant-demo",
			podName:       "demo-pod",
			containerName: runtime.AppWorkspaceContainerName,
		},
		nil,
		"sh",
		"-lc",
		"echo ok",
	)
	mustNoErr(t, err)
	testkit.Requiref(t, string(out) == "ok", "expected output ok, got %q", string(out))
	testkit.Requiref(t, len(runner.calls) == 3, "expected 3 filesystem exec attempts, got %d", len(runner.calls))
}

func TestMapFilesystemExecErrorClassifiesTransientFailures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		message    string
		statusCode int
	}{
		{
			name:       "container not found",
			message:    "kubernetes exec pod demo-pod container fugue-workspace failed: container not found",
			statusCode: http.StatusConflict,
		},
		{
			name:       "unexpected eof",
			message:    "kubernetes exec pod demo-pod container fugue-workspace failed: unexpected EOF",
			statusCode: http.StatusServiceUnavailable,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := mapFilesystemExecError(errors.New(tc.message))
			var apiErr *filesystemAPIError
			testkit.Requiref(t, errors.As(err, &apiErr), "expected filesystemAPIError, got %T", err)
			testkit.Requiref(t, apiErr.StatusCode == tc.statusCode, "expected status %d, got %d", tc.statusCode, apiErr.StatusCode)
		})
	}
}

func TestAppFilesystemReadsPersistentStorageFileMountViaSidecar(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppFilesystemPersistentStorageTestServer(t)

	pod := kubePodInfo{}
	pod.Metadata.Name = "demo-pod"
	pod.Metadata.CreationTimestamp = time.Now().UTC()
	pod.Status.Phase = "Running"

	server.newFilesystemPodLister = func(string) (filesystemPodLister, error) {
		return fakeFilesystemPodLister{pods: []kubePodInfo{pod}}, nil
	}
	runner := &fakeFilesystemExecRunner{
		outputs: [][]byte{
			[]byte("12\t644\t1700000001\nproviders: []"),
		},
	}
	server.filesystemExecRunner = runner

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/filesystem/file?path=/home/api.yaml", apiKey, nil, http.StatusOK)

	var response struct {
		Path          string `json:"path"`
		WorkspaceRoot string `json:"workspace_root"`
		Content       string `json:"content"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Path == "/home/api.yaml", "unexpected file path %q", response.Path)
	testkit.Requiref(t, response.WorkspaceRoot == "/home/api.yaml", "expected persistent storage root /home/api.yaml, got %q", response.WorkspaceRoot)
	testkit.Requiref(t, response.Content == "providers: []", "unexpected file content %q", response.Content)
	testkit.Requiref(t, len(runner.calls) == 1, "expected 1 filesystem exec call, got %d", len(runner.calls))
	if runner.calls[0].container != runtime.AppWorkspaceContainerName {
		t.Fatalf("expected persistent storage sidecar container %q, got %q", runtime.AppWorkspaceContainerName, runner.calls[0].container)
	}
	if got := runner.calls[0].command[len(runner.calls[0].command)-2:]; strings.Join(got, ",") != "/home/api.yaml,262144" {
		t.Fatalf("unexpected read command args: %v", got)
	}
}

func TestCreateAppRejectsDirectSharedPersistentStorage(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Filesystem Direct Shared Persistent Storage Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "worker-1", model.RuntimeTypeManagedOwned, "https://runtime.example.com", nil)
	mustNoErr(t, err)
	_, err = s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: runtimeObj.ID,
		PersistentStorage: &model.AppPersistentStorageSpec{
			Mode:          model.AppPersistentStorageModeSharedProjectRWX,
			SharedSubPath: "sessions/session-123",
			Mounts: []model.AppPersistentStorageMount{
				{
					Kind: model.AppPersistentStorageMountKindDirectory,
					Path: "/workspace",
				},
			},
		},
	})
	testkit.Requiref(t, errors.Is(err, store.ErrInvalidInput), "expected invalid input for disabled shared_project_rwx, got %v", err)
}

func setupAppFilesystemTestServer(t *testing.T, withWorkspace bool) (*store.Store, *Server, string, model.App) {
	return setupAppFilesystemTestServerForRuntime(t, withWorkspace, "")
}

func setupAppFilesystemPersistentStorageTestServer(t *testing.T) (*store.Store, *Server, string, model.App) {
	t.Helper()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Filesystem Persistent Storage Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "worker-1", model.RuntimeTypeManagedOwned, "https://runtime.example.com", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: runtimeObj.ID,
		PersistentStorage: &model.AppPersistentStorageSpec{
			Mounts: []model.AppPersistentStorageMount{
				{
					Kind:        model.AppPersistentStorageMountKindFile,
					Path:        "/home/api.yaml",
					SeedContent: "providers: []\n",
				},
			},
		},
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	return s, server, apiKey, app
}

func setupAppFilesystemTestServerForRuntime(t *testing.T, withWorkspace bool, runtimeID string) (*store.Store, *Server, string, model.App) {
	t.Helper()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Filesystem Test Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	if strings.TrimSpace(runtimeID) == "" {
		runtimeObj, _, err := s.CreateRuntime(tenant.ID, "worker-1", model.RuntimeTypeManagedOwned, "https://runtime.example.com", nil)
		mustNoErr(t, err)
		runtimeID = runtimeObj.ID
	}
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	spec := model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: runtimeID,
	}
	if withWorkspace {
		spec.Workspace = &model.AppWorkspaceSpec{}
	}
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", spec)
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	return s, server, apiKey, app
}

func encodeFilesystemTreeLine(name, entryPath, kind string, size int64, mode int32, modifiedAt time.Time, hasChildren bool) string {
	return strings.Join([]string{
		base64.StdEncoding.EncodeToString([]byte(name)),
		base64.StdEncoding.EncodeToString([]byte(entryPath)),
		kind,
		strconv.FormatInt(size, 10),
		strconv.FormatInt(int64(mode), 8),
		strconv.FormatInt(modifiedAt.Unix(), 10),
		strconv.FormatBool(hasChildren),
	}, "\t")
}
