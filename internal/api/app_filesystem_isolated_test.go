package api

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/workloadidentity"
	"fugue/internal/workspacefs"
)

type fakeIsolatedFilesystemExecutor struct {
	calls []isolatedFilesystemOperation
	fn    func(context.Context, isolatedFilesystemOperation) (workspacefs.HelperResponse, []byte, error)
}

func (f *fakeIsolatedFilesystemExecutor) ExecuteIsolatedFilesystem(ctx context.Context, op isolatedFilesystemOperation) (workspacefs.HelperResponse, []byte, error) {
	f.calls = append(f.calls, op)
	if f.fn == nil {
		return workspacefs.HelperResponse{}, nil, errors.New("unexpected isolated filesystem call")
	}
	return f.fn(ctx, op)
}

func TestIsolatedFilesystemCRUDAndBoundaryChecks(t *testing.T) {
	t.Parallel()

	st, server, apiKey, app := setupAppFilesystemTestServer(t, true)
	pod := kubePodInfo{}
	pod.Metadata.Name = "demo-pod"
	pod.Metadata.UID = "pod-uid-1"
	pod.Metadata.CreationTimestamp = time.Now().UTC()
	pod.Status.Phase = "Running"
	pod.Status.ContainerStatuses = []kubeContainerStatus{{
		Name:  runtime.AppWorkspaceContainerName,
		Ready: true,
		State: kubeRuntimeState{Running: &struct{}{}},
	}}

	server.newFilesystemPodLister = func(string) (filesystemPodLister, error) {
		return fakeFilesystemPodLister{pods: []kubePodInfo{pod}}, nil
	}

	execFake := &fakeIsolatedFilesystemExecutor{
		fn: func(_ context.Context, op isolatedFilesystemOperation) (workspacefs.HelperResponse, []byte, error) {
			if op.ContainerName != runtime.AppWorkspaceContainerName {
				t.Fatalf("expected sidecar %q, got %q", runtime.AppWorkspaceContainerName, op.ContainerName)
			}
			switch op.Request.Operation {
			case workspacefs.OpTree:
				return workspacefs.HelperResponse{
					OK: true,
					Entries: []workspacefs.TreeEntry{
						{Name: "notes", Relative: "notes", Kind: "dir", Mode: 0o755, ModifiedAt: time.Unix(1700000000, 0).UTC(), HasChildren: true},
						{Name: "hello.txt", Relative: "hello.txt", Kind: "file", Size: 5, Mode: 0o644, ModifiedAt: time.Unix(1700000001, 0).UTC()},
						{Name: "link", Relative: "link", Kind: "symlink", Mode: 0o777, ModifiedAt: time.Unix(1700000002, 0).UTC()},
					},
				}, nil, nil
			case workspacefs.OpRead:
				if op.Request.RelativePath == "missing.txt" {
					return workspacefs.HelperResponse{OK: false, ErrorCode: workspacefs.ErrorCodeNotFound, Error: "path not found"}, nil, nil
				}
				if op.Request.RelativePath == "escape" {
					return workspacefs.HelperResponse{OK: false, ErrorCode: workspacefs.ErrorCodeProtected, Error: "protected filesystem path"}, nil, nil
				}
				return workspacefs.HelperResponse{
					OK: true, Size: 5, Mode: 0o644, ModifiedAt: time.Unix(1700000001, 0).UTC(), ContentLen: 5,
				}, []byte("hello"), nil
			case workspacefs.OpWrite:
				return workspacefs.HelperResponse{
					OK: true, Size: int64(len(op.Data)), Mode: 0o640, ModifiedAt: time.Unix(1700000003, 0).UTC(),
				}, nil, nil
			case workspacefs.OpMkdir:
				return workspacefs.HelperResponse{
					OK: true, Size: 0, Mode: 0o755, ModifiedAt: time.Unix(1700000004, 0).UTC(),
				}, nil, nil
			case workspacefs.OpDelete:
				return workspacefs.HelperResponse{OK: true, Deleted: true}, nil, nil
			default:
				return workspacefs.HelperResponse{}, nil, errors.New("unexpected op")
			}
		},
	}
	server.isolatedFilesystem = execFake

	// 1. Tree omits symlinks and returns business root.
	res := performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/filesystem/tree", apiKey, nil)
	if res.Code != http.StatusOK {
		t.Fatalf("tree status=%d body=%s", res.Code, res.Body.String())
	}
	var treeBody struct {
		Pod           string               `json:"pod"`
		Path          string               `json:"path"`
		WorkspaceRoot string               `json:"workspace_root"`
		Entries       []appFilesystemEntry `json:"entries"`
	}
	mustDecodeJSON(t, res, &treeBody)
	if treeBody.Pod != "demo-pod" || treeBody.Path != "/workspace" || treeBody.WorkspaceRoot != "/workspace" || len(treeBody.Entries) != 2 {
		t.Fatalf("unexpected tree response: %+v", treeBody)
	}

	// 2. Read regular file succeeds.
	res = performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/filesystem/file?path=/workspace/hello.txt", apiKey, nil)
	if res.Code != http.StatusOK {
		t.Fatalf("read status=%d body=%s", res.Code, res.Body.String())
	}

	// 3. Rejects protected runtime, secret, and reserved platform paths before calling helper.
	callsBefore := len(execFake.calls)
	for _, blocked := range []string{"/proc/1/environ", "/run/secrets/token", "/workspace/.fugue-workspace-state/meta"} {
		res = performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/filesystem/file?path="+url.QueryEscape(blocked), apiKey, nil)
		if res.Code != http.StatusForbidden && res.Code != http.StatusBadRequest {
			t.Fatalf("expected 403/400 for blocked path %q, got %d body=%s", blocked, res.Code, res.Body.String())
		}
	}
	if len(execFake.calls) != callsBefore {
		t.Fatalf("blocked paths should not invoke helper; got %d extra calls", len(execFake.calls)-callsBefore)
	}

	// 4. Helper-detected symlink/protected path maps to 403.
	res = performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/filesystem/file?path=/workspace/escape", apiKey, nil)
	if res.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for symlink escape, got %d body=%s", res.Code, res.Body.String())
	}

	// 5. Write, mkdir, delete succeed and emit correlated audit records.
	res = performJSONRequest(t, server, http.MethodPut, "/v1/apps/"+app.ID+"/filesystem/file", apiKey, map[string]any{
		"path":          "/workspace/notes/new.txt",
		"content":       base64.StdEncoding.EncodeToString([]byte("hi")),
		"encoding":      "base64",
		"mode":          0o640,
		"mkdir_parents": true,
	})
	if res.Code != http.StatusOK {
		t.Fatalf("write status=%d body=%s", res.Code, res.Body.String())
	}
	reqID := res.Header().Get("X-Request-ID")
	events, err := st.ListAuditEventsByRequest(app.TenantID, false, 10, app.ProjectID, reqID)
	if err != nil || len(events) != 2 {
		t.Fatalf("expected 2 audit events (started+succeeded), got %+v err=%v", events, err)
	}

	res = performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/filesystem/directory", apiKey, map[string]any{
		"path": "/workspace/sub", "parents": true, "mode": 0o755,
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("mkdir status=%d body=%s", res.Code, res.Body.String())
	}

	res = performJSONRequest(t, server, http.MethodDelete, "/v1/apps/"+app.ID+"/filesystem?path=/workspace/sub&recursive=true", apiKey, nil)
	if res.Code != http.StatusOK {
		t.Fatalf("delete status=%d body=%s", res.Code, res.Body.String())
	}

	// 6. Lost mutation acknowledgement returns non-retryable 409 filesystem_outcome_unknown.
	execFake.fn = func(_ context.Context, _ isolatedFilesystemOperation) (workspacefs.HelperResponse, []byte, error) {
		return workspacefs.HelperResponse{}, nil, filesystemOutcomeUnknown{cause: errors.New("stream reset")}
	}
	res = performJSONRequest(t, server, http.MethodPut, "/v1/apps/"+app.ID+"/filesystem/file", apiKey, map[string]any{
		"path": "/workspace/notes/new.txt", "content": "x",
	})
	var unknown httpx.ErrorResponse
	mustDecodeJSON(t, res, &unknown)
	if res.Code != http.StatusConflict || unknown.Code != "filesystem_outcome_unknown" || unknown.Retryable {
		t.Fatalf("expected non-retryable 409 filesystem_outcome_unknown, got %d %+v", res.Code, unknown)
	}
}

func TestIsolatedFilesystemWorkloadIdentityAuthorization(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "isolated-fs-workload")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}
	tenant, err := s.CreateTenant("Workload FS Tenant")
	if err != nil {
		t.Fatal(err)
	}
	project, err := s.CreateProject(tenant.ID, "Project A", "")
	if err != nil {
		t.Fatal(err)
	}
	gateway, err := s.CreateApp(tenant.ID, project.ID, "gateway", "", model.AppSpec{
		Image:     "ghcr.io/example/gateway:latest",
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		PersistentStorage: &model.AppPersistentStorageSpec{
			Mode: model.AppPersistentStorageModeDedicatedPVC,
			Mounts: []model.AppPersistentStorageMount{
				{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := s.CreateApp(tenant.ID, project.ID, "sibling", "", model.AppSpec{
		Image:     "ghcr.io/example/sibling:latest",
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		PersistentStorage: &model.AppPersistentStorageSpec{
			Mode: model.AppPersistentStorageModeDedicatedPVC,
			Mounts: []model.AppPersistentStorageMount{
				{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	authenticator := auth.New(s, "signing-secret")
	authenticator.WorkloadIdentitySigningKey = "signing-secret"
	server := NewServer(s, authenticator, nil, ServerConfig{
		AppBaseDomain:    "apps.example.com",
		RegistryPushBase: "registry.internal.example",
	})
	pod := kubePodInfo{}
	pod.Metadata.Name = "work-pod"
	pod.Status.Phase = "Running"
	pod.Status.ContainerStatuses = []kubeContainerStatus{{
		Name:  runtime.AppWorkspaceContainerName,
		Ready: true,
		State: kubeRuntimeState{Running: &struct{}{}},
	}}
	server.newFilesystemPodLister = func(string) (filesystemPodLister, error) {
		return fakeFilesystemPodLister{pods: []kubePodInfo{pod}}, nil
	}
	server.isolatedFilesystem = &fakeIsolatedFilesystemExecutor{
		fn: func(_ context.Context, op isolatedFilesystemOperation) (workspacefs.HelperResponse, []byte, error) {
			switch op.Request.Operation {
			case workspacefs.OpTree:
				return workspacefs.HelperResponse{OK: true, Entries: []workspacefs.TreeEntry{}}, nil, nil
			case workspacefs.OpWrite:
				return workspacefs.HelperResponse{OK: true, Size: int64(len(op.Data)), Mode: 0o644, ModifiedAt: time.Now().UTC()}, nil, nil
			default:
				return workspacefs.HelperResponse{OK: true, Size: 2, Mode: 0o644, ModifiedAt: time.Now().UTC(), ContentLen: 2}, []byte("ok"), nil
			}
		},
	}

	managerToken := setAndIssueWorkloadToken(t, server, gateway, workloadidentity.ModeChildManager)

	// Create a directly managed child app.
	importRes := performJSONRequest(t, server, http.MethodPost, "/v1/apps/import-image", managerToken, map[string]any{
		"image_ref":    "ghcr.io/example/session:1.0",
		"name":         "child-session",
		"service_port": 8080,
		"network_mode": model.AppNetworkModeInternal,
		"persistent_storage": map[string]any{
			"mode":   model.AppPersistentStorageModeDedicatedPVC,
			"mounts": []map[string]any{{"kind": "directory", "path": "/workspace"}},
		},
	})
	if importRes.Code != http.StatusAccepted {
		t.Fatalf("import child failed: %d %s", importRes.Code, importRes.Body.String())
	}
	var imported struct {
		App model.App `json:"app"`
	}
	mustDecodeJSON(t, importRes, &imported)
	child := imported.App
	childToken := setAndIssueWorkloadToken(t, server, child, workloadidentity.ModeSelf)

	// Child manager can read & write its directly created child's business storage.
	if res := performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+child.ID+"/filesystem/tree?path=/workspace", managerToken, nil); res.Code != http.StatusOK {
		t.Fatalf("child manager tree on child failed: %d %s", res.Code, res.Body.String())
	}
	if res := performJSONRequest(t, server, http.MethodPut, "/v1/apps/"+child.ID+"/filesystem/file", managerToken, map[string]any{"path": "/workspace/a.txt", "content": "hi"}); res.Code != http.StatusOK {
		t.Fatalf("child manager write on child failed: %d %s", res.Code, res.Body.String())
	}

	// Child manager MUST be denied on same-project sibling (403 + audit).
	sibRes := performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+sibling.ID+"/filesystem/tree?path=/data", managerToken, nil)
	if sibRes.Code != http.StatusForbidden {
		t.Fatalf("child manager must be denied on sibling, got %d %s", sibRes.Code, sibRes.Body.String())
	}
	sibReqID := sibRes.Header().Get("X-Request-ID")
	if !validAuditRequestID(sibReqID) {
		t.Fatal("sibling denial missing X-Request-ID")
	}
	sibEvents, err := s.ListAuditEventsByRequest(tenant.ID, false, 10, project.ID, sibReqID)
	if err != nil || len(sibEvents) != 1 || sibEvents[0].Metadata["outcome"] != "denied" || sibEvents[0].TargetID != sibling.ID {
		t.Fatalf("sibling denial not audited: %+v err=%v", sibEvents, err)
	}

	// Self workload can read own business storage, cannot mutate, and cannot access gateway or sibling.
	if res := performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+child.ID+"/filesystem/file?path=/workspace/a.txt", childToken, nil); res.Code != http.StatusOK {
		t.Fatalf("self read on own storage failed: %d %s", res.Code, res.Body.String())
	}
	if res := performJSONRequest(t, server, http.MethodPut, "/v1/apps/"+child.ID+"/filesystem/file", childToken, map[string]any{"path": "/workspace/a.txt", "content": "nope"}); res.Code != http.StatusForbidden {
		t.Fatalf("self workload must not mutate files, got %d %s", res.Code, res.Body.String())
	}
	if res := performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+gateway.ID+"/filesystem/tree?path=/data", childToken, nil); res.Code != http.StatusForbidden {
		t.Fatalf("child must not read gateway files, got %d", res.Code)
	}
	if res := performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+sibling.ID+"/filesystem/tree?path=/data", childToken, nil); res.Code != http.StatusForbidden {
		t.Fatalf("child must not read sibling files, got %d", res.Code)
	}

	// Workload token on a stateless app fails closed with 503 (never falls back to container rootfs).
	stateless, err := s.CreateApp(tenant.ID, project.ID, "stateless", "", model.AppSpec{
		Image: "ghcr.io/example/stateless:latest", Replicas: 1, RuntimeID: "runtime_managed_shared",
	})
	if err != nil {
		t.Fatal(err)
	}
	statelessToken := setAndIssueWorkloadToken(t, server, stateless, workloadidentity.ModeSelf)
	if res := performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+stateless.ID+"/filesystem/tree", statelessToken, nil); res.Code != http.StatusServiceUnavailable || !strings.Contains(res.Body.String(), "container rootfs access is disabled") {
		t.Fatalf("expected 503 for workload stateless app rootfs access, got %d %s", res.Code, res.Body.String())
	}
}

func TestParseIsolatedFilesystemOutput(t *testing.T) {
	t.Parallel()
	raw := []byte(filesystemHelperReadyMarker + `{"ok":true,"size":5,"mode":420,"content_len":5}` + "\nhello")
	resp, body, err := parseIsolatedFilesystemOutput(raw)
	if err != nil || !resp.OK || resp.Size != 5 || string(body) != "hello" {
		t.Fatalf("unexpected parse result: resp=%+v body=%q err=%v", resp, body, err)
	}
	if _, _, err := parseIsolatedFilesystemOutput([]byte("missing marker\n")); err == nil {
		t.Fatal("expected error for missing ready marker")
	}
}

func TestRunIsolatedFilesystemHelperStreamTwoPhaseHandshake(t *testing.T) {
	t.Parallel()

	helperBytes := []byte("ELF-STATIC-HELPER-BYTES")
	reqHeader := []byte(`{"operation":"read","root_path":"/workspace","relative_path":"a.txt","max_bytes":10}` + "\n")

	resp, body, err := runIsolatedFilesystemHelperStream(
		context.Background(),
		"demo-pod",
		false,
		helperBytes,
		reqHeader,
		nil,
		func(_ context.Context, stdin io.Reader, stdout, _ io.Writer) error {
			// Phase 1: must receive exact helper bytes before emitting ready marker.
			gotHelper := make([]byte, len(helperBytes))
			if _, err := io.ReadFull(stdin, gotHelper); err != nil {
				return err
			}
			if string(gotHelper) != string(helperBytes) {
				return errors.New("helper mismatch")
			}
			if _, err := stdout.Write([]byte(filesystemHelperReadyMarker)); err != nil {
				return err
			}
			// Phase 2: receive request header after ready marker.
			gotReq, err := io.ReadAll(stdin)
			if err != nil {
				return err
			}
			if string(gotReq) != string(reqHeader) {
				return errors.New("request header mismatch: " + string(gotReq))
			}
			_, err = stdout.Write([]byte(`{"ok":true,"size":5,"mode":420,"content_len":5}` + "\nhello"))
			return err
		},
	)
	if err != nil {
		t.Fatalf("two-phase stream failed: %v", err)
	}
	if !resp.OK || resp.Size != 5 || string(body) != "hello" {
		t.Fatalf("unexpected response: resp=%+v body=%q", resp, body)
	}
}

func TestFilesystemDualPolicyRoutingAndProtections(t *testing.T) {
	t.Parallel()

	st, server, apiKey, wsApp := setupAppFilesystemTestServer(t, true)
	server.auth = auth.New(st, "signing-secret")
	server.auth.WorkloadIdentitySigningKey = "signing-secret"
	statelessApp, err := st.CreateApp(wsApp.TenantID, wsApp.ProjectID, "stateless-service", "", model.AppSpec{
		Image:     "example.com/service:v1",
		RuntimeID: wsApp.Spec.RuntimeID,
		Replicas:  1,
		Ports:     []int{8080},
		Files: []model.AppFile{
			{Path: "/app/secret.key", Content: "top-secret", Secret: true},
		},
	})
	if err != nil {
		t.Fatalf("create stateless app: %v", err)
	}

	pod := kubePodInfo{}
	pod.Metadata.Name = "service-pod-1"
	pod.Metadata.UID = "pod-uid-dual"
	pod.Metadata.CreationTimestamp = time.Now().UTC()
	pod.Status.Phase = "Running"
	pod.Status.ContainerStatuses = []kubeContainerStatus{
		{Name: wsApp.Name, Ready: true, State: kubeRuntimeState{Running: &struct{}{}}},
		{Name: statelessApp.Name, Ready: true, State: kubeRuntimeState{Running: &struct{}{}}},
		{Name: runtime.AppWorkspaceContainerName, Ready: true, State: kubeRuntimeState{Running: &struct{}{}}},
	}
	server.newFilesystemPodLister = func(string) (filesystemPodLister, error) {
		return fakeFilesystemPodLister{pods: []kubePodInfo{pod}}, nil
	}

	isolatedFake := &fakeIsolatedFilesystemExecutor{
		fn: func(_ context.Context, op isolatedFilesystemOperation) (workspacefs.HelperResponse, []byte, error) {
			if op.Request.Operation == workspacefs.OpTree {
				return workspacefs.HelperResponse{
					OK: true,
					Entries: []workspacefs.TreeEntry{
						{Name: "data.txt", Relative: "data.txt", Kind: "file", Size: 4, Mode: 0o644, ModifiedAt: time.Unix(1700000000, 0).UTC()},
					},
				}, nil, nil
			}
			return workspacefs.HelperResponse{
				OK: true, Size: 4, Mode: 0o644, ModifiedAt: time.Unix(1700000000, 0).UTC(), ContentLen: 4,
			}, []byte("data"), nil
		},
	}
	server.isolatedFilesystem = isolatedFake

	mainExec := &fakeFilesystemExecRunner{
		outputs: [][]byte{
			[]byte(encodeFilesystemTreeLine("app", "/app", "dir", 4096, 0o755, time.Unix(1700000000, 0).UTC(), true) + "\n" +
				encodeFilesystemTreeLine("hosts", "/etc/hosts", "file", 12, 0o644, time.Unix(1700000001, 0).UTC(), false) + "\n"),
			[]byte("12\t644\t1700000001\nservice-body"),
			[]byte("5\t644\t1700000002\n"),
			[]byte("4096\t755\t1700000003\n"),
			[]byte(""),
			[]byte("9\t644\t1700000004\nlive-file"),
		},
	}
	server.filesystemExecRunner = mainExec

	// 1. Tenant/admin on stateless app lists /, reads, writes, mkdirs, deletes via main container.
	res := performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+statelessApp.ID+"/filesystem/tree?depth=1", apiKey, nil)
	if res.Code != http.StatusOK {
		t.Fatalf("stateless tree status=%d body=%s", res.Code, res.Body.String())
	}
	if len(isolatedFake.calls) != 0 {
		t.Fatalf("stateless app tree should not invoke workspace helper, got %d calls", len(isolatedFake.calls))
	}
	if len(mainExec.calls) != 1 || mainExec.calls[0].container != statelessApp.Name {
		t.Fatalf("expected main container exec for stateless tree, got %+v", mainExec.calls)
	}

	res = performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+statelessApp.ID+"/filesystem/file?path=/app/config.json", apiKey, nil)
	if res.Code != http.StatusOK || !strings.Contains(res.Body.String(), "service-body") {
		t.Fatalf("stateless read status=%d body=%s", res.Code, res.Body.String())
	}
	res = performJSONRequest(t, server, http.MethodPut, "/v1/apps/"+statelessApp.ID+"/filesystem/file", apiKey, map[string]any{
		"path": "/tmp/note.txt", "content": "hello",
	})
	if res.Code != http.StatusOK {
		t.Fatalf("stateless write status=%d body=%s", res.Code, res.Body.String())
	}
	res = performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+statelessApp.ID+"/filesystem/directory", apiKey, map[string]any{
		"path": "/tmp/sub", "parents": true,
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("stateless mkdir status=%d body=%s", res.Code, res.Body.String())
	}
	res = performJSONRequest(t, server, http.MethodDelete, "/v1/apps/"+statelessApp.ID+"/filesystem?path=/tmp/sub&recursive=true", apiKey, nil)
	if res.Code != http.StatusOK {
		t.Fatalf("stateless delete status=%d body=%s", res.Code, res.Body.String())
	}

	// 2. Tenant/admin on stateless app is blocked from /proc, /var/run/secrets, and secret:true files.
	mainCallsBefore := len(mainExec.calls)
	for _, protected := range []string{"/proc/1/environ", "/var/run/secrets/kubernetes.io/serviceaccount/token", "/app/secret.key"} {
		res = performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+statelessApp.ID+"/filesystem/file?path="+url.QueryEscape(protected), apiKey, nil)
		if res.Code != http.StatusForbidden {
			t.Fatalf("expected 403 for protected path %q, got %d body=%s", protected, res.Code, res.Body.String())
		}
	}
	if len(mainExec.calls) != mainCallsBefore {
		t.Fatalf("protected paths must not invoke main container exec")
	}

	// 3. Tenant/admin on persistent-workspace app uses isolated helper for default root & /workspace,
	// and main container exec for explicit container-rootfs paths outside /workspace.
	res = performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+wsApp.ID+"/filesystem/tree", apiKey, nil)
	if res.Code != http.StatusOK || len(isolatedFake.calls) != 1 {
		t.Fatalf("expected workspace tree via isolated helper: status=%d calls=%d body=%s", res.Code, len(isolatedFake.calls), res.Body.String())
	}
	res = performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+wsApp.ID+"/filesystem/file?path=/app/live.txt", apiKey, nil)
	if res.Code != http.StatusOK || !strings.Contains(res.Body.String(), "live-file") {
		t.Fatalf("expected explicit rootfs read via main container: status=%d body=%s", res.Code, res.Body.String())
	}
	if len(isolatedFake.calls) != 1 {
		t.Fatalf("explicit rootfs read should not invoke isolated helper, got %d calls", len(isolatedFake.calls))
	}

	// 4. Workload credential NEVER falls back to main container exec:
	// sibling app -> 403, own container rootfs -> 403, stateless own app -> 503.
	wsToken := setAndIssueWorkloadToken(t, server, wsApp, workloadidentity.ModeSelf)
	statelessToken := setAndIssueWorkloadToken(t, server, statelessApp, workloadidentity.ModeSelf)

	mainCallsBefore = len(mainExec.calls)
	res = performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+statelessApp.ID+"/filesystem/tree", wsToken, nil)
	if res.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for workload sibling access, got %d body=%s", res.Code, res.Body.String())
	}
	res = performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+wsApp.ID+"/filesystem/file?path=/etc/passwd", wsToken, nil)
	if res.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for workload container rootfs read, got %d body=%s", res.Code, res.Body.String())
	}
	res = performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+statelessApp.ID+"/filesystem/tree", statelessToken, nil)
	if res.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for workload on stateless app, got %d body=%s", res.Code, res.Body.String())
	}
	if len(mainExec.calls) != mainCallsBefore {
		t.Fatalf("workload credentials must never invoke main container exec")
	}

	// 5. Missing POSIX shell (distroless/scratch image) maps to 422 instead of 500.
	mainExec.errs = []error{errors.New(`OCI runtime exec failed: exec failed: unable to start container process: exec: "sh": executable file not found in $PATH`)}
	res = performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+statelessApp.ID+"/filesystem/tree?depth=1", apiKey, nil)
	if res.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for missing shell, got %d body=%s", res.Code, res.Body.String())
	}
}

func TestFilesystemNoLinksGuardBusyBoxCompatibility(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	realDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatalf("eval symlinks: %v", err)
	}
	filePath := filepath.Join(realDir, "hello.txt")
	if err := os.WriteFile(filePath, []byte("hi"), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}
	linkPath := filepath.Join(realDir, "link.txt")
	if err := os.Symlink(filePath, linkPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	// Simulate BusyBox where `realpath -e -- /path` fails with unrecognized option `-e`
	// and `realpath -- /path` also fails, while `readlink -f /path` succeeds.
	binDir := filepath.Join(realDir, "bin")
	if err := os.Mkdir(binDir, 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	realRealpath, err := exec.LookPath("realpath")
	if err != nil {
		t.Fatalf("lookpath realpath: %v", err)
	}
	busyboxRealpath := "#!/bin/sh\nfor arg do\n  case \"$arg\" in -*) exit 1 ;; esac\ndone\nexec " + realRealpath + " \"$@\"\n"
	if err := os.WriteFile(filepath.Join(binDir, "realpath"), []byte(busyboxRealpath), 0o755); err != nil {
		t.Fatalf("write fake realpath: %v", err)
	}

	runGuard := func(target string) (int, string) {
		cmd := exec.Command("sh", "-c", "set -eu\n"+filesystemNoLinksGuard()+"printf OK", "sh", target)
		cmd.Env = []string{"PATH=" + binDir + ":/usr/bin:/bin"}
		out, err := cmd.CombinedOutput()
		if err != nil {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) {
				return exitErr.ExitCode(), string(out)
			}
			t.Fatalf("exec guard failed: %v", err)
		}
		return 0, string(out)
	}

	if code, out := runGuard(filePath); code != 0 || out != "OK" {
		t.Fatalf("expected regular file to pass BusyBox guard, got code=%d out=%q", code, out)
	}
	if code, out := runGuard(linkPath); code != 49 || !strings.Contains(out, filesystemMarkerProtected) {
		t.Fatalf("expected symlink to be blocked by guard, got code=%d out=%q", code, out)
	}
	if code, out := runGuard(filepath.Join(realDir, "missing.txt")); code != 0 || out != "OK" {
		t.Fatalf("expected nonexistent path to pass guard, got code=%d out=%q", code, out)
	}
}
