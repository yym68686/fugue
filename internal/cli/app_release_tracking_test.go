package cli

import (
	"encoding/json"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRunAppReleaseTrackingSyncWaitsForAlreadyCurrentOperation(t *testing.T) {
	t.Parallel()
	operationPolls := 0
	appPolls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps":
			_, _ = w.Write([]byte(`{"apps":[{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"demo","spec":{"runtime_id":"runtime_managed_shared","replicas":1},"status":{"phase":"deploying","current_replicas":0}}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/apps/app_123/image-sync":
			_, _ = w.Write([]byte(`{"app_id":"app_123","digest":"sha256:abc123","changed":false,"already_current":true,"rollout_pending":true,"app_phase":"deploying","operation":{"id":"op_deploy","tenant_id":"tenant_123","app_id":"app_123","type":"deploy","status":"running"},"message":"tracked image digest already matches app desired source; active operation is still in progress"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/operations/op_deploy":
			operationPolls++
			_, _ = w.Write([]byte(`{"operation":{"id":"op_deploy","tenant_id":"tenant_123","app_id":"app_123","type":"deploy","status":"completed","result_message":"deployment ready"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps/app_123":
			appPolls++
			_, _ = w.Write([]byte(`{"app":{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"demo","spec":{"runtime_id":"runtime_managed_shared","replicas":1},"status":{"phase":"deployed","current_replicas":1,"last_operation_id":"op_deploy"}}}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()
	stdoutStr, _ := mustRunCLI(t, "--base-url", server.URL, "--token", "token", "app", "image", "tracking", "sync", "demo")
	testkit.Require(t, operationPolls != 0, "expected sync --wait to poll the returned operation")
	testkit.Require(t, appPolls != 0, "expected sync --wait to refresh app status after operation completion")
	out := stdoutStr
	testkit.ContainsAll(t, out, "operation_id=op_deploy", "app_phase=unknown")
	testkit.Requiref(t, !strings.Contains(out, "rollout_pending=true"), "expected rollout_pending to clear after wait, got %q", out)
}

func TestRunAppReleaseTrackingSyncWaitsForQueuedDeployAfterImport(t *testing.T) {
	t.Parallel()
	operationPolls := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps":
			_, _ = w.Write([]byte(`{"apps":[{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"demo","spec":{"runtime_id":"runtime_managed_shared","replicas":1},"status":{"phase":"deploying","current_replicas":0}}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/apps/app_123/image-sync":
			_, _ = w.Write([]byte(`{"app_id":"app_123","digest":"sha256:def456","changed":true,"already_current":false,"release_attempt":{"id":"rel_123","tenant_id":"tenant_123","project_id":"project_123","app_id":"app_123","trigger_type":"image_tracking_manual_sync","trigger_actor_type":"user","status":"importing","confidence":"evidence_backed","started_at":"2026-07-03T00:00:00Z","created_at":"2026-07-03T00:00:00Z","updated_at":"2026-07-03T00:00:00Z"},"operation":{"id":"op_import","tenant_id":"tenant_123","app_id":"app_123","type":"import","status":"pending"},"message":"tracked image digest changed; import queued"}`))
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/operations/"):
			opID := strings.TrimPrefix(r.URL.Path, "/v1/operations/")
			operationPolls[opID]++
			switch opID {
			case "op_import":
				_, _ = w.Write([]byte(`{"operation":{"id":"op_import","tenant_id":"tenant_123","app_id":"app_123","type":"import","status":"completed","queued_deploy_operation_id":"op_deploy","result_message":"build ready"}}`))
			case "op_deploy":
				_, _ = w.Write([]byte(`{"operation":{"id":"op_deploy","tenant_id":"tenant_123","app_id":"app_123","type":"deploy","status":"completed","result_message":"deployment ready"}}`))
			default:
				t.Fatalf("unexpected operation id %s", opID)
			}
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps/app_123":
			_, _ = w.Write([]byte(`{"app":{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"demo","spec":{"runtime_id":"runtime_managed_shared","replicas":1},"status":{"phase":"deployed","current_replicas":1,"last_operation_id":"op_deploy"}}}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()
	stdoutStr, _ := mustRunCLI(t, "--base-url", server.URL, "--token", "token", "app", "image", "tracking", "sync", "demo")
	testkit.Requiref(t, !(operationPolls["op_import"] == 0 || operationPolls["op_deploy"] == 0), "expected import and queued deploy to be polled, got %v", operationPolls)
	testkit.ContainsAll(t, stdoutStr, "operation_id=op_deploy", "release_attempt_id=rel_123", "release_attempt_status=importing", "phase=deploy_rollout")
}

func TestRunAppReleaseTrackingSyncRetriesAfterDeferredActiveOperation(t *testing.T) {
	t.Parallel()
	syncAttempts := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps":
			_, _ = w.Write([]byte(`{"apps":[{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"demo","spec":{"runtime_id":"runtime_managed_shared","replicas":1},"status":{"phase":"deploying","current_replicas":0}}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/apps/app_123/image-sync":
			syncAttempts++
			if syncAttempts == 1 {
				_, _ = w.Write([]byte(`{"app_id":"app_123","digest":"sha256:def456","changed":false,"already_current":false,"rollout_pending":true,"operation":{"id":"op_blocking","tenant_id":"tenant_123","app_id":"app_123","type":"deploy","status":"running"},"message":"app has an active operation; image sync was not queued"}`))
				return
			}
			_, _ = w.Write([]byte(`{"app_id":"app_123","digest":"sha256:def456","changed":false,"already_current":true,"app_phase":"deployed","message":"tracked image digest already matches app desired source"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/operations/op_blocking":
			_, _ = w.Write([]byte(`{"operation":{"id":"op_blocking","tenant_id":"tenant_123","app_id":"app_123","type":"deploy","status":"completed","result_message":"deployment ready"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps/app_123":
			_, _ = w.Write([]byte(`{"app":{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"demo","spec":{"runtime_id":"runtime_managed_shared","replicas":1},"status":{"phase":"deployed","current_replicas":1,"last_operation_id":"op_blocking"}}}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()
	stdoutStr, _ := mustRunCLI(t, "--base-url", server.URL, "--token", "token", "app", "image", "tracking", "sync", "demo")
	testkit.Requiref(t, syncAttempts == 2, "expected sync to retry after deferred active operation, got %d attempts", syncAttempts)
	testkit.Requiref(t, strings.Contains(stdoutStr, "already_current=true"), "expected final retry result, got %q", stdoutStr)
}

func TestTrafficShowUninitialized(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Error("traffic show attempted a write")
			w.WriteHeader(405)
			return
		}
		switch r.URL.Path {
		case "/v1/apps":
			_, _ = w.Write([]byte(`{"apps":[{"id":"app_123","name":"demo","tenant_id":"tenant_123","project_id":"project_123"}]}`))
		case "/v1/apps/app_123/traffic":
			_, _ = w.Write([]byte(`{"app_id":"app_123","state":"uninitialized"}`))
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	out, _ := mustRunCLI(t, "--base-url", server.URL, "--token", "token", "app", "traffic", "show", "demo", "--json")
	var view map[string]any
	mustNoErr(t, json.Unmarshal([]byte(out), &view))
	if _, ok := view["traffic"]; ok || view["state"] != "uninitialized" || view["observed_state"] != "unknown" {
		t.Fatalf("invented policy or delivery: %s", out)
	}
}

func TestRunAppReleaseTrafficSupportsStableReleaseFlag(t *testing.T) {
	t.Parallel()
	var gotPatch appTrafficPatchCLIRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps/app_123/traffic":
			t.Error("traffic set must leave omitted IDs to the locked writer")
		case r.Method == http.MethodPatch && r.URL.Path == "/v1/apps/app_123/traffic":
			mustNoErr(t, json.NewDecoder(r.Body).Decode(&gotPatch))
			_, _ = w.Write([]byte(`{"app_id":"app_123","traffic":{"id":"tp_123","tenant_id":"tenant_123","app_id":"app_123","mode":"single","stable_release_id":"apprel_stable","stable_weight":100,"candidate_weight":0}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps":
			_, _ = w.Write([]byte(`{"apps":[{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"demo","spec":{"runtime_id":"runtime_managed_shared","replicas":1},"status":{"phase":"deployed","current_replicas":1}}]}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()
	stdoutStr, _ := mustRunCLI(t, "--base-url", server.URL, "--token", "token", "app", "traffic", "set", "demo", "--stable-release", "apprel_stable", "--stable", "100", "--candidate", "0", "--mode", "single", "--json")
	testkit.Requiref(t, !(gotPatch.StableReleaseID != "apprel_stable" || gotPatch.CandidateReleaseID != "" || gotPatch.StableWeight == nil || *gotPatch.StableWeight != 100 || gotPatch.CandidateWeight == nil || *gotPatch.CandidateWeight != 0), "unexpected traffic patch body: %+v", gotPatch)
	testkit.Requiref(t, strings.Contains(stdoutStr, `"stable_release_id": "apprel_stable"`), "expected JSON output to include stable release, got %s", stdoutStr)
}
