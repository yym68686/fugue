package cli

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/model"
)

func TestSourceSyncStatusSeparatesAppHistoryFromExactRelease(t *testing.T) {
	source := &model.AppSource{Type: model.AppSourceTypeGitHubPublic, CommitSHA: "release-commit"}
	app := model.App{ID: "app_test", TenantID: "tenant_test", Name: "fixture", OriginSource: source}
	app.Status.SourceSync = &model.AppSourceSyncStatus{
		Provider: model.AppSourceSyncProviderGitHub, Phase: model.AppSourceSyncPhaseOK,
		LastCheckedCommitSHA: "new-head", LastReleaseOperationID: "op_sync", LastReleaseCommitSHA: source.CommitSHA,
	}
	sync := model.Operation{
		ID: "op_sync", AppID: app.ID, TenantID: app.TenantID, Type: model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController,
		Status: model.OperationStatusCompleted, DesiredOriginSource: source,
	}
	for _, tc := range []struct{ latestType, commit string }{
		{model.OperationTypeDatabaseResize, source.CommitSHA},
		{model.OperationTypeDeploy, source.CommitSHA},
		{model.OperationTypeDeploy, "wrong-commit"},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/apps":
				_ = json.NewEncoder(w).Encode(map[string]any{"apps": []model.App{app}})
			case "/v1/apps/app_test":
				_ = json.NewEncoder(w).Encode(map[string]any{"app": app})
			case "/v1/operations":
				_ = json.NewEncoder(w).Encode(map[string]any{"operations": []model.Operation{{ID: "op_unrelated", Type: tc.latestType, Status: model.OperationStatusFailed}}})
			case "/v1/operations/op_sync":
				op := sync
				src := *source
				src.CommitSHA = tc.commit
				op.DesiredOriginSource = &src
				_ = json.NewEncoder(w).Encode(map[string]any{"operation": op})
			default:
				http.NotFound(w, r)
			}
		}))
		var stdout, stderr bytes.Buffer
		err := runWithStreams([]string{"--base-url", srv.URL, "--token", "test", "--json", "app", "source", "sync", "status", "fixture"}, &stdout, &stderr)
		srv.Close()
		if err != nil {
			t.Fatal(err)
		}
		var result struct {
			Latest    *model.Operation           `json:"latest"`
			Scope     string                     `json:"latest_scope"`
			Check     *model.AppSourceSyncStatus `json:"source_check"`
			Operation *model.Operation           `json:"sync_release_operation"`
		}
		if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if result.Latest == nil || result.Latest.ID != "op_unrelated" || result.Scope != "application" || result.Check == nil || result.Check.LastCheckedCommitSHA != "new-head" {
			t.Fatalf("lost compatibility or check facts: %s", &stdout)
		}
		if tc.commit == source.CommitSHA {
			if result.Operation == nil || result.Operation.ID != sync.ID || result.Operation.Status != model.OperationStatusCompleted {
				t.Fatalf("exact sync release not shown: %s", &stdout)
			}
		} else if result.Operation != nil {
			t.Fatalf("wrong commit shown as sync release: %s", &stdout)
		}
	}
}

func TestRollbackSubmitsInventoryDigestAndSpecPreconditions(t *testing.T) {
	digest := "sha256:" + strings.Repeat("b", 64)
	hash := strings.Repeat("a", 64)
	image := "registry.example.test/fixture:old"
	posts := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/apps":
			_ = json.NewEncoder(w).Encode(map[string]any{"apps": []model.App{{ID: "app_test", Name: "fixture"}}})
		case "/v1/apps/app_test/images":
			_ = json.NewEncoder(w).Encode(appImageInventoryResponse{DesiredSpecHash: hash, Versions: []appImageVersion{
				{ImageRef: image, Digest: digest, RedeploySupported: true},
			}})
		case "/v1/apps/app_test/images/redeploy":
			posts++
			var req map[string]string
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req["expected_digest"] != digest || req["image_ref"] != image ||
				r.Method != http.MethodPost || r.Header.Get("If-Match") != `"`+hash+`"` {
				t.Errorf("rollback was not bound to the displayed plan: method=%s body=%v match=%q err=%v", r.Method, req, r.Header.Get("If-Match"), err)
			}
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = w.Write([]byte(`{"error":"image digest changed"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	var stdout, stderr bytes.Buffer
	err := runWithStreams([]string{"--base-url", srv.URL, "--token", "test", "app", "rollback", "fixture", image, "--wait=false"}, &stdout, &stderr)
	if posts != 1 || err == nil || !strings.Contains(err.Error(), "image digest changed") {
		t.Fatalf("stale rollback must fail with no unguarded retry: posts=%d err=%v", posts, err)
	}
}
