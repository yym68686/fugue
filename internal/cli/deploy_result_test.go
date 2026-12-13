package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDeployFailureReturnsSafeJSONAndOutputFile(t *testing.T) {
	for _, jsonMode := range []bool{false, true} {
		t.Run(map[bool]string{false: "text", true: "json"}[jsonMode], func(t *testing.T) {
			mutations := 0
			sensitive := "node-secret-77 10.42.99.8 registry.private.svc.cluster.local password=hunter-secret"
			op := model.Operation{ID: "op_failed", AppID: "app_demo", Type: "import", Status: "failed", ErrorMessage: "kaniko job job-secret on node " + sensitive + ": context deadline exceeded"}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/apps":
					_ = json.NewEncoder(w).Encode(map[string]any{"apps": []model.App{{ID: "app_demo", Name: "demo", Source: &model.AppSource{Type: "docker-image"}}}})
				case "/v1/apps/app_demo":
					_ = json.NewEncoder(w).Encode(map[string]any{"app": model.App{ID: "app_demo", Name: "demo", Source: &model.AppSource{Type: "docker-image"}}})
				case "/v1/apps/app_demo/rebuild":
					mutations++
					_ = json.NewEncoder(w).Encode(map[string]any{"operation": model.Operation{ID: op.ID, AppID: op.AppID, Type: op.Type, Status: "pending"}})
				case "/v1/operations/op_failed":
					_ = json.NewEncoder(w).Encode(map[string]any{"operation": op})
				case "/v1/operations/op_failed/evidence":
					testkit.Check(t, r.Method == "GET", "evidence read mutated state")
					_ = json.NewEncoder(w).Encode(map[string]any{"evidence": []model.OperationEvidence{
						{ID: "evid_second", OperationID: op.ID, AppID: op.AppID, Type: "build_attempt", PayloadVersion: 1, Message: sensitive, NodeName: "node-secret-77", Payload: map[string]any{"build_attempt": map[string]any{"attempt": 2, "outcome": "failed", "started_at": "2026-01-01T00:01:00Z", "finished_at": "2026-01-01T00:02:00Z", "causes": []string{"builder_memory_unavailable", sensitive}, "missing_evidence": []string{sensitive}}, "raw": sensitive}},
						{ID: "evid_first", OperationID: op.ID, AppID: op.AppID, Type: "build_attempt", PayloadVersion: 1, Payload: map[string]any{"build_attempt": map[string]any{"attempt": 1, "outcome": "failed", "started_at": "2026-01-01T00:00:00Z", "finished_at": "2026-01-01T00:01:00Z", "causes": []string{"ephemeral_storage_limit_exceeded"}, "ephemeral_limit_bytes": 8589934592}}},
						{ID: "evid_unrelated", OperationID: "op_other", Type: "build_attempt", PayloadVersion: 1, Message: sensitive},
					}})
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			output := filepath.Join(t.TempDir(), "result.json")
			args := []string{"--base-url", server.URL, "--token", "tenant-secret", "--output-file", output, "deploy", "image", "example/demo:v2", "--app", "demo"}
			if jsonMode {
				args = append(args, "--json", "--redact=false", "--confirm-raw-output")
			}
			var stdout, stderr bytes.Buffer
			err := runWithStreams(args, &stdout, &stderr)
			testkit.Require(t, !(err == nil || ExitCodeForError(err) == 0), "failed deployment must exit nonzero")
			testkit.Requiref(t, mutations == 1, "diagnostic retried deployment: %d mutations", mutations)
			all := stdout.String() + stderr.String() + err.Error()
			testkit.NotContainsAny(t, all, "node-secret-77", "10.42.99.8", "registry.private", "hunter-secret", "job-secret", "tenant-secret")
			mirrored, readErr := os.ReadFile(output)
			testkit.Require(t, !(readErr != nil || string(mirrored) != stdout.String()), "output file must exactly match stdout")
			if jsonMode {
				var payload struct {
					Result deploymentResult `json:"result"`
				}
				testkit.Requiref(t, json.Unmarshal(stdout.Bytes(), &payload) == nil, "invalid final JSON: %s", stdout.String())
				testkit.Requiref(t, !(payload.Result.Outcome != "failed" || payload.Result.FailedStage != "build" || len(payload.Result.Attempts) != 2 || payload.Result.Attempts[0].Attempt != 1), "bad result %+v", payload.Result)
				testkit.Require(t, payload.Result.Attempts[0].EphemeralLimitBytes == 8589934592, "resource evidence lost")
				testkit.Require(t, len(payload.Result.Attempts[1].Causes) == 1, "unknown server strings must not pass through")
			} else {
				for _, text := range []string{"outcome=failed", "attempt=1", "attempt=2", "temporary storage limit", "memory request"} {
					testkit.Checkf(t, strings.Contains(stdout.String(), text), "missing %q", text)
				}
			}
		})
	}
}
func TestDeployUnknownDoesNotAssertRemoteFailure(t *testing.T) {
	var stdout, stderr bytes.Buffer
	c := newCLI(&stdout, &stderr)
	c.root.JSONOutput = true
	c.deployment = &deploymentCommandState{requestStarted: true, operations: []model.Operation{{ID: "op_running", Status: "running"}}}
	err := c.renderDeploymentError(errors.New("dial tcp 10.42.2.3:443 secret upstream"))
	testkit.Requiref(t, !(ExitCodeForError(err) != ExitCodeIndeterminate || !strings.Contains(stdout.String(), `"outcome": "unknown"`) || strings.Contains(stdout.String(), "10.42.")), "wrong unknown result %s %v", stdout.String(), err)
}
func TestDeployEvidenceUnavailableRetainsReportedFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "cluster private key", http.StatusForbidden)
	}))
	defer server.Close()
	client, _ := newClientWithOptions(server.URL, "token", clientOptions{ReadRetryCount: -1})
	c := newCLI(&bytes.Buffer{}, &bytes.Buffer{})
	result := c.deploymentFailureResult(client, model.Operation{ID: "op_failed", AppID: "app_demo", Type: "import", Status: "failed", ErrorMessage: "context deadline exceeded"})
	testkit.Requiref(t, !(result.Outcome != "failed" || len(result.MissingEvidence) == 0 || len(result.Causes) != 1 || result.Causes[0].Confidence != "reported"), "wrong result %+v", result)
}
func TestLinkedDeploymentRequiresExplicitSameAppLink(t *testing.T) {
	build := model.Operation{ID: "op_build", AppID: "app_demo", Type: "import", Status: "failed", CreatedAt: time.Now()}
	old := model.Operation{ID: "op_old", AppID: "app_demo", Type: "deploy", Status: "completed", CreatedAt: build.CreatedAt.Add(-time.Hour)}
	newer := model.Operation{ID: "op_new", AppID: "app_demo", Type: "deploy", Status: "completed", CreatedAt: build.CreatedAt.Add(time.Hour)}
	testkit.Require(t, linkedDeployOperation(build, []model.Operation{old, newer}) == nil, "failed import acquired unrelated deployment")
	report := &appBuildArtifactReport{}
	enrichBuildArtifactReport(report, model.App{}, &build, []model.Operation{old, newer}, nil, nil)
	testkit.Requiref(t, !(report.LinkedDeployOperationID != "" || report.ManagedImageRef != ""), "unrelated artifact linked: %+v", report)
	build.Status = "completed"
	build.ResultMessage = "queued deploy operation op_new"
	testkit.Require(t, linkedDeployOperation(build, []model.Operation{newer}) == nil, "presentation text invented a deployment link")
	build.QueuedDeployOperationID = newer.ID
	testkit.Require(t, linkedDeployOperation(build, []model.Operation{newer}) != nil, "explicit link lost")
	newer.AppID = "app_other"
	testkit.Require(t, linkedDeployOperation(build, []model.Operation{newer}) == nil, "cross app link accepted")
}
func TestDeployWaitFollowsNewlyQueuedDeploy(t *testing.T) {
	oldPoll := deployWaitPollInterval
	deployWaitPollInterval = time.Millisecond
	defer func() { deployWaitPollInterval = oldPoll }()
	called := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/operations/op_build":
			_ = json.NewEncoder(w).Encode(map[string]any{"operation": model.Operation{ID: "op_build", AppID: "app_demo", Type: "import", Status: "completed", QueuedDeployOperationID: "op_deploy", ResultMessage: "Build complete"}})
		case "/v1/operations/op_deploy":
			called = true
			_ = json.NewEncoder(w).Encode(map[string]any{"operation": model.Operation{ID: "op_deploy", AppID: "app_demo", Type: "deploy", Status: "failed", ErrorMessage: "sensitive-cluster"}})
		case "/v1/operations/op_deploy/evidence":
			_ = json.NewEncoder(w).Encode(map[string]any{"evidence": []any{}})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"app": model.App{ID: "app_demo"}})
		}
	}))
	defer server.Close()
	client, _ := newClientWithOptions(server.URL, "token", clientOptions{ReadRetryCount: -1})
	c := newCLI(&bytes.Buffer{}, &bytes.Buffer{})
	c.root.JSONOutput = true
	c.deployment = &deploymentCommandState{}
	_, _, err := c.waitForImportBundle(client, importBundle{PrimaryApp: model.App{ID: "app_demo"}, Apps: []model.App{{ID: "app_demo"}}, Operations: []model.Operation{{ID: "op_build", AppID: "app_demo", Type: "import"}}})
	testkit.Require(t, !(err == nil || !called), "must not succeed while linked deployment has not been checked")
}

func TestUserDeployProgressNeverRendersClusterStatus(t *testing.T) {
	var stdout, stderr bytes.Buffer
	c := newCLI(&stdout, &stderr)
	c.deployment = &deploymentCommandState{}
	var hash [32]byte
	have := false
	// A nil client is intentional: user progress must not query admin inventory.
	err := c.renderDeployProgressSnapshot(nil, nil, []model.Operation{{ID: "op_demo", ErrorMessage: "private-cluster"}}, projectStatusFilters{}, &hash, &have)
	testkit.Require(t, !(err != nil || stdout.Len() != 0 || stderr.Len() != 0), "user deploy rendered cluster snapshot")
	c.progressf("warning=preflight unavailable: %v", errors.New("10.42.1.1 password=private"))
	testkit.Require(t, !(strings.Contains(stderr.String(), "10.42.") || strings.Contains(stderr.String(), "private")), "warning leaked backend error")
}
func TestServingVersionCannotTurnFailedBuildIntoSuccess(t *testing.T) {
	ready := 1
	now := time.Now().UTC()
	app := model.App{ID: "app_demo", ObservedStatus: &model.AppObservedStatus{Phase: "deployed", ReadyReplicas: &ready, Fresh: true, ObservedAt: now}}
	state := publicServingState(app)
	testkit.Require(t, state.Status == "ready", "fresh serving observation lost")
	app.ObservedStatus.ObservedAt = now.Add(-time.Hour)
	testkit.Require(t, publicServingState(app).Status == "unknown", "stale observation called healthy")
}
func TestExplicitDeploymentFieldOverridesLegacyMessage(t *testing.T) {
	op := model.Operation{QueuedDeployOperationID: "op_explicit", ResultMessage: "queued deploy operation op_legacy"}
	testkit.Require(t, explicitQueuedDeployOperationID(op) == "op_explicit", "new contract not preferred")
}

func TestCanceledOperationHasTerminalSafeOutcome(t *testing.T) {
	c := newCLI(&bytes.Buffer{}, &bytes.Buffer{})
	result := c.deploymentFailureResult(nil, model.Operation{ID: "op_cancel", Type: "deploy", Status: model.OperationStatusCanceled, ErrorMessage: "internal reason secret"})
	testkit.Requiref(t, !(result.Outcome != "failed" || len(result.Causes) != 1 || result.Causes[0].Code != "operation_cancelled"), "bad canceled result %+v", result)
}
