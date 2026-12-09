package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAgentFailOperationClosesReleaseAttemptAndIsIdempotent(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Agent API")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example/demo:v1",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	runtimeObj, runtimeKey, err := s.CreateRuntime(tenant.ID, "external", model.RuntimeTypeExternalOwned, "", nil)
	mustNoErr(t, err)
	desired := app.Spec
	desired.RuntimeID = runtimeObj.ID
	op, err := s.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeMigrate,
		AppID:           app.ID,
		TargetRuntimeID: runtimeObj.ID,
		DesiredSpec:     &desired,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil || !found {
		t.Fatalf("claim operation: found=%v err=%v", found, err)
	}
	attempt, err := s.CreateReleaseAttempt(model.ReleaseAttempt{
		TenantID:          tenant.ID,
		ProjectID:         project.ID,
		AppID:             app.ID,
		TriggerType:       model.ReleaseAttemptTriggerManualDeploy,
		TriggerActorType:  model.ReleaseAttemptActorUser,
		SourceOperationID: op.ID,
		RootOperationID:   op.ID,
		Status:            model.ReleaseAttemptStatusDeploying,
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	call := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/agent/operations/"+op.ID+"/fail", strings.NewReader(`{"message":"zero-downtime migrate refused"}`))
		req.Header.Set("Authorization", "Bearer "+runtimeKey)
		recorder := httptest.NewRecorder()
		server.Handler().ServeHTTP(recorder, req)
		return recorder
	}
	if recorder := call(); recorder.Code != http.StatusOK {
		t.Fatalf("expected first refusal to succeed, got %d body=%s", recorder.Code, recorder.Body.String())
	}
	duplicate := call()
	mustStatus(t, duplicate, http.StatusOK)
	var duplicateResponse struct {
		Claimed bool `json:"claimed"`
	}
	mustNoErr(t, json.NewDecoder(duplicate.Body).Decode(&duplicateResponse))
	testkit.Require(t, !duplicateResponse.Claimed, "duplicate refusal must not win the operation CAS")

	updated, err := s.GetReleaseAttempt(attempt.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(updated.Status != model.ReleaseAttemptStatusFailed || updated.FailureEvidenceID == ""), "expected failed release attempt with evidence, got %+v", updated)
	evidence, err := s.ListOperationEvidence(model.OperationEvidenceFilter{TenantID: tenant.ID, PlatformAdmin: true, OperationID: op.ID, Limit: 10})
	testkit.Requiref(t, !(err != nil || len(evidence) != 1), "expected one failure evidence record, got %d err=%v", len(evidence), err)
}
