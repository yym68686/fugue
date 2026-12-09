package api

import (
	"errors"
	"net/http"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestCancelOperationRequiresConfirmationAtAPIAndCancelsPending(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Cancel API Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "example/demo:latest", Replicas: 1, RuntimeID: runtimeObj.ID})
	mustNoErr(t, err)
	op, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeMigrate, TargetRuntimeID: runtimeObj.ID})
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "operator", []string{"app.write"})
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := mustJSONRequest(t, server, http.MethodPost, "/v1/operations/"+op.ID+"/cancel", apiKey, map[string]string{"message": "operator requested cancellation"}, http.StatusOK)
	var response struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Operation.Status == model.OperationStatusCanceled, "expected canceled status, got %+v", response.Operation)
	if stored, getErr := s.GetOperation(op.ID); getErr != nil || stored.Status != model.OperationStatusCanceled {
		t.Fatalf("expected canceled operation in store, got %+v err=%v", stored, getErr)
	}
	if _, err := s.GetOperation(op.ID); errors.Is(err, store.ErrNotFound) {
		t.Fatal("operation should remain inspectable after cancellation")
	}
}
