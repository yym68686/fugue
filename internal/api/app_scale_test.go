package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestScaleAppIfMatchGuardsCommittedSpec(t *testing.T) {
	t.Parallel()
	s, server, _, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"})
	_, apiKey := mustCreateAPIKey(t, s, app.TenantID, "scaler", []string{"app.scale"})
	payload, _ := json.Marshal(map[string]any{"replicas": 2})
	request := func(tag string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/apps/"+app.ID+"/scale", bytes.NewReader(payload))
		req.Header.Set("Authorization", "Bearer "+apiKey)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("If-Match", tag)
		rec := httptest.NewRecorder()
		server.Handler().ServeHTTP(rec, req)
		return rec
	}
	testkit.Equal(t, request(`"`+strings.Repeat("0", 64)+`"`).Code, http.StatusPreconditionFailed, "stale If-Match status")
	testkit.Equal(t, request("bad").Code, http.StatusBadRequest, "invalid If-Match status")
	hash := model.AppSpecSHA256(app.Spec)
	testkit.Equal(t, request(`"`+hash+`"`).Code, http.StatusAccepted, "valid If-Match status")
}

func TestScaleAppRecoversFailedImportedAppDesiredState(t *testing.T) {
	t.Parallel()

	s, server, _, app, recoveredImage, recoveredSource := setupFailedImportedAppRecoveryServer(t)
	_, apiKey := mustCreateAPIKey(t, s, app.TenantID, "scaler", []string{"app.scale"})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/scale", apiKey, map[string]any{"replicas": 2})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Operation.Type == model.OperationTypeDeploy, "expected recovered scale to queue deploy operation, got %q", response.Operation.Type)
	testkit.Require(t, response.Operation.DesiredSpec != nil, "expected recovered scale operation to include desired spec")
	if got := response.Operation.DesiredSpec.Image; got != recoveredImage {
		t.Fatalf("expected recovered image %q, got %q", recoveredImage, got)
	}
	testkit.Equal(t, response.Operation.DesiredSpec.Replicas, 2, "expected recovered replicas 2, got")
	testkit.Require(t, response.Operation.DesiredSource != nil, "expected recovered scale operation to include desired source")
	if got := response.Operation.DesiredSource.ResolvedImageRef; got != recoveredSource.ResolvedImageRef {
		t.Fatalf("expected recovered resolved image ref %q, got %q", recoveredSource.ResolvedImageRef, got)
	}
}

func TestScaleAppWithCurrentImageKeepsScaleOperation(t *testing.T) {
	t.Parallel()

	s, server, _, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"})
	_, apiKey := mustCreateAPIKey(t, s, app.TenantID, "scaler", []string{"app.scale"})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/scale", apiKey, map[string]any{"replicas": 3})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Operation.Type == model.OperationTypeScale, "expected scale operation, got %q", response.Operation.Type)
	if response.Operation.DesiredReplicas == nil || *response.Operation.DesiredReplicas != 3 {
		t.Fatalf("expected desired replicas 3, got %+v", response.Operation.DesiredReplicas)
	}
	if response.Operation.DesiredSpec != nil {
		t.Fatalf("expected normal scale to omit desired spec, got %+v", response.Operation.DesiredSpec)
	}
}

func TestScaleAppRejectsPositiveReplicasWhenDeployBaselineCannotBeRecovered(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Unrecoverable Import Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	raiseManagedTestCap(t, s, tenant.ID)
	app := testkit.Must(s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "ghcr.io/example/demo:1.2.3"}, model.AppRoute{}))(t)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "scaler", []string{"app.scale"})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/scale", apiKey, map[string]any{"replicas": 1})
	mustStatus(t, recorder, http.StatusBadRequest)
}
