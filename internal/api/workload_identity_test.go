package api

import (
	"net/http"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"fugue/internal/workloadidentity"
)

func TestWorkloadTokenImportsIntoOwnProjectAndFiltersAppList(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "workload-identity")

	tenant := mustCreateTenant(t, s, "Workload Tenant")
	projectA := mustCreateProject(t, s, tenant.ID, "Project A", "")
	projectB := mustCreateProject(t, s, tenant.ID, "Project B", "")
	gatewayApp, err := s.CreateApp(tenant.ID, projectA.ID, "gateway", "", model.AppSpec{
		Image:     "ghcr.io/example/gateway:latest",
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	if _, err := s.CreateApp(tenant.ID, projectB.ID, "other-project-app", "", model.AppSpec{
		Image:     "ghcr.io/example/other:latest",
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}); err != nil {
		t.Fatalf("create other project app: %v", err)
	}

	authenticator := auth.New(s, "signing-secret")
	authenticator.WorkloadIdentitySigningKey = "signing-secret"
	server := NewServer(s, authenticator, nil, ServerConfig{
		AppBaseDomain:    "apps.example.com",
		RegistryPushBase: "registry.internal.example",
	})
	token := setAndIssueWorkloadToken(t, server, gatewayApp, workloadidentity.ModeChildManager)
	sibling, err := s.CreateApp(tenant.ID, projectA.ID, "sibling-service", "", model.AppSpec{Image: "ghcr.io/example/service:latest", Replicas: 1, RuntimeID: "runtime_managed_shared"})
	mustNoErr(t, err)

	// A child grant is not a storage grant. Reject non-isolated storage at
	// admission, without provisioning or dispatching a child.
	for label, fields := range map[string]map[string]any{
		"explicit claim":   {"claim_name": "reserved-fixture-claim"},
		"project storage":  {"mode": model.AppPersistentStorageModeSharedProjectRWX},
		"shared subpath":   {"shared_sub_path": "reserved-fixture-directory"},
		"explicit locator": {"storage_path": "/fixture-location"},
	} {
		t.Run(label, func(t *testing.T) {
			fields["mounts"] = []map[string]any{{"kind": "directory", "path": "/data"}}
			response := performJSONRequest(t, server, http.MethodPost, "/v1/apps/import-image", token, map[string]any{
				"name": "rejected-child", "image_ref": "ghcr.io/example/runtime:1.2.3", "persistent_storage": fields,
			})
			mustStatus(t, response, http.StatusForbidden)
		})
	}

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/import-image", token, map[string]any{
		"image_ref":    "ghcr.io/example/runtime:1.2.3",
		"name":         "session-runtime",
		"service_port": 7777,
		"network_mode": model.AppNetworkModeInternal,
		"persistent_storage": map[string]any{"mode": model.AppPersistentStorageModeDedicatedPVC,
			"mounts": []map[string]any{{"kind": "directory", "path": "/data"}}},
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var importResponse struct {
		App model.App `json:"app"`
	}
	mustDecodeJSON(t, recorder, &importResponse)
	testkit.Requiref(t, importResponse.App.ProjectID == projectA.ID, "expected imported app to stay in project A, got %q", importResponse.App.ProjectID)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps", token, nil, http.StatusOK)
	var listResponse struct {
		Apps []model.App `json:"apps"`
	}
	mustDecodeJSON(t, recorder, &listResponse)
	testkit.Requiref(t, len(listResponse.Apps) == 2, "expected 2 visible apps in project A, got %d", len(listResponse.Apps))
	for _, app := range listResponse.Apps {
		testkit.Requiref(t, !(app.ID != gatewayApp.ID && app.ID != importResponse.App.ID), "unexpected app %s in manager list", app.ID)
	}
	childToken := setAndIssueWorkloadToken(t, server, importResponse.App, workloadidentity.ModeSelf)
	for _, target := range []model.App{sibling, gatewayApp} {
		for _, tc := range []struct{ method, suffix string }{
			{http.MethodGet, ""}, {http.MethodGet, "/filesystem/file?path=/work/file"},
			{http.MethodPut, "/filesystem/file"}, {http.MethodPost, "/restart"}, {http.MethodDelete, ""},
		} {
			response := mustJSONRequest(t, server, tc.method, "/v1/apps/"+target.ID+tc.suffix, childToken, nil, http.StatusForbidden)
			if tc.suffix == "/filesystem/file" || tc.suffix == "/filesystem/file?path=/work/file" {
				requestID := response.Header().Get("X-Request-ID")
				testkit.Require(t, validAuditRequestID(requestID), "authorization denial was not assigned a request ID")
				events, err := s.ListAuditEventsByRequest(tenant.ID, false, 10, projectA.ID, requestID)
				testkit.Requiref(t, !(err != nil || len(events) != 1 || events[0].ActorID != importResponse.App.ID || events[0].TargetID != target.ID || events[0].Metadata["outcome"] != "denied"), "authorization denial was not auditable: %+v, %v", events, err)
			}
		}
	}
	if response := performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+importResponse.App.ID, token, nil); response.Code != http.StatusOK {
		t.Fatalf("manager could not read child metadata: %d %s", response.Code, response.Body.String())
	}
	// Model the completed image-import operation so the restart test exercises
	// the authorized lifecycle path rather than an incomplete import fixture.
	if _, err := openStoreTestSQL(t, "workload-identity").ExecContext(t.Context(), `
UPDATE fugue_apps SET spec_json = jsonb_set(spec_json, '{image}', to_jsonb($2::text)) WHERE id=$1`, importResponse.App.ID, "ghcr.io/example/session-runtime:1.2.3"); err != nil {
		t.Fatal(err)
	}
	if response := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+importResponse.App.ID+"/restart", token, nil); response.Code != http.StatusAccepted {
		t.Fatalf("manager could not restart its child: %d %s", response.Code, response.Body.String())
	}
	response := performJSONRequest(t, server, http.MethodPost, "/v1/apps/import-image", token, map[string]any{
		"image_ref":    "ghcr.io/example/runtime:1.2.3",
		"name":         "session-runtime-to-delete",
		"service_port": 7777,
		"network_mode": model.AppNetworkModeInternal,
	})
	mustStatus(t, response, http.StatusAccepted)
	var managedChild struct {
		App model.App `json:"app"`
	}
	mustDecodeJSON(t, response, &managedChild)
	if response = performJSONRequest(t, server, http.MethodDelete, "/v1/apps/"+managedChild.App.ID, token, nil); response.Code != http.StatusAccepted {
		t.Fatalf("manager could not delete its child: %d %s", response.Code, response.Body.String())
	}
	for _, suffix := range []string{"?limit=20", "?view=summary&limit=20"} {
		response := mustJSONRequest(t, server, http.MethodGet, "/v1/apps"+suffix, childToken, nil, http.StatusOK)
		var result struct {
			Apps []model.App `json:"apps"`
		}
		mustDecodeJSON(t, response, &result)
		testkit.Require(t, !(len(result.Apps) != 1 || result.Apps[0].ID != importResponse.App.ID), "paged self list returned another app")
	}
	if response := performJSONRequest(t, server, http.MethodDelete, "/v1/apps/"+sibling.ID, token, nil); response.Code != http.StatusForbidden {
		t.Fatalf("manager can delete sibling: %d", response.Code)
	}
	if response := performJSONRequest(t, server, http.MethodPost, "/v1/apps/import-image", childToken, nil); response.Code != http.StatusForbidden {
		t.Fatalf("child inherited manager permission: %d", response.Code)
	}
	if response := performJSONRequest(t, server, http.MethodPut, "/v1/apps/"+importResponse.App.ID+"/workload-identity", "signing-secret", map[string]string{"mode": "disabled"}); response.Code != http.StatusOK {
		t.Fatalf("disable child identity: %d %s", response.Code, response.Body.String())
	}
	for _, tc := range []struct {
		credential, id string
		want           int
	}{{childToken, importResponse.App.ID, http.StatusUnauthorized}, {token, gatewayApp.ID, http.StatusOK}} {
		if response := performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+tc.id, tc.credential, nil); response.Code != tc.want {
			t.Fatalf("unexpected authentication after revocation: got %d want %d", response.Code, tc.want)
		}
	}
}

func TestWorkloadTokenRejectsOtherProjectAndForbiddenEndpoint(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Workload Tenant")
	projectA := mustCreateProject(t, s, tenant.ID, "Project A", "")
	projectB := mustCreateProject(t, s, tenant.ID, "Project B", "")
	gatewayApp, err := s.CreateApp(tenant.ID, projectA.ID, "gateway", "", model.AppSpec{
		Image:     "ghcr.io/example/gateway:latest",
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)

	authenticator := auth.New(s, "signing-secret")
	authenticator.WorkloadIdentitySigningKey = "signing-secret"
	server := NewServer(s, authenticator, nil, ServerConfig{
		AppBaseDomain:    "apps.example.com",
		RegistryPushBase: "registry.internal.example",
	})
	token := setAndIssueWorkloadToken(t, server, gatewayApp, workloadidentity.ModeChildManager)

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/import-image", token, map[string]any{
		"project_id":   projectB.ID,
		"image_ref":    "ghcr.io/example/runtime:1.2.3",
		"name":         "bad-runtime",
		"service_port": 7777,
		"network_mode": model.AppNetworkModeInternal,
	})
	mustStatus(t, recorder, http.StatusForbidden)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/projects", token, nil, http.StatusForbidden)
}

func setAndIssueWorkloadToken(t *testing.T, server *Server, app model.App, mode string) string {
	t.Helper()
	base := "/v1/apps/" + app.ID + "/workload-identity"
	admin := "signing-secret"
	if response := performJSONRequest(t, server, http.MethodPut, base, admin, map[string]string{"mode": mode}); response.Code != http.StatusOK {
		t.Fatalf("set identity: %d %s", response.Code, response.Body.String())
	}
	response := performJSONRequest(t, server, http.MethodPost, base+"/token", admin, nil)
	testkit.Requiref(t, !(response.Code != http.StatusCreated || response.Header().Get("Cache-Control") != "no-store"), "unexpected issuance response status %d", response.Code)
	var result struct {
		Token string `json:"token"`
	}
	mustDecodeJSON(t, response, &result)
	return result.Token
}
