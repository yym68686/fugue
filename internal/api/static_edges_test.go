package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestStaticEdgeRegistrationLifecycleIsTenantScoped(t *testing.T) {
	t.Parallel()
	stateStore, server, _, platformAdminKey, app, _ := setupAppDomainTestServerWithDomains(t, "example.com")
	digest := "sha256:" + strings.Repeat("a", 64)
	certificate := strings.Repeat("b", 64)

	created := performJSONRequest(t, server, http.MethodPost, "/v1/static-edges", platformAdminKey, map[string]any{
		"tenant_id":               app.TenantID,
		"project_id":              app.ProjectID,
		"name":                    "west-static",
		"edge_id":                 "zerozero-uswest",
		"transport":               "mtls",
		"manager_url":             "https://192.0.2.10:9444",
		"certificate_fingerprint": certificate,
		"signing_key_id":          "edge-signing-v1",
		"possession_proof_digest": digest,
	})
	mustStatus(t, created, http.StatusCreated)
	var createdResponse model.StaticEdgeRegistrationResponse
	mustDecodeJSON(t, created, &createdResponse)
	registration := createdResponse.Registration
	testkit.Requiref(t, !(registration.Status != model.StaticEdgeStatusPending || registration.ProjectID != app.ProjectID || registration.PossessionProofDigest != digest), "unexpected registration: %+v", registration)

	listed := mustJSONRequest(t, server, http.MethodGet, "/v1/static-edges?project_id="+app.ProjectID, platformAdminKey, nil, http.StatusOK)
	var listResponse model.StaticEdgeRegistrationListResponse
	mustDecodeJSON(t, listed, &listResponse)
	testkit.Requiref(t, !(len(listResponse.Registrations) != 1 || listResponse.Registrations[0].ID != registration.ID), "unexpected list response: %+v", listResponse)

	proof := performJSONRequest(t, server, http.MethodPost, "/v1/static-edges/"+registration.ID+"/proof", platformAdminKey, map[string]any{
		"possession_proof_digest": "sha256:" + strings.Repeat("c", 64),
		"signing_key_id":          "edge-signing-v2",
		"ready":                   true,
	})
	mustStatus(t, proof, http.StatusOK)
	mustDecodeJSON(t, proof, &createdResponse)
	if createdResponse.Registration.Status != model.StaticEdgeStatusReady || createdResponse.Registration.LastProofAt == nil {
		t.Fatalf("expected ready proof: %+v", createdResponse.Registration)
	}

	revoked := mustJSONRequest(t, server, http.MethodDelete, "/v1/static-edges/"+registration.ID, platformAdminKey, nil, http.StatusOK)
	mustDecodeJSON(t, revoked, &createdResponse)
	testkit.Requiref(t, createdResponse.Registration.Status == model.StaticEdgeStatusRevoked, "expected revoked registration: %+v", createdResponse.Registration)
	proofAfterRevoke := performJSONRequest(t, server, http.MethodPost, "/v1/static-edges/"+registration.ID+"/proof", platformAdminKey, map[string]any{
		"possession_proof_digest": "sha256:" + strings.Repeat("d", 64),
		"signing_key_id":          "edge-signing-v3",
		"ready":                   true,
	})
	mustStatus(t, proofAfterRevoke, http.StatusConflict)

	persisted, err := stateStore.GetStaticEdgeRegistration(registration.ID, app.TenantID, false)
	testkit.Requiref(t, !(err != nil || persisted.Status != model.StaticEdgeStatusRevoked), "expected revoked state to persist, registration=%+v err=%v", persisted, err)
}

func TestStaticEdgeRegistrationRequiresDedicatedScope(t *testing.T) {
	t.Parallel()
	_, server, tenantKey, _, _, _ := setupAppDomainTestServerWithDomains(t, "example.com")
	mustJSONRequest(t, server, http.MethodGet, "/v1/static-edges", tenantKey, nil, http.StatusForbidden)
}

func TestStaticEdgeRegistrationEmptyListIsArray(t *testing.T) {
	t.Parallel()
	_, server, _, platformAdminKey, app, _ := setupAppDomainTestServerWithDomains(t, "example.com")
	response := mustJSONRequest(t, server, http.MethodGet, "/v1/static-edges?tenant_id="+app.TenantID, platformAdminKey, nil, http.StatusOK)
	var body map[string]json.RawMessage
	mustNoErr(t, json.Unmarshal(response.Body.Bytes(), &body))
	testkit.Requiref(t, string(body["registrations"]) == "[]", "empty list must be an array, got %s", body["registrations"])
}

func TestStaticEdgeRegistrationTenantCredentialCannotCrossProjects(t *testing.T) {
	t.Parallel()
	stateStore, server, _, platformAdminKey, app, _ := setupAppDomainTestServerWithDomains(t, "example.com")
	_, ownerKey := mustCreateAPIKey(t, stateStore, app.TenantID, "edge-owner", []string{"static_edge.read", "static_edge.write"})
	otherTenant := mustCreateTenant(t, stateStore, "other-edge-owner")
	otherProject := mustCreateProject(t, stateStore, otherTenant.ID, "other", "")
	_, otherKey := mustCreateAPIKey(t, stateStore, otherTenant.ID, "edge-owner", []string{"static_edge.read", "static_edge.write"})
	createBody := map[string]any{
		"project_id": app.ProjectID, "name": "edge", "edge_id": "edge-one", "transport": "mtls",
		"signing_key_id": "key-one", "possession_proof_digest": "sha256:" + strings.Repeat("a", 64),
	}
	if response := performJSONRequest(t, server, http.MethodPost, "/v1/static-edges", otherKey, createBody); response.Code != http.StatusForbidden {
		t.Fatalf("foreign project create: status=%d body=%s", response.Code, response.Body.String())
	}
	createBody["project_id"] = otherProject.ID
	if response := performJSONRequest(t, server, http.MethodPost, "/v1/static-edges", ownerKey, createBody); response.Code != http.StatusForbidden {
		t.Fatalf("foreign project create: status=%d body=%s", response.Code, response.Body.String())
	}
	createBody["project_id"] = app.ProjectID
	created := mustJSONRequest(t, server, http.MethodPost, "/v1/static-edges", ownerKey, createBody, http.StatusCreated)
	var body model.StaticEdgeRegistrationResponse
	mustDecodeJSON(t, created, &body)
	if response := performJSONRequest(t, server, http.MethodGet, "/v1/static-edges/"+body.Registration.ID, otherKey, nil); response.Code != http.StatusNotFound {
		t.Fatalf("foreign registration read: status=%d body=%s", response.Code, response.Body.String())
	}
	listed := performJSONRequest(t, server, http.MethodGet, "/v1/static-edges?tenant_id="+otherTenant.ID, ownerKey, nil)
	var ownerList model.StaticEdgeRegistrationListResponse
	mustDecodeJSON(t, listed, &ownerList)
	if listed.Code != http.StatusOK || len(ownerList.Registrations) != 1 || ownerList.Registrations[0].TenantID != app.TenantID {
		t.Fatalf("tenant filter crossed credential boundary: status=%d body=%s", listed.Code, listed.Body.String())
	}
	adminList := performJSONRequest(t, server, http.MethodGet, "/v1/static-edges?tenant_id="+otherTenant.ID, platformAdminKey, nil)
	var filtered model.StaticEdgeRegistrationListResponse
	mustDecodeJSON(t, adminList, &filtered)
	if adminList.Code != http.StatusOK || filtered.Registrations == nil || len(filtered.Registrations) != 0 {
		t.Fatalf("admin tenant filter returned other tenant: status=%d body=%s", adminList.Code, adminList.Body.String())
	}
}
