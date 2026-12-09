package api

import (
	"net/http"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestPatchAPIKeyUpdatesLabelAndScopes(t *testing.T) {
	t.Parallel()

	s, server, adminSecret, targetSecret, _, app := setupAPIKeyTestServer(t)

	recorder := mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/restart", targetSecret, map[string]any{}, http.StatusForbidden)

	targetKey := firstNonAdminAPIKey(t, s)
	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/api-keys/"+targetKey.ID, adminSecret, map[string]any{
		"label":  "preview-ops",
		"scopes": []string{"app.write", "app.deploy"},
	})
	mustStatus(t, recorder, http.StatusOK)

	var response struct {
		APIKey model.APIKey `json:"api_key"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.APIKey.Label == "preview-ops", "expected updated label, got %q", response.APIKey.Label)
	testkit.Requiref(t, !(len(response.APIKey.Scopes) != 2 || response.APIKey.Scopes[0] != "app.write" || response.APIKey.Scopes[1] != "app.deploy"), "expected updated scopes, got %+v", response.APIKey.Scopes)
	testkit.Requiref(t, response.APIKey.Hash == "", "expected redacted hash, got %q", response.APIKey.Hash)

	recorder = mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/restart", targetSecret, map[string]any{}, http.StatusAccepted)
}

func TestRotateAPIKeyInvalidatesOldSecretAndReturnsNewSecret(t *testing.T) {
	t.Parallel()

	s, server, adminSecret, targetSecret, targetKey, app := setupAPIKeyTestServer(t)
	_ = s

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/api-keys/"+targetKey.ID+"/rotate", adminSecret, map[string]any{
		"label":  "preview-ops",
		"scopes": []string{"app.write", "app.deploy"},
	})
	mustStatus(t, recorder, http.StatusOK)

	var response struct {
		APIKey model.APIKey `json:"api_key"`
		Secret string       `json:"secret"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.APIKey.Label == "preview-ops", "expected rotated key label preview-ops, got %q", response.APIKey.Label)
	testkit.Require(t, response.Secret != "", "expected rotated secret")

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps", targetSecret, nil, http.StatusUnauthorized)

	recorder = mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/restart", response.Secret, map[string]any{}, http.StatusAccepted)
}

func TestRotateAPIKeyAllowsEmptyBodyAndKeepsCurrentSettings(t *testing.T) {
	t.Parallel()

	_, server, adminSecret, targetSecret, targetKey, _ := setupAPIKeyTestServer(t)

	recorder := mustJSONRequest(t, server, http.MethodPost, "/v1/api-keys/"+targetKey.ID+"/rotate", adminSecret, nil, http.StatusOK)

	var response struct {
		APIKey model.APIKey `json:"api_key"`
		Secret string       `json:"secret"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.APIKey.Label == targetKey.Label, "expected label %q to be preserved, got %q", targetKey.Label, response.APIKey.Label)
	testkit.Requiref(t, !(len(response.APIKey.Scopes) != len(targetKey.Scopes) || response.APIKey.Scopes[0] != targetKey.Scopes[0]), "expected scopes %+v to be preserved, got %+v", targetKey.Scopes, response.APIKey.Scopes)
	testkit.Require(t, response.Secret != "", "expected rotated secret")

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps", targetSecret, nil, http.StatusUnauthorized)
	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps", response.Secret, nil, http.StatusOK)
}

func TestDisableAndEnableAPIKeyTogglesAuthentication(t *testing.T) {
	t.Parallel()

	s, server, adminSecret, targetSecret, _, _ := setupAPIKeyTestServer(t)

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps", targetSecret, nil, http.StatusOK)

	targetKey := firstNonAdminAPIKey(t, s)
	recorder = mustJSONRequest(t, server, http.MethodPost, "/v1/api-keys/"+targetKey.ID+"/disable", adminSecret, nil, http.StatusOK)

	var disableResponse struct {
		APIKey model.APIKey `json:"api_key"`
	}
	mustDecodeJSON(t, recorder, &disableResponse)
	testkit.Requiref(t, disableResponse.APIKey.Status == model.APIKeyStatusDisabled, "expected disabled status, got %q", disableResponse.APIKey.Status)
	testkit.Require(t, disableResponse.APIKey.DisabledAt != nil, "expected disabled_at to be populated")

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps", targetSecret, nil, http.StatusUnauthorized)

	recorder = mustJSONRequest(t, server, http.MethodPost, "/v1/api-keys/"+targetKey.ID+"/enable", adminSecret, nil, http.StatusOK)

	var enableResponse struct {
		APIKey model.APIKey `json:"api_key"`
	}
	mustDecodeJSON(t, recorder, &enableResponse)
	testkit.Requiref(t, enableResponse.APIKey.Status == model.APIKeyStatusActive, "expected active status after enable, got %q", enableResponse.APIKey.Status)
	if enableResponse.APIKey.DisabledAt != nil {
		t.Fatalf("expected disabled_at to be cleared, got %v", enableResponse.APIKey.DisabledAt)
	}

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps", targetSecret, nil, http.StatusOK)
}

func TestDeleteAPIKeyRevokesSecretAndRemovesItFromList(t *testing.T) {
	t.Parallel()

	s, server, adminSecret, targetSecret, _, _ := setupAPIKeyTestServer(t)

	targetKey := firstNonAdminAPIKey(t, s)
	recorder := mustJSONRequest(t, server, http.MethodDelete, "/v1/api-keys/"+targetKey.ID, adminSecret, nil, http.StatusOK)

	var deleteResponse struct {
		Deleted bool         `json:"deleted"`
		APIKey  model.APIKey `json:"api_key"`
	}
	mustDecodeJSON(t, recorder, &deleteResponse)
	testkit.Require(t, deleteResponse.Deleted, "expected deleted=true in response")
	testkit.Requiref(t, deleteResponse.APIKey.ID == targetKey.ID, "expected deleted key id %q, got %q", targetKey.ID, deleteResponse.APIKey.ID)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps", targetSecret, nil, http.StatusUnauthorized)

	keys, err := s.ListAPIKeys("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(keys) == 1, "expected 1 api key after delete, got %d", len(keys))
	testkit.Requiref(t, keys[0].ID != targetKey.ID, "expected deleted key %q to be absent", targetKey.ID)
}

func setupAPIKeyTestServer(t *testing.T) (*store.Store, *Server, string, string, model.APIKey, model.App) {
	t.Helper()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "API Key Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	_, adminSecret := mustCreateAPIKey(t, s, tenant.ID, "key-admin", []string{"apikey.write", "app.write", "app.deploy"})
	targetKey, targetSecret := mustCreateAPIKey(t, s, tenant.ID, "preview", []string{"app.write"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	return s, server, adminSecret, targetSecret, targetKey, app
}

func firstNonAdminAPIKey(t *testing.T, s *store.Store) model.APIKey {
	t.Helper()

	keys, err := s.ListAPIKeys("", true)
	mustNoErr(t, err)
	for _, key := range keys {
		if key.Label != "key-admin" {
			return key
		}
	}
	t.Fatal("expected target api key")
	return model.APIKey{}
}
