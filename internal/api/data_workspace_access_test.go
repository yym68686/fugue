package api

import (
	"net/http"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestDataWorkspaceTenantAccessGrantExposesGlobalWorkspace(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	owner := mustCreateTenant(t, stateStore, "Owner Tenant")
	grantee := mustCreateTenant(t, stateStore, "Grantee Tenant")
	_, adminKey := mustCreateAPIKey(t, stateStore, owner.ID, "platform-admin", []string{"platform.admin"})
	_, readerKey := mustCreateAPIKey(t, stateStore, grantee.ID, "reader", []string{"data.read", "data.write"})
	_, secondReaderKey := mustCreateAPIKey(t, stateStore, grantee.ID, "second-reader", []string{"data.read"})
	workspace, err := stateStore.CreateDataWorkspace(model.DataWorkspace{
		Name: "global weights",
		Assets: []model.DataAsset{{
			Name:            "weights",
			Path:            "./weights.pt",
			MaterializePath: "./weights.pt",
			Mode:            model.DataAssetModeReadMostly,
			Required:        true,
		}},
	})
	mustNoErr(t, err)
	if _, err := stateStore.CreateDataSnapshot(model.DataSnapshot{
		WorkspaceID: workspace.ID,
		Version:     "v1",
		Manifest: model.DataManifest{
			Entries: []model.DataManifestEntry{},
		},
	}); err != nil {
		t.Fatalf("create snapshot: %v", err)
	}
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/data/workspaces/"+workspace.ID, readerKey, nil, http.StatusNotFound)

	recorder = performJSONRequest(t, server, http.MethodPost, "/v1/data/workspaces/"+workspace.ID+"/access", adminKey, map[string]any{
		"tenant_id": grantee.ID,
		"role":      "reader",
	})
	mustStatus(t, recorder, http.StatusOK)

	for _, secret := range []string{readerKey, secondReaderKey} {
		recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/data/workspaces/"+workspace.ID, secret, nil, http.StatusOK)
	}

	recorder = performJSONRequest(t, server, http.MethodPost, "/v1/data/workspaces/"+workspace.ID+"/snapshots", readerKey, map[string]any{
		"version": "reader-write-blocked",
		"manifest": map[string]any{
			"entries": []any{},
		},
	})
	mustStatus(t, recorder, http.StatusForbidden)

	recorder = performJSONRequest(t, server, http.MethodPost, "/v1/data/workspaces/"+workspace.ID+"/transfers/plan-download", readerKey, map[string]any{
		"version": "v1",
	})
	mustStatus(t, recorder, http.StatusOK)
	var plan struct {
		Transfer model.DataTransfer `json:"transfer"`
	}
	mustDecodeJSON(t, recorder, &plan)
	testkit.Requiref(t, plan.Transfer.TenantID == grantee.ID, "expected shared download transfer to belong to grantee tenant %q, got %q", grantee.ID, plan.Transfer.TenantID)
}

func TestDataWorkspaceAPIKeyAccessGrantIsTokenScoped(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	owner := mustCreateTenant(t, stateStore, "Owner Tenant")
	grantee := mustCreateTenant(t, stateStore, "Grantee Tenant")
	_, adminKey := mustCreateAPIKey(t, stateStore, owner.ID, "platform-admin", []string{"platform.admin"})
	targetKey, targetSecret := mustCreateAPIKey(t, stateStore, grantee.ID, "target-token", []string{"data.read"})
	_, otherSecret := mustCreateAPIKey(t, stateStore, grantee.ID, "other-token", []string{"data.read"})
	workspace, err := stateStore.CreateDataWorkspace(model.DataWorkspace{Name: "token scoped weights"})
	mustNoErr(t, err)
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/data/workspaces/"+workspace.ID+"/access", adminKey, map[string]any{
		"api_key_id": targetKey.ID,
		"role":       "reader",
	})
	mustStatus(t, recorder, http.StatusOK)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/data/workspaces/"+workspace.ID, targetSecret, nil, http.StatusOK)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/data/workspaces/"+workspace.ID, otherSecret, nil, http.StatusNotFound)
}
