package api

import (
	"net/http"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestDataBackendMigrationProgressRemainsServerOwned(t *testing.T) {
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "migration owner")
	_, secret := mustCreateAPIKey(t, stateStore, tenant.ID, "data", []string{"data.read", "data.write"})
	newBackend := func(name string) model.DataBackend {
		t.Helper()
		backend, err := stateStore.CreateDataBackend(model.DataBackend{TenantID: tenant.ID, Name: name, Bucket: name, Provider: model.DataBackendProviderS3})
		mustNoErr(t, err)
		return backend
	}
	source, target := newBackend("migration-source"), newBackend("migration-target")
	workspace, err := stateStore.CreateDataWorkspace(model.DataWorkspace{TenantID: tenant.ID, Name: "workspace", StorageBackendID: source.ID})
	mustNoErr(t, err)
	transfer, err := stateStore.StartDataBackendMigration(model.DataTransfer{
		WorkspaceID: workspace.ID, Direction: model.DataTransferDirectionMigrate, Status: model.DataTransferStatusRunning,
		Source: source.ID, Target: target.ID,
	})
	mustNoErr(t, err)
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	path := "/v1/data/transfers/" + transfer.ID
	for _, action := range []string{"refresh", "checkpoint", "complete"} {
		response := performJSONRequest(t, server, http.MethodPost, path+"/"+action, secret, map[string]any{})
		if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "server managed") {
			t.Fatalf("%s returned %d: %s", action, response.Code, response.Body.String())
		}
	}
	stored, err := stateStore.GetDataTransfer(transfer.ID)
	testkit.Requiref(t, !(err != nil || stored.Status != model.DataTransferStatusRunning || !stored.UpdatedAt.Equal(transfer.UpdatedAt)), "client request changed migration state: status=%q error=%v", stored.Status, err)
	mustJSONRequest(t, server, http.MethodPost, path+"/cancel", secret, map[string]any{}, http.StatusOK)
	stored, err = stateStore.GetDataTransfer(transfer.ID)
	if err != nil || stored.Status != model.DataTransferStatusCanceled || stored.FinishedAt == nil || stored.Source != source.ID || stored.Target != target.ID {
		t.Fatalf("cancel did not preserve the migration record: status=%q error=%v", stored.Status, err)
	}
}

func TestDataGrantScopeAndCredentialBoundary(t *testing.T) {
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Data Tenant")
	_, readOnlyKey := mustCreateAPIKey(t, stateStore, tenant.ID, "reader", []string{"data.read"})
	_, grantKey := mustCreateAPIKey(t, stateStore, tenant.ID, "grant", []string{"data.read", "data.grant"})
	backend, err := stateStore.CreateDataBackend(model.DataBackend{
		TenantID:    tenant.ID,
		Name:        "r2",
		Provider:    model.DataBackendProviderCloudflareR2,
		Bucket:      "bucket",
		Endpoint:    "https://example.r2.cloudflarestorage.com",
		Credentials: model.DataBackendCredentials{AccessKeyID: "provider-access", SecretAccessKey: "provider-secret"},
	})
	mustNoErr(t, err)
	workspace, err := stateStore.CreateDataWorkspace(model.DataWorkspace{TenantID: tenant.ID, Name: "workspace", StorageBackendID: backend.ID})
	mustNoErr(t, err)
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})

	mustJSONRequest(t, server, http.MethodPost, "/v1/data/workspaces/"+workspace.ID+"/grants", readOnlyKey, map[string]any{"mode": "read-write"}, http.StatusForbidden)
	created := mustJSONRequest(t, server, http.MethodPost, "/v1/data/workspaces/"+workspace.ID+"/grants", grantKey, map[string]any{"mode": "read-write"}, http.StatusCreated)
	body := created.Body.String()
	testkit.Requiref(t, !(strings.Contains(body, "provider-secret") || strings.Contains(body, "secret_access_key") || strings.Contains(body, "provider-access")), "grant response exposed provider credential: %s", body)
	testkit.Requiref(t, strings.Contains(body, "fugue_data_grant"), "grant response did not include grant secret: %s", body)
}

func TestDataTransferCheckpointPersistsServerSideState(t *testing.T) {
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Data Tenant")
	_, secret := mustCreateAPIKey(t, stateStore, tenant.ID, "data", []string{"data.read", "data.write"})
	workspace, err := stateStore.CreateDataWorkspace(model.DataWorkspace{TenantID: tenant.ID, Name: "workspace"})
	mustNoErr(t, err)
	transfer, err := stateStore.CreateDataTransfer(model.DataTransfer{
		WorkspaceID: workspace.ID,
		Direction:   model.DataTransferDirectionUpload,
		Status:      model.DataTransferStatusPlanned,
		BytesTotal:  10,
		FilesTotal:  1,
		PlanBlobs: []model.DataTransferPlanBlob{{
			SHA256:     strings.Repeat("a", 64),
			Size:       10,
			ObjectKey:  "blobs/sha256/aa/aa/blob",
			UploadURL:  "https://example.invalid/upload",
			UploadMode: model.DataBlobUploadModeMultipart,
			UploadID:   "upload-1",
			Parts: []model.DataTransferPart{{
				PartNumber: 1,
				UploadURL:  "https://example.invalid/part",
				Size:       10,
			}},
		}},
	})
	mustNoErr(t, err)
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/data/transfers/"+transfer.ID+"/checkpoint", secret, map[string]any{
		"bytes_done": 10,
		"files_done": 1,
		"blobs": []map[string]any{{
			"sha256":      strings.Repeat("a", 64),
			"size":        10,
			"object_key":  "blobs/sha256/aa/aa/blob",
			"upload_mode": model.DataBlobUploadModeMultipart,
			"upload_id":   "upload-1",
			"exists":      true,
			"parts": []map[string]any{{
				"part_number": 1,
				"etag":        "etag-1",
				"completed":   true,
				"upload_url":  "https://example.invalid/should-not-persist",
			}},
		}},
	})
	mustStatus(t, recorder, http.StatusOK)
	updated, err := stateStore.GetDataTransfer(transfer.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(updated.Status != model.DataTransferStatusRunning || updated.BytesDone != 10 || updated.FilesDone != 1), "unexpected checkpointed transfer: %+v", updated)
	testkit.Requiref(t, !(!updated.PlanBlobs[0].Exists || !updated.PlanBlobs[0].Parts[0].Completed || updated.PlanBlobs[0].Parts[0].ETag != "etag-1"), "checkpoint did not persist part state: %+v", updated.PlanBlobs)
	testkit.Requiref(t, !(updated.PlanBlobs[0].UploadURL != "" || updated.PlanBlobs[0].Parts[0].UploadURL != ""), "checkpoint persisted live presigned URLs: %+v", updated.PlanBlobs)
}
