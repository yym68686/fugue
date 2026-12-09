package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestGetSourceUploadReturnsMetadataAndReferences(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Acme")
	project := mustCreateProject(t, stateStore, tenant.ID, "demo", "demo")
	app, err := stateStore.CreateApp(tenant.ID, project.ID, "demo", "demo", model.AppSpec{
		Image:     "registry.example.com/demo:current",
		RuntimeID: "runtime_managed_shared",
		Replicas:  1,
	})
	mustNoErr(t, err)
	upload, err := stateStore.CreateSourceUpload(tenant.ID, "demo.tgz", "application/gzip", []byte("test-archive"))
	mustNoErr(t, err)
	op, err := stateStore.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeImport,
		Status:          model.OperationStatusCompleted,
		RequestedByType: model.ActorTypeAPIKey,
		RequestedByID:   "key_123",
		AppID:           app.ID,
		DesiredSpec: &model.AppSpec{
			Image:     app.Spec.Image,
			RuntimeID: app.Spec.RuntimeID,
			Replicas:  app.Spec.Replicas,
		},
		DesiredSource: &model.AppSource{
			Type:             model.AppSourceTypeUpload,
			UploadID:         upload.ID,
			UploadFilename:   upload.Filename,
			ArchiveSHA256:    upload.SHA256,
			ArchiveSizeBytes: upload.SizeBytes,
			BuildStrategy:    "dockerfile",
			SourceDir:        "services/runtime",
			ResolvedImageRef: "registry.example.com/fugue-apps/demo:git-abc123",
		},
	})
	mustNoErr(t, err)
	_, apiSecret := mustCreateAPIKey(t, stateStore, tenant.ID, "tenant-admin", []string{"app.read"})

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	req := httptest.NewRequest(http.MethodGet, "/v1/source-uploads/"+upload.ID, nil)
	req.Header.Set("Authorization", "Bearer "+apiSecret)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)

	var response struct {
		SourceUpload model.SourceUploadInspection `json:"source_upload"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Requiref(t, response.SourceUpload.Upload.ID == upload.ID, "expected upload id %q, got %q", upload.ID, response.SourceUpload.Upload.ID)
	testkit.Requiref(t, len(response.SourceUpload.References) == 1, "expected 1 upload reference, got %+v", response.SourceUpload.References)
	if response.SourceUpload.References[0].OperationID != op.ID {
		t.Fatalf("expected operation id %q, got %q", op.ID, response.SourceUpload.References[0].OperationID)
	}
	if response.SourceUpload.References[0].AppName != app.Name {
		t.Fatalf("expected app name %q, got %q", app.Name, response.SourceUpload.References[0].AppName)
	}
}
