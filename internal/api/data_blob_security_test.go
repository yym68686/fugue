package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestDataBlobTransferRejectsTraversalNonPlanAndCrossTenantAccess(t *testing.T) {
	t.Parallel()

	stateStore, server, ownerKey, otherTenantKey, workspace := setupDataBlobSecurityServer(t)
	content := "planned-content"
	digest := testDataDigestString(content)
	transfer := createDataBlobSecurityTransfer(t, stateStore, workspace, model.DataTransferDirectionUpload, digest, int64(len(content)))

	traversal := "..%2F..%2F..%2Fcontrol-plane-secret"
	traversalResponse := performDataBlobSecurityRequest(t, server, http.MethodPut, traversal, transfer.ID, ownerKey, "application/octet-stream", strings.NewReader(content), nil)
	mustStatus(t, traversalResponse, http.StatusBadRequest)

	uppercaseResponse := performDataBlobSecurityRequest(t, server, http.MethodPut, strings.ToUpper(digest), transfer.ID, ownerKey, "application/octet-stream", strings.NewReader(content), nil)
	mustStatus(t, uppercaseResponse, http.StatusBadRequest)

	nonPlanDigest := testDataDigestString("not-in-plan")
	nonPlanResponse := performDataBlobSecurityRequest(t, server, http.MethodPut, nonPlanDigest, transfer.ID, ownerKey, "application/octet-stream", strings.NewReader("not-in-plan"), nil)
	mustStatus(t, nonPlanResponse, http.StatusNotFound)

	crossTenantResponse := performDataBlobSecurityRequest(t, server, http.MethodPut, digest, transfer.ID, otherTenantKey, "application/octet-stream", strings.NewReader(content), nil)
	mustStatus(t, crossTenantResponse, http.StatusForbidden)

	testkit.Require(t, !(stateStore.DataBlobExists(digest) || stateStore.DataBlobExists(nonPlanDigest)), "rejected data blob request committed content")
}

func TestPutDataBlobEnforcesMediaTypeAndExactPlannedSize(t *testing.T) {
	t.Parallel()

	stateStore, server, ownerKey, _, workspace := setupDataBlobSecurityServer(t)

	validContent := "hello"
	validDigest := testDataDigestString(validContent)
	validTransfer := createDataBlobSecurityTransfer(t, stateStore, workspace, model.DataTransferDirectionUpload, validDigest, int64(len(validContent)))
	validResponse := performDataBlobSecurityRequest(t, server, http.MethodPut, validDigest, validTransfer.ID, ownerKey, "application/octet-stream", strings.NewReader(validContent), nil)
	mustStatus(t, validResponse, http.StatusOK)
	testkit.Require(t, stateStore.DataBlobExists(validDigest), "valid upload did not commit the blob")

	wrongMediaContent := "media"
	wrongMediaDigest := testDataDigestString(wrongMediaContent)
	wrongMediaTransfer := createDataBlobSecurityTransfer(t, stateStore, workspace, model.DataTransferDirectionUpload, wrongMediaDigest, int64(len(wrongMediaContent)))
	wrongMediaResponse := performDataBlobSecurityRequest(t, server, http.MethodPut, wrongMediaDigest, wrongMediaTransfer.ID, ownerKey, "text/plain", strings.NewReader(wrongMediaContent), nil)
	mustStatus(t, wrongMediaResponse, http.StatusUnsupportedMediaType)

	overflowContent := "abcdef"
	overflowDigest := testDataDigestString(overflowContent)
	overflowTransfer := createDataBlobSecurityTransfer(t, stateStore, workspace, model.DataTransferDirectionUpload, overflowDigest, 5)
	overflowResponse := performDataBlobSecurityRequest(t, server, http.MethodPut, overflowDigest, overflowTransfer.ID, ownerKey, "application/octet-stream", strings.NewReader(overflowContent), nil)
	mustStatus(t, overflowResponse, http.StatusRequestEntityTooLarge)

	chunkedDigest := testDataDigestString("ghijkl")
	chunkedTransfer := createDataBlobSecurityTransfer(t, stateStore, workspace, model.DataTransferDirectionUpload, chunkedDigest, 5)
	chunkedResponse := performDataBlobSecurityRequest(t, server, http.MethodPut, chunkedDigest, chunkedTransfer.ID, ownerKey, "application/octet-stream", strings.NewReader("ghijkl"), func(request *http.Request) {
		request.ContentLength = -1
		request.TransferEncoding = []string{"chunked"}
	})
	mustStatus(t, chunkedResponse, http.StatusRequestEntityTooLarge)

	shortContent := "tiny"
	shortDigest := testDataDigestString(shortContent)
	shortTransfer := createDataBlobSecurityTransfer(t, stateStore, workspace, model.DataTransferDirectionUpload, shortDigest, 5)
	shortResponse := performDataBlobSecurityRequest(t, server, http.MethodPut, shortDigest, shortTransfer.ID, ownerKey, "application/octet-stream", strings.NewReader(shortContent), nil)
	mustStatus(t, shortResponse, http.StatusBadRequest)

	for _, rejectedDigest := range []string{wrongMediaDigest, overflowDigest, chunkedDigest, shortDigest} {
		testkit.Requiref(t, !stateStore.DataBlobExists(rejectedDigest), "rejected blob %s was committed", rejectedDigest)
	}
}

func TestDataTransferCheckpointCannotExpandBlobAuthorization(t *testing.T) {
	t.Parallel()

	stateStore, server, ownerKey, _, workspace := setupDataBlobSecurityServer(t)
	content := "planned-content"
	digest := testDataDigestString(content)
	transfer := createDataBlobSecurityTransfer(t, stateStore, workspace, model.DataTransferDirectionUpload, digest, int64(len(content)))
	injectedContent := "checkpoint-injected"
	injectedDigest := testDataDigestString(injectedContent)

	injected := performJSONRequest(t, server, http.MethodPost, "/v1/data/transfers/"+transfer.ID+"/checkpoint", ownerKey, map[string]any{
		"bytes_done": int64(len(injectedContent)),
		"blobs": []map[string]any{{
			"sha256":     injectedDigest,
			"size":       len(injectedContent),
			"object_key": model.DataObjectKey(injectedDigest),
			"exists":     true,
		}},
	})
	mustStatus(t, injected, http.StatusBadRequest)

	resized := performJSONRequest(t, server, http.MethodPost, "/v1/data/transfers/"+transfer.ID+"/checkpoint", ownerKey, map[string]any{
		"blobs": []map[string]any{{
			"sha256":     digest,
			"size":       len(content) + 1,
			"object_key": model.DataObjectKey(digest),
		}},
	})
	mustStatus(t, resized, http.StatusBadRequest)

	storedTransfer, err := stateStore.GetDataTransfer(transfer.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(storedTransfer.Status != model.DataTransferStatusPlanned || storedTransfer.BytesDone != 0 || len(storedTransfer.PlanBlobs) != 1 || storedTransfer.PlanBlobs[0].SHA256 != digest || storedTransfer.PlanBlobs[0].Size != int64(len(content))), "rejected checkpoint changed transfer plan: %+v", storedTransfer)

	unauthorizedUpload := performDataBlobSecurityRequest(t, server, http.MethodPut, injectedDigest, transfer.ID, ownerKey, "application/octet-stream", strings.NewReader(injectedContent), nil)
	mustStatus(t, unauthorizedUpload, http.StatusNotFound)
	testkit.Require(t, !stateStore.DataBlobExists(injectedDigest), "checkpoint-injected blob was committed")
}

func TestDataTransferCheckpointCanonicalizesCompactManifestPlan(t *testing.T) {
	t.Parallel()

	stateStore, server, ownerKey, _, workspace := setupDataBlobSecurityServer(t)
	content := "compact-plan-content"
	digest := testDataDigestString(content)
	manifest := model.NormalizeDataManifest(model.DataManifest{Entries: []model.DataManifestEntry{{
		AssetName:    "data",
		RelativePath: "blob.bin",
		Kind:         model.DataManifestEntryKindFile,
		Size:         int64(len(content)),
		SHA256:       digest,
	}}})
	transfer, err := stateStore.CreateDataTransfer(model.DataTransfer{
		TenantID:    workspace.TenantID,
		WorkspaceID: workspace.ID,
		Direction:   model.DataTransferDirectionUpload,
		Status:      model.DataTransferStatusPlanned,
		BytesTotal:  int64(len(content)),
		FilesTotal:  1,
		Manifest:    manifest,
	})
	mustNoErr(t, err)

	resized := performJSONRequest(t, server, http.MethodPost, "/v1/data/transfers/"+transfer.ID+"/checkpoint", ownerKey, map[string]any{
		"blobs": []map[string]any{{
			"sha256":      digest,
			"size":        len(content) + 1,
			"object_key":  model.DataObjectKey(digest),
			"upload_mode": model.DataBlobUploadModeSingle,
			"exists":      true,
		}},
	})
	mustStatus(t, resized, http.StatusBadRequest)
	unchanged, err := stateStore.GetDataTransfer(transfer.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(unchanged.Status != model.DataTransferStatusPlanned || len(unchanged.PlanBlobs) != 0), "rejected compact checkpoint changed transfer: %+v", unchanged)

	accepted := performJSONRequest(t, server, http.MethodPost, "/v1/data/transfers/"+transfer.ID+"/checkpoint", ownerKey, map[string]any{
		"blobs": []map[string]any{{
			"sha256":      digest,
			"size":        len(content),
			"object_key":  model.DataObjectKey(digest),
			"upload_mode": model.DataBlobUploadModeSingle,
			"upload_url":  "https://example.invalid/must-not-persist",
			"exists":      true,
		}},
	})
	mustStatus(t, accepted, http.StatusOK)
	storedTransfer, err := stateStore.GetDataTransfer(transfer.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(storedTransfer.PlanBlobs) == 1, "canonical compact checkpoint blobs = %+v", storedTransfer.PlanBlobs)
	storedBlob := storedTransfer.PlanBlobs[0]
	testkit.Requiref(t, !(storedBlob.SHA256 != digest || storedBlob.Size != int64(len(content)) || storedBlob.ObjectKey != model.DataObjectKey(digest) || storedBlob.UploadMode != model.DataBlobUploadModeSingle || !storedBlob.Exists || storedBlob.UploadURL != ""), "compact checkpoint was not canonicalized: %+v", storedBlob)
}

func TestGetDataBlobImplementsConditionalAndSingleRangeContract(t *testing.T) {
	t.Parallel()

	stateStore, server, ownerKey, _, workspace := setupDataBlobSecurityServer(t)
	content := "0123456789"
	digest := testDataDigestString(content)
	if _, err := stateStore.WriteDataBlob(digest, strings.NewReader(content)); err != nil {
		t.Fatalf("write fixture blob: %v", err)
	}
	transfer := createDataBlobSecurityTransfer(t, stateStore, workspace, model.DataTransferDirectionDownload, digest, int64(len(content)))

	full := performDataBlobSecurityRequest(t, server, http.MethodGet, digest, transfer.ID, ownerKey, "", nil, nil)
	if full.Code != http.StatusOK || full.Body.String() != content {
		t.Fatalf("full response status=%d body=%q", full.Code, full.Body.String())
	}
	if full.Header().Get("Accept-Ranges") != "bytes" || full.Header().Get("ETag") != `"`+digest+`"` || full.Header().Get("X-Fugue-Data-SHA256") != digest {
		t.Fatalf("full response headers = %+v", full.Header())
	}

	partial := performDataBlobSecurityRequest(t, server, http.MethodGet, digest, transfer.ID, ownerKey, "", nil, func(request *http.Request) {
		request.Header.Set("Range", "bytes=2-5")
	})
	if partial.Code != http.StatusPartialContent || partial.Body.String() != "2345" {
		t.Fatalf("partial response status=%d body=%q", partial.Code, partial.Body.String())
	}
	if partial.Header().Get("Content-Range") != "bytes 2-5/10" || partial.Header().Get("Content-Length") != "4" {
		t.Fatalf("partial response headers = %+v", partial.Header())
	}

	notModified := performDataBlobSecurityRequest(t, server, http.MethodGet, digest, transfer.ID, ownerKey, "", nil, func(request *http.Request) {
		request.Header.Set("If-None-Match", `"`+digest+`"`)
	})
	if notModified.Code != http.StatusNotModified || notModified.Body.Len() != 0 {
		t.Fatalf("ETag conditional response status=%d body=%q", notModified.Code, notModified.Body.String())
	}

	modifiedSince := performDataBlobSecurityRequest(t, server, http.MethodGet, digest, transfer.ID, ownerKey, "", nil, func(request *http.Request) {
		request.Header.Set("If-Modified-Since", full.Header().Get("Last-Modified"))
	})
	mustStatus(t, modifiedSince, http.StatusNotModified)

	ifRangeMiss := performDataBlobSecurityRequest(t, server, http.MethodGet, digest, transfer.ID, ownerKey, "", nil, func(request *http.Request) {
		request.Header.Set("Range", "bytes=2-5")
		request.Header.Set("If-Range", `"different"`)
	})
	if ifRangeMiss.Code != http.StatusOK || ifRangeMiss.Body.String() != content {
		t.Fatalf("If-Range miss status=%d body=%q", ifRangeMiss.Code, ifRangeMiss.Body.String())
	}

	invalidRange := performDataBlobSecurityRequest(t, server, http.MethodGet, digest, transfer.ID, ownerKey, "", nil, func(request *http.Request) {
		request.Header.Set("Range", "bytes=0-1,4-5")
	})
	mustStatus(t, invalidRange, http.StatusRequestedRangeNotSatisfiable)
	if invalidRange.Header().Get("Content-Type") != "application/json" || invalidRange.Header().Get("Content-Range") != "bytes */10" {
		t.Fatalf("invalid Range headers = %+v", invalidRange.Header())
	}
	var errorResponse map[string]any
	if err := json.Unmarshal(invalidRange.Body.Bytes(), &errorResponse); err != nil || errorResponse["error"] == "" {
		t.Fatalf("invalid Range did not return ErrorResponse: body=%s err=%v", invalidRange.Body.String(), err)
	}
}

func setupDataBlobSecurityServer(t *testing.T) (*store.Store, *Server, string, string, model.DataWorkspace) {
	t.Helper()

	stateStore := newStoreTestDatabase(t, "")
	ownerTenant := mustCreateTenant(t, stateStore, "Blob Owner")
	otherTenant := mustCreateTenant(t, stateStore, "Other Blob Tenant")
	_, ownerKey := mustCreateAPIKey(t, stateStore, ownerTenant.ID, "blob-owner", []string{"data.read", "data.write"})
	_, otherTenantKey := mustCreateAPIKey(t, stateStore, otherTenant.ID, "blob-other", []string{"data.read", "data.write"})
	managedBackend, err := stateStore.CreateDataBackend(model.DataBackend{
		TenantID: ownerTenant.ID,
		Name:     "Blob Managed Backend",
		Provider: model.DataBackendProviderFugueManaged,
	})
	mustNoErr(t, err)
	workspace, err := stateStore.CreateDataWorkspace(model.DataWorkspace{
		TenantID:         ownerTenant.ID,
		Name:             "Blob Workspace",
		StorageBackendID: managedBackend.ID,
	})
	mustNoErr(t, err)
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	return stateStore, server, ownerKey, otherTenantKey, workspace
}

func createDataBlobSecurityTransfer(t *testing.T, stateStore *store.Store, workspace model.DataWorkspace, direction, digest string, size int64) model.DataTransfer {
	t.Helper()

	transfer, err := stateStore.CreateDataTransfer(model.DataTransfer{
		TenantID:    workspace.TenantID,
		WorkspaceID: workspace.ID,
		Direction:   direction,
		Status:      model.DataTransferStatusPlanned,
		BytesTotal:  size,
		FilesTotal:  1,
		PlanBlobs: []model.DataTransferPlanBlob{{
			SHA256:    digest,
			Size:      size,
			ObjectKey: model.DataObjectKey(digest),
		}},
	})
	mustNoErr(t, err)
	return transfer
}

func performDataBlobSecurityRequest(t *testing.T, server *Server, method, digestPath, transferID, apiKey, contentType string, body io.Reader, mutate func(*http.Request)) *httptest.ResponseRecorder {
	t.Helper()

	target := "/v1/data/blobs/" + digestPath + "?transfer_id=" + url.QueryEscape(transferID)
	request := httptest.NewRequest(method, target, body)
	request.Header.Set("Authorization", "Bearer "+apiKey)
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}
	if mutate != nil {
		mutate(request)
	}
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}
