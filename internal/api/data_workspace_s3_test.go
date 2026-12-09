package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/objectstorage"
	"fugue/internal/testkit"
)

func TestDataWorkspaceS3MultipartPlanRefreshAndComplete(t *testing.T) {
	var headCalls, createMultipartCalls, listPartsCalls, completeCalls int
	s3Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead:
			headCalls++
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPost && hasQueryKey(r, "uploads"):
			createMultipartCalls++
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<CreateMultipartUploadResult><Bucket>bucket</Bucket><Key>key</Key><UploadId>upload-1</UploadId></CreateMultipartUploadResult>`))
		case r.Method == http.MethodGet && r.URL.Query().Get("uploadId") == "upload-1":
			listPartsCalls++
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<ListPartsResult><Bucket>bucket</Bucket><Key>key</Key><UploadId>upload-1</UploadId><IsTruncated>false</IsTruncated><Part><PartNumber>1</PartNumber><ETag>&quot;etag-1&quot;</ETag><Size>67108864</Size></Part></ListPartsResult>`))
		case r.Method == http.MethodPost && r.URL.Query().Get("uploadId") == "upload-1":
			completeCalls++
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>key</Key><ETag>&quot;etag-final&quot;</ETag></CompleteMultipartUploadResult>`))
		default:
			t.Fatalf("unexpected fake s3 request %s %s", r.Method, r.URL.String())
		}
	}))
	defer s3Server.Close()

	const fixture = "workspace-s3-multipart-origin"
	stateStore := newStoreTestDatabase(t, fixture)
	db := openStoreTestSQL(t, fixture)
	mustNoErr(t, stateStore.Init())
	tenant := mustCreateTenant(t, stateStore, "Data Tenant")
	_, secret := mustCreateAPIKey(t, stateStore, tenant.ID, "data", []string{"data.read", "data.write", "data.admin"})
	backend, err := stateStore.CreateDataBackend(model.DataBackend{
		TenantID: tenant.ID,
		Name:     "fake-s3",
		Provider: model.DataBackendProviderS3,
		Bucket:   "bucket",
		Endpoint: s3Server.URL,
		Region:   "us-east-1",
		Prefix:   "uploads",
		Credentials: model.DataBackendCredentials{
			AccessKeyID:     "access",
			SecretAccessKey: "secret",
		},
	})
	mustNoErr(t, err)
	workspace, err := stateStore.CreateDataWorkspace(model.DataWorkspace{
		TenantID:         tenant.ID,
		Name:             "workspace",
		StorageBackendID: backend.ID,
		Assets:           []model.DataAsset{{Name: "data", Path: "./data"}},
	})
	mustNoErr(t, err)
	apiServer := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	httpServer := httptest.NewServer(apiServer.Handler())
	defer httpServer.Close()

	manifest := model.NormalizeDataManifest(model.DataManifest{Entries: []model.DataManifestEntry{{
		AssetName:    "data",
		RelativePath: "big.bin",
		Kind:         model.DataManifestEntryKindFile,
		Size:         objectstorage.MultipartPartSize + 1,
		SHA256:       strings.Repeat("a", 64),
	}}})
	planBody, _ := json.Marshal(map[string]any{"version": "v1", "manifest": manifest})
	req, _ := http.NewRequest(http.MethodPost, httpServer.URL+"/v1/data/workspaces/"+workspace.ID+"/transfers/plan-upload", bytes.NewReader(planBody))
	req.Header.Set("Authorization", "Bearer "+secret)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	mustNoErr(t, err)
	defer resp.Body.Close()
	testkit.Requiref(t, resp.StatusCode == http.StatusOK, "plan upload status %d", resp.StatusCode)
	planRaw, err := io.ReadAll(resp.Body)
	mustNoErr(t, err)
	testkit.Requiref(t, !(bytes.Contains(planRaw, []byte(`"manifest"`)) || bytes.Contains(planRaw, []byte(`"plan_blobs"`)) ||
		bytes.Contains(planRaw, []byte("placement_sha256"))), "upload plan response should not echo manifest or plan blobs, got %s", string(planRaw))
	var plan dataUploadPlanResponse
	mustNoErr(t, json.Unmarshal(planRaw, &plan))
	testkit.Requiref(t, !(createMultipartCalls != 1 || len(plan.Blobs) != 1 || plan.Blobs[0].UploadMode != model.DataBlobUploadModeMultipart || len(plan.Blobs[0].Parts) != 2), "unexpected multipart plan calls=%d blobs=%+v", createMultipartCalls, plan.Blobs)
	testkit.Requiref(t, headCalls == 0, "upload plan should not issue object HEAD requests, got %d", headCalls)
	storedTransfer, err := stateStore.GetDataTransfer(plan.Transfer.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(storedTransfer.PlanBlobs) != 1 || storedTransfer.PlanBlobs[0].UploadID != "upload-1" || storedTransfer.PlanBlobs[0].Parts[0].UploadURL != ""), "expected stored transfer to keep only sanitized multipart state, got %+v", storedTransfer.PlanBlobs)
	expected, err := objectstorage.MultipartPlacementCommitment(backend, manifest.Entries[0].ObjectKey)
	mustNoErr(t, err)
	readOrigin := func() (string, string) {
		t.Helper()
		var placement, version string
		testkit.NoErr(t, db.QueryRowContext(t.Context(), `
SELECT placement_sha256,xmin::text FROM fugue_workspace_upload_origin.uploads
WHERE transfer_id=$1 AND object_key=$2 AND upload_id=$3`, storedTransfer.ID, manifest.Entries[0].ObjectKey, "upload-1").Scan(&placement, &version))
		return placement, version
	}
	firstPlacement, firstOriginVersion := readOrigin()
	testkit.Require(t, firstPlacement == expected, "the origin must describe the backend that created the upload")
	testkit.Requiref(t, !(listPartsCalls != 1 || !plan.Blobs[0].Parts[0].Completed || plan.Blobs[0].Parts[0].ETag != "etag-1"), "unexpected initial refreshed parts calls=%d blobs=%+v", listPartsCalls, plan.Blobs)

	refreshReq, _ := http.NewRequest(http.MethodPost, httpServer.URL+"/v1/data/transfers/"+plan.Transfer.ID+"/refresh", nil)
	refreshReq.Header.Set("Authorization", "Bearer "+secret)
	refreshResp, err := http.DefaultClient.Do(refreshReq)
	mustNoErr(t, err)
	defer refreshResp.Body.Close()
	testkit.Requiref(t, refreshResp.StatusCode == http.StatusOK, "refresh status %d", refreshResp.StatusCode)
	refreshRaw, err := io.ReadAll(refreshResp.Body)
	mustNoErr(t, err)
	testkit.Requiref(t, !(bytes.Contains(refreshRaw, []byte(`"manifest"`)) || bytes.Contains(refreshRaw, []byte(`"plan_blobs"`)) ||
		bytes.Contains(refreshRaw, []byte("placement_sha256"))), "upload refresh response should not echo manifest or plan blobs, got %s", string(refreshRaw))
	var refresh struct {
		Workspace model.DataWorkspace    `json:"workspace"`
		Transfer  model.DataTransfer     `json:"transfer"`
		Blobs     []dataTransferPlanBlob `json:"blobs"`
	}
	mustNoErr(t, json.Unmarshal(refreshRaw, &refresh))
	testkit.Requiref(t, !(listPartsCalls != 2 || !refresh.Blobs[0].Parts[0].Completed || refresh.Blobs[0].Parts[0].ETag != "etag-1"), "unexpected refreshed parts calls=%d blobs=%+v", listPartsCalls, refresh.Blobs)
	if placement, version := readOrigin(); placement != expected || version != firstOriginVersion || createMultipartCalls != 1 {
		t.Fatal("refresh must not recreate or rewrite the origin of an existing upload")
	}

	completeBody, _ := json.Marshal(map[string]any{"sha256": manifest.Entries[0].SHA256, "upload_id": "upload-1", "parts": refresh.Blobs[0].Parts[:1]})
	completeReq, _ := http.NewRequest(http.MethodPost, httpServer.URL+"/v1/data/transfers/"+plan.Transfer.ID+"/multipart/complete", bytes.NewReader(completeBody))
	completeReq.Header.Set("Authorization", "Bearer "+secret)
	completeReq.Header.Set("Content-Type", "application/json")
	completeResp, err := http.DefaultClient.Do(completeReq)
	mustNoErr(t, err)
	defer completeResp.Body.Close()
	testkit.Requiref(t, completeResp.StatusCode == http.StatusOK, "complete status %d", completeResp.StatusCode)
	testkit.Requiref(t, completeCalls == 1, "expected complete multipart call, got %d", completeCalls)

	// A previous plan request can stop after saving the intent but before
	// persisting its handles. A later refresh creates, and must record, a new
	// upload rather than treating it as an existing checkpoint.
	recoverManifest := model.NormalizeDataManifest(model.DataManifest{Entries: []model.DataManifestEntry{{
		AssetName: "data", RelativePath: "interrupted.bin", Kind: model.DataManifestEntryKindFile,
		Size: objectstorage.MultipartPartSize + 1, SHA256: strings.Repeat("b", 64),
	}}})
	recoverTransfer, err := stateStore.CreateDataTransfer(model.DataTransfer{
		WorkspaceID: workspace.ID, Direction: model.DataTransferDirectionUpload,
		Status: model.DataTransferStatusPlanned, Source: "cli", Target: backend.ID, Manifest: recoverManifest,
	})
	mustNoErr(t, err)
	recoverReq, _ := http.NewRequest(http.MethodPost, httpServer.URL+"/v1/data/transfers/"+recoverTransfer.ID+"/refresh", nil)
	recoverReq.Header.Set("Authorization", "Bearer "+secret)
	recoverResp, err := http.DefaultClient.Do(recoverReq)
	mustNoErr(t, err)
	defer recoverResp.Body.Close()
	testkit.Requiref(t, !(recoverResp.StatusCode != http.StatusOK || createMultipartCalls != 2), "refresh did not resume the interrupted plan: status=%d, creates=%d", recoverResp.StatusCode, createMultipartCalls)
	var recovered string
	recoverKey := recoverManifest.Entries[0].ObjectKey
	expectRecovered, err := objectstorage.MultipartPlacementCommitment(backend, recoverKey)
	mustNoErr(t, err)
	if err := db.QueryRowContext(t.Context(), `
SELECT placement_sha256 FROM fugue_workspace_upload_origin.uploads
WHERE transfer_id=$1 AND object_key=$2 AND upload_id='upload-1'`, recoverTransfer.ID, recoverKey).Scan(&recovered); err != nil || recovered != expectRecovered {
		t.Fatalf("refresh did not commit the new upload origin: %v", err)
	}
}

func TestDataWorkspaceS3DownloadPlanPaginatesAuthorization(t *testing.T) {
	var s3Calls int
	s3Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s3Calls++
		t.Fatalf("download plan should not call fake s3 server, got %s %s", r.Method, r.URL.String())
	}))
	defer s3Server.Close()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Data Tenant")
	_, secret := mustCreateAPIKey(t, stateStore, tenant.ID, "data", []string{"data.read"})
	backend, err := stateStore.CreateDataBackend(model.DataBackend{
		TenantID: tenant.ID,
		Name:     "fake-s3",
		Provider: model.DataBackendProviderS3,
		Bucket:   "bucket",
		Endpoint: s3Server.URL,
		Region:   "us-east-1",
		Credentials: model.DataBackendCredentials{
			AccessKeyID:     "access",
			SecretAccessKey: "secret",
		},
	})
	mustNoErr(t, err)
	workspace, err := stateStore.CreateDataWorkspace(model.DataWorkspace{
		TenantID:         tenant.ID,
		Name:             "workspace",
		StorageBackendID: backend.ID,
		Assets:           []model.DataAsset{{Name: "data", Path: "./data"}},
	})
	mustNoErr(t, err)
	entries := []model.DataManifestEntry{}
	for _, digest := range []string{strings.Repeat("1", 64), strings.Repeat("2", 64), strings.Repeat("3", 64)} {
		entries = append(entries, model.DataManifestEntry{
			AssetName:    "data",
			RelativePath: digest[:8] + ".bin",
			Kind:         model.DataManifestEntryKindFile,
			Size:         1,
			SHA256:       digest,
		})
	}
	snapshot, err := stateStore.CreateDataSnapshot(model.DataSnapshot{
		WorkspaceID: workspace.ID,
		Version:     "v1",
		Manifest:    model.NormalizeDataManifest(model.DataManifest{Entries: entries}),
	})
	mustNoErr(t, err)
	apiServer := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	httpServer := httptest.NewServer(apiServer.Handler())
	defer httpServer.Close()

	planBody, _ := json.Marshal(map[string]any{"version": "v1"})
	req, _ := http.NewRequest(http.MethodPost, httpServer.URL+"/v1/data/workspaces/"+workspace.ID+"/transfers/plan-download?blob_limit=2", bytes.NewReader(planBody))
	req.Header.Set("Authorization", "Bearer "+secret)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	mustNoErr(t, err)
	defer resp.Body.Close()
	testkit.Requiref(t, resp.StatusCode == http.StatusOK, "plan download status %d", resp.StatusCode)
	var plan dataDownloadPlanResponse
	mustNoErr(t, json.NewDecoder(resp.Body).Decode(&plan))
	testkit.Requiref(t, !(plan.Snapshot.ID != snapshot.ID || len(plan.Blobs) != 2 || plan.BlobsTotal != 3 || plan.BlobsLimit != 2 || plan.BlobsNextOffset == nil || *plan.BlobsNextOffset != 2), "unexpected first page: %+v", plan)
	for _, blob := range plan.Blobs {
		testkit.Requiref(t, !(!blob.Exists || blob.DownloadURL == ""), "expected authorized download blob, got %+v", blob)
	}
	storedTransfer, err := stateStore.GetDataTransfer(plan.Transfer.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(storedTransfer.PlanBlobs) == 0, "expected direct download plan state to stay compact, got %+v", storedTransfer.PlanBlobs)

	refreshReq, _ := http.NewRequest(http.MethodPost, httpServer.URL+"/v1/data/transfers/"+plan.Transfer.ID+"/refresh?blob_offset=2&blob_limit=2", nil)
	refreshReq.Header.Set("Authorization", "Bearer "+secret)
	refreshResp, err := http.DefaultClient.Do(refreshReq)
	mustNoErr(t, err)
	defer refreshResp.Body.Close()
	testkit.Requiref(t, refreshResp.StatusCode == http.StatusOK, "refresh status %d", refreshResp.StatusCode)
	var refresh struct {
		Blobs           []dataTransferPlanBlob `json:"blobs"`
		BlobsTotal      int                    `json:"blobs_total"`
		BlobsOffset     int                    `json:"blobs_offset"`
		BlobsNextOffset *int                   `json:"blobs_next_offset"`
	}
	mustNoErr(t, json.NewDecoder(refreshResp.Body).Decode(&refresh))
	testkit.Requiref(t, !(len(refresh.Blobs) != 1 || refresh.BlobsTotal != 3 || refresh.BlobsOffset != 2 || refresh.BlobsNextOffset != nil), "unexpected second page: %+v", refresh)
	if !refresh.Blobs[0].Exists || refresh.Blobs[0].DownloadURL == "" {
		t.Fatalf("expected authorized refreshed blob, got %+v", refresh.Blobs[0])
	}
	testkit.Requiref(t, s3Calls == 0, "expected no fake s3 requests, got %d", s3Calls)
}

func TestDataWorkspaceIncompleteDirectBackendDoesNotFallbackToManagedBlobAPI(t *testing.T) {
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Data Tenant")
	_, secret := mustCreateAPIKey(t, stateStore, tenant.ID, "data", []string{"data.write"})
	backend, err := stateStore.CreateDataBackend(model.DataBackend{
		TenantID: tenant.ID,
		Name:     "incomplete-r2",
		Provider: model.DataBackendProviderCloudflareR2,
	})
	mustNoErr(t, err)
	workspace, err := stateStore.CreateDataWorkspace(model.DataWorkspace{
		TenantID:         tenant.ID,
		Name:             "workspace",
		StorageBackendID: backend.ID,
	})
	mustNoErr(t, err)
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	manifest := model.NormalizeDataManifest(model.DataManifest{Entries: []model.DataManifestEntry{{
		AssetName:    "data",
		RelativePath: "big.bin",
		Kind:         model.DataManifestEntryKindFile,
		Size:         objectstorage.MultipartPartSize + 1,
		SHA256:       strings.Repeat("b", 64),
	}}})
	recorder := mustJSONRequest(t, server, http.MethodPost, "/v1/data/workspaces/"+workspace.ID+"/transfers/plan-upload", secret, map[string]any{"manifest": manifest}, http.StatusConflict)
	body := recorder.Body.String()
	testkit.Requiref(t, !(!strings.Contains(body, "data backend configuration error") || !strings.Contains(body, "no bucket configured")), "expected precise backend configuration error, got %s", body)
	testkit.Requiref(t, !strings.Contains(body, "/v1/data/blobs"), "incomplete direct backend should not fall back to managed blob API, got %s", body)
}

func TestRefreshDataTransferAuthorizationRejectsFinishedTransfers(t *testing.T) {
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Data Tenant")
	_, secret := mustCreateAPIKey(t, stateStore, tenant.ID, "data", []string{"data.write"})
	workspace, err := stateStore.CreateDataWorkspace(model.DataWorkspace{TenantID: tenant.ID, Name: "workspace"})
	mustNoErr(t, err)
	transfer, err := stateStore.CreateDataTransfer(model.DataTransfer{
		WorkspaceID: workspace.ID,
		Direction:   model.DataTransferDirectionUpload,
		Status:      model.DataTransferStatusFailed,
		BytesTotal:  10,
		FilesTotal:  1,
		PlanBlobs: []model.DataTransferPlanBlob{{
			SHA256:    strings.Repeat("c", 64),
			Size:      10,
			ObjectKey: "blobs/sha256/cc/cc/blob",
		}},
	})
	mustNoErr(t, err)
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	mustJSONRequest(t, server, http.MethodPost, "/v1/data/transfers/"+transfer.ID+"/refresh", secret, nil, http.StatusConflict)
	stored, err := stateStore.GetDataTransfer(transfer.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, stored.Status == model.DataTransferStatusFailed, "refresh should not revive failed transfer, got %s", stored.Status)
}

func TestDataWorkspaceS3UploadPlanUsesSnapshotIndexWithoutHEAD(t *testing.T) {
	var headCalls, createMultipartCalls int
	s3Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead:
			headCalls++
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && hasQueryKey(r, "uploads"):
			createMultipartCalls++
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<CreateMultipartUploadResult><Bucket>bucket</Bucket><Key>key</Key><UploadId>upload-1</UploadId></CreateMultipartUploadResult>`))
		default:
			t.Fatalf("unexpected fake s3 request %s %s", r.Method, r.URL.String())
		}
	}))
	defer s3Server.Close()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Data Tenant")
	_, secret := mustCreateAPIKey(t, stateStore, tenant.ID, "data", []string{"data.read", "data.write", "data.admin"})
	backend, err := stateStore.CreateDataBackend(model.DataBackend{
		TenantID: tenant.ID,
		Name:     "fake-s3",
		Provider: model.DataBackendProviderS3,
		Bucket:   "bucket",
		Endpoint: s3Server.URL,
		Region:   "us-east-1",
		Credentials: model.DataBackendCredentials{
			AccessKeyID:     "access",
			SecretAccessKey: "secret",
		},
	})
	mustNoErr(t, err)
	workspace, err := stateStore.CreateDataWorkspace(model.DataWorkspace{
		TenantID:         tenant.ID,
		Name:             "workspace",
		StorageBackendID: backend.ID,
		Assets:           []model.DataAsset{{Name: "data", Path: "./data"}},
	})
	mustNoErr(t, err)
	digest := strings.Repeat("c", 64)
	manifest := model.NormalizeDataManifest(model.DataManifest{Entries: []model.DataManifestEntry{{
		AssetName:    "data",
		RelativePath: "cached.bin",
		Kind:         model.DataManifestEntryKindFile,
		Size:         objectstorage.MultipartPartSize + 1,
		SHA256:       digest,
	}}})
	if _, err := stateStore.CreateDataSnapshot(model.DataSnapshot{WorkspaceID: workspace.ID, Version: "v1", Manifest: manifest}); err != nil {
		t.Fatalf("create snapshot: %v", err)
	}
	apiServer := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	httpServer := httptest.NewServer(apiServer.Handler())
	defer httpServer.Close()

	planBody, _ := json.Marshal(map[string]any{"version": "v2", "manifest": manifest})
	req, _ := http.NewRequest(http.MethodPost, httpServer.URL+"/v1/data/workspaces/"+workspace.ID+"/transfers/plan-upload", bytes.NewReader(planBody))
	req.Header.Set("Authorization", "Bearer "+secret)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	mustNoErr(t, err)
	defer resp.Body.Close()
	testkit.Requiref(t, resp.StatusCode == http.StatusOK, "plan upload status %d", resp.StatusCode)
	var plan dataUploadPlanResponse
	mustNoErr(t, json.NewDecoder(resp.Body).Decode(&plan))
	testkit.Requiref(t, !(len(plan.Blobs) != 1 || !plan.Blobs[0].Exists || plan.Blobs[0].UploadURL != "" || plan.Blobs[0].UploadID != ""), "expected snapshot-backed blob to be skipped, got %+v", plan.Blobs)
	testkit.Requiref(t, !(headCalls != 0 || createMultipartCalls != 0), "expected no s3 calls for snapshot-backed blob, head=%d multipart=%d", headCalls, createMultipartCalls)
}

func TestDataWorkspaceS3UploadPlanPagesBlobs(t *testing.T) {
	var s3Calls int
	s3Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s3Calls++
		t.Fatalf("upload plan pagination should not require fake s3 request %s %s", r.Method, r.URL.String())
	}))
	defer s3Server.Close()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Data Tenant")
	_, secret := mustCreateAPIKey(t, stateStore, tenant.ID, "data", []string{"data.read", "data.write", "data.admin"})
	backend, err := stateStore.CreateDataBackend(model.DataBackend{
		TenantID: tenant.ID,
		Name:     "fake-s3",
		Provider: model.DataBackendProviderS3,
		Bucket:   "bucket",
		Endpoint: s3Server.URL,
		Region:   "us-east-1",
		Credentials: model.DataBackendCredentials{
			AccessKeyID:     "access",
			SecretAccessKey: "secret",
		},
	})
	mustNoErr(t, err)
	workspace, err := stateStore.CreateDataWorkspace(model.DataWorkspace{
		TenantID:         tenant.ID,
		Name:             "workspace",
		StorageBackendID: backend.ID,
		Assets:           []model.DataAsset{{Name: "data", Path: "./data"}},
	})
	mustNoErr(t, err)
	manifest := model.NormalizeDataManifest(model.DataManifest{Entries: []model.DataManifestEntry{
		{AssetName: "data", RelativePath: "a.bin", Kind: model.DataManifestEntryKindFile, Size: 1, SHA256: strings.Repeat("1", 64)},
		{AssetName: "data", RelativePath: "b.bin", Kind: model.DataManifestEntryKindFile, Size: 1, SHA256: strings.Repeat("2", 64)},
		{AssetName: "data", RelativePath: "c.bin", Kind: model.DataManifestEntryKindFile, Size: 1, SHA256: strings.Repeat("3", 64)},
	}})
	apiServer := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	httpServer := httptest.NewServer(apiServer.Handler())
	defer httpServer.Close()

	planBody, _ := json.Marshal(map[string]any{"version": "v1", "manifest": manifest})
	req, _ := http.NewRequest(http.MethodPost, httpServer.URL+"/v1/data/workspaces/"+workspace.ID+"/transfers/plan-upload?blob_limit=2", bytes.NewReader(planBody))
	req.Header.Set("Authorization", "Bearer "+secret)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	mustNoErr(t, err)
	defer resp.Body.Close()
	testkit.Requiref(t, resp.StatusCode == http.StatusOK, "plan upload status %d", resp.StatusCode)
	var plan dataUploadPlanResponse
	mustNoErr(t, json.NewDecoder(resp.Body).Decode(&plan))
	testkit.Requiref(t, !(len(plan.Blobs) != 2 || plan.BlobsTotal != 3 || plan.BlobsLimit != 2 || plan.BlobsNextOffset == nil || *plan.BlobsNextOffset != 2), "unexpected first page: %+v", plan)
	storedTransfer, err := stateStore.GetDataTransfer(plan.Transfer.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(storedTransfer.PlanBlobs) == 0, "expected single-part direct upload plan state to stay compact, got %+v", storedTransfer.PlanBlobs)
	refreshReq, _ := http.NewRequest(http.MethodPost, httpServer.URL+"/v1/data/transfers/"+plan.Transfer.ID+"/refresh?blob_offset=2&blob_limit=2", nil)
	refreshReq.Header.Set("Authorization", "Bearer "+secret)
	refreshResp, err := http.DefaultClient.Do(refreshReq)
	mustNoErr(t, err)
	defer refreshResp.Body.Close()
	testkit.Requiref(t, refreshResp.StatusCode == http.StatusOK, "refresh status %d", refreshResp.StatusCode)
	var refresh struct {
		Blobs           []dataTransferPlanBlob `json:"blobs"`
		BlobsTotal      int                    `json:"blobs_total"`
		BlobsOffset     int                    `json:"blobs_offset"`
		BlobsNextOffset *int                   `json:"blobs_next_offset"`
	}
	mustNoErr(t, json.NewDecoder(refreshResp.Body).Decode(&refresh))
	testkit.Requiref(t, !(len(refresh.Blobs) != 1 || refresh.BlobsTotal != 3 || refresh.BlobsOffset != 2 || refresh.BlobsNextOffset != nil), "unexpected second page: %+v", refresh)
	storedTransfer, err = stateStore.GetDataTransfer(plan.Transfer.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(storedTransfer.PlanBlobs) == 0, "expected refreshed single-part direct upload state to stay compact, got %+v", storedTransfer.PlanBlobs)
	testkit.Requiref(t, s3Calls == 0, "expected no fake s3 requests, got %d", s3Calls)
}

func TestDataWorkspaceS3MultipartAbort(t *testing.T) {
	var headCalls, createMultipartCalls, listPartsCalls, abortCalls int
	s3Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead:
			headCalls++
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPost && hasQueryKey(r, "uploads"):
			createMultipartCalls++
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<CreateMultipartUploadResult><Bucket>bucket</Bucket><Key>key</Key><UploadId>upload-1</UploadId></CreateMultipartUploadResult>`))
		case r.Method == http.MethodGet && r.URL.Query().Get("uploadId") == "upload-1":
			listPartsCalls++
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<ListPartsResult><Bucket>bucket</Bucket><Key>key</Key><UploadId>upload-1</UploadId><IsTruncated>false</IsTruncated></ListPartsResult>`))
		case r.Method == http.MethodDelete && r.URL.Query().Get("uploadId") == "upload-1":
			abortCalls++
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Fatalf("unexpected fake s3 request %s %s", r.Method, r.URL.String())
		}
	}))
	defer s3Server.Close()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Data Tenant")
	_, secret := mustCreateAPIKey(t, stateStore, tenant.ID, "data", []string{"data.read", "data.write", "data.admin"})
	backend, err := stateStore.CreateDataBackend(model.DataBackend{
		TenantID: tenant.ID,
		Name:     "fake-s3",
		Provider: model.DataBackendProviderS3,
		Bucket:   "bucket",
		Endpoint: s3Server.URL,
		Region:   "us-east-1",
		Credentials: model.DataBackendCredentials{
			AccessKeyID:     "access",
			SecretAccessKey: "secret",
		},
	})
	mustNoErr(t, err)
	workspace, err := stateStore.CreateDataWorkspace(model.DataWorkspace{
		TenantID:         tenant.ID,
		Name:             "workspace",
		StorageBackendID: backend.ID,
		Assets:           []model.DataAsset{{Name: "data", Path: "./data"}},
	})
	mustNoErr(t, err)
	apiServer := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	httpServer := httptest.NewServer(apiServer.Handler())
	defer httpServer.Close()

	manifest := model.NormalizeDataManifest(model.DataManifest{Entries: []model.DataManifestEntry{{
		AssetName:    "data",
		RelativePath: "big.bin",
		Kind:         model.DataManifestEntryKindFile,
		Size:         objectstorage.MultipartPartSize + 1,
		SHA256:       strings.Repeat("b", 64),
	}}})
	planBody, _ := json.Marshal(map[string]any{"version": "v1", "manifest": manifest})
	req, _ := http.NewRequest(http.MethodPost, httpServer.URL+"/v1/data/workspaces/"+workspace.ID+"/transfers/plan-upload", bytes.NewReader(planBody))
	req.Header.Set("Authorization", "Bearer "+secret)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	mustNoErr(t, err)
	defer resp.Body.Close()
	testkit.Requiref(t, resp.StatusCode == http.StatusOK, "plan upload status %d", resp.StatusCode)
	var plan dataUploadPlanResponse
	mustNoErr(t, json.NewDecoder(resp.Body).Decode(&plan))
	testkit.Requiref(t, !(createMultipartCalls != 1 || len(plan.Blobs) != 1 || plan.Blobs[0].UploadID != "upload-1"), "unexpected multipart plan calls=%d blobs=%+v", createMultipartCalls, plan.Blobs)
	testkit.Requiref(t, headCalls == 0, "upload plan should not issue object HEAD requests, got %d", headCalls)
	testkit.Requiref(t, listPartsCalls == 1, "expected initial list parts call, got %d", listPartsCalls)
	abortBody, _ := json.Marshal(map[string]any{"sha256": manifest.Entries[0].SHA256, "upload_id": "upload-1"})
	abortReq, _ := http.NewRequest(http.MethodPost, httpServer.URL+"/v1/data/transfers/"+plan.Transfer.ID+"/multipart/abort", bytes.NewReader(abortBody))
	abortReq.Header.Set("Authorization", "Bearer "+secret)
	abortReq.Header.Set("Content-Type", "application/json")
	abortResp, err := http.DefaultClient.Do(abortReq)
	mustNoErr(t, err)
	defer abortResp.Body.Close()
	testkit.Requiref(t, abortResp.StatusCode == http.StatusOK, "abort status %d", abortResp.StatusCode)
	testkit.Requiref(t, abortCalls == 1, "expected one abort call, got %d", abortCalls)
}

func TestMigrateDataWorkspaceBackendCopiesAndCutsOver(t *testing.T) {
	content := []byte("training-data")
	digest := testDataDigestString(string(content))
	sourceServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("unexpected source request %s %s", r.Method, r.URL.String())
		}
		w.Header().Set("Content-Length", "13")
		_, _ = w.Write(content)
	}))
	defer sourceServer.Close()
	var putObjectCalls int
	targetServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			if putObjectCalls > 0 {
				w.Header().Set("Content-Length", "13")
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			putObjectCalls++
			var body bytes.Buffer
			_, _ = body.ReadFrom(r.Body)
			if body.String() != string(content) {
				t.Fatalf("unexpected migrated body %q", body.String())
			}
			w.WriteHeader(http.StatusOK)
		default:
			t.Fatalf("unexpected target request %s %s", r.Method, r.URL.String())
		}
	}))
	defer targetServer.Close()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Data Tenant")
	sourceBackend, err := stateStore.CreateDataBackend(model.DataBackend{TenantID: tenant.ID, Name: "source-s3", Provider: model.DataBackendProviderS3, Bucket: "bucket", Endpoint: sourceServer.URL, Region: "us-east-1", Credentials: model.DataBackendCredentials{AccessKeyID: "access", SecretAccessKey: "secret"}})
	mustNoErr(t, err)
	targetBackend, err := stateStore.CreateDataBackend(model.DataBackend{TenantID: tenant.ID, Name: "target-s3", Provider: model.DataBackendProviderS3, Bucket: "bucket", Endpoint: targetServer.URL, Region: "us-east-1", Credentials: model.DataBackendCredentials{AccessKeyID: "access", SecretAccessKey: "secret"}})
	mustNoErr(t, err)
	workspace, err := stateStore.CreateDataWorkspace(model.DataWorkspace{TenantID: tenant.ID, Name: "workspace", StorageBackendID: sourceBackend.ID})
	mustNoErr(t, err)
	_, err = stateStore.CreateDataSnapshot(model.DataSnapshot{
		WorkspaceID: workspace.ID,
		Version:     "v1",
		Manifest: model.NormalizeDataManifest(model.DataManifest{Entries: []model.DataManifestEntry{{
			AssetName:    "data",
			RelativePath: "sample.txt",
			Kind:         model.DataManifestEntryKindFile,
			Size:         int64(len(content)),
			SHA256:       digest,
		}}}),
	})
	mustNoErr(t, err)
	server := NewServer(stateStore, nil, nil, ServerConfig{})
	transfer, err := server.migrateDataWorkspaceBackend(nil, workspace, targetBackend.ID, false, true)
	mustNoErr(t, err)
	testkit.Requiref(t, !(transfer.Status != model.DataTransferStatusCompleted || transfer.FilesDone != 1 || transfer.BytesDone != int64(len(content))), "unexpected migration transfer: %+v", transfer)
	testkit.Requiref(t, putObjectCalls == 1, "expected one target put, got %d", putObjectCalls)
	updated, err := stateStore.GetDataWorkspace(workspace.ID, tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, updated.StorageBackendID == targetBackend.ID, "expected cutover to target backend, got %s", updated.StorageBackendID)
	rolledBack, rollbackTransfer, err := server.rollbackDataWorkspaceBackendMigration(nil, updated, transfer.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, rolledBack.StorageBackendID == sourceBackend.ID, "expected rollback to source backend, got %s", rolledBack.StorageBackendID)
	testkit.Requiref(t, !(rollbackTransfer.Status != model.DataTransferStatusCompleted || rollbackTransfer.Source != targetBackend.ID || rollbackTransfer.Target != sourceBackend.ID), "unexpected rollback transfer: %+v", rollbackTransfer)
}

func hasQueryKey(r *http.Request, key string) bool {
	_, ok := r.URL.Query()[key]
	return ok
}

func TestDataBlobURLAddsSchemeToPublicDomain(t *testing.T) {
	req := httptest.NewRequest(http.MethodPut, "http://internal.example", nil)
	server := &Server{apiPublicDomain: "api.fugue.pro"}
	got := server.dataBlobURL(req, "transfer-1", strings.Repeat("a", 64))
	testkit.Requiref(t, strings.HasPrefix(got, "https://api.fugue.pro/v1/data/blobs/"), "expected https public data blob URL, got %q", got)
}

func testDataDigestString(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}
