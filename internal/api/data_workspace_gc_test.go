package api

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestSweepDataWorkspaceGCPreservesLiveBlobsAndDeletesOrphans(t *testing.T) {
	clearDefaultDataBackendEnv(t)

	blobDir := t.TempDir()
	stateStore := newStoreTestDatabase(t, "")
	stateStore.ConfigureDataBlobDir(blobDir)
	mustNoErr(t, stateStore.Init())
	tenant := mustCreateTenant(t, stateStore, "Data Tenant")
	workspace := testkit.Must(stateStore.CreateDataWorkspace(model.DataWorkspace{TenantID: tenant.ID, Name: "workspace"}))(t)
	liveDigest := testDataDigest("live")
	orphanDigest := testDataDigest("orphan")
	testkit.NoErr(t, testkit.Err(stateStore.WriteDataBlob(liveDigest, strings.NewReader("live"))), "write live blob")
	testkit.NoErr(t, testkit.Err(stateStore.WriteDataBlob(orphanDigest, strings.NewReader("orphan"))), "write orphan blob")
	old := time.Now().Add(-10 * 24 * time.Hour)
	mustNoErr(t, touchDataBlob(blobDir, liveDigest, old))
	mustNoErr(t, touchDataBlob(blobDir, orphanDigest, old))
	testkit.NoErr(t, testkit.Err(stateStore.CreateDataSnapshot(model.DataSnapshot{
		WorkspaceID: workspace.ID,
		Version:     "v1",
		Manifest:    model.NormalizeDataManifest(model.DataManifest{Entries: []model.DataManifestEntry{{AssetName: "data", RelativePath: "live.txt", Kind: model.DataManifestEntryKindFile, Size: 4, SHA256: liveDigest}}}),
	})))
	server := NewServer(stateStore, nil, nil, ServerConfig{})
	dryRun := testkit.Must(server.sweepDataWorkspaceGC(nil, workspace, 7, true))(t)
	testkit.Requiref(t, !(dryRun.Deleted != 0 || len(dryRun.Candidates) != 1 || dryRun.Candidates[0].Key != orphanDigest), "unexpected dry-run result: %+v", dryRun)
	result := testkit.Must(server.sweepDataWorkspaceGC(nil, workspace, 7, false))(t)
	testkit.Requiref(t, result.Deleted == 1, "expected one deleted blob, got %+v", result)
	testkit.Require(t, stateStore.DataBlobExists(liveDigest), "live blob was deleted")
	testkit.Require(t, !stateStore.DataBlobExists(orphanDigest), "orphan blob was not deleted")
}

func TestSweepDataWorkspaceGCCleansOldMigrationBackendObjects(t *testing.T) {
	old := time.Now().UTC().Add(-10 * 24 * time.Hour).Format(time.RFC3339)
	liveDigest := testDataDigest("live")
	orphanDigest := testDataDigest("orphan")
	liveKey := model.DataObjectKey(liveDigest)
	orphanKey := model.DataObjectKey(orphanDigest)
	var deletedOldBackend bool
	sourceServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead:
			w.Header().Set("Content-Length", "6")
			stamp, _ := time.Parse(time.RFC3339, old)
			w.Header().Set("Last-Modified", stamp.Format(http.TimeFormat))
		case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<ListBucketResult><IsTruncated>false</IsTruncated>` +
				`<Contents><Key>` + liveKey + `</Key><LastModified>` + old + `</LastModified><Size>4</Size></Contents>` +
				`<Contents><Key>` + orphanKey + `</Key><LastModified>` + old + `</LastModified><Size>6</Size></Contents>` +
				`</ListBucketResult>`))
		case r.Method == http.MethodPost && hasQueryKey(r, "delete"):
			deletedOldBackend = true
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<DeleteResult></DeleteResult>`))
		default:
			t.Fatalf("unexpected source backend request %s %s", r.Method, r.URL.String())
		}
	}))
	defer sourceServer.Close()
	targetServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`))
			return
		}
		t.Fatalf("unexpected target backend request %s %s", r.Method, r.URL.String())
	}))
	defer targetServer.Close()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Data Tenant")
	sourceBackend := testkit.Must(stateStore.CreateDataBackend(model.DataBackend{TenantID: tenant.ID, Name: "old-r2", Provider: model.DataBackendProviderCloudflareR2, Bucket: "bucket", Endpoint: sourceServer.URL, Region: "auto", Credentials: model.DataBackendCredentials{AccessKeyID: "access", SecretAccessKey: "secret"}}))(t)
	targetBackend := testkit.Must(stateStore.CreateDataBackend(model.DataBackend{TenantID: tenant.ID, Name: "new-s3", Provider: model.DataBackendProviderS3, Bucket: "bucket", Endpoint: targetServer.URL, Region: "us-east-1", Credentials: model.DataBackendCredentials{AccessKeyID: "access", SecretAccessKey: "secret"}}))(t)
	workspace := testkit.Must(stateStore.CreateDataWorkspace(model.DataWorkspace{TenantID: tenant.ID, Name: "workspace", StorageBackendID: sourceBackend.ID}))(t)
	transfer := testkit.Must(stateStore.StartDataBackendMigration(model.DataTransfer{
		WorkspaceID: workspace.ID,
		Direction:   model.DataTransferDirectionMigrate,
		Status:      model.DataTransferStatusRunning,
		Source:      sourceBackend.ID,
		Target:      targetBackend.ID,
	}))(t)
	transfer.Status = model.DataTransferStatusCompleted
	testkit.NoErr(t, testkit.Err(stateStore.CompleteDataBackendMigration(workspace, transfer, true, nil)), "complete migration transfer")
	workspace = testkit.Must(stateStore.GetDataWorkspace(workspace.ID, tenant.ID, false))(t)
	testkit.NoErr(t, testkit.Err(stateStore.CreateDataSnapshot(model.DataSnapshot{
		WorkspaceID: workspace.ID,
		Version:     "v1",
		Manifest:    model.NormalizeDataManifest(model.DataManifest{Entries: []model.DataManifestEntry{{AssetName: "data", RelativePath: "live.txt", Kind: model.DataManifestEntryKindFile, Size: 4, SHA256: liveDigest}}}),
	})))
	server := NewServer(stateStore, nil, nil, ServerConfig{})
	result := testkit.Must(server.sweepDataWorkspaceGC(nil, workspace, 7, false))(t)
	testkit.Requiref(t, !(!deletedOldBackend || result.Deleted != 1 || len(result.Candidates) != 1 || result.Candidates[0].Reason != "old-backend-unreferenced"), "expected old backend orphan deletion, deleted=%t result=%+v", deletedOldBackend, result)
	testkit.Requiref(t, result.Candidates[0].Key == orphanKey, "expected orphan key candidate, got %+v", result.Candidates)
}

func testDataDigest(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func clearDefaultDataBackendEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"FUGUE_DATA_BACKEND_PROVIDER",
		"FUGUE_DATA_BACKEND_BUCKET",
		"FUGUE_DATA_BACKEND_ACCESS_KEY_ID",
		"FUGUE_DATA_BACKEND_SECRET_ACCESS_KEY",
		"FUGUE_DATA_BACKEND_SESSION_TOKEN",
		"FUGUE_DATA_BACKEND_ENDPOINT",
		"FUGUE_DATA_R2_ACCOUNT_ID",
		"FUGUE_DATA_BACKEND_REGION",
		"FUGUE_DATA_BACKEND_PREFIX",
		"FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY",
	} {
		t.Setenv(key, "")
	}
}

func touchDataBlob(blobDir, digest string, when time.Time) error {
	blobPath := filepath.Join(blobDir, "sha256", digest[:2], digest[2:4], digest)
	return os.Chtimes(blobPath, when, when)
}
