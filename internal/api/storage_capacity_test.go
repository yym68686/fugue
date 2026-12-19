package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
)

func TestStorageCapacityLegacyReadAndActionAuthorization(t *testing.T) {
	spec := appObservabilityTestSpec()
	spec.RuntimeID = model.DefaultManagedRuntimeID
	spec.Replicas = 1
	spec.PersistentStorage = &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueWorkspaceRWO, StorageSize: "2Gi", Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}
	s, server, key, app := setupAppConfigTestServer(t, spec)
	path := "/v1/apps/" + app.ID + "/storage/capacity"
	get := mustJSONRequest(t, server, "GET", path+"?storage_reservation=0", key, nil, 200)
	var v sc.View
	if err := json.Unmarshal(get.Body.Bytes(), &v); err != nil {
		t.Fatal(err)
	}
	etag := get.Header().Get("ETag")
	if etag != `"`+model.AppSpecSHA256(app.Spec)+`"` || v.Effective.State != "legacy_unverified" || v.Effective.Reserved != nil || v.Desired.Reservation != "" || v.Plan == nil || v.Plan.Executable || len(v.Plan.Blockers) == 0 {
		t.Fatalf("invalid legacy capacity: %s etag=%s", get.Body, etag)
	}
	mustJSONRequest(t, server, "GET", path+"?storage_size=1Gi", key, nil, http.StatusBadRequest)
	mustJSONRequest(t, server, "GET", path+"?storage_reservation=0&storage_reservation=1Gi", key, nil, 400)
	_, readonly, err := s.CreateAPIKey(app.TenantID, "readonly", []string{"app.read"})
	if err != nil {
		t.Fatal(err)
	}
	mustJSONRequest(t, server, "GET", path, readonly, nil, 200)
	post := func(token, tag, body string, want int) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "example")
		if tag != "" {
			req.Header.Set("If-Match", tag)
		}
		w := httptest.NewRecorder()
		server.Handler().ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("capacity operation %d, expected %d: %s", w.Code, want, w.Body)
		}
	}
	body := `{"storage_reservation":"0","expected_binding_revision":0,"plan_digest":"ignored"}`
	post(readonly, etag, body, 403)
	post(key, "", body, 400)
	post(key, etag, body, 422)
	post(key, etag, strings.Replace(body, `"0"`, `null`, 1), 400)
	mustJSONRequest(t, server, "GET", "/v1/admin/storage/capacity-pools/"+app.TenantID, key, nil, 403)
	ops, err := s.ListOperationsByApp(app.TenantID, false, app.ID)
	if err != nil || len(ops) != 0 {
		t.Fatalf("rejected requests mutated the queue: %d %v", len(ops), err)
	}
}

func TestCapacityReservationDigestAndMerge(t *testing.T) {
	var r1, r2 importGitHubRequest
	for target, raw := range map[*importGitHubRequest]string{
		&r1: `{"persistent_storage":{"storage_size":"1Gi","storage_reservation":"1Gi"}}`,
		&r2: `{"persistent_storage":{"storage_size":"1024Mi","storage_reservation":"1024Mi"}}`,
	} {
		if err := json.Unmarshal([]byte(raw), target); err != nil {
			t.Fatal(err)
		}
	}
	a, err := hashImportGitHubRequest("tenant", r1, "rt", 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := hashImportGitHubRequest("tenant", r2, "rt", 1)
	if err != nil || a != b {
		t.Fatalf("equivalent requests have different hashes %v", err)
	}
	old := *r1.PersistentStorage
	old.StorageReservation = ""
	zero := old
	zero.StorageReservation = "0"
	if appPersistentStorageEqual(&old, &zero) {
		t.Fatal("omission treated as zero")
	}
	if err := validatePersistentStorageUpdate(&zero, &old); err != nil || old.StorageReservation != "0" {
		t.Fatalf("failed legacy client merge: %v", err)
	}
}
