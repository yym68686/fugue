package api

import (
	"context"
	"encoding/json"
	"fugue/internal/auth"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAdminStorageRequiresPlatformAdminAndReportsUnknowns(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	db := newStoreTestDatabase(t, "")
	tenant, _ := db.CreateTenant("Storage owner")
	_, admin, _ := db.CreateAPIKey(tenant.ID, "admin", []string{"platform.admin"})
	_, reader, _ := db.CreateAPIKey(tenant.ID, "reader", []string{"storage.admin"})
	s := NewServer(db, auth.New(db, ""), nil, ServerConfig{})
	for _, tc := range []struct {
		token  string
		status int
	}{{reader, 403}, {admin, 200}} {
		req := httptest.NewRequest(http.MethodGet, "/v1/admin/storage", nil)
		req.Header.Set("Authorization", "Bearer "+tc.token)
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, req)
		testkit.Requiref(t, rec.Code == tc.status, "status %d body %s", rec.Code, rec.Body.String())
		if tc.status == 200 {
			var out adminStorageOverview
			mustNoErr(t, json.Unmarshal(rec.Body.Bytes(), &out))
			testkit.Requiref(t, !(out.BucketsComplete || out.LonghornComplete || len(out.Warnings) == 0 || !strings.HasPrefix(out.BillingStatus, "unavailable")), "unknown sources reported as complete: %+v", out)
		}
	}
}

func TestAdminStorageObservesUntrackedRemoteWithoutDeleting(t *testing.T) {
	db := newStoreTestDatabase(t, "")
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, r.Method == http.MethodGet, "mutating inventory request: %s", r.Method)
		testkit.Requiref(t, strings.Contains(r.URL.Path, "/longhorn-system/backups"), "unexpected inventory path: %s", r.URL)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"items":[{"metadata":{"name":"untracked-backup"},"status":{"state":"Completed","volumeName":"example-volume","backupTargetName":"default"}}]}`))
	}))
	defer remote.Close()
	s := NewServer(db, auth.New(db, ""), nil, ServerConfig{})
	out := adminStorageOverview{}
	s.adminStorageLonghorn(context.Background(), &kubeLogsClient{baseURL: remote.URL, client: remote.Client()}, &out)
	testkit.Requiref(t, !(!out.LonghornComplete || len(out.Longhorn) != 1 || out.Longhorn[0].Status != "untracked" || out.Longhorn[0].CleanupState != "blocked"), "untracked remote was lost: %+v", out)
}
