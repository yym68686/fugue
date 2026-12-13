package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAdminDatabaseIsolationCLI(t *testing.T) {
	digest := strings.Repeat("b", 64)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/apps" {
			_, _ = w.Write([]byte(`{"apps":[{"id":"app_123","name":"demo"}]}`))
			return
		}
		if r.URL.Path != "/v1/admin/apps/app_123/database/isolation" {
			t.Error(r.URL.Path)
			http.NotFound(w, r)
			return
		}
		status := model.DatabaseIsolation{State: "external", ServiceID: "db", ClusterUID: "cluster", AppID: "app_123", ExternalPolicies: []string{"external"}, Confirmation: digest, MissingGrants: []string{"logical backups"}, RestoreScope: "workspace"}
		if r.Method == "POST" {
			var req model.DatabaseIsolationRestore
			if json.NewDecoder(r.Body).Decode(&req) != nil || req.Confirm != digest || req.Policy != "external" {
				t.Error("missing exact confirmation")
			}
			w.WriteHeader(202)
			status.State = "pending"
			status.Confirmation = ""
		}
		_ = json.NewEncoder(w).Encode(status)
	}))
	defer server.Close()
	out, _ := mustRunCLI(t, "--base-url", server.URL, "--token", "token", "admin", "db", "isolation", "show", "demo")
	testkit.ContainsAll(t, out, "external", "logical backups", "workspace", digest)
	out, _ = mustRunCLI(t, "--base-url", server.URL, "--token", "token", "admin", "database", "isolation", "delete-policy", "demo", "--policy", "external", "--confirm", digest, "--wait=false", "--json")
	testkit.ContainsAll(t, out, "pending")
}
