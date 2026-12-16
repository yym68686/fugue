package cli

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAdminProjectTransfer(t *testing.T) {
	t.Setenv("FUGUE_SKIP_UPDATE_CHECK", "1")
	digest := strings.Repeat("a", 64)
	for _, tc := range []struct {
		name    string
		flags   []string
		admin   bool
		commits int
		wantErr bool
	}{
		{"tenant writer", []string{"--confirm"}, false, 0, true},
		{"default preview", nil, true, 0, false},
		{"stale digest", []string{"--confirm", "--plan-digest", strings.Repeat("b", 64)}, true, 0, true},
		{"confirm", []string{"--confirm", "--plan-digest", digest}, true, 1, false},
		{"conflicting flags", []string{"--dry-run", "--confirm"}, true, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			commits := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/auth/context" {
					fmt.Fprintf(w, `{"principal":{"platform_admin":%t}}`, tc.admin)
					return
				}
				testkit.Check(t, tc.admin, "non-admin must not enumerate workspaces")
				switch r.URL.Path {
				case "/api/admin/workspaces/resolve":
					testkit.Check(t, r.URL.Query().Get("email") == "owner@example.com", "incorrect target")
					fmt.Fprint(w, `{"email":"owner@example.com","workspace":{"tenantId":"next"}}`)
				case "/v1/projects":
					fmt.Fprint(w, `{"projects":[{"id":"project_sample","name":"sample","tenant_id":"source"}]}`)
				case "/v1/admin/projects/project_sample/transfer":
					var req model.ProjectTransferRequest
					testkit.Check(t, r.Method == http.MethodPost && json.NewDecoder(r.Body).Decode(&req) == nil && req.SourceTenantID == "source" && req.TargetTenantID == "next", "wrong project transfer admission")
					plan := model.ProjectTransferPlan{ProjectID: "project_sample", SourceTenantID: "source", TargetTenantID: "next", PlanDigest: digest}
					if req.Confirm {
						commits++
						testkit.Check(t, req.PlanDigest == digest, "confirmation must bind the preview")
						plan.OperationID = "operation"
					}
					_ = json.NewEncoder(w).Encode(plan)
				default:
					t.Errorf("unexpected request: %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			args := []string{"--base-url", server.URL, "--web-base-url", server.URL, "--token", "fixture", "--tenant-id", "source", "--json", "admin", "project", "transfer", "sample", "--to-account", "owner@example.com", "--wait=false"}
			stdout, _, err := runCLICapture(append(args, tc.flags...)...)
			testkit.Requiref(t, (err != nil) == tc.wantErr && commits == tc.commits, "commits %d, error %v, output %s", commits, err, stdout)
			if !tc.wantErr {
				testkit.Require(t, strings.Contains(stdout, digest), "missing approval digest")
			}
		})
	}
}
