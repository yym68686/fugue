package cli

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEffectiveBaseURLUsesCloudDefaultAndEnvAliases(t *testing.T) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cli := newCLI(&stdout, &stderr)
	testkit.Equal(t, cli.effectiveBaseURL(), defaultCloudBaseURL)
	t.Setenv("FUGUE_API_URL", "https://api.example.com")
	testkit.Equal(t, cli.effectiveBaseURL(), "https://api.example.com", "expected FUGUE_API_URL to be used, got")
	t.Setenv("FUGUE_BASE_URL", "https://api.internal.example.com")
	testkit.Equal(t, cli.effectiveBaseURL(), "https://api.internal.example.com", "expected FUGUE_BASE_URL to override FUGUE_API_URL, got")
}

func TestNewClientMissingTokenErrorExplainsHowToConfigureAuth(t *testing.T) {
	_, err := NewClient(defaultCloudBaseURL, "")
	testkit.Requiref(t, err != nil, "expected error")
	message := err.Error()
	testkit.ContainsAll(t, message, "API key is required", "FUGUE_API_KEY", "FUGUE_BOOTSTRAP_KEY")
}

func TestResolveTenantSelectionAutoSelectsSingleVisibleTenant(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, r.URL.Path == "/v1/tenants", "unexpected path %q", r.URL.Path)
		_, _ = w.Write([]byte(`{"tenants":[{"id":"tenant_123","name":"Acme","slug":"acme"}]}`))
	}))
	defer server.Close()
	client := testkit.Must(NewClient(server.URL, "token"))(t)
	tenantID := testkit.Must(resolveTenantSelection(client, "", ""))(t)
	testkit.Requiref(t, tenantID == "tenant_123", "unexpected tenant id %q", tenantID)
}

func TestResolveTenantSelectionMultipleTenantsSuggestsAccount(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, r.URL.Path == "/v1/tenants", "unexpected path %q", r.URL.Path)
		_, _ = w.Write([]byte(`{"tenants":[{"id":"tenant_a","name":"Acme","slug":"acme"},{"id":"tenant_b","name":"Beta","slug":"beta"}]}`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	mustNoErr(t, err)
	_, err = resolveTenantSelection(client, "", "")
	testkit.Requiref(t, err != nil, "expected multiple tenant error")
	testkit.ContainsAll(t, err.Error(), "multiple tenants are visible", "--account <email>", "--tenant <name>", "--tenant-id <id>")
}

func TestResolveAppReferenceFallsBackToSingleAppInMatchedProject(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps":
			testkit.Equal(t, r.URL.Query().Get("include_live_status"), "false", "expected include_live_status=false, got")
			testkit.Equal(t, r.URL.Query().Get("include_resource_usage"), "false", "expected include_resource_usage=false, got")
			switch {
			case r.URL.Query().Get("q") == "sample-api-web":
				_, _ = w.Write([]byte(`{"apps":[]}`))
			case r.URL.Query().Get("project_id") == "project_123":
				_, _ = w.Write([]byte(`{"apps":[{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"api","spec":{"runtime_id":"runtime_123","replicas":1},"status":{"phase":"ready","current_replicas":1},"created_at":"2026-04-02T00:00:00Z","updated_at":"2026-04-02T00:00:00Z"}]}`))
			default:
				t.Fatalf("unexpected app list query %s", r.URL.RawQuery)
			}
		case r.Method == http.MethodGet && r.URL.Path == "/v1/projects":
			testkit.Equal(t, r.URL.Query().Get("tenant_id"), "", "expected cross-tenant project lookup, got")
			_, _ = w.Write([]byte(`{"projects":[{"id":"project_123","tenant_id":"tenant_123","name":"sample-api-web","slug":"sample-api-web","created_at":"2026-04-02T00:00:00Z","updated_at":"2026-04-02T00:00:00Z"}]}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()
	client := testkit.Must(NewClient(server.URL, "token"))(t)
	app := testkit.Must(resolveAppReference(client, "sample-api-web", "", ""))(t)
	testkit.Requiref(t, app.ID == "app_123", "expected app_123, got %+v", app)
}

func TestResolveAppReferenceUsesSlugQueryFallback(t *testing.T) {
	t.Parallel()
	var appListQueries []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps":
			testkit.Equal(t, r.URL.Query().Get("include_live_status"), "false", "expected include_live_status=false, got")
			testkit.Equal(t, r.URL.Query().Get("include_resource_usage"), "false", "expected include_resource_usage=false, got")
			query := r.URL.Query().Get("q")
			appListQueries = append(appListQueries, query)
			if query == "My App" {
				_, _ = w.Write([]byte(`{"apps":[]}`))
				return
			}
			testkit.Requiref(t, query == "my-app", "unexpected app query %q", query)
			_, _ = w.Write([]byte(`{"apps":[{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"my-app","spec":{"runtime_id":"runtime_123","replicas":1},"status":{"phase":"ready","current_replicas":1},"created_at":"2026-04-02T00:00:00Z","updated_at":"2026-04-02T00:00:00Z"}]}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()
	client := testkit.Must(NewClient(server.URL, "token"))(t)
	app := testkit.Must(resolveAppReference(client, "My App", "", ""))(t)
	testkit.Requiref(t, app.ID == "app_123", "expected app_123, got %+v", app)
	testkit.Equal(t, strings.Join(appListQueries, ","), "My App,my-app", "expected ref and slug queries, got")
}

func TestResolveProjectSelectionSkipsLookupForDefaultProject(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Fatalf("unexpected request to %s", r.URL.String()) }))
	defer server.Close()
	client := testkit.Must(NewClient(server.URL, "token"))(t)
	projectID, projectRequest := testkit.Must2(resolveProjectSelection(client, "tenant_123", "", "default"))(t)
	testkit.Requiref(t, projectID == "", "expected empty project id, got %q", projectID)
	testkit.Requiref(t, projectRequest == nil, "expected no project creation request, got %+v", projectRequest)
}

func TestRunDeployLocalWithAccountResolvesWorkspaceThroughWeb(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeTestFile(t, filepath.Join(dir, "Dockerfile"), "FROM scratch\n")
	var importRequest importUploadRequest
	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Equal(t, r.Header.Get("Authorization"), "Bearer admin-token", "unexpected api auth header")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/auth/context":
			_, _ = w.Write([]byte(`{"principal":{"actor_type":"bootstrap","actor_id":"bootstrap","scopes":["platform.admin"],"platform_admin":true}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/projects":
			testkit.Equal(t, r.URL.Query().Get("tenant_id"), "tenant_acct", "expected tenant_acct project lookup, got")
			_, _ = w.Write([]byte(`{"projects":[{"id":"project_target","tenant_id":"tenant_acct","name":"sample-api-web","slug":"sample-api-web"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps":
			_, _ = w.Write([]byte(`{"apps":[]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/templates/inspect-upload":
			mustNoErr(t, r.ParseMultipartForm(32<<20))
			_, _ = w.Write([]byte(`{"upload":{"default_app_name":"demo","source_kind":"archive","source_path":"."}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/apps/import-upload":
			mustNoErr(t, r.ParseMultipartForm(32<<20))
			mustNoErr(t, json.Unmarshal([]byte(r.FormValue("request")), &importRequest))
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"app":{"id":"app_created","name":"demo"},"operation":{"id":"op_created","app_id":"app_created"}}`))
		default:
			t.Fatalf("unexpected api request %s %s", r.Method, r.URL.String())
		}
	}))
	defer apiServer.Close()
	webServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, !(r.Method != http.MethodGet || r.URL.Path != "/api/admin/workspaces/resolve"), "unexpected web request %s %s", r.Method, r.URL.String())
		testkit.Equal(t, r.Header.Get("Authorization"), "Bearer admin-token", "unexpected web auth header")
		testkit.Equal(t, r.URL.Query().Get("email"), "user@example.com", "unexpected account query")
		_, _ = w.Write([]byte(`{"email":"user@example.com","workspace":{"tenantId":"tenant_acct","tenantName":"User workspace","defaultProjectId":"project_default","defaultProjectName":"default"}}`))
	}))
	defer webServer.Close()
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	testkit.NoErr(t, runDeployWithStreams([]string{"--base-url", apiServer.URL, "--web-base-url", webServer.URL, "--token", "admin-token", "--account", "user@example.com", "--project", "sample-api-web", "--dir", dir, "--wait=false"}, &stdout, &stderr))
	testkit.Requiref(t, importRequest.TenantID == "tenant_acct", "expected tenant from workspace resolver, got %+v", importRequest)
	testkit.Requiref(t, importRequest.ProjectID == "project_target", "expected resolved project id, got %+v", importRequest)
	testkit.Requiref(t, importRequest.Project == nil, "expected no project creation request, got %+v", importRequest.Project)
	testkit.Requiref(t, !strings.Contains(string(mustMarshalJSON(t, importRequest)), "user@example.com"), "account email leaked into control-plane request: %+v", importRequest)
}

func TestRunDeployLocalWithAccountRequiresAdminKey(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeTestFile(t, filepath.Join(dir, "Dockerfile"), "FROM scratch\n")
	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/auth/context":
			_, _ = w.Write([]byte(`{"principal":{"actor_type":"tenant_key","actor_id":"key_123","tenant_id":"tenant_user","scopes":["tenant.deploy"],"platform_admin":false}}`))
		default:
			t.Fatalf("unexpected api request %s %s", r.Method, r.URL.String())
		}
	}))
	defer apiServer.Close()
	webServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("web resolver should not be called for non-admin key")
	}))
	defer webServer.Close()
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	err := runDeployWithStreams([]string{"--base-url", apiServer.URL, "--web-base-url", webServer.URL, "--token", "user-token", "--account", "user@example.com", "--dir", dir, "--wait=false"}, &stdout, &stderr)
	testkit.Requiref(t, err != nil, "expected non-admin account error")
	testkit.Requiref(t, strings.Contains(err.Error(), "--account requires a platform-admin or bootstrap key"), "unexpected error: %v", err)
}

func TestRunDeployLocalOrdinaryUserAutoSelectsSingleWorkspace(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeTestFile(t, filepath.Join(dir, "Dockerfile"), "FROM scratch\n")
	var importRequest importUploadRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/tenants":
			_, _ = w.Write([]byte(`{"tenants":[{"id":"tenant_user","name":"User workspace","slug":"user-workspace"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/projects":
			_, _ = w.Write([]byte(`{"projects":[{"id":"project_default","tenant_id":"tenant_user","name":"default","slug":"default"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps":
			_, _ = w.Write([]byte(`{"apps":[]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/templates/inspect-upload":
			mustNoErr(t, r.ParseMultipartForm(32<<20))
			_, _ = w.Write([]byte(`{"upload":{"default_app_name":"demo","source_kind":"archive","source_path":"."}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/apps/import-upload":
			mustNoErr(t, r.ParseMultipartForm(32<<20))
			mustNoErr(t, json.Unmarshal([]byte(r.FormValue("request")), &importRequest))
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"app":{"id":"app_user","name":"demo"},"operation":{"id":"op_user","app_id":"app_user"}}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	testkit.NoErr(t, runDeployWithStreams([]string{"--base-url", server.URL, "--token", "user-token", "--dir", dir, "--wait=false"}, &stdout, &stderr))
	testkit.Requiref(t, importRequest.TenantID == "tenant_user", "expected auto-selected tenant_user, got %+v", importRequest)
}

func TestRunDeployJSONRedactsImportBundleSecretsByDefault(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeTestFile(t, filepath.Join(dir, "Dockerfile"), "FROM scratch\n")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/tenants":
			_, _ = w.Write([]byte(`{"tenants":[{"id":"tenant_user","name":"User workspace","slug":"user-workspace"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/projects":
			_, _ = w.Write([]byte(`{"projects":[{"id":"project_default","tenant_id":"tenant_user","name":"default","slug":"default"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps":
			_, _ = w.Write([]byte(`{"apps":[]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/templates/inspect-upload":
			mustNoErr(t, r.ParseMultipartForm(32<<20))
			_, _ = w.Write([]byte(`{"upload":{"default_app_name":"demo","source_kind":"archive","source_path":"."}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/apps/import-upload":
			mustNoErr(t, r.ParseMultipartForm(32<<20))
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{
				"app":{
					"id":"app_user",
					"name":"demo",
					"source":{"type":"github-private","repo_auth_token":"repo-token-raw"},
					"spec":{"env":{"APP_SECRET":"app-secret-raw"},"postgres":{"database":"demo","user":"demo","password":"postgres-password-raw"},"restart_token":"restart-token-raw"},
					"bindings":[{"id":"binding_123","env":{"DATABASE_URL":"postgres://user:binding-secret-raw@db/demo"}}],
					"backing_services":[{"id":"svc_123","spec":{"postgres":{"database":"demo","user":"demo","password":"service-password-raw"}}}]
				},
				"operation":{
					"id":"op_user",
					"app_id":"app_user",
					"desired_source":{"type":"github-private","repo_auth_token":"operation-repo-token-raw"},
					"desired_spec":{"env":{"OP_SECRET":"operation-secret-raw"},"postgres":{"database":"demo","user":"demo","password":"operation-postgres-password-raw"},"restart_token":"operation-restart-token-raw"}
				},
				"apps":[{
					"id":"app_user",
					"name":"demo",
					"spec":{"env":{"LIST_SECRET":"list-secret-raw"}}
				}],
				"operations":[{
					"id":"op_user",
					"app_id":"app_user",
					"desired_spec":{"env":{"LIST_OP_SECRET":"list-operation-secret-raw"}}
				}]
			}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	testkit.NoErr(t, runDeployWithStreams([]string{"--base-url", server.URL, "--token", "user-token", "--dir", dir, "--wait=false", "--json"}, &stdout, &stderr))
	out := stdout.String()
	testkit.NotContainsAny(t, out, "repo-token-raw", "app-secret-raw", "postgres-password-raw", "restart-token-raw", "binding-secret-raw", "service-password-raw", "operation-repo-token-raw", "operation-secret-raw", "operation-postgres-password-raw", "operation-restart-token-raw", "list-secret-raw", "list-operation-secret-raw")
	testkit.Requiref(t, strings.Contains(out, redactedSecretValue), "expected deploy JSON output to contain redacted marker, got %s", out)
}

func TestValidateLocalDeployPreflightRejectsIgnoredDockerfile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeTestFile(t, filepath.Join(dir, "Dockerfile"), "FROM scratch\n")
	writeTestFile(t, filepath.Join(dir, ".dockerignore"), "Dockerfile\n")
	err := validateLocalDeployPreflight(dir, deployCommonOptions{BuildStrategy: "dockerfile"})
	testkit.Requiref(t, err != nil, "expected preflight error")
	testkit.ContainsAll(t, err.Error(), "deploy preflight failed", "dockerfile_path", "excluded from the upload archive")
}

func mustMarshalJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw := testkit.Must(json.Marshal(value))(t)
	return raw
}

func TestRunDeployWithRepoURLImportsGitHubAndLoadsEnv(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testkit.NoErr(t, os.WriteFile(filepath.Join(dir, ".env"), []byte(strings.Join([]string{"# local deployment env", "OPENAI_API_KEY=sk-demo", "APP_ENV=production # inline comment", `GREETING="hello world"`}, "\n")), 0o600), "write env file")
	var gotRequest importGitHubRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/tenants":
			_, _ = w.Write([]byte(`{"tenants":[{"id":"tenant_123","name":"Acme","slug":"acme"}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/templates/inspect-github":
			_, _ = w.Write([]byte(`{"repository":{"repo_url":"https://github.com/example/demo","repo_visibility":"public","repo_owner":"example","repo_name":"demo","branch":"main","default_app_name":"demo"}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/apps/import-github":
			if got := r.Header.Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
				t.Fatalf("expected application/json content type, got %q", got)
			}
			mustNoErr(t, json.NewDecoder(r.Body).Decode(&gotRequest))
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"app":{"id":"app_123"},"operation":{"id":"op_123"}}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
		}
	}))
	defer server.Close()
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	testkit.NoErr(t, runDeployWithStreams([]string{"--base-url", server.URL, "--token", "token", "--dir", dir, "--repo-url", "https://github.com/example/demo", "--branch", "main", "--build-strategy", "dockerfile", "--dockerfile-path", "Dockerfile", "--wait=false"}, &stdout, &stderr))
	testkit.Requiref(t, gotRequest.RepoURL == "https://github.com/example/demo", "expected repo_url to be forwarded, got %q", gotRequest.RepoURL)
	testkit.Requiref(t, gotRequest.Branch == "main", "expected branch main, got %q", gotRequest.Branch)
	testkit.Requiref(t, gotRequest.Name == "demo", "expected default app name demo, got %q", gotRequest.Name)
	testkit.Requiref(t, gotRequest.DockerfilePath == "Dockerfile", "expected dockerfile path to be forwarded, got %q", gotRequest.DockerfilePath)
	testkit.Requiref(t, gotRequest.Env["OPENAI_API_KEY"] == "sk-demo", "expected OPENAI_API_KEY to be loaded, got %q", gotRequest.Env["OPENAI_API_KEY"])
	testkit.Requiref(t, gotRequest.Env["APP_ENV"] == "production", "expected APP_ENV without inline comment, got %q", gotRequest.Env["APP_ENV"])
	testkit.Requiref(t, gotRequest.Env["GREETING"] == "hello world", "expected quoted GREETING, got %q", gotRequest.Env["GREETING"])
	testkit.Equal(t, stdout.String(), "outcome=accepted\napp_id=app_123\noperation_id=op_123\n", "unexpected stdout")
	testkit.Requiref(t, strings.Contains(stderr.String(), "Loaded 3 env vars"), "expected stderr to mention loaded env vars, got %q", stderr.String())
}

func TestRunDeployWithRepoURLUsesFugueManifestEnvFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeTestFile(t, filepath.Join(dir, "fugue.yaml"), "version: 1\nenv_file: .env.fugue\nservices: {}\n")
	writeTestFile(t, filepath.Join(dir, ".env"), "APP_ENV=wrong\n")
	writeTestFile(t, filepath.Join(dir, ".env.fugue"), "APP_ENV=fugue\nFUGUE_ONLY=true\n")
	var gotRequest importGitHubRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/tenants":
			_, _ = w.Write([]byte(`{"tenants":[{"id":"tenant_123","name":"Acme","slug":"acme"}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/templates/inspect-github":
			_, _ = w.Write([]byte(`{"repository":{"repo_url":"https://github.com/example/demo","repo_visibility":"public","repo_owner":"example","repo_name":"demo","branch":"main","default_app_name":"demo"}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/apps/import-github":
			mustNoErr(t, json.NewDecoder(r.Body).Decode(&gotRequest))
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"app":{"id":"app_123"},"operation":{"id":"op_123"}}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
		}
	}))
	defer server.Close()
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	testkit.NoErr(t, runDeployWithStreams([]string{"--base-url", server.URL, "--token", "token", "--dir", dir, "--repo-url", "https://github.com/example/demo", "--branch", "main", "--wait=false"}, &stdout, &stderr))
	testkit.Requiref(t, gotRequest.Env["APP_ENV"] == "fugue", "expected APP_ENV from .env.fugue, got %q", gotRequest.Env["APP_ENV"])
	testkit.Requiref(t, gotRequest.Env["FUGUE_ONLY"] == "true", "expected FUGUE_ONLY from .env.fugue, got %q", gotRequest.Env["FUGUE_ONLY"])
	testkit.Requiref(t, !strings.Contains(stderr.String(), string(filepath.Separator)+".env\n"), "expected fugue manifest env file to override .env, got stderr %q", stderr.String())
	testkit.Requiref(t, strings.Contains(stderr.String(), ".env.fugue"), "expected stderr to mention .env.fugue, got %q", stderr.String())
}

func TestRunDeployExistingAppCanClearFiles(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(dir, "Dockerfile"), []byte("FROM nginx:alpine\n"), 0o644))
	var gotRequest importUploadRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps":
			_, _ = w.Write([]byte(`{"apps":[{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"demo","description":"demo","spec":{"runtime_id":"runtime_managed_shared","replicas":1},"status":{"phase":"ready","current_replicas":1},"created_at":"2026-04-02T00:00:00Z","updated_at":"2026-04-02T00:00:00Z"}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/apps/import-upload":
			mustNoErr(t, r.ParseMultipartForm(32<<20))
			mustNoErr(t, json.Unmarshal([]byte(r.FormValue("request")), &gotRequest))
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"app":{"id":"app_123","name":"demo"},"operation":{"id":"op_123","app_id":"app_123"}}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
		}
	}))
	defer server.Close()
	_, _ = mustRunCLI(t, "--base-url", server.URL, "--token", "token", "deploy", dir, "--app", "demo", "--clear-files", "--wait=false")
	testkit.Requiref(t, gotRequest.AppID == "app_123", "expected app_id app_123, got %+v", gotRequest)
	testkit.Requiref(t, gotRequest.ClearFiles, "expected clear_files to be forwarded, got %+v", gotRequest)
}

func TestRunDeployImageCanUpdateExistingApp(t *testing.T) {
	t.Parallel()
	var gotBody rebuildPlanRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps":
			_, _ = w.Write([]byte(`{"apps":[{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"demo","description":"demo","source":{"type":"docker-image","image_ref":"ghcr.io/example/demo:old"},"spec":{"runtime_id":"runtime_managed_shared","replicas":1},"status":{"phase":"ready","current_replicas":1},"created_at":"2026-04-02T00:00:00Z","updated_at":"2026-04-02T00:00:00Z"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps/app_123":
			_, _ = w.Write([]byte(`{"app":{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"demo","description":"demo","source":{"type":"docker-image","image_ref":"ghcr.io/example/demo:old"},"origin_source":{"type":"docker-image","image_ref":"ghcr.io/example/demo:old"},"build_source":{"type":"docker-image","image_ref":"ghcr.io/example/demo:old"},"spec":{"runtime_id":"runtime_managed_shared","replicas":1},"status":{"phase":"ready","current_replicas":1},"created_at":"2026-04-02T00:00:00Z","updated_at":"2026-04-02T00:00:00Z"}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/apps/app_123/rebuild":
			mustNoErr(t, json.NewDecoder(r.Body).Decode(&gotBody))
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"operation":{"id":"op_123","app_id":"app_123"},"build":{"source_type":"docker-image","image_ref":"ghcr.io/example/demo:new","build_strategy":""}}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
		}
	}))
	defer server.Close()
	stdoutStr, _ := mustRunCLI(t, "--base-url", server.URL, "--token", "token", "deploy", "image", "ghcr.io/example/demo:new", "--app", "demo", "--wait=false")
	testkit.Requiref(t, gotBody.ImageRef == "ghcr.io/example/demo:new", "expected image override to be forwarded, got %+v", gotBody)
	testkit.ContainsAll(t, stdoutStr, "app_id=app_123", "operation_id=op_123", "image_ref=ghcr.io/example/demo:new")
}

func TestRunDeployImageExistingAppWaitsForDerivedDeploy(t *testing.T) {
	t.Parallel()
	var gotBody rebuildPlanRequest
	var getAppCalls int
	var listOperationCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps":
			_, _ = w.Write([]byte(`{"apps":[{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"demo","description":"demo","source":{"type":"docker-image","image_ref":"ghcr.io/example/demo:old"},"spec":{"runtime_id":"runtime_managed_shared","replicas":1},"status":{"phase":"ready","current_replicas":1},"created_at":"2026-04-02T00:00:00Z","updated_at":"2026-04-02T00:00:00Z"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps/app_123":
			getAppCalls++
			if getAppCalls == 1 {
				_, _ = w.Write([]byte(`{"app":{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"demo","description":"demo","source":{"type":"docker-image","image_ref":"ghcr.io/example/demo:old"},"origin_source":{"type":"docker-image","image_ref":"ghcr.io/example/demo:old"},"build_source":{"type":"docker-image","image_ref":"ghcr.io/example/demo:old"},"spec":{"runtime_id":"runtime_managed_shared","replicas":1},"status":{"phase":"ready","current_replicas":1},"created_at":"2026-04-02T00:00:00Z","updated_at":"2026-04-02T00:00:00Z"}}`))
				return
			}
			_, _ = w.Write([]byte(`{"app":{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"demo","description":"demo","source":{"type":"docker-image","image_ref":"ghcr.io/example/demo:new"},"origin_source":{"type":"docker-image","image_ref":"ghcr.io/example/demo:new"},"build_source":{"type":"docker-image","image_ref":"ghcr.io/example/demo:new"},"spec":{"runtime_id":"runtime_managed_shared","replicas":1},"status":{"phase":"deployed","current_replicas":1,"last_operation_id":"op_deploy"},"created_at":"2026-04-02T00:00:00Z","updated_at":"2026-04-02T00:01:00Z"}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/apps/app_123/rebuild":
			mustNoErr(t, json.NewDecoder(r.Body).Decode(&gotBody))
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"operation":{"id":"op_import","app_id":"app_123","type":"import","status":"pending","created_at":"2026-04-02T00:00:01Z","updated_at":"2026-04-02T00:00:01Z"},"build":{"source_type":"docker-image","image_ref":"ghcr.io/example/demo:new","build_strategy":""}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/operations/op_import":
			_, _ = w.Write([]byte(`{"operation":{"id":"op_import","app_id":"app_123","type":"import","status":"completed","queued_deploy_operation_id":"op_deploy","created_at":"2026-04-02T00:00:01Z","updated_at":"2026-04-02T00:00:02Z","completed_at":"2026-04-02T00:00:02Z"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/operations" && r.URL.Query().Get("app_id") == "app_123":
			listOperationCalls++
			if listOperationCalls == 1 {
				_, _ = w.Write([]byte(`{"operations":[{"id":"op_deploy","app_id":"app_123","status":"running","created_at":"2026-04-02T00:00:03Z","updated_at":"2026-04-02T00:00:03Z"}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"operations":[]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/operations/op_deploy":
			_, _ = w.Write([]byte(`{"operation":{"id":"op_deploy","app_id":"app_123","type":"deploy","status":"completed","created_at":"2026-04-02T00:00:03Z","updated_at":"2026-04-02T00:00:04Z","completed_at":"2026-04-02T00:00:04Z"}}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.RequestURI())
		}
	}))
	defer server.Close()
	stdoutStr, _ := mustRunCLI(t, "--base-url", server.URL, "--token", "token", "deploy", "image", "ghcr.io/example/demo:new", "--app", "demo")
	testkit.Requiref(t, gotBody.ImageRef == "ghcr.io/example/demo:new", "expected image override to be forwarded, got %+v", gotBody)
	testkit.ContainsAll(t, stdoutStr, "app_id=app_123", "operation_id=op_deploy", "image_ref=ghcr.io/example/demo:new")
	testkit.Requiref(t, listOperationCalls == 0, "must follow explicit deployment link without scanning unrelated operations, got %d", listOperationCalls)
}

func TestRunDeployLocalDryRunKeepsTopologyModeWhenDefaultNameCollidesWithExistingApp(t *testing.T) {
	t.Parallel()
	repoRoot := filepath.Join(t.TempDir(), "argus")
	mustNoErr(t, os.MkdirAll(repoRoot, 0o755))
	testkit.NoErr(t, os.WriteFile(filepath.Join(repoRoot, "fugue.yaml"), []byte(strings.TrimSpace(`
version: 1
primary_service: web

services:
  web:
    public: true
    port: 80
    build:
      strategy: dockerfile
      context: .
      dockerfile: Dockerfile
`)), 0o644), "write fugue manifest")
	mustNoErr(t, os.WriteFile(filepath.Join(repoRoot, "Dockerfile"), []byte("FROM scratch\n"), 0o644))
	var importRequest importUploadRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/tenants":
			_, _ = w.Write([]byte(`{"tenants":[{"id":"tenant_123","name":"Acme","slug":"acme"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/projects":
			_, _ = w.Write([]byte(`{"projects":[{"id":"project_default","name":"default","slug":"default"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps":
			_, _ = w.Write([]byte(`{"apps":[{"id":"app_existing","tenant_id":"tenant_123","project_id":"project_default","name":"argus"}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/templates/inspect-upload":
			mustNoErr(t, r.ParseMultipartForm(32<<20))
			var inspectRequest importUploadRequest
			mustNoErr(t, json.Unmarshal([]byte(r.FormValue("request")), &inspectRequest))
			testkit.Requiref(t, strings.TrimSpace(inspectRequest.AppID) == "", "inspect request unexpectedly pinned app_id=%q", inspectRequest.AppID)
			_, _ = w.Write([]byte(`{"upload":{"default_app_name":"argus","source_kind":"fugue","source_path":"fugue.yaml"},"fugue_manifest":{"manifest_path":"fugue.yaml","primary_service":"web","services":[]}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/apps/import-upload":
			mustNoErr(t, r.ParseMultipartForm(32<<20))
			mustNoErr(t, json.Unmarshal([]byte(r.FormValue("request")), &importRequest))
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"plan":{"mode":"update_existing","delete_missing":false,"dry_run":true,"services":[{"service":"web","action":"update","app_name":"argus","build_strategy":"dockerfile"}],"delete_candidates":[],"warnings":[]},"fugue_manifest":{"manifest_path":"fugue.yaml","primary_service":"web","services":[]}}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
		}
	}))
	defer server.Close()
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	testkit.NoErr(t, runDeployWithStreams([]string{"--base-url", server.URL, "--token", "token", "--project", "default", "--dir", repoRoot, "--update-existing", "--dry-run", "--json"}, &stdout, &stderr))
	testkit.Requiref(t, strings.TrimSpace(importRequest.AppID) == "", "expected topology dry-run to avoid app_id pinning, got %q", importRequest.AppID)
	testkit.Requiref(t, importRequest.UpdateExisting, "expected update_existing to be preserved")
	testkit.Requiref(t, importRequest.DryRun, "expected dry_run to be preserved")
	var payload importBundleJSON
	mustNoErr(t, json.Unmarshal(stdout.Bytes(), &payload))
	testkit.Requiref(t, !(payload.Plan == nil || !payload.Plan.DryRun), "expected dry-run plan in stdout, got %s", stdout.String())
	testkit.Requiref(t, payload.FugueManifest != nil, "expected fugue_manifest in stdout, got %s", stdout.String())
}

func TestRunDeployExistingAppResumableUsesResolvedTenant(t *testing.T) {
	t.Setenv("FUGUE_CONFIG_FILE", filepath.Join(t.TempDir(), "config.json"))
	dir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(dir, "Dockerfile"), []byte("FROM nginx:alpine\n"), 0o644))
	var tenant string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/apps":
			_, _ = w.Write([]byte(`{"apps":[{"id":"app_123","tenant_id":"tenant_123","project_id":"project_123","name":"demo","spec":{"runtime_id":"runtime_managed_shared","replicas":1}}]}`))
		case "/v1/source-upload-sessions":
			var request struct {
				TenantID string `json:"tenant_id"`
			}
			testkit.CheckNoErr(t, json.NewDecoder(r.Body).Decode(&request))
			tenant = request.TenantID
			// Stop before uploading: the regression is that the initial session
			// request omitted the app owner under platform-admin credentials.
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"test upload intentionally stopped"}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	var stdout, stderr bytes.Buffer
	err := runWithStreams([]string{"--base-url", server.URL, "--token", "token", "deploy", dir, "--app", "demo", "--request-id", "test-existing-app", "--wait=false"}, &stdout, &stderr)
	testkit.Require(t, err != nil, "expected intentional session failure")
	testkit.Requiref(t, tenant == "tenant_123", "session tenant=%q, want resolved app owner", tenant)
}

func TestRunDeployGitHubUpdateShowsEnvironmentBeforeWrite(t *testing.T) {
	const summary = "web environment: 1 added, 0 changed, 0 removed, 2 retained (values hidden)"
	var stdout, stderr bytes.Buffer
	var calls []bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/tenants":
			_, _ = w.Write([]byte(`{"tenants":[{"id":"tenant_123","name":"Acme","slug":"acme"}]}`))
		case "/v1/templates/inspect-github":
			_, _ = w.Write([]byte(`{"fugue_manifest":{"version":2}}`))
		case "/v1/apps/import-github":
			var req importGitHubRequest
			if json.NewDecoder(r.Body).Decode(&req) != nil || !req.UpdateExisting {
				t.Error("missing update mode")
			}
			calls = append(calls, req.DryRun)
			if req.DryRun {
				_ = json.NewEncoder(w).Encode(map[string]map[string][]string{"plan": {"warnings": {summary}}})
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"app":{"id":"app_123"},"operation":{"id":"op_123"}}`))
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	testkit.NoErr(t, runDeployWithStreams([]string{"--base-url", server.URL, "--token", "token", "--dir", t.TempDir(), "--repo-url", "https://github.com/example/demo", "--branch", "main", "--update-existing", "--wait=false"}, &stdout, &stderr))
	if len(calls) != 2 || !calls[0] || calls[1] || !strings.Contains(stderr.String(), summary) {
		t.Fatalf("expected preview then apply, calls=%v, output=%q", calls, stderr.String())
	}
}
