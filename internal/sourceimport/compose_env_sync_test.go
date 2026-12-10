package sourceimport

import (
	"os"
	"path/filepath"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestSuggestComposeServiceEnvRewritesCurrentTopologyHosts(t *testing.T) {
	repoDir := t.TempDir()
	mustNoErr(t, os.MkdirAll(filepath.Join(repoDir, "apps", "api"), 0o755))
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Dockerfile"), []byte("FROM scratch\nEXPOSE 3000\n"), 0o644))
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "apps", "api", "Dockerfile"), []byte("FROM scratch\nEXPOSE 8000\n"), 0o644))
	compose := `services:
  worker:
    build: .
    environment:
      API_BASE_URL: http://api:8000/v1
      DATABASE_URL: postgresql://demo:secret@db:5432/demo
      ARGUS_FUGUE_RUNTIME_COMPOSE_SERVICE: api
    depends_on:
      - api
      - db
  api:
    build: ./apps/api
    environment:
      DATABASE_URL: postgresql://demo:placeholder@db:5432/demo
      DB_HOST: db
      DATABASE_HOST: db
      DATABASE_PORT: 15432
      DATABASE_USER: placeholder
      DATABASE_PASSWORD: ${POSTGRES_PASSWORD:?POSTGRES_PASSWORD is required}
      DATABASE_DBNAME: placeholder
    depends_on:
      - db
  db:
    image: postgres:17.6-alpine
`
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "docker-compose.yml"), []byte(compose), 0o644))
	topology := testkit.Must(inspectImportableTopologyFromRepo(clonedGitHubRepo{RepoDir: repoDir, DefaultAppName: "demo"}))(t)
	appHosts := map[string]string{"api": "demo-api", "worker": "demo-worker"}
	managedPostgresByOwner := map[string]model.AppPostgresSpec{"api": {ServiceName: "demo-api-postgres", Database: "demo", User: "demo", Password: "secret-pass"}}
	workerSuggestion := testkit.Must(suggestComposeServiceEnvForTopology(topology, "worker", appHosts, nil, managedPostgresByOwner, nil))(t)
	testkit.Equal(t, workerSuggestion.Env["API_BASE_URL"], "http://demo-api:8000/v1")
	testkit.Equal(t, workerSuggestion.Env["DATABASE_URL"], "postgresql://demo:secret@demo-api-postgres:5432/demo")
	testkit.Equal(t, workerSuggestion.Env["ARGUS_FUGUE_RUNTIME_COMPOSE_SERVICE"], "api")
	apiSuggestion := testkit.Must(suggestComposeServiceEnvForTopology(topology, "api", appHosts, nil, managedPostgresByOwner, nil))(t)
	testkit.Equal(t, apiSuggestion.Env["DB_HOST"], "demo-api-postgres")
	testkit.Equal(t, apiSuggestion.Env["DATABASE_HOST"], "demo-api-postgres")
	testkit.Equal(t, apiSuggestion.Env["DATABASE_PORT"], "5432")
	testkit.Equal(t, apiSuggestion.Env["DATABASE_USER"], "demo")
	testkit.Equal(t, apiSuggestion.Env["DATABASE_PASSWORD"], "secret-pass")
	testkit.Equal(t, apiSuggestion.Env["DATABASE_DBNAME"], "demo")
	testkit.Equal(t, apiSuggestion.Env["DATABASE_URL"], "postgresql://demo:secret-pass@demo-api-postgres:5432/demo")
	mustNoErr(t, ValidateNoMissingRequiredComposeEnv("api", apiSuggestion.Env))
}

func TestValidateNoMissingRequiredComposeEnvRejectsUnresolvedRequiredValue(t *testing.T) {
	env := parseComposeEnvironment(map[string]any{"API_KEY": "${API_KEY:?API_KEY is required}"}, nil)
	err := ValidateNoMissingRequiredComposeEnv("api", env)
	testkit.Require(t, err != nil, "expected missing required env error")
	testkit.Equal(t, err.Error(), `compose service "api" env "API_KEY" requires API_KEY, but it was not provided`, "unexpected error")
}

func TestManagedPostgresRewritesRequiredInterpolationCredentials(t *testing.T) {
	env := parseComposeEnvironment(map[string]any{"DATABASE_URL": "postgres://${POSTGRES_USER:?POSTGRES_USER is required}:${POSTGRES_PASSWORD:?POSTGRES_PASSWORD is required}@demo-postgres:5432/${POSTGRES_DB:?POSTGRES_DB is required}"}, nil)
	spec := model.AppPostgresSpec{ServiceName: "demo-postgres", Database: "demo", User: "demo", Password: "generated-password"}
	if got := replaceComposeRequiredSentinels(env["DATABASE_URL"], func(name string) string {
		if name == "POSTGRES_USER" {
			return spec.User
		}
		if name == "POSTGRES_PASSWORD" {
			return spec.Password
		}
		return spec.Database
	}); got == env["DATABASE_URL"] {
		t.Fatalf("expected sentinel replacement, got %q", got)
	}
	got, _ := applyManagedPostgresBindingEnvironment("api", env, spec)
	testkit.Requiref(t, got["DATABASE_URL"] == "postgres://demo:generated-password@demo-postgres:5432/demo", "expected required compose interpolation credentials to be rewritten, got %q", got["DATABASE_URL"])
	mustNoErr(t, ValidateNoMissingRequiredComposeEnv("api", got))
}

func TestValidateNoMissingRequiredComposeEnvRejectsEmbeddedRequiredValue(t *testing.T) {
	env := parseComposeEnvironment(map[string]any{"API_URL": "https://${API_HOST:?API_HOST is required}/v1"}, nil)
	err := ValidateNoMissingRequiredComposeEnv("api", env)
	testkit.Require(t, err != nil, "expected missing required env error")
	testkit.Equal(t, err.Error(), `compose service "api" env "API_URL" requires API_HOST, but it was not provided`, "unexpected error")
}
