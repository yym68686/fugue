package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/projectrouting"
	"fugue/internal/testkit"
)

func TestImportGitHubV2GeneratedEntrypointPersistsRoutes(t *testing.T) {
	fixture := newGitHubTemplateFixture(t, map[string]string{
		"fugue.yaml": `version: 2
primary_service: browser
entrypoints:
  - name: public
    routes:
      - path: /
        service: browser
services:
  browser:
    public: true
    port: 3000
    build:
      strategy: dockerfile
      context: .
      dockerfile: Dockerfile
  api:
    port: 8000
    build:
      strategy: dockerfile
      context: .
      dockerfile: Dockerfile
    env:
      APP_PUBLIC_URL: '${FUGUE_ENTRYPOINT_ORIGIN:public}'
      PASSKEY_RP_ID: '${FUGUE_ENTRYPOINT_HOST:public}'
`, "Dockerfile": "FROM scratch\nEXPOSE 3000\n",
	})
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Example Tenant")
	_, key := mustCreateAPIKey(t, s, tenant.ID, "deployer", []string{"app.write", "app.deploy"})
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{ImportWorkDir: t.TempDir(), AppBaseDomain: "apps.example.com", RegistryPushBase: "registry.example.com"})
	recorder := mustJSONRequest(t, server, http.MethodPost, "/v1/apps/import-github", key, map[string]any{"repo_url": fixture.repoURL, "project": map[string]string{"name": "example-project"}}, http.StatusAccepted)
	var response struct {
		Apps       []model.App       `json:"apps"`
		Operations []model.Operation `json:"operations"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Requiref(t, !(len(response.Apps) != 2 || len(response.Operations) != 2), "expected full topology, apps=%d ops=%d", len(response.Apps), len(response.Operations))
	table, err := s.GetProjectRouteTable(response.Apps[0].ProjectID)
	mustNoErr(t, err)
	bindings, err := projectrouting.CompileBindings(table, response.Apps)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(bindings) != 1 || bindings[0].Hostname == ""), "missing generated entrypoint: %+v", bindings)
	for _, queued := range response.Operations {
		op, err := s.GetOperation(queued.ID)
		mustNoErr(t, err)
		testkit.Requiref(t, !(op.DesiredSource.ComposeService == "api" && (op.DesiredSpec.Env["PASSKEY_RP_ID"] != bindings[0].Hostname || op.DesiredSpec.Env["APP_PUBLIC_URL"] != "https://"+bindings[0].Hostname)), "route table and application origin diverge")
	}
}
