package api

import (
	"bytes"
	"encoding/json"
	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestComputeJobAuthorization(t *testing.T) {
	app := model.App{TenantID: "tenant", ProjectID: "project", ID: "app"}
	for _, tc := range []struct {
		desc, role, tenant, project, scope string
		read, write                        bool
	}{
		{"tenant viewer", model.ActorTypeAPIKey, "tenant", "", "app.read", true, false},
		{"tenant writer", model.ActorTypeAPIKey, "tenant", "", "app.write", true, true},
		{"job issuer", model.ActorTypeAPIKey, "tenant", "", "job.run.app", true, true},
		{"wrong app", model.ActorTypeAPIKey, "tenant", "", "job.run.other", false, false},
		{"different tenant", model.ActorTypeAPIKey, "other", "", "job.run.app", false, false},
		{"different project", model.ActorTypeAPIKey, "tenant", "second", "app.write", false, false},
		{"child manager", model.ActorTypeWorkload, "tenant", "project", "app.write", false, false},
	} {
		p := model.Principal{ActorType: tc.role, TenantID: tc.tenant, ProjectID: tc.project, Scopes: map[string]struct{}{tc.scope: {}}}
		if allowsComputeJob(p, app, false) != tc.read || allowsComputeJob(p, app, true) != tc.write {
			t.Errorf("wrong job authorization for %s", tc.desc)
		}
	}
}

func TestComputeJobRoutesPostgres(t *testing.T) {
	t.Setenv("FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY", "disposable-job-route-key")
	const fixture = "job-http"
	state := newStoreTestDatabase(t, fixture)
	tenant := mustCreateTenant(t, state, "Batch Tenant")
	project := mustCreateProject(t, state, tenant.ID, "operations", "")
	_, err := state.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 1000, MemoryMebibytes: 2048})
	testkit.NoErr(t, err)
	testkit.NoErr(t, testkit.Err(state.SetTenantBillingBalance(tenant.ID, 1000, nil)))
	app := testkit.Must(state.CreateApp(tenant.ID, project.ID, "isolated", "", model.AppSpec{RuntimeID: "runtime_managed_shared", Image: "registry.example.org/team/tool:stable", NetworkMode: model.AppNetworkModeBackground, Replicas: 1}))(t)
	db := openStoreTestSQL(t, fixture)
	_, err = db.Exec(`UPDATE fugue_apps SET status_json=jsonb_build_object('phase','deployed','current_runtime_id','runtime_managed_shared','current_replicas',1) WHERE id=$1`, app.ID)
	testkit.NoErr(t, err)
	other := mustCreateTenant(t, state, "Second Tenant")
	_, key := mustCreateAPIKey(t, state, tenant.ID, "job runner", []string{"job.run." + app.ID})
	_, stranger := mustCreateAPIKey(t, state, other.ID, "unrelated", []string{"app.write"})
	_, viewer := mustCreateAPIKey(t, state, tenant.ID, "reader", []string{"app.read"})
	_, mixed := mustCreateAPIKey(t, state, tenant.ID, "mixed", []string{"app.write", "job.run." + app.ID})
	handler := NewServer(state, auth.New(state, ""), nil, ServerConfig{}).Handler()
	call := func(method, path, credential, body, id string, code int) string {
		t.Helper()
		req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+credential)
		if id != "" {
			req.Header.Set("Idempotency-Key", id)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		mustStatus(t, w, code)
		if strings.Contains(w.Body.String(), "private-fixture") || strings.Contains(w.Body.String(), "secret_env") {
			t.Fatalf("job input leaked on %s", path)
		}
		return w.Body.String()
	}
	r := store.ComputeJobRequest{AppID: app.ID, Command: []string{"/bin/true"}, Timeout: 60, Resources: store.JobResources{CPU: 50, Memory: 64, Ephemeral: 512}, SecretEnv: map[string]string{"TOKEN": "private-fixture"}}
	data := string(testkit.Must(json.Marshal(r))(t))
	call(http.MethodGet, "/v1/apps/"+app.ID, key, "", "", 403)
	call(http.MethodGet, "/v1/jobs?app_id="+app.ID, mixed, "", "", 403)
	call(http.MethodPost, "/v1/jobs", key, data, "", 400)
	call(http.MethodPost, "/v1/jobs", key, strings.Replace(data, "command", "privileged", 1), "once", 400)
	call(http.MethodPost, "/v1/jobs", viewer, data, "once", 404)
	created := call(http.MethodPost, "/v1/jobs", key, data, "once", 202)
	var job store.ComputeJob
	testkit.NoErr(t, json.Unmarshal([]byte(created), &job))
	if job.ID == "" || job.RequestKey != "once" || job.Status != store.JobQueued || job.ProjectID != project.ID {
		t.Fatal("missing job receipt")
	}
	path := "/v1/jobs/" + job.ID
	call(http.MethodGet, path, key, "", "", 200)
	call(http.MethodGet, path+"/logs", key, "", "", 200)
	call(http.MethodGet, path, viewer, "", "", 200)
	call(http.MethodGet, path+"/logs", viewer, "", "", 404)
	call(http.MethodGet, path, stranger, "", "", 404)
	call(http.MethodGet, "/v1/jobs?app_id="+app.ID, key, "", "", 200)
	call(http.MethodPost, "/v1/jobs", key, data, "once", 202)
}
