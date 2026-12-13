package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	netv1 "k8s.io/api/networking/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	"fugue/internal/model"
	"fugue/internal/pgisolation"
	"fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestAdminDatabaseIsolation(t *testing.T) {
	state, s, key, app := setupAppConfigTestServer(t, model.AppSpec{Image: "example.invalid/fixture:1", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID, Postgres: &model.AppPostgresSpec{ServiceName: "current", Database: "demo", User: "demo", Password: "fixture"}})
	_, admin := mustCreateAPIKey(t, state, app.TenantID, "operator", []string{"platform.admin"})
	path := "/v1/admin/apps/" + app.ID + "/database/isolation"
	mustJSONRequest(t, s, http.MethodGet, path, key, nil, 403)
	mustJSONRequest(t, s, http.MethodPost, path, key, map[string]string{}, 403)
	mustJSONRequest(t, s, http.MethodPost, path, admin, map[string]string{"policy": "external"}, 400)
	app = testkit.Must(state.GetApp(app.ID))(t)
	db := app.BackingServices[0]
	ns := runtime.NamespaceForTenant(app.TenantID)
	s.controlPlaneNamespace = "control"
	m := meta.ObjectMeta{Name: db.Spec.Postgres.ServiceName, Namespace: ns, UID: "cluster", Labels: map[string]string{runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue, runtime.FugueLabelBackingServiceID: db.ID, runtime.FugueLabelOwnerAppID: app.ID, runtime.FugueLabelTenantID: db.TenantID}}
	p := netv1.NetworkPolicy{ObjectMeta: meta.ObjectMeta{Name: "external", Namespace: ns, UID: "old", ResourceVersion: "1"}, Spec: netv1.NetworkPolicySpec{PodSelector: meta.LabelSelector{MatchLabels: map[string]string{pgisolation.ClusterLabel: m.Name}}, PolicyTypes: []netv1.PolicyType{"Ingress"}}}
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Error("API mutated Kubernetes directly")
		}
		if strings.HasSuffix(r.URL.Path, "/networkpolicies") {
			_ = json.NewEncoder(w).Encode(netv1.NetworkPolicyList{Items: []netv1.NetworkPolicy{p}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"metadata": m})
	}))
	defer kube.Close()
	s.newIsolationClient = func(string) (*kubeLogsClient, error) {
		return &kubeLogsClient{baseURL: kube.URL, client: kube.Client()}, nil
	}
	show := func() model.DatabaseIsolation {
		var result model.DatabaseIsolation
		mustDecodeJSON(t, mustJSONRequest(t, s, "GET", path, admin, nil, 200), &result)
		return result
	}
	preview := show()
	if len(preview.Confirmation) != 64 || len(preview.MissingGrants) != 4 || preview.State != "external" {
		t.Fatalf("invalid preview %+v", preview)
	}
	req := model.DatabaseIsolationRestore{Policy: "unrelated", Confirm: preview.Confirmation}
	mustJSONRequest(t, s, "POST", path, admin, req, 409)
	req.Policy = p.Name
	p.ResourceVersion = "2"
	mustJSONRequest(t, s, "POST", path, admin, req, 409)
	req.Confirm = show().Confirmation
	mustJSONRequest(t, s, "POST", path, admin, req, 202)
	if got := show(); got.State != "pending" || got.Confirmation != "" {
		t.Fatalf("unexpected approval %+v", got)
	}
	mustJSONRequest(t, s, "POST", path, admin, req, 409)
	m.Labels[runtime.FugueLabelBackingServiceID] = "foreign"
	mustJSONRequest(t, s, "GET", path, admin, nil, 409)
}

func TestAdminDatabaseIsolationBackupProject(t *testing.T) {
	state, s, key, app := setupAppConfigTestServer(t, model.AppSpec{Image: "example.invalid/fixture:1", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID, Postgres: &model.AppPostgresSpec{ServiceName: "current", Database: "demo", User: "demo", Password: "fixture"}})
	_, admin := mustCreateAPIKey(t, state, app.TenantID, "operator", []string{"platform.admin"})
	app = testkit.Must(state.GetApp(app.ID))(t)
	pg := app.BackingServices[0].Spec.Postgres
	previous := mustCreateProject(t, state, app.TenantID, "previous", "")
	policy := testkit.Must(state.UpsertBackupPolicy(model.BackupPolicy{TenantID: app.TenantID, AppID: app.ID, ProjectID: previous.ID, Name: "database", Scope: model.BackupScopeApp, Target: model.BackupTarget{Type: model.BackupTargetAppDatabase, TenantID: app.TenantID, AppID: app.ID, ProjectID: previous.ID, ServiceName: pg.ServiceName, Database: pg.Database}, Enabled: true, Schedule: "0 * * * *", RetainCount: 3}))(t)
	path := "/v1/admin/apps/" + app.ID + "/database/backup-project"
	req := map[string]string{"policy_id": policy.ID, "previous_project_id": "unrelated", "current_project_id": app.ProjectID}
	mustJSONRequest(t, s, "POST", path, key, req, 403)
	mustJSONRequest(t, s, "POST", path, admin, req, 409)
	req["previous_project_id"] = previous.ID
	mustJSONRequest(t, s, "POST", path, admin, req, 200)
	mustJSONRequest(t, s, "POST", path, admin, req, 409)
	check := func(id string) {
		t.Helper()
		saved := testkit.Must(state.GetBackupPolicy(policy.ID, app.TenantID, false))(t)
		if saved.ProjectID != id || saved.Target.ProjectID != id || saved.Schedule != policy.Schedule || saved.RetainCount != policy.RetainCount || !saved.Enabled || !saved.NextRunAt.Equal(*policy.NextRunAt) {
			t.Fatalf("unexpected policy after move %+v", saved)
		}
	}
	check(app.ProjectID)
	_ = testkit.Must(state.MoveAppProject(app.ID, store.AppProjectMoveOptions{TargetProjectID: previous.ID, IncludeOwnedServices: true, OnConflict: store.ProjectMoveConflictFail}))(t)
	check(previous.ID)
}
