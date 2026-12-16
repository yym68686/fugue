package controller

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestProjectTransferIsolationAndPrimaryHandoff(t *testing.T) {
	pg := model.AppPostgresSpec{ServiceName: "catalog-postgres", CredentialSecretName: "catalog-credentials", Database: "catalog", User: "app", Password: "fixture", Image: "registry.example/postgres:18.3@sha256:" + strings.Repeat("b", 64), StorageSize: "5Gi", StorageClassName: "local-test", Instances: 1}
	db := model.BackingService{TenantID: "tenant_source", ProjectID: "project_example", ID: "service_example", Name: "catalog", Type: model.BackingServiceTypePostgres, Provisioner: model.BackingServiceProvisionerManaged, Status: model.BackingServiceStatusActive, Spec: model.BackingServiceSpec{Postgres: &pg}}
	app := model.App{TenantID: db.TenantID, ProjectID: db.ProjectID, ID: "app_example", Name: "web", Spec: model.AppSpec{Replicas: 1, Image: "example.invalid/app:v1"}, Bindings: []model.ServiceBinding{{TenantID: db.TenantID, ServiceID: db.ID, AppID: "app_example", Alias: "postgres"}}, BackingServices: []model.BackingService{db}}
	x := store.ProjectTransferSnapshot{Plan: model.ProjectTransferPlan{SourceTenantID: db.TenantID, TargetTenantID: "tenant_target"}, Apps: []model.App{app}}
	target := testkit.Must(transferDatabaseApp(x, db))(t)
	testkit.Require(t, target.TenantID == "tenant_target" && target.Bindings[0].TenantID == target.TenantID && target.BackingServices[0].TenantID == target.TenantID && app.BackingServices[0].TenantID == "tenant_source" && app.Bindings[0].TenantID == "tenant_source", "source and target must be disjoint")
	dst := runtime.NamespaceForTenant(target.TenantID)
	st := &coldPostgresState{ServiceID: db.ID, AppID: app.ID, TargetName: pg.ServiceName, TargetClass: pg.StorageClassName, TargetSize: pg.StorageSize, FileDigest: "hash", SystemID: "system", DirectBootstrap: true, PrimaryPVCUID: "target-claim", IntentHash: "op_example"}
	m := transferDatabase{src: runtime.NamespaceForTenant(db.TenantID), dst: dst, app: target, db: target.BackingServices[0], state: st}
	var writes []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Check(t, strings.Contains(r.URL.Path, "/namespaces/"+dst+"/"), "bootstrap touched source namespace")
		if r.Method == http.MethodGet {
			http.NotFound(w, r)
			return
		}
		var obj map[string]any
		testkit.Check(t, json.NewDecoder(r.Body).Decode(&obj) == nil, "bad object")
		meta := normalizeKubeMap(obj["metadata"])
		labels := normalizeKubeMap(meta["labels"])
		testkit.Check(t, meta["namespace"] == dst && labels[runtime.FugueLabelTenantID] == target.TenantID && labels[runtime.FugueLabelBackingServiceID] == db.ID, "rendered resource has wrong tenant or service")
		writes = append(writes, fmt.Sprint(obj["kind"]))
		_ = json.NewEncoder(w).Encode(obj)
	}))
	defer server.Close()
	c := &kubeClient{baseURL: server.URL, client: server.Client()}
	s := &Service{}
	ctx := t.Context()
	err := s.ensureColdTarget(ctx, c, dst, st, target, pg, runtime.SchedulingConstraints{})
	testkit.Require(t, err != nil && len(writes) == 0, "unverified transfer activated a cluster")
	st.PrimaryPrepared = true
	testkit.NoErr(t, m.ensureCredential(ctx, c, pg))
	testkit.NoErr(t, s.ensureColdTarget(ctx, c, dst, st, target, pg, runtime.SchedulingConstraints{}))
	testkit.Requiref(t, strings.Join(writes, ",") == "Secret,Cluster", "unexpected side effects %v", writes)
}

func TestProjectTransferResumesOnlyOwnFencedSource(t *testing.T) {
	for _, tc := range []struct {
		owner, uid         string
		wantWrite, wantErr bool
	}{
		{"op_transfer", "original", true, false}, {"unrelated", "original", false, false}, {"op_transfer", "replacement", false, true},
	} {
		t.Run(tc.owner+"-"+tc.uid, func(t *testing.T) {
			wrote := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				testkit.Check(t, r.URL.Path == cloudNativePGClusterAPIPath("source", "catalog"), "rollback reached an unrelated database")
				if r.Method == http.MethodGet {
					_ = json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"name": "catalog", "uid": tc.uid, "resourceVersion": "7", "annotations": map[string]string{coldMigrationAnnotation: tc.owner, "cnpg.io/fencedInstances": `["*"]`}}})
					return
				}
				wrote = true
				var body map[string]any
				testkit.Check(t, r.Method == http.MethodPatch && json.NewDecoder(r.Body).Decode(&body) == nil, "invalid rollback mutation")
				meta := normalizeKubeMap(body["metadata"])
				ann := normalizeKubeMap(meta["annotations"])
				testkit.Check(t, meta["uid"] == "original" && meta["resourceVersion"] == "7" && len(ann) == 2 && ann[coldMigrationAnnotation] == nil && ann["cnpg.io/fencedInstances"] == nil, "rollback lacks ownership checks")
				fmt.Fprint(w, "{}")
			}))
			defer server.Close()
			m := transferDatabase{src: "source", dst: "target", state: &coldPostgresState{SourceName: "catalog", SourceUID: "original"}}
			err := m.releaseSource(t.Context(), &kubeClient{baseURL: server.URL, client: server.Client()}, model.Operation{ID: "op_transfer"})
			testkit.Requiref(t, wrote == tc.wantWrite && (err != nil) == tc.wantErr, "wrote %v, err %v", wrote, err)
		})
	}
}
