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

func TestProjectTransferPauseRestoresOnlyOwnedWorkloads(t *testing.T) {
	app := model.App{ID: "app_example", TenantID: "tenant_example", Spec: model.AppSpec{Replicas: 3}}
	ns := runtime.NamespaceForTenant(app.TenantID)
	for _, tc := range []struct {
		name        string
		replicas    int
		marker      string
		wrongTenant bool
		conflict    bool
	}{
		{"original-count", 2, "", false, false},
		{"already-stopped", 0, "", false, false},
		{"resumed-attempt", 0, "op_test:uid:2", false, false},
		{"wrong-owner", 0, "op_other:uid:2", false, true},
		{"replaced-deployment", 0, "op_test:different:2", false, true},
		{"altered-count", 0, "op_test:uid:4", false, true},
		{"unapproved-count", 4, "", false, true},
		{"other-tenant", 2, "", true, true},
		{"changed-during-pause", 1, "op_test:uid:2", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var dep kubeDeployment
			m := &dep.Metadata
			m.Name, m.Namespace, m.UID, m.ResourceVersion = "web", ns, "uid", "1"
			m.Labels = map[string]string{runtime.FugueLabelTenantID: app.TenantID, runtime.FugueLabelAppID: app.ID}
			if tc.wrongTenant {
				m.Labels[runtime.FugueLabelTenantID] = "tenant_other"
			}
			m.Annotations = map[string]string{transferPauseAnnotation: tc.marker}
			count := tc.replicas
			dep.Spec.Replicas = &count
			changes := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				target := deploymentAPIPath(ns, m.Name)
				switch {
				case r.Method == http.MethodGet && r.URL.Path == strings.TrimSuffix(target, "/"+m.Name):
					testkit.Check(t, strings.Contains(r.URL.Query().Get("labelSelector"), app.ID), "missing app selector")
					fmt.Fprint(w, `{"items":[{"metadata":{"name":"web"}}]}`)
				case r.Method == http.MethodGet && r.URL.Path == target:
					_ = json.NewEncoder(w).Encode(dep)
				case r.Method == http.MethodPatch && r.URL.Path == target:
					var patch struct {
						Metadata struct {
							UID, ResourceVersion string
							Annotations          map[string]*string
						}
						Spec struct{ Replicas *int }
					}
					testkit.Check(t, json.NewDecoder(r.Body).Decode(&patch) == nil && patch.Metadata.UID == m.UID && patch.Metadata.ResourceVersion == m.ResourceVersion && patch.Spec.Replicas != nil, "unsafe or malformed patch")
					mark, ok := patch.Metadata.Annotations[transferPauseAnnotation]
					testkit.Check(t, ok, "missing pause marker")
					if mark != nil {
						m.Annotations[transferPauseAnnotation] = *mark
					} else {
						delete(m.Annotations, transferPauseAnnotation)
					}
					count = *patch.Spec.Replicas
					changes++
					m.ResourceVersion = fmt.Sprint(changes + 1)
					_ = json.NewEncoder(w).Encode(dep)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			c := &kubeClient{baseURL: server.URL, client: server.Client()}
			pause := func(stop bool) error { return setTransferPause(t.Context(), c, ns, app, "op_test", stop) }
			if tc.conflict {
				testkit.Require(t, pause(true) != nil && changes == 0, "conflict should prevent stopping")
				testkit.Require(t, pause(false) != nil && changes == 0 || tc.marker == "" && changes == 0, "another operation was resumed")
				return
			}
			testkit.NoErr(t, pause(true))
			testkit.NoErr(t, pause(true))
			testkit.Require(t, count == 0, "did not stop")
			if tc.name == "already-stopped" {
				testkit.NoErr(t, pause(false))
				testkit.Require(t, changes == 0 && count == 0, "started a previously stopped workload")
				return
			}
			testkit.Require(t, m.Annotations[transferPauseAnnotation] == "op_test:uid:2", "lost prior state")
			testkit.NoErr(t, pause(false))
			testkit.NoErr(t, pause(false))
			expected := 2
			if tc.marker != "" {
				expected = 1
			}
			testkit.Require(t, count == 2 && changes == expected && m.Annotations[transferPauseAnnotation] == "", "bad resume or replay")
		})
	}
}

func TestProjectTransferRequiresMatchingSystemEvenWhileFenced(t *testing.T) {
	st := &coldPostgresState{IntentHash: "op", SystemID: "123", SourceUID: "cluster", SourcePVC: "pg-1"}
	var source kubeCloudNativePGCluster
	source.Metadata.UID = st.SourceUID
	source.Status.CurrentPrimary = st.SourcePVC
	source.Status.SystemID = st.SystemID
	matches := func() bool { return transferSourceMatches(source, st, "op") }
	testkit.Require(t, matches(), "live source identity not recognized")
	source.Status.SystemID = ""
	testkit.Require(t, !matches(), "missing unfenced system identity accepted")
	source.Metadata.Annotations = map[string]string{coldMigrationAnnotation: "different", "cnpg.io/fencedInstances": `["*"]`}
	testkit.Require(t, !matches(), "foreign fence accepted")
	source.Metadata.Annotations[coldMigrationAnnotation] = "op"
	testkit.Require(t, matches(), "CNPG can clear systemID after fencing")
	source.Status.SystemID = "456"
	testkit.Require(t, !matches(), "fence masked conflicting system identity")
	source.Status.SystemID = ""
	source.Metadata.UID = "changed"
	testkit.Require(t, !matches(), "changed UID accepted")
	source.Metadata.UID = st.SourceUID
	st.SystemID = ""
	testkit.Require(t, !matches(), "unproven original system accepted")
}

func TestProjectTransferReplacesOnlyFailedEmptyPlan(t *testing.T) {
	plan := model.ProjectTransferPlan{ProjectID: "project", SourceTenantID: "src", TargetTenantID: "dst", AppIDs: []string{"app"}, ServiceIDs: []string{"db"}}
	prev := model.Operation{ID: "failed", TenantID: "src", Status: model.OperationStatusFailed, Type: model.OperationTypeProjectTransfer, ProjectTransfer: &plan}
	nextPlan := plan
	next := model.Operation{ID: "next", TenantID: "src", Type: model.OperationTypeProjectTransfer, ProjectTransfer: &nextPlan}
	empty := coldPostgresState{IntentHash: "failed", Phase: "planned", DirectBootstrap: true, SourceName: "pg", TargetName: "pg", SourceUID: "cluster", AppID: "app", ServiceID: "db"}
	allowed := func(st coldPostgresState) bool {
		return replaceableTransferPlan(&st, prev, next, "app", "db", "cluster", "pg")
	}
	testkit.Require(t, allowed(empty), "failed plan without a destination should allow a fresh inspection")
	for _, alter := range []func(*coldPostgresState){
		func(st *coldPostgresState) { st.Phase = "copying" },
		func(st *coldPostgresState) { st.FileDigest = "digest" },
		func(st *coldPostgresState) { st.SourceUID = "other" },
		func(st *coldPostgresState) { st.PrimaryPVCUID = "pvc" },
		func(st *coldPostgresState) { st.TargetUID = "cluster" },
		func(st *coldPostgresState) { st.SeedUID = "seed" },
		func(st *coldPostgresState) { st.PrimaryPrepared = true },
		func(st *coldPostgresState) { st.IntentHash = "other" },
	} {
		st := empty
		alter(&st)
		testkit.Require(t, !allowed(st), "unsafe adoption of existing migration state")
	}
	nextPlan.TargetTenantID = "other"
	testkit.Require(t, !allowed(empty), "superseded a different transfer")
	nextPlan = plan
	prev.Status = model.OperationStatusRunning
	testkit.Require(t, !allowed(empty), "superseded a live operation")
}
