package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/pgretire"
	"fugue/internal/pgretire/retiretest"
	"fugue/internal/store"
	"fugue/internal/testkit"
	jsonpatch "gopkg.in/evanphx/json-patch.v4"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func TestPostgresSourceRetirementExecutor(t *testing.T) {
	for _, independent := range []bool{false, true} {
		for _, scenario := range []string{"complete", "lost-cluster-response", "lost-pvc-response", "lost-pod-response", "source-running", "sql-unhealthy", "changed-after-intent", "protected-changed-after-intent"} {
			t.Run(fmt.Sprintf("independent=%v/%s", independent, scenario), func(t *testing.T) {
				st := newStoreTestDatabase(t, "")
				tenant := mustCreateTenant(t, st, "retirement")
				project := mustCreateProject(t, st, tenant.ID, "database", "")
				pg := &model.AppPostgresSpec{Database: "example", User: "example", Password: "synthetic-secret", StorageSize: "1Gi", ServiceName: "current", Instances: 1}
				spec := model.AppSpec{Image: "registry.invalid/client:1", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID, Postgres: pg}
				if independent {
					spec.Postgres = nil
				}
				app, err := st.CreateApp(tenant.ID, project.ID, "consumer", "", spec)
				mustNoErr(t, err)
				if independent {
					svc, e := st.CreateBackingService(tenant.ID, project.ID, "database", "", model.BackingServiceSpec{Postgres: pg})
					testkit.Require(t, e == nil, e)
					if _, e = st.BindBackingService(tenant.ID, app.ID, svc.ID, "postgres", nil); e != nil {
						t.Fatal(e)
					}
				}
				// Admission verifies the plan against the persisted app and binding.
				app, err = st.GetApp(app.ID)
				mustNoErr(t, err)
				svc := app.BackingServices[0]
				originalService, _ := st.GetBackingService(svc.ID)
				target, err := store.PostgresImageMigrationTargetForApp(app, svc.ID)
				mustNoErr(t, err)
				svc = *target.Service
				objects := retiretest.New(app, svc)
				protectedPVCPath := pgretire.Path("fg-"+strings.ReplaceAll(app.TenantID, "_", "-"), "persistentvolumeclaims", "unowned-archive")
				protectedBefore := pgretire.Hash([]any{objects[protectedPVCPath], objects["/api/v1/persistentvolumes/protected-pv"]})
				p, err := pgretire.Inspect(context.Background(), retiretest.Get(objects), app, svc)
				mustNoErr(t, err)
				op, err := st.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, ServiceID: svc.ID, Type: pgretire.OperationType, DesiredSpec: &model.AppSpec{Postgres: &model.AppPostgresSpec{SourceRetirement: &p}}})
				mustNoErr(t, err)
				op, found, err := queuetest.Start(st.OperationQueue(), op)
				testkit.Requiref(t, !(err != nil || !found), "claim: %v", err)
				before, _ := st.GetApp(app.ID)
				mutations, lost := 0, false
				sourcePath := pgretire.Path(p.Namespace, "clusters", p.SourceCluster)
				podPath := pgretire.Path(p.Namespace, "pods", "previous-1")
				pvcPath := pgretire.Path(p.Namespace, "persistentvolumeclaims", "previous-1")
				pvPath := "/api/v1/persistentvolumes/source-pv"
				kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet {
						retiretest.ServeRead(objects, w, r)
						return
					}
					proof, e := st.ListOperationEvidence(model.OperationEvidenceFilter{TenantID: op.TenantID, OperationID: op.ID, Types: []string{pgretire.IntentEvidence}, Limit: 1})
					testkit.Check(t, !(e != nil || len(proof) != 1), "mutation without durable intent")
					path := r.URL.Path
					obj := objects[path]
					if obj == nil {
						t.Errorf("mutation of missing or unexpected resource: %s", path)
						w.WriteHeader(404)
						return
					}
					switch r.Method {
					case http.MethodPatch:
						if path != sourcePath && path != pvPath && path != pvcPath {
							t.Errorf("forbidden PATCH: %s", path)
							w.WriteHeader(400)
							return
						}
						raw, _ := io.ReadAll(r.Body)
						var fields []map[string]any
						json.Unmarshal(raw, &fields)
						testkit.Require(t, !(len(fields) < 3 || fields[0]["path"] != "/metadata/uid" || fields[1]["path"] != "/metadata/resourceVersion" || fields[0]["op"] != "test" || fields[1]["op"] != "test"), "missing optimistic identity fence")
						for _, field := range fields[2:] {
							allowed := (path == sourcePath && field["path"] == "/metadata/annotations") || (path == pvPath && field["path"] == "/spec/persistentVolumeReclaimPolicy" && field["value"] == "Retain") || (path == pvcPath && (field["path"] == "/metadata/ownerReferences" || field["path"] == "/metadata/annotations" || field["path"] == "/metadata/labels"))
							testkit.Check(t, allowed, "unexpected patch field", field)
						}
						patch, e := jsonpatch.DecodePatch(raw)
						testkit.Require(t, e == nil, e)
						original, _ := json.Marshal(obj)
						updated, e := patch.Apply(original)
						testkit.Require(t, e == nil, e)
						json.Unmarshal(updated, &obj)
						objects[path] = obj
					case http.MethodDelete:
						if path != sourcePath && path != podPath {
							t.Errorf("forbidden DELETE: %s", path)
							w.WriteHeader(400)
							return
						}
						testkit.Require(t, !(pgretire.Owned(objects[pvcPath], p.SourceUID) || pgretire.Object(objects[pvPath]["spec"])["persistentVolumeReclaimPolicy"] != "Retain"), "deletion before storage protection")
						var options map[string]any
						json.NewDecoder(r.Body).Decode(&options)
						pre := pgretire.Object(options["preconditions"])
						testkit.Require(t, !(pre["uid"] != pgretire.Meta(obj)["uid"] || pre["resourceVersion"] != pgretire.Meta(obj)["resourceVersion"]), "delete lacks UID/RV preconditions")
						testkit.Require(t, !(path == sourcePath && options["propagationPolicy"] != "Orphan"), "source delete not orphaned")
						testkit.Require(t, !(path == podPath && options["gracePeriodSeconds"] != float64(30)), "pod removal is not graceful")
						delete(objects, path)
						if path == sourcePath {
							delete(pgretire.Meta(objects[podPath]), "ownerReferences") // Orphan GC keeps the exact Pod.
						}
					default:
						t.Errorf("forbidden mutation %s", r.Method)
						w.WriteHeader(400)
						return
					}
					mutations++
					if scenario == "changed-after-intent" && mutations == 1 {
						pgretire.Meta(objects[pgretire.Path(p.Namespace, "clusters", p.TargetCluster)])["uid"] = "replacement"
					}
					if scenario == "protected-changed-after-intent" && mutations == 1 {
						pgretire.Meta(objects[protectedPVCPath])["annotations"] = map[string]any{"changed": "externally"}
					}
					if !lost && ((scenario == "lost-cluster-response" && path == sourcePath && r.Method == http.MethodDelete) || (scenario == "lost-pvc-response" && path == pvcPath) || (scenario == "lost-pod-response" && path == podPath)) {
						lost = true
						http.Error(w, "response lost after commit", 500)
						return
					}
					json.NewEncoder(w).Encode(obj)
				}))
				defer kube.Close()
				s := &Service{Store: st, Config: config.ControllerConfig{KubectlApply: true}, Logger: log.New(io.Discard, "", 0), newKubeClient: func(string) (*kubeClient, error) { return &kubeClient{client: kube.Client(), baseURL: kube.URL}, nil }, postgresSourceRetirementProbe: func(context.Context, *kubeClient, model.PostgresSourceRetirementPlan, model.PostgresSourceRetirementPod) error {
					if scenario == "source-running" {
						return fmt.Errorf("source still running")
					}
					return nil
				}, managedPostgresPrimarySQLProbe: func(context.Context, string, string, model.AppPostgresSpec) error {
					if scenario == "sql-unhealthy" {
						return fmt.Errorf("SQL unavailable")
					}
					return nil
				}}
				err = s.executePostgresSourceRetirement(context.Background(), op, before)
				if scenario == "source-running" || scenario == "sql-unhealthy" {
					testkit.Requiref(t, !(err == nil || mutations != 0), "unsafe preflight: %v mutations=%d", err, mutations)
					return
				}
				if scenario != "complete" {
					testkit.Requiref(t, errors.Is(err, errPostgresSourceRetirementUnsettled), "unknown mutation lost interlock: %v", err)
					for _, action := range []func() error{func() error { _, e := cancelFixtureOperation(st, op, "cancel"); return e }, func() error { _, e := st.RequeueManagedOperationGuarded(op, "requeue"); return e }, func() error { _, e := st.UnbindBackingService(app.Bindings[0].ID); return e }} {
						testkit.Require(t, errors.Is(action(), store.ErrConflict), "retirement lease bypassed")
					}
					if scenario == "changed-after-intent" || scenario == "protected-changed-after-intent" {
						testkit.Require(t, mutations == 1, "continued after identity change")
						return
					}
					err = s.executePostgresSourceRetirement(context.Background(), op, before)
				}
				mustNoErr(t, err)
				final, _ := st.GetOperation(op.ID)
				after, _ := st.GetApp(app.ID)
				current, _ := st.GetBackingService(svc.ID)
				testkit.Requiref(t, !(final.Status != model.OperationStatusCompleted || mutations != 5), "retirement did not settle: %s mutations=%d", final.Status, mutations)
				testkit.Require(t, !(!reflect.DeepEqual(before.Spec, after.Spec) || !reflect.DeepEqual(before.Status, after.Status) || !reflect.DeepEqual(before.Bindings, after.Bindings) || !before.UpdatedAt.Equal(after.UpdatedAt) || !reflect.DeepEqual(originalService.Spec, current.Spec) || originalService.OwnerAppID != current.OwnerAppID), "retirement changed active service/consumer")
				testkit.Require(t, !(objects[sourcePath] != nil || objects[podPath] != nil || objects[pvcPath] == nil || objects[pvPath] == nil), "wrong retirement footprint")
				testkit.Require(t, protectedBefore == pgretire.Hash([]any{objects[protectedPVCPath], objects["/api/v1/persistentvolumes/protected-pv"]}), "retirement modified protected unowned storage")
			})
		}
	}
}
