package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/config"
	"fugue/internal/controller/internal/postgreswitness"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
	"github.com/jackc/pgx/v5"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

type storageSQLRow struct{ started string }

func (r storageSQLRow) Scan(dest ...any) error {
	if len(dest) != 4 {
		return fmt.Errorf("unexpected query destinations")
	}
	*dest[0].(*bool) = false
	*dest[1].(*string) = "off"
	*dest[2].(*string) = "192.0.2.10"
	*dest[3].(*string) = r.started
	return nil
}

func TestStorageGrowthOnlyMutatesCapacityAndPreservesLegacyAffinity(t *testing.T) {
	for _, scenario := range []string{"pending", "stale-attempt", "observed-floor", "growth", "partial-retry", "pod-replaced", "postmaster-restarted", "sql-unavailable", "cluster-conflict", "affinity-changed", "late-replacement"} {
		t.Run(scenario, func(t *testing.T) {
			state := newStoreTestDatabase(t, "")
			tenant := mustCreateTenant(t, state, "Storage test")
			project := mustCreateProject(t, state, tenant.ID, "sample", "")
			pg := &model.AppPostgresSpec{RuntimeID: model.DefaultManagedRuntimeID, StorageClassName: "expandable", StorageSize: "5Gi", PrimaryNodeName: "worker", Instances: 1, Database: "sample", User: "sample", Password: "test-password-123", ServiceName: "sample-pg"}
			app, err := state.CreateApp(tenant.ID, project.ID, "sample", "", model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Image: "example/app:v1", Replicas: 1, Postgres: pg})
			mustNoErr(t, err)
			desired := app.Spec
			desired.Postgres = model.CloneAppPostgresSpec(store.OwnedManagedPostgresSpec(app))
			desired.Postgres.StorageSize = "10Gi"
			if scenario == "observed-floor" {
				desired.Postgres.StorageSize = "8Gi"
			}
			op, err := state.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDatabaseLocalize, TargetRuntimeID: model.DefaultManagedRuntimeID, DesiredSpec: &desired})
			mustNoErr(t, err)
			if scenario != "pending" {
				op = queuetest.MustStart(t, state.OperationQueue(), op)
			}
			if scenario == "stale-attempt" {
				if _, err := state.RequeueManagedOperationGuarded(op, "interrupted"); err != nil {
					t.Fatal(err)
				}
				queuetest.MustStart(t, state.OperationQueue(), op)
			}
			ns := runtimepkg.NamespaceForTenant(tenant.ID)
			clusterName := desired.Postgres.ServiceName
			podName := clusterName + "-1"
			affinity := map[string]any{"nodeAffinity": map[string]any{"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{"nodeSelectorTerms": []any{map[string]any{"matchExpressions": []any{map[string]any{"key": "fugue.io/runtime-id", "operator": "In", "values": []string{model.DefaultManagedRuntimeID}}, map[string]any{"key": "fugue.io/tenant-id", "operator": "In", "values": []string{tenant.ID}}}}}}}}
			cluster := map[string]any{"metadata": map[string]any{"name": clusterName, "uid": "cluster-uid", "resourceVersion": "1"}, "spec": map[string]any{"instances": 1, "affinity": affinity, "storage": map[string]any{"size": "5Gi", "storageClass": "expandable", "resizeInUseVolumes": true}}, "status": map[string]any{"currentPrimary": podName, "targetPrimary": podName, "readyInstances": 1}}
			pod := map[string]any{"metadata": map[string]any{"name": podName, "namespace": ns, "uid": "pod-original", "resourceVersion": "1"}, "spec": map[string]any{"nodeName": "worker", "affinity": affinity, "containers": []any{map[string]any{"name": "postgres"}}, "volumes": []any{map[string]any{"name": "pgdata", "persistentVolumeClaim": map[string]any{"claimName": podName}}}}, "status": map[string]any{"phase": "Running", "podIP": "192.0.2.10", "conditions": []any{map[string]any{"type": "Ready", "status": "True"}}, "containerStatuses": []any{map[string]any{"name": "postgres", "ready": true, "restartCount": 2, "state": map[string]any{"running": map[string]any{"startedAt": "2026-01-01T00:00:00Z"}}}}}}
			pvcSize, clusterPatches, pvcPatches := "5Gi", 0, 0
			if scenario == "partial-retry" || scenario == "observed-floor" {
				pvcSize = "10Gi"
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				write := func(v any) { _ = json.NewEncoder(w).Encode(v) }
				switch {
				case r.URL.Path == "/apis/postgresql.cnpg.io/v1/namespaces/"+ns+"/clusters/"+clusterName:
					if r.Method != http.MethodGet && r.Method != http.MethodPatch {
						t.Errorf("forbidden cluster mutation: %s", r.Method)
						http.Error(w, "forbidden", 500)
						return
					}
					if r.Method == http.MethodPatch {
						clusterPatches++
						testkit.Check(t, r.Header.Get("Content-Type") == "application/json-patch+json", "not a guarded JSON patch")
						var patch []map[string]any
						testkit.CheckNoErr(t, json.NewDecoder(r.Body).Decode(&patch))
						testkit.Checkf(t, !(len(patch) != 4 || patch[0]["path"] != "/metadata/uid" || patch[1]["path"] != "/metadata/resourceVersion" || patch[2]["path"] != "/spec/storage/size" || patch[3]["path"] != "/spec/storage/size" || patch[3]["op"] != "replace"), "unexpected patch: %+v", patch)
						if scenario == "cluster-conflict" {
							http.Error(w, "conflict", 409)
							return
						}
						cluster["spec"].(map[string]any)["storage"].(map[string]any)["size"] = "10Gi"
						if scenario == "pod-replaced" {
							pod["metadata"].(map[string]any)["uid"] = "replacement"
						}
						if scenario == "affinity-changed" {
							cluster["spec"].(map[string]any)["affinity"] = map[string]any{"unexpected": "drift"}
						}
					}
					write(cluster)
				case r.URL.Path == "/api/v1/namespaces/"+ns+"/persistentvolumeclaims":
					write(map[string]any{"items": []any{map[string]any{"metadata": map[string]any{"name": podName}}}})
				case r.URL.Path == "/api/v1/namespaces/"+ns+"/persistentvolumeclaims/"+podName:
					if r.Method != http.MethodGet && r.Method != http.MethodPatch {
						t.Errorf("forbidden PVC mutation: %s", r.Method)
						http.Error(w, "forbidden", 500)
						return
					}
					if r.Method == http.MethodPatch {
						pvcPatches++
						pvcSize = "10Gi"
					}
					write(map[string]any{"metadata": map[string]any{"name": podName}, "spec": map[string]any{"storageClassName": "expandable", "resources": map[string]any{"requests": map[string]string{"storage": pvcSize}}}, "status": map[string]any{"capacity": map[string]string{"storage": pvcSize}}})
				case r.Method == http.MethodGet && r.URL.Path == "/apis/storage.k8s.io/v1/storageclasses/expandable":
					write(map[string]any{"allowVolumeExpansion": true})
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+ns+"/pods/"+podName:
					write(pod)
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+ns+"/pods":
					write(map[string]any{"items": []any{pod}})
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes/worker":
					write(map[string]any{"metadata": map[string]any{"name": "worker", "labels": map[string]string{"fugue.io/shared-pool": "internal"}}})
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes/worker/proxy/stats/summary":
					if scenario == "late-replacement" {
						pod["metadata"].(map[string]any)["uid"] = "replacement"
					}
					write(map[string]any{"pods": []any{map[string]any{"podRef": map[string]any{"name": podName, "namespace": ns}, "volume": []any{map[string]any{"pvcRef": map[string]any{"name": podName, "namespace": ns}, "capacityBytes": int64(10 << 30)}}}}})
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					http.Error(w, "unexpected", 500)
				}
			}))
			defer server.Close()
			client := &kubeClient{client: server.Client(), baseURL: server.URL, namespace: ns}
			svc := &Service{Store: state, Config: config.ControllerConfig{KubectlApply: true, ManagedAppRolloutTimeout: time.Second}, Logger: log.New(io.Discard, "", 0), newKubeClient: func(string) (*kubeClient, error) { return client, nil }, postgresPrimarySQLConnect: func(context.Context, string) (postgreswitness.Connection, error) {
				if scenario == "sql-unavailable" {
					return nil, fmt.Errorf("connection refused")
				}
				started := "2026-01-01 00:00:00+00"
				if scenario == "postmaster-restarted" && clusterPatches > 0 {
					started = "2026-01-02 00:00:00+00"
				}
				return &fakeManagedPostgresPrimarySQLConnection{row: storageSQLRow{started: started}}, nil
			}}
			if scenario == "observed-floor" {
				effective := model.CloneAppPostgresSpec(op.DesiredSpec.Postgres)
				effective.StorageSize = testkit.Must(maximumRecoveryStorageSize(effective.StorageSize, pvcSize))(t)
				err = svc.localizeManagedDatabase(context.Background(), op, app, effective)
			} else {
				err = svc.executeManagedDatabaseLocalizeOperation(context.Background(), op, app)
			}
			if scenario == "pending" || scenario == "stale-attempt" {
				if !errors.Is(err, errOperationNoLongerActive) {
					t.Fatalf("expected rejected ownership, got %v", err)
				}
				if pvcPatches != 0 || clusterPatches != 0 {
					t.Fatal("unowned attempt mutated storage")
				}
				return
			}
			success := scenario == "growth" || scenario == "partial-retry" || scenario == "observed-floor"
			testkit.Requiref(t, (err == nil) == success, "success=%t err=%v", success, err)
			testkit.Require(t, !(scenario == "sql-unavailable" && (pvcPatches != 0 || clusterPatches != 0)), "mutation before healthy baseline")
			if (scenario == "partial-retry" || scenario == "observed-floor") && pvcPatches != 0 {
				t.Fatal("already enlarged PVC was patched again")
			}
			testkit.Require(t, !(scenario != "affinity-changed" && !reflect.DeepEqual(cluster["spec"].(map[string]any)["affinity"], affinity)), "affinity changed")
			if success {
				completed, err := state.GetOperation(op.ID)
				testkit.Requiref(t, !(err != nil || completed.Status != model.OperationStatusCompleted), "completion=%+v err=%v", completed, err)
				updated, getErr := state.GetApp(app.ID)
				testkit.Require(t, getErr == nil, getErr)
				actual := store.OwnedManagedPostgresSpec(updated)
				testkit.Requiref(t, !(actual == nil || actual.StorageSize != "10Gi" || actual.PrimaryNodeName != "worker"), "lost size/pin: %+v", actual)
			}
			if scenario == "pod-replaced" || scenario == "postmaster-restarted" {
				persisted, baselineErr := svc.storageGrowthBaseline(op, app, ns, postgresStorageWitness{PodUID: "new", ClusterUID: "new"})
				testkit.Require(t, baselineErr == nil, baselineErr)
				testkit.Require(t, persisted.PodUID == "pod-original", "retry replaced original continuity evidence")
				testkit.Requiref(t, strings.Contains(err.Error(), "continuity"), "missing continuity error: %v", err)
			}
		})
	}
}

var _ pgx.Row = storageSQLRow{}

func TestStorageGrowthSQLWitnessWithLocalPostgres(t *testing.T) {
	address := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if address == "" {
		address = testpostgres.Database(t, "")
	}
	parsed, err := url.Parse(address)
	testkit.Require(t, !(err != nil || parsed.Hostname() != "127.0.0.1" || !strings.Contains(parsed.Path, "fugue_test")), "requires disposable loopback fugue_test database")
	// The client connects over loopback even when a port mapper exposes a
	// disposable container. Pin the server address on a separate connection.
	ctx := t.Context()
	baseline := testkit.Must(pgx.Connect(ctx, address))(t)
	defer baseline.Close(ctx)
	var primaryIP string
	testkit.NoErr(t, baseline.QueryRow(ctx, "SELECT host(inet_server_addr())").Scan(&primaryIP))
	testkit.Require(t, primaryIP != "", "disposable primary requires a TCP address")
	readOnly := false
	svc := &Service{postgresPrimarySQLConnect: func(ctx context.Context, _ string) (postgreswitness.Connection, error) {
		conn, err := pgx.Connect(ctx, address)
		if err != nil {
			return nil, err
		}
		if readOnly {
			if _, err = conn.Exec(ctx, "SET default_transaction_read_only=on"); err != nil {
				conn.Close(ctx)
				return nil, err
			}
		}
		return conn, nil
	}}
	first, err := svc.storageGrowthSQLWitness(ctx, "ignored", primaryIP, model.AppPostgresSpec{})
	testkit.Requiref(t, !(err != nil || first == ""), "SQL witness %q: %v", first, err)
	second, err := svc.storageGrowthSQLWitness(ctx, "ignored", primaryIP, model.AppPostgresSpec{})
	testkit.Requiref(t, !(err != nil || second != first), "unstable postmaster witness %q %q: %v", first, second, err)
	if _, err := svc.storageGrowthSQLWitness(ctx, "ignored", "192.0.2.17", model.AppPostgresSpec{}); err == nil || !strings.Contains(err.Error(), "instead of target primary") {
		t.Fatalf("mismatched primary was not rejected by the server address check: %v", err)
	}
	readOnly = true
	if _, err = svc.storageGrowthSQLWitness(ctx, "ignored", primaryIP, model.AppPostgresSpec{}); err == nil || !strings.Contains(err.Error(), "transaction_read_only") {
		t.Fatalf("read-only primary accepted: %v", err)
	}
}
