package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestManagedAppExpectedObjectNamesOmitsVolSyncByDefault(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:latest",
			Replicas:  1,
			RuntimeID: "runtime_demo",
			Workspace: &model.AppWorkspaceSpec{
				MountPath: "/workspace",
			},
		},
	}

	names := managedAppExpectedObjectNamesByKind(app)
	if len(names[runtime.VolSyncReplicationDestinationKind]) != 0 {
		t.Fatalf("expected replication destination to be opt-in, got %+v", names[runtime.VolSyncReplicationDestinationKind])
	}
	if len(names[runtime.VolSyncReplicationSourceKind]) != 0 {
		t.Fatalf("expected replication source to be opt-in, got %+v", names[runtime.VolSyncReplicationSourceKind])
	}
}

func TestManagedAppExpectedObjectNamesIncludesVolSyncWhenReplicationEnabled(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:latest",
			Replicas:  1,
			RuntimeID: "runtime_demo",
			Workspace: &model.AppWorkspaceSpec{
				MountPath: "/workspace",
			},
			VolumeReplication: &model.AppVolumeReplicationSpec{
				Mode: model.AppVolumeReplicationModeScheduled,
			},
		},
	}

	names := managedAppExpectedObjectNamesByKind(app)
	if _, ok := names[runtime.VolSyncReplicationDestinationKind][runtime.WorkspaceReplicationDestinationName(app)]; !ok {
		t.Fatalf("expected replication destination name, got %+v", names[runtime.VolSyncReplicationDestinationKind])
	}
	if _, ok := names[runtime.VolSyncReplicationSourceKind][runtime.WorkspaceReplicationSourceName(app)]; !ok {
		t.Fatalf("expected replication source name, got %+v", names[runtime.VolSyncReplicationSourceKind])
	}
}

func TestEnsureManagedPostgresDataSafetyRejectsImplicitInitDBForExistingService(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Status: model.AppStatus{
			Phase:           "deployed",
			CurrentReplicas: 1,
		},
		BackingServices: []model.BackingService{
			{
				ID:         "svc_pg",
				OwnerAppID: "app_demo",
				Type:       model.BackingServiceTypePostgres,
				Status:     model.BackingServiceStatusActive,
				Spec: model.BackingServiceSpec{
					Postgres: &model.AppPostgresSpec{
						ServiceName: "demo-postgres",
						Database:    "app",
						User:        "app",
					},
				},
				CreatedAt: time.Date(2026, time.May, 14, 10, 0, 0, 0, time.UTC),
			},
		},
	}
	desiredObjects := []map[string]any{
		{
			"apiVersion": runtime.CloudNativePGAPIVersion,
			"kind":       runtime.CloudNativePGClusterKind,
			"metadata": map[string]any{
				"name": "demo-postgres",
				"labels": map[string]any{
					runtime.FugueLabelBackingServiceType: model.BackingServiceTypePostgres,
					runtime.FugueLabelBackingServiceID:   "svc_pg",
				},
			},
		},
	}
	client := &kubeClient{
		baseURL: "https://kubernetes.example",
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodGet && req.URL.Path == "/apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres" {
				return notFoundJSONResponse(), nil
			}
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.Path)
			return nil, nil
		})},
	}
	svc := &Service{now: func() time.Time {
		return time.Date(2026, time.May, 15, 10, 0, 0, 0, time.UTC)
	}}

	err := svc.ensureManagedPostgresDataSafety(context.Background(), client, "tenant-demo", runtime.ManagedAppObject{}, app, desiredObjects)
	testkit.Require(t, err != nil, "expected implicit initdb to be rejected")
	testkit.Requiref(t, strings.Contains(err.Error(), "refusing to initialize managed postgres cluster"), "expected managed postgres safety error, got %v", err)
}

func TestStabilizeManagedPostgresStorageSpecsPreservesNonExpandablePVCSize(t *testing.T) {
	t.Parallel()

	const namespace = "tenant-demo"
	const clusterName = "demo-postgres"
	const pvcName = "demo-postgres-1"

	kubeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("unexpected request method %s for %s", r.Method, r.URL.String())
		}
		switch r.URL.Path {
		case "/api/v1/namespaces/" + namespace + "/persistentvolumeclaims":
			if got := r.URL.Query().Get("labelSelector"); got != "cnpg.io/cluster="+clusterName+",cnpg.io/pvcRole=PG_DATA" {
				t.Fatalf("unexpected pvc label selector %q", got)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name": pvcName,
						},
					},
				},
			})
		case "/api/v1/namespaces/" + namespace + "/persistentvolumeclaims/" + pvcName:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name": pvcName,
				},
				"spec": map[string]any{
					"storageClassName": "local-path",
					"resources": map[string]any{
						"requests": map[string]string{
							"storage": "1Gi",
						},
					},
				},
				"status": map[string]any{
					"capacity": map[string]string{
						"storage": "1Gi",
					},
				},
			})
		case "/apis/storage.k8s.io/v1/storageclasses/local-path":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name": "local-path",
				},
				"allowVolumeExpansion": false,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer kubeServer.Close()

	client := &kubeClient{
		client:      kubeServer.Client(),
		baseURL:     kubeServer.URL,
		bearerToken: "test",
		namespace:   namespace,
	}
	objects := []map[string]any{
		{
			"apiVersion": runtime.CloudNativePGAPIVersion,
			"kind":       runtime.CloudNativePGClusterKind,
			"metadata": map[string]any{
				"name":      clusterName,
				"namespace": namespace,
			},
			"spec": map[string]any{
				"instances": 1,
				"storage": map[string]any{
					"size": "5Gi",
				},
			},
		},
	}

	svc := &Service{}
	stabilized, err := svc.stabilizeManagedPostgresStorageSpecs(context.Background(), client, namespace, objects)
	mustNoErr(t, err)
	testkit.Require(t, stabilized, "expected managed postgres storage spec to be stabilized")

	spec := objects[0]["spec"].(map[string]any)
	storage := spec["storage"].(map[string]any)
	if got := storage["size"]; got != "1Gi" {
		t.Fatalf("expected desired storage size to preserve live PVC capacity, got %#v", got)
	}
}

func TestStabilizeManagedPostgresStorageSpecsDoesNotShrinkRecordedClusterSpec(t *testing.T) {
	t.Parallel()

	const namespace = "tenant-demo"
	const clusterName = "demo-postgres"
	const pvcName = "demo-postgres-1"

	kubeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("unexpected request method %s for %s", r.Method, r.URL.String())
		}
		switch r.URL.Path {
		case "/apis/postgresql.cnpg.io/v1/namespaces/" + namespace + "/clusters/" + clusterName:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name":      clusterName,
					"namespace": namespace,
				},
				"spec": map[string]any{
					"storage": map[string]string{
						"size": "5Gi",
					},
				},
			})
		case "/api/v1/namespaces/" + namespace + "/persistentvolumeclaims":
			if got := r.URL.Query().Get("labelSelector"); got != "cnpg.io/cluster="+clusterName+",cnpg.io/pvcRole=PG_DATA" {
				t.Fatalf("unexpected pvc label selector %q", got)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name": pvcName,
						},
					},
				},
			})
		case "/api/v1/namespaces/" + namespace + "/persistentvolumeclaims/" + pvcName:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name": pvcName,
				},
				"spec": map[string]any{
					"storageClassName": "local-path",
					"resources": map[string]any{
						"requests": map[string]string{
							"storage": "1Gi",
						},
					},
				},
				"status": map[string]any{
					"capacity": map[string]string{
						"storage": "1Gi",
					},
				},
			})
		case "/apis/storage.k8s.io/v1/storageclasses/local-path":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name": "local-path",
				},
				"allowVolumeExpansion": false,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer kubeServer.Close()

	client := &kubeClient{
		client:      kubeServer.Client(),
		baseURL:     kubeServer.URL,
		bearerToken: "test",
		namespace:   namespace,
	}
	objects := []map[string]any{
		{
			"apiVersion": runtime.CloudNativePGAPIVersion,
			"kind":       runtime.CloudNativePGClusterKind,
			"metadata": map[string]any{
				"name":      clusterName,
				"namespace": namespace,
			},
			"spec": map[string]any{
				"instances": 1,
				"storage": map[string]any{
					"size": "5Gi",
				},
			},
		},
	}

	svc := &Service{}
	stabilized, err := svc.stabilizeManagedPostgresStorageSpecs(context.Background(), client, namespace, objects)
	mustNoErr(t, err)
	testkit.Require(t, !stabilized, "expected recorded cluster storage spec to remain unchanged")

	spec := objects[0]["spec"].(map[string]any)
	storage := spec["storage"].(map[string]any)
	if got := storage["size"]; got != "5Gi" {
		t.Fatalf("expected desired storage size to avoid CNPG shrink, got %#v", got)
	}
}

func TestPrepareManagedPostgresInPlaceStorageExpansionForDesiredObjectsPatchesPVC(t *testing.T) {
	t.Parallel()

	const namespace = "tenant-demo"
	const clusterName = "demo-postgres"
	const pvcName = "demo-postgres-1"

	var patchedStorage string
	kubeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/apis/storage.k8s.io/v1/storageclasses/fugue-postgres-rwo":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata":             map[string]any{"name": "fugue-postgres-rwo"},
				"allowVolumeExpansion": true,
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+namespace+"/persistentvolumeclaims":
			if got := r.URL.Query().Get("labelSelector"); got != "cnpg.io/cluster="+clusterName+",cnpg.io/pvcRole=PG_DATA" {
				t.Fatalf("unexpected pvc label selector %q", got)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{{
					"metadata": map[string]any{"name": pvcName},
				}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+namespace+"/persistentvolumeclaims/"+pvcName:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"name": pvcName},
				"spec": map[string]any{
					"storageClassName": "fugue-postgres-rwo",
					"resources": map[string]any{
						"requests": map[string]any{"storage": "10Gi"},
					},
				},
				"status": map[string]any{
					"capacity": map[string]any{"storage": "10Gi"},
				},
			})
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/namespaces/"+namespace+"/persistentvolumeclaims/"+pvcName:
			var body struct {
				Spec struct {
					Resources struct {
						Requests map[string]string `json:"requests"`
					} `json:"resources"`
				} `json:"spec"`
			}
			mustNoErr(t, json.NewDecoder(r.Body).Decode(&body))
			patchedStorage = body.Spec.Resources.Requests["storage"]
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"name": pvcName},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer kubeServer.Close()

	client := &kubeClient{
		client:      kubeServer.Client(),
		baseURL:     kubeServer.URL,
		bearerToken: "test",
		namespace:   namespace,
	}
	objects := []map[string]any{
		{
			"apiVersion": runtime.CloudNativePGAPIVersion,
			"kind":       runtime.CloudNativePGClusterKind,
			"metadata": map[string]any{
				"name":      clusterName,
				"namespace": namespace,
			},
			"spec": map[string]any{
				"storage": map[string]any{
					"size":         "20Gi",
					"storageClass": "fugue-postgres-rwo",
				},
			},
		},
	}

	svc := &Service{Logger: log.New(io.Discard, "", 0)}
	mustNoErr(t, svc.prepareManagedPostgresInPlaceStorageExpansionForDesiredObjects(context.Background(), client, namespace, objects))
	testkit.Requiref(t, patchedStorage == "20Gi", "expected pvc storage patch to 20Gi, got %q", patchedStorage)
}

func TestManagedPostgresMissingClusterShouldBlockOnlyWhenServiceHasRuntimeHistory(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.May, 15, 10, 0, 0, 0, time.UTC)
	app := model.App{ID: "app_demo"}
	service := model.BackingService{
		ID:         "svc_pg",
		OwnerAppID: "app_demo",
		Type:       model.BackingServiceTypePostgres,
		Status:     model.BackingServiceStatusActive,
		Spec: model.BackingServiceSpec{
			Postgres: &model.AppPostgresSpec{Database: "app", User: "app"},
		},
		CreatedAt: now.Add(-time.Hour),
	}

	testkit.Require(t, !managedPostgresMissingClusterShouldBlock(app, service, runtime.ManagedBackingServiceStatus{}, now), "expected old undeployed service without runtime evidence to remain eligible for first initdb")

	app.Status.Phase = "deployed"
	testkit.Require(t, managedPostgresMissingClusterShouldBlock(app, service, runtime.ManagedBackingServiceStatus{}, now), "expected deployed app with old postgres service to block missing cluster initdb")

	freshService := service
	freshService.CreatedAt = now.Add(-time.Minute)
	testkit.Require(t, !managedPostgresMissingClusterShouldBlock(app, freshService, runtime.ManagedBackingServiceStatus{}, now), "expected fresh service inside init grace period not to block")

	testkit.Require(t, managedPostgresMissingClusterShouldBlock(model.App{ID: "app_demo"}, freshService, runtime.ManagedBackingServiceStatus{CurrentRuntimeReadyAt: now.Format(time.RFC3339)}, now), "expected managed status runtime evidence to block even inside grace period")

	foreignService := service
	foreignService.OwnerAppID = "app_other"
	testkit.Require(t, !managedPostgresMissingClusterShouldBlock(app, foreignService, runtime.ManagedBackingServiceStatus{}, now), "expected non-owned service not to block this app")
}

func TestManagedPostgresStatefulClusterDetector(t *testing.T) {
	t.Parallel()

	cluster := kubeCloudNativePGCluster{}
	cluster.Metadata.Labels = map[string]string{
		runtime.FugueLabelBackingServiceID: "svc_pg",
	}
	testkit.Require(t, managedPostgresClusterLooksStateful(cluster), "expected backing-service labeled CNPG cluster to look stateful")
}

func TestPruneManagedAppStaleObjectsDoesNotInspectOrDeletePVCs(t *testing.T) {
	t.Parallel()

	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo"}
	namespace := runtime.NamespaceForTenant(app.TenantID)
	listedPVCs := false
	var deleted []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		header := make(http.Header)
		header.Set("Content-Type", "application/json")
		switch {
		case req.Method == http.MethodGet && strings.Contains(req.URL.Path, "/persistentvolumeclaims"):
			listedPVCs = true
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"items":[{"metadata":{"name":"app-demo-workspace-old"}}]}`)),
				Header:     header,
			}, nil
		case req.Method == http.MethodGet:
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"items":[]}`)),
				Header:     header,
			}, nil
		case req.Method == http.MethodDelete:
			deleted = append(deleted, req.URL.Path)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     header,
			}, nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "fugue-system",
	}
	svc := &Service{}
	desiredObjects := []map[string]any{
		{
			"kind": "PersistentVolumeClaim",
			"metadata": map[string]any{
				"name": "app-demo-workspace-current",
			},
		},
	}

	mustNoErr(t, svc.pruneManagedAppStaleObjects(context.Background(), client, namespace, app, desiredObjects))
	testkit.Require(t, !listedPVCs, "ordinary stale-object pruning must not inventory PVCs for deletion")
	testkit.Requiref(t, len(deleted) == 0, "expected stale PVC to be retained, got delete requests %#v", deleted)
}

func TestBuildManagedAppStatusKeepsCurrentReleaseDuringRollout(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v2",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}

	currentStartedAt := time.Date(2026, time.March, 26, 9, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	currentReadyAt := time.Date(2026, time.March, 26, 9, 2, 0, 0, time.UTC).Format(time.RFC3339Nano)
	nextReleaseKey := runtime.ManagedAppReleaseKey(app, runtime.SchedulingConstraints{})
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Generation: 2,
		},
		Spec: runtime.ManagedAppSpec{
			Scheduling: runtime.SchedulingConstraints{},
		},
		Status: runtime.ManagedAppStatus{
			CurrentReleaseKey:       "release_previous",
			CurrentReleaseStartedAt: currentStartedAt,
			CurrentReleaseReadyAt:   currentReadyAt,
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 2
	deployment.Status.Replicas = 1
	deployment.Status.UpdatedReplicas = 1

	status := buildManagedAppStatus(managed, app, deployment, true, nil, nil)

	testkit.Requiref(t, status.CurrentReleaseKey == "release_previous", "expected current release key to stay on previous release, got %q", status.CurrentReleaseKey)
	testkit.Requiref(t, status.CurrentReleaseStartedAt == currentStartedAt, "expected current release started at to stay %q, got %q", currentStartedAt, status.CurrentReleaseStartedAt)
	testkit.Requiref(t, status.CurrentReleaseReadyAt == currentReadyAt, "expected current release ready at to stay %q, got %q", currentReadyAt, status.CurrentReleaseReadyAt)
	testkit.Requiref(t, status.PendingReleaseKey == nextReleaseKey, "expected pending release key %q, got %q", nextReleaseKey, status.PendingReleaseKey)
	testkit.Require(t, status.PendingReleaseStartedAt != "", "expected pending release started at to be set")
}

func TestManagedAppStatusEquivalentIgnoresRefreshTimestamp(t *testing.T) {
	t.Parallel()

	left := runtime.ManagedAppStatus{
		Phase:             runtime.ManagedAppPhaseReady,
		ReadyReplicas:     1,
		DesiredReplicas:   1,
		LastAppliedTime:   "2026-07-28T10:00:00Z",
		CurrentReleaseKey: "release-a",
	}
	right := left
	right.LastAppliedTime = "2026-07-28T10:05:00Z"
	testkit.Require(t, managedAppStatusEquivalent(left, right), "expected status refresh timestamp to be ignored")
	right.Phase = runtime.ManagedAppPhaseError
	testkit.Require(t, !managedAppStatusEquivalent(left, right), "expected observed phase change to require a status patch")
}

func TestBuildManagedAppStatusPromotesPendingReleaseWhenReady(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v2",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}

	pendingStartedAt := time.Date(2026, time.March, 26, 10, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	nextReleaseKey := runtime.ManagedAppReleaseKey(app, runtime.SchedulingConstraints{})
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Generation: 2,
		},
		Spec: runtime.ManagedAppSpec{
			Scheduling: runtime.SchedulingConstraints{},
		},
		Status: runtime.ManagedAppStatus{
			CurrentReleaseKey:       "release_previous",
			CurrentReleaseStartedAt: time.Date(2026, time.March, 26, 9, 0, 0, 0, time.UTC).Format(time.RFC3339Nano),
			CurrentReleaseReadyAt:   time.Date(2026, time.March, 26, 9, 2, 0, 0, time.UTC).Format(time.RFC3339Nano),
			PendingReleaseKey:       nextReleaseKey,
			PendingReleaseStartedAt: pendingStartedAt,
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 2
	deployment.Status.Replicas = 1
	deployment.Status.UpdatedReplicas = 1
	deployment.Status.ReadyReplicas = 1
	deployment.Status.AvailableReplicas = 1
	status := buildManagedAppStatus(managed, app, deployment, true, nil, nil)

	testkit.Requiref(t, status.CurrentReleaseKey == nextReleaseKey, "expected current release key %q, got %q", nextReleaseKey, status.CurrentReleaseKey)
	testkit.Requiref(t, status.CurrentReleaseStartedAt == pendingStartedAt, "expected promoted release started at %q, got %q", pendingStartedAt, status.CurrentReleaseStartedAt)
	testkit.Require(t, status.CurrentReleaseReadyAt != "", "expected promoted release ready at to be set")
	testkit.Requiref(t, !(status.PendingReleaseKey != "" || status.PendingReleaseStartedAt != ""), "expected pending release to be cleared, got key=%q started_at=%q", status.PendingReleaseKey, status.PendingReleaseStartedAt)
}

func TestBuildManagedAppStatusWaitsForOldReplicasToTerminate(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v2",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}

	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Generation: 3,
		},
		Spec: runtime.ManagedAppSpec{
			Scheduling: runtime.SchedulingConstraints{},
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 3
	deployment.Status.ObservedGeneration = 3
	deployment.Status.Replicas = 2
	deployment.Status.UpdatedReplicas = 1
	deployment.Status.ReadyReplicas = 1
	deployment.Status.AvailableReplicas = 1

	status := buildManagedAppStatus(managed, app, deployment, true, nil, nil)

	testkit.Requiref(t, status.Phase == runtime.ManagedAppPhaseProgressing, "expected phase progressing while old replicas exist, got %q", status.Phase)
	testkit.Requiref(t, strings.Contains(status.Message, "old replicas to terminate"), "expected old replica wait message, got %q", status.Message)
}

func TestBuildManagedAppStatusMarksCrashLoopingPodsAsError(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v2",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}

	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Generation: 2,
		},
		Spec: runtime.ManagedAppSpec{
			Scheduling: runtime.SchedulingConstraints{},
		},
		Status: runtime.ManagedAppStatus{
			PendingReleaseKey: "superseded-release",
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 2
	deployment.Status.Replicas = 0
	deployment.Status.UpdatedReplicas = 1

	pods := []kubePod{
		{
			Metadata: struct {
				Name              string            `json:"name"`
				CreationTimestamp time.Time         `json:"creationTimestamp"`
				DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
				Labels            map[string]string `json:"labels,omitempty"`
				Annotations       map[string]string `json:"annotations,omitempty"`
			}{
				Name:              "demo-abc123",
				CreationTimestamp: time.Date(2026, time.March, 26, 10, 0, 0, 0, time.UTC),
			},
			Spec: kubePodSpec{
				NodeName: "gcp1",
			},
			Status: struct {
				Phase                 string                `json:"phase"`
				Reason                string                `json:"reason,omitempty"`
				Message               string                `json:"message,omitempty"`
				Conditions            []kubePodCondition    `json:"conditions,omitempty"`
				InitContainerStatuses []kubeContainerStatus `json:"initContainerStatuses,omitempty"`
				ContainerStatuses     []kubeContainerStatus `json:"containerStatuses,omitempty"`
			}{
				Phase: "Running",
				ContainerStatuses: []kubeContainerStatus{
					{
						Name: "demo",
						State: kubeRuntimeState{
							Waiting: &kubeStateDetail{
								Reason:  "CrashLoopBackOff",
								Message: "back-off restarting failed container",
							},
						},
						LastState: kubeRuntimeState{
							Terminated: &kubeStateDetail{
								Reason:   "OOMKilled",
								ExitCode: 137,
							},
						},
					},
				},
			},
		},
	}

	status := buildManagedAppStatus(managed, app, deployment, true, pods, nil)

	testkit.Requiref(t, status.Phase == runtime.ManagedAppPhaseError, "expected phase error, got %q", status.Phase)
	testkit.Requiref(t, strings.Contains(status.Message, "OOMKilled"), "expected OOMKilled in message, got %q", status.Message)
	testkit.Requiref(t, strings.Contains(status.Message, "demo-abc123"), "expected pod name in message, got %q", status.Message)
}

func TestBuildManagedAppStatusIgnoresRecoveredContainerLastFailure(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v2",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}

	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Generation: 2,
		},
		Spec: runtime.ManagedAppSpec{
			Scheduling: runtime.SchedulingConstraints{},
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 2
	deployment.Status.Replicas = 1
	deployment.Status.UpdatedReplicas = 1
	deployment.Status.ReadyReplicas = 1
	deployment.Status.AvailableReplicas = 1

	pods := []kubePod{
		{
			Metadata: struct {
				Name              string            `json:"name"`
				CreationTimestamp time.Time         `json:"creationTimestamp"`
				DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
				Labels            map[string]string `json:"labels,omitempty"`
				Annotations       map[string]string `json:"annotations,omitempty"`
			}{
				Name:              "demo-abc123",
				CreationTimestamp: time.Date(2026, time.March, 26, 10, 0, 0, 0, time.UTC),
			},
			Spec: kubePodSpec{
				NodeName: "gcp1",
			},
			Status: struct {
				Phase                 string                `json:"phase"`
				Reason                string                `json:"reason,omitempty"`
				Message               string                `json:"message,omitempty"`
				Conditions            []kubePodCondition    `json:"conditions,omitempty"`
				InitContainerStatuses []kubeContainerStatus `json:"initContainerStatuses,omitempty"`
				ContainerStatuses     []kubeContainerStatus `json:"containerStatuses,omitempty"`
			}{
				Phase: "Running",
				ContainerStatuses: []kubeContainerStatus{
					{
						Name:  "demo",
						Ready: true,
						LastState: kubeRuntimeState{
							Terminated: &kubeStateDetail{
								Reason:   "Error",
								ExitCode: 3,
							},
						},
					},
				},
			},
		},
	}

	status := buildManagedAppStatus(managed, app, deployment, true, pods, nil)

	testkit.Requiref(t, status.Phase == runtime.ManagedAppPhaseReady, "expected phase ready, got %q: %s", status.Phase, status.Message)
	testkit.Requiref(t, !strings.Contains(status.Message, "exit_code=3"), "expected recovered last failure to be ignored, got %q", status.Message)
}

func TestBuildManagedAppStatusPrefersPodFailureOverDeploymentCondition(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v2",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}

	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Generation: 2,
		},
		Spec: runtime.ManagedAppSpec{
			Scheduling: runtime.SchedulingConstraints{},
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 2
	deployment.Status.Replicas = 1
	deployment.Status.UpdatedReplicas = 1
	deployment.Status.Conditions = []runtime.ManagedAppCondition{
		{
			Type:    "Progressing",
			Status:  "False",
			Reason:  "ProgressDeadlineExceeded",
			Message: "ReplicaSet \"demo-abc123\" has timed out progressing.",
		},
	}

	pods := []kubePod{
		{
			Metadata: struct {
				Name              string            `json:"name"`
				CreationTimestamp time.Time         `json:"creationTimestamp"`
				DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
				Labels            map[string]string `json:"labels,omitempty"`
				Annotations       map[string]string `json:"annotations,omitempty"`
			}{
				Name:              "demo-abc123",
				CreationTimestamp: time.Date(2026, time.March, 26, 10, 0, 0, 0, time.UTC),
			},
			Spec: kubePodSpec{
				NodeName: "gcp1",
			},
			Status: struct {
				Phase                 string                `json:"phase"`
				Reason                string                `json:"reason,omitempty"`
				Message               string                `json:"message,omitempty"`
				Conditions            []kubePodCondition    `json:"conditions,omitempty"`
				InitContainerStatuses []kubeContainerStatus `json:"initContainerStatuses,omitempty"`
				ContainerStatuses     []kubeContainerStatus `json:"containerStatuses,omitempty"`
			}{
				Phase: "Running",
				ContainerStatuses: []kubeContainerStatus{
					{
						Name: "demo",
						State: kubeRuntimeState{
							Waiting: &kubeStateDetail{
								Reason:  "CrashLoopBackOff",
								Message: "back-off restarting failed container",
							},
						},
						LastState: kubeRuntimeState{
							Terminated: &kubeStateDetail{
								Reason:   "Error",
								ExitCode: 1,
							},
						},
					},
				},
			},
		},
	}

	status := buildManagedAppStatus(managed, app, deployment, true, pods, nil)

	testkit.Requiref(t, status.Phase == runtime.ManagedAppPhaseError, "expected phase error, got %q", status.Phase)
	testkit.Requiref(t, strings.Contains(status.Message, "demo-abc123"), "expected pod failure in message, got %q", status.Message)
	testkit.Requiref(t, !strings.Contains(status.Message, "ProgressDeadlineExceeded"), "expected pod failure to override deployment condition, got %q", status.Message)
}

func TestBuildManagedAppStatusIgnoresSIGTERMAndTerminatingPods(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v2",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}

	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Generation: 2,
		},
		Spec: runtime.ManagedAppSpec{
			Scheduling: runtime.SchedulingConstraints{},
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 2
	deployment.Status.Replicas = 2
	deployment.Status.UpdatedReplicas = 1
	deployment.Status.ReadyReplicas = 1
	deployment.Status.AvailableReplicas = 1

	pods := []kubePod{
		{
			Metadata: struct {
				Name              string            `json:"name"`
				CreationTimestamp time.Time         `json:"creationTimestamp"`
				DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
				Labels            map[string]string `json:"labels,omitempty"`
				Annotations       map[string]string `json:"annotations,omitempty"`
			}{
				Name:              "demo-old",
				CreationTimestamp: time.Date(2026, time.March, 26, 9, 0, 0, 0, time.UTC),
				DeletionTimestamp: time.Date(2026, time.March, 26, 9, 10, 0, 0, time.UTC).Format(time.RFC3339Nano),
			},
			Status: struct {
				Phase                 string                `json:"phase"`
				Reason                string                `json:"reason,omitempty"`
				Message               string                `json:"message,omitempty"`
				Conditions            []kubePodCondition    `json:"conditions,omitempty"`
				InitContainerStatuses []kubeContainerStatus `json:"initContainerStatuses,omitempty"`
				ContainerStatuses     []kubeContainerStatus `json:"containerStatuses,omitempty"`
			}{
				Phase: "Failed",
				ContainerStatuses: []kubeContainerStatus{
					{
						Name: "demo",
						State: kubeRuntimeState{
							Terminated: &kubeStateDetail{
								Reason:   "Error",
								ExitCode: 143,
							},
						},
					},
				},
			},
		},
		{
			Metadata: struct {
				Name              string            `json:"name"`
				CreationTimestamp time.Time         `json:"creationTimestamp"`
				DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
				Labels            map[string]string `json:"labels,omitempty"`
				Annotations       map[string]string `json:"annotations,omitempty"`
			}{
				Name:              "demo-new",
				CreationTimestamp: time.Date(2026, time.March, 26, 9, 11, 0, 0, time.UTC),
			},
			Status: struct {
				Phase                 string                `json:"phase"`
				Reason                string                `json:"reason,omitempty"`
				Message               string                `json:"message,omitempty"`
				Conditions            []kubePodCondition    `json:"conditions,omitempty"`
				InitContainerStatuses []kubeContainerStatus `json:"initContainerStatuses,omitempty"`
				ContainerStatuses     []kubeContainerStatus `json:"containerStatuses,omitempty"`
			}{
				Phase: "Running",
				ContainerStatuses: []kubeContainerStatus{
					{
						Name: "demo",
						LastState: kubeRuntimeState{
							Terminated: &kubeStateDetail{
								Reason:   "Error",
								ExitCode: 143,
							},
						},
					},
				},
			},
		},
	}

	status := buildManagedAppStatus(managed, app, deployment, true, pods, nil)

	testkit.Requiref(t, status.Phase == runtime.ManagedAppPhaseProgressing, "expected phase progressing, got %q message=%q", status.Phase, status.Message)
	testkit.Requiref(t, !strings.Contains(status.Message, "exit_code=143"), "expected SIGTERM to stay out of rollout message, got %q", status.Message)
}

func TestBuildManagedAppStatusIgnoresPodFailuresFromPreviousRelease(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v2",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}

	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Generation: 2,
		},
		Spec: runtime.ManagedAppSpec{
			Scheduling: runtime.SchedulingConstraints{},
		},
		Status: runtime.ManagedAppStatus{
			CurrentReleaseKey:       "release_previous",
			CurrentReleaseStartedAt: time.Date(2026, time.March, 26, 9, 0, 0, 0, time.UTC).Format(time.RFC3339Nano),
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 2
	deployment.Status.Replicas = 1
	deployment.Status.UpdatedReplicas = 1

	pods := []kubePod{
		{
			Metadata: struct {
				Name              string            `json:"name"`
				CreationTimestamp time.Time         `json:"creationTimestamp"`
				DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
				Labels            map[string]string `json:"labels,omitempty"`
				Annotations       map[string]string `json:"annotations,omitempty"`
			}{
				Name:              "demo-old",
				CreationTimestamp: time.Date(2026, time.March, 26, 9, 1, 0, 0, time.UTC),
			},
			Status: struct {
				Phase                 string                `json:"phase"`
				Reason                string                `json:"reason,omitempty"`
				Message               string                `json:"message,omitempty"`
				Conditions            []kubePodCondition    `json:"conditions,omitempty"`
				InitContainerStatuses []kubeContainerStatus `json:"initContainerStatuses,omitempty"`
				ContainerStatuses     []kubeContainerStatus `json:"containerStatuses,omitempty"`
			}{
				Phase: "Running",
				ContainerStatuses: []kubeContainerStatus{
					{
						Name: "demo",
						State: kubeRuntimeState{
							Waiting: &kubeStateDetail{
								Reason: "CrashLoopBackOff",
							},
						},
					},
				},
			},
		},
	}

	status := buildManagedAppStatus(managed, app, deployment, true, pods, nil)

	testkit.Requiref(t, status.Phase == runtime.ManagedAppPhaseProgressing, "expected phase progressing, got %q", status.Phase)
	testkit.Requiref(t, status.PendingReleaseKey == runtime.ManagedAppReleaseKey(app, runtime.SchedulingConstraints{}), "expected pending release key to be set for the new rollout, got %q", status.PendingReleaseKey)
}

func TestBuildManagedAppStatusIgnoresFailureFromSupersededPendingRelease(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v3",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}
	newReleaseKey := runtime.ManagedAppReleaseKey(app, runtime.SchedulingConstraints{})
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{Generation: 3},
		Spec:     runtime.ManagedAppSpec{Scheduling: runtime.SchedulingConstraints{}},
		Status: runtime.ManagedAppStatus{
			Phase:                   runtime.ManagedAppPhaseError,
			Message:                 "old release image pull failed",
			ObservedGeneration:      2,
			PendingReleaseKey:       "release_failed_v2",
			PendingReleaseStartedAt: time.Date(2026, time.March, 26, 9, 0, 0, 0, time.UTC).Format(time.RFC3339Nano),
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 3
	deployment.Status.ObservedGeneration = 3
	deployment.Status.Replicas = 1
	deployment.Status.UpdatedReplicas = 1

	oldPod := kubePod{}
	oldPod.Metadata.Name = "demo-old-failed"
	oldPod.Metadata.CreationTimestamp = time.Date(2026, time.March, 26, 9, 1, 0, 0, time.UTC)
	oldPod.Status.Phase = "Running"
	oldPod.Status.ContainerStatuses = []kubeContainerStatus{{
		Name: "demo",
		State: kubeRuntimeState{Waiting: &kubeStateDetail{
			Reason:  "ImagePullBackOff",
			Message: "old release manifest missing",
		}},
	}}

	status := buildManagedAppStatus(managed, app, deployment, true, []kubePod{oldPod}, nil)
	testkit.Requiref(t, status.Phase == runtime.ManagedAppPhaseProgressing, "expected superseding release to start as progressing, got phase=%q message=%q", status.Phase, status.Message)
	testkit.Requiref(t, !(strings.Contains(status.Message, "demo-old-failed") || strings.Contains(status.Message, "old release")), "expected superseded pending-release failure to be ignored, got %q", status.Message)
	testkit.Requiref(t, status.PendingReleaseKey == newReleaseKey, "expected new pending release key %q, got %q", newReleaseKey, status.PendingReleaseKey)
	testkit.Requiref(t, !(status.PendingReleaseStartedAt == "" || status.PendingReleaseStartedAt == managed.Status.PendingReleaseStartedAt), "expected a fresh pending release cutoff, got %q", status.PendingReleaseStartedAt)
}

func TestBuildManagedAppStatusOnlyConsidersPodFailuresAfterPendingReleaseStart(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v2",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}

	releaseKey := runtime.ManagedAppReleaseKey(app, runtime.SchedulingConstraints{})
	pendingStartedAt := time.Date(2026, time.March, 26, 10, 0, 0, 0, time.UTC)
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Generation: 2,
		},
		Spec: runtime.ManagedAppSpec{
			Scheduling: runtime.SchedulingConstraints{},
		},
		Status: runtime.ManagedAppStatus{
			PendingReleaseKey:       releaseKey,
			PendingReleaseStartedAt: pendingStartedAt.Format(time.RFC3339Nano),
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 2
	deployment.Status.Replicas = 1
	deployment.Status.UpdatedReplicas = 1

	pods := []kubePod{
		{
			Metadata: struct {
				Name              string            `json:"name"`
				CreationTimestamp time.Time         `json:"creationTimestamp"`
				DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
				Labels            map[string]string `json:"labels,omitempty"`
				Annotations       map[string]string `json:"annotations,omitempty"`
			}{
				Name:              "demo-old",
				CreationTimestamp: pendingStartedAt.Add(-time.Minute),
			},
			Status: struct {
				Phase                 string                `json:"phase"`
				Reason                string                `json:"reason,omitempty"`
				Message               string                `json:"message,omitempty"`
				Conditions            []kubePodCondition    `json:"conditions,omitempty"`
				InitContainerStatuses []kubeContainerStatus `json:"initContainerStatuses,omitempty"`
				ContainerStatuses     []kubeContainerStatus `json:"containerStatuses,omitempty"`
			}{
				Phase: "Running",
				ContainerStatuses: []kubeContainerStatus{
					{
						Name: "demo",
						State: kubeRuntimeState{
							Waiting: &kubeStateDetail{
								Reason: "CrashLoopBackOff",
							},
						},
					},
				},
			},
		},
		{
			Metadata: struct {
				Name              string            `json:"name"`
				CreationTimestamp time.Time         `json:"creationTimestamp"`
				DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
				Labels            map[string]string `json:"labels,omitempty"`
				Annotations       map[string]string `json:"annotations,omitempty"`
			}{
				Name:              "demo-new",
				CreationTimestamp: pendingStartedAt.Add(time.Minute),
			},
			Status: struct {
				Phase                 string                `json:"phase"`
				Reason                string                `json:"reason,omitempty"`
				Message               string                `json:"message,omitempty"`
				Conditions            []kubePodCondition    `json:"conditions,omitempty"`
				InitContainerStatuses []kubeContainerStatus `json:"initContainerStatuses,omitempty"`
				ContainerStatuses     []kubeContainerStatus `json:"containerStatuses,omitempty"`
			}{
				Phase: "Running",
				ContainerStatuses: []kubeContainerStatus{
					{
						Name: "demo",
						State: kubeRuntimeState{
							Waiting: &kubeStateDetail{
								Reason: "CrashLoopBackOff",
							},
						},
					},
				},
			},
		},
	}

	status := buildManagedAppStatus(managed, app, deployment, true, pods, nil)

	testkit.Requiref(t, status.Phase == runtime.ManagedAppPhaseError, "expected phase error, got %q", status.Phase)
	testkit.Requiref(t, strings.Contains(status.Message, "demo-new"), "expected only the new pod failure to be reported, got %q", status.Message)
	testkit.Requiref(t, !strings.Contains(status.Message, "demo-old"), "expected old pod failure to be ignored, got %q", status.Message)
}

func TestBuildManagedAppStatusIgnoresLegacyPodFailuresBeforeLastAppliedTime(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v2",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}

	lastAppliedAt := time.Date(2026, time.March, 26, 10, 0, 0, 0, time.UTC)
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Generation: 2,
		},
		Spec: runtime.ManagedAppSpec{
			Scheduling: runtime.SchedulingConstraints{},
		},
		Status: runtime.ManagedAppStatus{
			LastAppliedTime: lastAppliedAt.Format(time.RFC3339Nano),
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 2
	deployment.Status.Replicas = 1
	deployment.Status.UpdatedReplicas = 1

	pods := []kubePod{
		{
			Metadata: struct {
				Name              string            `json:"name"`
				CreationTimestamp time.Time         `json:"creationTimestamp"`
				DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
				Labels            map[string]string `json:"labels,omitempty"`
				Annotations       map[string]string `json:"annotations,omitempty"`
			}{
				Name:              "demo-old-failed",
				CreationTimestamp: lastAppliedAt.Add(-time.Minute),
			},
			Status: struct {
				Phase                 string                `json:"phase"`
				Reason                string                `json:"reason,omitempty"`
				Message               string                `json:"message,omitempty"`
				Conditions            []kubePodCondition    `json:"conditions,omitempty"`
				InitContainerStatuses []kubeContainerStatus `json:"initContainerStatuses,omitempty"`
				ContainerStatuses     []kubeContainerStatus `json:"containerStatuses,omitempty"`
			}{
				Phase: "Running",
				ContainerStatuses: []kubeContainerStatus{
					{
						Name: "demo",
						State: kubeRuntimeState{
							Waiting: &kubeStateDetail{
								Reason: "CrashLoopBackOff",
							},
						},
					},
				},
			},
		},
	}

	status := buildManagedAppStatus(managed, app, deployment, true, pods, nil)

	testkit.Requiref(t, status.Phase == runtime.ManagedAppPhaseProgressing, "expected phase progressing for legacy status, got %q message=%q", status.Phase, status.Message)
	testkit.Requiref(t, !strings.Contains(status.Message, "demo-old-failed"), "expected old failed pod to be ignored for legacy status, got %q", status.Message)
	testkit.Requiref(t, status.PendingReleaseKey == runtime.ManagedAppReleaseKey(app, runtime.SchedulingConstraints{}), "expected pending release key to be set, got %q", status.PendingReleaseKey)
}

func TestBuildManagedAppStatusRefreshesPendingCutoffForSameReleaseRetry(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v2",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}

	releaseKey := runtime.ManagedAppReleaseKey(app, runtime.SchedulingConstraints{})
	oldPendingStartedAt := time.Date(2026, time.March, 26, 10, 0, 0, 0, time.UTC)
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Generation: 3,
		},
		Spec: runtime.ManagedAppSpec{
			Scheduling: runtime.SchedulingConstraints{},
		},
		Status: runtime.ManagedAppStatus{
			ObservedGeneration:      2,
			PendingReleaseKey:       releaseKey,
			PendingReleaseStartedAt: oldPendingStartedAt.Format(time.RFC3339Nano),
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 3
	deployment.Status.ObservedGeneration = 3
	deployment.Status.Replicas = 1
	deployment.Status.UpdatedReplicas = 1

	pods := []kubePod{
		{
			Metadata: struct {
				Name              string            `json:"name"`
				CreationTimestamp time.Time         `json:"creationTimestamp"`
				DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
				Labels            map[string]string `json:"labels,omitempty"`
				Annotations       map[string]string `json:"annotations,omitempty"`
			}{
				Name:              "demo-old-failed",
				CreationTimestamp: oldPendingStartedAt.Add(time.Minute),
			},
			Status: struct {
				Phase                 string                `json:"phase"`
				Reason                string                `json:"reason,omitempty"`
				Message               string                `json:"message,omitempty"`
				Conditions            []kubePodCondition    `json:"conditions,omitempty"`
				InitContainerStatuses []kubeContainerStatus `json:"initContainerStatuses,omitempty"`
				ContainerStatuses     []kubeContainerStatus `json:"containerStatuses,omitempty"`
			}{
				Phase: "Running",
				ContainerStatuses: []kubeContainerStatus{
					{
						Name: "demo",
						State: kubeRuntimeState{
							Waiting: &kubeStateDetail{
								Reason: "CrashLoopBackOff",
							},
						},
					},
				},
			},
		},
	}

	status := buildManagedAppStatus(managed, app, deployment, true, pods, nil)

	testkit.Requiref(t, status.Phase == runtime.ManagedAppPhaseProgressing, "expected phase progressing for a fresh retry, got %q message=%q", status.Phase, status.Message)
	testkit.Requiref(t, !strings.Contains(status.Message, "demo-old-failed"), "expected old failed pod to be ignored for the fresh retry, got %q", status.Message)
	testkit.Requiref(t, status.PendingReleaseKey == releaseKey, "expected pending release key %q, got %q", releaseKey, status.PendingReleaseKey)
	testkit.Requiref(t, !(status.PendingReleaseStartedAt == "" || status.PendingReleaseStartedAt == oldPendingStartedAt.Format(time.RFC3339Nano)), "expected pending release start to refresh, got %q", status.PendingReleaseStartedAt)
}

func TestBuildManagedAppStatusKeepsContainerCreatingPodsAsProgressing(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v2",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}

	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Generation: 2,
		},
		Spec: runtime.ManagedAppSpec{
			Scheduling: runtime.SchedulingConstraints{},
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 2
	deployment.Status.Replicas = 1
	deployment.Status.UpdatedReplicas = 1

	pods := []kubePod{
		{
			Status: struct {
				Phase                 string                `json:"phase"`
				Reason                string                `json:"reason,omitempty"`
				Message               string                `json:"message,omitempty"`
				Conditions            []kubePodCondition    `json:"conditions,omitempty"`
				InitContainerStatuses []kubeContainerStatus `json:"initContainerStatuses,omitempty"`
				ContainerStatuses     []kubeContainerStatus `json:"containerStatuses,omitempty"`
			}{
				Phase: "Pending",
				ContainerStatuses: []kubeContainerStatus{
					{
						Name: "demo",
						State: kubeRuntimeState{
							Waiting: &kubeStateDetail{
								Reason: "ContainerCreating",
							},
						},
					},
				},
			},
		},
	}

	status := buildManagedAppStatus(managed, app, deployment, true, pods, nil)

	testkit.Requiref(t, status.Phase == runtime.ManagedAppPhaseProgressing, "expected phase progressing, got %q", status.Phase)
	testkit.Requiref(t, strings.Contains(status.Message, "ready replicas 0/1"), "expected rollout progress message, got %q", status.Message)
}

func TestBuildManagedAppStatusKeepsUnschedulablePodsProgressing(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v2",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}

	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Generation: 2,
		},
		Spec: runtime.ManagedAppSpec{
			Scheduling: runtime.SchedulingConstraints{},
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 2
	deployment.Status.Replicas = 1
	deployment.Status.UpdatedReplicas = 1

	pods := []kubePod{
		{
			Metadata: struct {
				Name              string            `json:"name"`
				CreationTimestamp time.Time         `json:"creationTimestamp"`
				DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
				Labels            map[string]string `json:"labels,omitempty"`
				Annotations       map[string]string `json:"annotations,omitempty"`
			}{
				Name:              "demo-abc123",
				CreationTimestamp: time.Date(2026, time.March, 26, 10, 0, 0, 0, time.UTC),
			},
			Status: struct {
				Phase                 string                `json:"phase"`
				Reason                string                `json:"reason,omitempty"`
				Message               string                `json:"message,omitempty"`
				Conditions            []kubePodCondition    `json:"conditions,omitempty"`
				InitContainerStatuses []kubeContainerStatus `json:"initContainerStatuses,omitempty"`
				ContainerStatuses     []kubeContainerStatus `json:"containerStatuses,omitempty"`
			}{
				Phase: "Pending",
				Conditions: []kubePodCondition{
					{
						Type:    "PodScheduled",
						Status:  "False",
						Reason:  "Unschedulable",
						Message: "0/4 nodes are available: 1 node(s) had volume node affinity conflict, 1 node(s) had untolerated taint {node.kubernetes.io/disk-pressure: }. preemption: 0/4 nodes are available: 4 Preemption is not helpful for scheduling.",
					},
				},
			},
		},
	}

	status := buildManagedAppStatus(managed, app, deployment, true, pods, nil)

	testkit.Requiref(t, status.Phase == runtime.ManagedAppPhaseProgressing, "expected phase progressing, got %q message=%q", status.Phase, status.Message)
	testkit.Requiref(t, !(!strings.Contains(status.Message, "Unschedulable") || !strings.Contains(status.Message, "volume node affinity conflict")), "expected scheduling block to stay visible in progressing status message, got %q", status.Message)
}

func TestBuildManagedBackingServiceStatusTracksCurrentRuntime(t *testing.T) {
	startedAt := time.Date(2026, time.March, 26, 11, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	readyAt := time.Date(2026, time.March, 26, 11, 1, 0, 0, time.UTC).Format(time.RFC3339Nano)
	previous := runtime.ManagedAppStatus{
		BackingServices: []runtime.ManagedBackingServiceStatus{
			{
				ServiceID:               "service_demo",
				RuntimeKey:              "runtime_same",
				CurrentRuntimeStartedAt: startedAt,
				CurrentRuntimeReadyAt:   readyAt,
			},
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 1
	deployment.Status.ObservedGeneration = 1
	deployment.Status.UpdatedReplicas = 1
	deployment.Status.ReadyReplicas = 1
	deployment.Status.AvailableReplicas = 1

	status := buildManagedBackingServiceStatus(previous, runtime.ManagedBackingServiceDeployment{
		ServiceID:    "service_demo",
		ResourceName: "demo-postgres",
		RuntimeKey:   "runtime_same",
	}, deployment, true)

	testkit.Requiref(t, status.CurrentRuntimeStartedAt == startedAt, "expected service runtime started at %q, got %q", startedAt, status.CurrentRuntimeStartedAt)
	testkit.Requiref(t, status.CurrentRuntimeReadyAt == readyAt, "expected service runtime ready at %q, got %q", readyAt, status.CurrentRuntimeReadyAt)
}

func TestBuildManagedBackingServiceClusterStatusTracksHibernationLifecycle(t *testing.T) {
	t.Parallel()

	startedAt := time.Date(2026, time.July, 15, 12, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	previous := runtime.ManagedAppStatus{BackingServices: []runtime.ManagedBackingServiceStatus{{
		ServiceID:               "service_demo",
		RuntimeKey:              "runtime_same",
		CurrentRuntimeStartedAt: startedAt,
		CurrentRuntimeReadyAt:   time.Date(2026, time.July, 15, 12, 1, 0, 0, time.UTC).Format(time.RFC3339Nano),
	}}}
	deployment := runtime.ManagedBackingServiceDeployment{
		ServiceID:        "service_demo",
		ResourceName:     "demo-postgres",
		RuntimeKey:       "runtime_same",
		DesiredInstances: 1,
		Suspended:        true,
	}
	cluster := kubeCloudNativePGCluster{}
	cluster.Metadata.Annotations = map[string]string{runtime.CloudNativePGHibernationAnno: runtime.CloudNativePGHibernationOn}
	cluster.Spec.Instances = 1
	cluster.Status.ReadyInstances = 1
	cluster.Status.Conditions = []runtime.ManagedAppCondition{{
		Type:    runtime.CloudNativePGHibernationAnno,
		Status:  "True",
		Reason:  "Hibernated",
		Message: "Cluster has been hibernated",
	}}

	progressing := buildManagedBackingServiceClusterStatus(previous, deployment, cluster, true)
	testkit.Requiref(t, progressing.Phase == model.ManagedPostgresRuntimePhaseSuspending, "expected suspending while a ready instance remains, got %q", progressing.Phase)
	testkit.Requiref(t, progressing.CurrentRuntimeStartedAt == startedAt, "expected existing runtime start time to be preserved, got %q", progressing.CurrentRuntimeStartedAt)
	testkit.Requiref(t, progressing.CurrentRuntimeReadyAt == "", "expected ready time cleared until suspension fully completes, got %q", progressing.CurrentRuntimeReadyAt)

	cluster.Status.ReadyInstances = 0
	suspended := buildManagedBackingServiceClusterStatus(previous, deployment, cluster, true)
	testkit.Requiref(t, suspended.Phase == model.ManagedPostgresRuntimePhaseSuspended, "expected suspended phase, got %q", suspended.Phase)
	testkit.Requiref(t, !(suspended.ReadyInstances != 0 || suspended.DesiredInstances != 1), "unexpected suspended capacity status: ready=%d desired=%d", suspended.ReadyInstances, suspended.DesiredInstances)
	testkit.Require(t, suspended.CurrentRuntimeReadyAt != "", "expected completed suspension to record runtime readiness")
}

func TestManagedBackingServiceClusterHibernationReadinessRequiresAllEvidence(t *testing.T) {
	t.Parallel()

	suspendedDeployment := runtime.ManagedBackingServiceDeployment{DesiredInstances: 1, Suspended: true}
	cluster := kubeCloudNativePGCluster{}
	cluster.Metadata.Annotations = map[string]string{runtime.CloudNativePGHibernationAnno: runtime.CloudNativePGHibernationOn}
	cluster.Spec.Instances = 1
	cluster.Status.Conditions = []runtime.ManagedAppCondition{{
		Type:   runtime.CloudNativePGHibernationAnno,
		Status: "True",
		Reason: "Hibernated",
	}}
	testkit.Require(t, managedBackingServiceClusterDeploymentReady(suspendedDeployment, cluster, true), "expected annotation on, hibernation True, and zero ready instances to complete suspension")

	cluster.Status.ReadyInstances = 1
	testkit.Require(t, !managedBackingServiceClusterDeploymentReady(suspendedDeployment, cluster, true), "expected a remaining ready instance to keep suspension incomplete")
	cluster.Status.ReadyInstances = 0
	cluster.Status.Conditions[0].Status = "False"
	testkit.Require(t, !managedBackingServiceClusterDeploymentReady(suspendedDeployment, cluster, true), "expected hibernation False condition to keep suspension incomplete")
	cluster.Status.Conditions[0].Status = "True"
	cluster.Metadata.Annotations[runtime.CloudNativePGHibernationAnno] = runtime.CloudNativePGHibernationOff
	testkit.Require(t, !managedBackingServiceClusterDeploymentReady(suspendedDeployment, cluster, true), "expected annotation off to keep requested suspension incomplete")

	activeDeployment := runtime.ManagedBackingServiceDeployment{DesiredInstances: 1}
	cluster.Status.Conditions = nil
	cluster.Status.ReadyInstances = 1
	cluster.Status.CurrentPrimary = "demo-postgres-1"
	testkit.Require(t, managedBackingServiceClusterDeploymentReady(activeDeployment, cluster, true), "expected an active, non-hibernated primary to be ready")
	delete(cluster.Metadata.Annotations, runtime.CloudNativePGHibernationAnno)
	testkit.Require(t, managedBackingServiceClusterDeploymentReady(activeDeployment, cluster, true), "expected CNPG's supported absent annotation form to remain non-hibernated")
	cluster.Metadata.Annotations[runtime.CloudNativePGHibernationAnno] = runtime.CloudNativePGHibernationOn
	cluster.Status.Conditions = []runtime.ManagedAppCondition{{Type: runtime.CloudNativePGHibernationAnno, Status: "True"}}
	testkit.Require(t, !managedBackingServiceClusterDeploymentReady(activeDeployment, cluster, true), "expected a hibernated cluster to keep resume incomplete")
}

func TestManagedBackingServiceClusterRuntimeStatusReportsInvalidHibernation(t *testing.T) {
	t.Parallel()

	deployment := runtime.ManagedBackingServiceDeployment{ResourceName: "demo-postgres", DesiredInstances: 1, Suspended: true}
	cluster := kubeCloudNativePGCluster{}
	cluster.Metadata.Annotations = map[string]string{runtime.CloudNativePGHibernationAnno: "invalid"}
	cluster.Status.Conditions = []runtime.ManagedAppCondition{{
		Type:    runtime.CloudNativePGHibernationAnno,
		Status:  "False",
		Reason:  "WrongAnnotationValue",
		Message: "invalid annotation value",
	}}

	phase, message := managedBackingServiceClusterRuntimeStatus(deployment, cluster, true)
	testkit.Requiref(t, phase == model.ManagedPostgresRuntimePhaseError, "expected invalid annotation to report error, got %q", phase)
	testkit.Requiref(t, !(!strings.Contains(message, "WrongAnnotationValue") || !strings.Contains(message, "invalid annotation value")), "expected condition reason and message, got %q", message)
}

func TestDeleteManagedAppResourcesDeletesExpectedNamesWhenLabelsAreMissing(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID:        "app_demo",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "sample-api-web-api",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/sample-api:v1",
			Ports:     []int{8000},
			Replicas:  1,
			RuntimeID: "runtime_demo",
			Postgres: &model.AppPostgresSpec{
				Database:    "uniapi",
				User:        "uniapi",
				Password:    "secret",
				ServiceName: "sample-api-web-api-db-postgres",
			},
		},
	}

	var deleted []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodGet:
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"items":[]}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodDelete:
			deleted = append(deleted, req.Method+" "+req.URL.Path)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "fugue-system",
	}

	svc := &Service{}
	mustNoErr(t, svc.deleteManagedAppResources(context.Background(), client, runtime.NamespaceForTenant(app.TenantID), app))

	want := []string{
		"DELETE /api/v1/namespaces/fg-tenant-demo/services/app-demo",
		"DELETE /api/v1/namespaces/fg-tenant-demo/services/sample-api-web-api-db-postgres",
		"DELETE /api/v1/namespaces/fg-tenant-demo/secrets/" + runtime.ManagedPostgresCredentialSecretName("", app.ID, *app.Spec.Postgres),
		"DELETE /apis/apps/v1/namespaces/fg-tenant-demo/deployments/app-demo",
		"DELETE /apis/postgresql.cnpg.io/v1/namespaces/fg-tenant-demo/clusters/sample-api-web-api-db-postgres",
	}
	sort.Strings(deleted)
	sort.Strings(want)
	testkit.Requiref(t, len(deleted) == len(want), "expected delete requests %v, got %v", want, deleted)
	for i := range want {
		if deleted[i] != want[i] {
			t.Fatalf("expected delete request %q, got %q", want[i], deleted[i])
		}
	}
}

func TestBackfillManagedAppSourceUsesStoreSourceForLegacyManagedApps(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID: "app_demo",
	}
	stored := model.App{
		Source: &model.AppSource{
			Type:             model.AppSourceTypeDockerImage,
			ImageRef:         "mongo:7.0",
			ComposeService:   "mongodb",
			ComposeDependsOn: []string{"api"},
		},
	}

	backfillManagedAppSource(&app, stored)

	testkit.Require(t, app.Source != nil, "expected store source to backfill legacy managed app")
	testkit.Requiref(t, app.Source.ComposeService == "mongodb", "expected compose service mongodb, got %q", app.Source.ComposeService)

	stored.Source.ComposeDependsOn[0] = "changed"
	if got := app.Source.ComposeDependsOn[0]; got != "api" {
		t.Fatalf("expected copied compose dependencies to stay unchanged, got %q", got)
	}
}

func TestSelectManagedAppDesiredAppPrefersManagedSnapshotWhenStoredBaselineNeedsRecovery(t *testing.T) {
	t.Parallel()

	managedSnapshot := model.App{
		Spec: model.AppSpec{
			Image: "registry.pull.example/fugue-apps/argus-runtime:upload-abcdef123456",
		},
	}
	stored := model.App{
		Spec: model.AppSpec{},
		Source: &model.AppSource{
			Type:             model.AppSourceTypeUpload,
			UploadID:         "upload_demo",
			ResolvedImageRef: "registry.push.example/fugue-apps/argus-runtime:upload-abcdef123456",
		},
	}

	got, usedStoredBaseline := selectManagedAppDesiredApp(managedSnapshot, stored, false)
	testkit.Require(t, !usedStoredBaseline, "expected managed snapshot to win when stored app image is missing")
	testkit.Requiref(t, got.Spec.Image == managedSnapshot.Spec.Image, "expected managed snapshot image %q, got %q", managedSnapshot.Spec.Image, got.Spec.Image)
	if got.Source == nil || got.Source.ResolvedImageRef != stored.Source.ResolvedImageRef {
		t.Fatalf("expected store source to backfill managed snapshot, got %+v", got.Source)
	}
}

func TestSelectManagedAppDesiredAppRefreshesStoredBackingServicesDuringBaselineRecovery(t *testing.T) {
	t.Parallel()

	managedSnapshot := model.App{
		Spec: model.AppSpec{
			Image: "registry.pull.example/fugue-apps/demo:live",
		},
		BackingServices: []model.BackingService{
			{
				ID:   "service_demo",
				Name: "demo-postgres",
				Type: model.BackingServiceTypePostgres,
				Spec: model.BackingServiceSpec{
					Postgres: &model.AppPostgresSpec{
						RuntimeID:               "runtime_source",
						FailoverTargetRuntimeID: "runtime_target",
						Instances:               2,
						SynchronousReplicas:     1,
					},
				},
			},
		},
	}
	stored := model.App{
		Spec: model.AppSpec{},
		Source: &model.AppSource{
			Type:             model.AppSourceTypeUpload,
			UploadID:         "upload_demo",
			ResolvedImageRef: "registry.push.example/fugue-apps/demo:live",
		},
		BackingServices: []model.BackingService{
			{
				ID:   "service_demo",
				Name: "demo-postgres",
				Type: model.BackingServiceTypePostgres,
				Spec: model.BackingServiceSpec{
					Postgres: &model.AppPostgresSpec{
						RuntimeID:       "runtime_target",
						PrimaryNodeName: "node-target",
						Instances:       1,
					},
				},
			},
		},
		Bindings: []model.ServiceBinding{
			{
				ID:        "binding_demo",
				AppID:     "app_demo",
				ServiceID: "service_demo",
				Env: map[string]string{
					"DB_HOST": "demo-postgres-rw",
				},
			},
		},
	}

	got, usedStoredBaseline := selectManagedAppDesiredApp(managedSnapshot, stored, false)
	testkit.Require(t, !usedStoredBaseline, "expected managed snapshot runtime baseline to win when stored app image is missing")
	testkit.Requiref(t, got.Spec.Image == managedSnapshot.Spec.Image, "expected managed snapshot image %q, got %q", managedSnapshot.Spec.Image, got.Spec.Image)
	if len(got.BackingServices) != 1 || got.BackingServices[0].Spec.Postgres == nil {
		t.Fatalf("expected stored backing service to be copied, got %+v", got.BackingServices)
	}
	postgres := got.BackingServices[0].Spec.Postgres
	testkit.Requiref(t, !(postgres.RuntimeID != "runtime_target" || postgres.FailoverTargetRuntimeID != "" || postgres.Instances != 1 || postgres.PrimaryNodeName != "node-target"), "expected stored finalized postgres spec, got %+v", postgres)
	if len(got.Bindings) != 1 || got.Bindings[0].Env["DB_HOST"] != "demo-postgres-rw" {
		t.Fatalf("expected stored service bindings to be copied, got %+v", got.Bindings)
	}

	stored.BackingServices[0].Spec.Postgres.RuntimeID = "changed"
	stored.Bindings[0].Env["DB_HOST"] = "changed"
	if got.BackingServices[0].Spec.Postgres.RuntimeID != "runtime_target" {
		t.Fatalf("expected backing service copy to be isolated, got %+v", got.BackingServices[0].Spec.Postgres)
	}
	if got.Bindings[0].Env["DB_HOST"] != "demo-postgres-rw" {
		t.Fatalf("expected binding copy to be isolated, got %+v", got.Bindings[0].Env)
	}
}

func TestComparableManagedAppBackingServicesIgnoreObservedRuntimeStatus(t *testing.T) {
	t.Parallel()

	services := []model.BackingService{{
		ID: "service_demo",
		RuntimeStatus: &model.BackingServiceRuntimeStatus{
			Phase:            model.ManagedPostgresRuntimePhaseSuspended,
			Message:          "observed hibernation",
			ReadyInstances:   0,
			DesiredInstances: 1,
		},
	}}

	comparable := comparableManagedAppBackingServices(services)
	if len(comparable) != 1 {
		t.Fatalf("expected one comparable backing service, got %d", len(comparable))
	}
	if comparable[0].RuntimeStatus != nil {
		t.Fatalf("expected observed runtime status excluded from desired-state comparison, got %#v", comparable[0].RuntimeStatus)
	}
}

func TestSelectManagedAppDesiredAppKeepsManagedSnapshotBackingServicesDuringActiveOperation(t *testing.T) {
	t.Parallel()

	managedSnapshot := model.App{
		Spec: model.AppSpec{
			Image: "registry.pull.example/fugue-apps/demo:live",
		},
		BackingServices: []model.BackingService{
			{
				ID:   "service_demo",
				Name: "demo-postgres",
				Type: model.BackingServiceTypePostgres,
				Spec: model.BackingServiceSpec{
					Postgres: &model.AppPostgresSpec{
						RuntimeID:               "runtime_source",
						FailoverTargetRuntimeID: "runtime_target",
						Instances:               2,
						SynchronousReplicas:     1,
					},
				},
			},
		},
	}
	stored := model.App{
		Spec: model.AppSpec{},
		Source: &model.AppSource{
			Type:             model.AppSourceTypeUpload,
			UploadID:         "upload_demo",
			ResolvedImageRef: "registry.push.example/fugue-apps/demo:live",
		},
		BackingServices: []model.BackingService{
			{
				ID:   "service_demo",
				Name: "demo-postgres",
				Type: model.BackingServiceTypePostgres,
				Spec: model.BackingServiceSpec{
					Postgres: &model.AppPostgresSpec{
						RuntimeID:       "runtime_target",
						PrimaryNodeName: "node-target",
						Instances:       1,
					},
				},
			},
		},
	}

	got, usedStoredBaseline := selectManagedAppDesiredApp(managedSnapshot, stored, true)
	testkit.Require(t, !usedStoredBaseline, "expected active operation to keep managed snapshot")
	if len(got.BackingServices) != 1 || got.BackingServices[0].Spec.Postgres == nil {
		t.Fatalf("expected managed snapshot backing service, got %+v", got.BackingServices)
	}
	postgres := got.BackingServices[0].Spec.Postgres
	testkit.Requiref(t, !(postgres.RuntimeID != "runtime_source" || postgres.FailoverTargetRuntimeID != "runtime_target" || postgres.Instances != 2), "expected active operation postgres spec to be preserved, got %+v", postgres)
}

func TestSelectManagedAppDesiredAppUsesStoredBaselineWhenRecoveryIsNotNeeded(t *testing.T) {
	t.Parallel()

	managedSnapshot := model.App{
		Spec: model.AppSpec{
			Image: "registry.pull.example/fugue-apps/demo:old",
		},
	}
	stored := model.App{
		Spec: model.AppSpec{
			Image: "registry.pull.example/fugue-apps/demo:new",
		},
		Source: &model.AppSource{
			Type:             model.AppSourceTypeUpload,
			UploadID:         "upload_demo",
			ArchiveSHA256:    "archive_demo",
			ResolvedImageRef: "registry.push.example/fugue-apps/demo:new",
		},
	}

	got, usedStoredBaseline := selectManagedAppDesiredApp(managedSnapshot, stored, false)
	testkit.Require(t, usedStoredBaseline, "expected stored app baseline to win when it is complete")
	testkit.Requiref(t, got.Spec.Image == stored.Spec.Image, "expected stored image %q, got %q", stored.Spec.Image, got.Spec.Image)
}

func TestReconcileManagedAppObjectSkipsApplyWhileOperationIsActive(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Active Operation")
	project := mustCreateProject(t, stateStore, tenant.ID, "Project A", "")
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.pull.example/fugue-apps/demo:git-old",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:             model.AppSourceTypeUpload,
		UploadID:         "upload_demo",
		ArchiveSHA256:    "sha256-old",
		BuildStrategy:    model.AppBuildStrategyDockerfile,
		CommitSHA:        "sha256-old",
		ResolvedImageRef: "registry.push.example/fugue-apps/demo:git-old",
	})
	mustNoErr(t, err)
	desiredSpec := app.Spec
	desiredSpec.Image = "registry.pull.example/fugue-apps/demo:git-new"
	if _, err := stateStore.CreateOperation(model.Operation{
		TenantID:    app.TenantID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &desiredSpec,
	}); err != nil {
		t.Fatalf("create active deploy operation: %v", err)
	}

	managed, err := runtime.ManagedAppObjectFromMap(runtime.BuildManagedAppObject(app, runtime.SchedulingConstraints{}))
	mustNoErr(t, err)

	requests := 0
	client := &kubeClient{
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			requests++
			t.Fatalf("expected active operation reconcile to skip kubernetes writes, got %s %s", req.Method, req.URL.String())
			return nil, nil
		})},
		baseURL: "http://kube.test",
	}
	svc := &Service{
		Store: stateStore,
	}
	mustNoErr(t, svc.reconcileManagedAppObject(context.Background(), client, managed))
	testkit.Requiref(t, requests == 0, "expected no kubernetes requests while active operation owns apply, got %d", requests)
}

func TestReconcileManagedAppEventTargetsOnlyNotifiesApp(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Targeted Event Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "Project A", "")
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example/fugue-apps/demo:latest",
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/fugue-apps/demo:latest"})
	mustNoErr(t, err)
	op, err := stateStore.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		AppID:         app.ID,
		Type:          model.OperationTypeDeploy,
		DesiredSpec:   &app.Spec,
		DesiredSource: app.Source,
	})
	mustNoErr(t, err)

	var requests []string
	client := &kubeClient{
		baseURL: "http://kube.test",
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			requests = append(requests, req.Method+" "+req.URL.Path)
			testkit.Requiref(t, !(req.Method != http.MethodGet || req.URL.Path != managedAppAPIPath(runtime.NamespaceForTenant(tenant.ID), runtime.ManagedAppResourceName(model.App{ID: app.ID}))), "unexpected targeted reconcile request %s %s", req.Method, req.URL.Path)
			return notFoundJSONResponse(), nil
		})},
	}
	svc := &Service{
		Store: stateStore,
		newKubeClient: func(string) (*kubeClient, error) {
			return client, nil
		},
	}
	ctx := context.Background()
	key, found, err := svc.managedAppEventKey(ctx, op.ID)
	testkit.Requiref(t, !(err != nil || !found), "resolve targeted reconcile key: found=%v err=%v", found, err)
	mustNoErr(t, svc.reconcileManagedAppKey(ctx, key, false))
	testkit.Requiref(t, len(requests) == 1, "expected one targeted ManagedApp GET and no full LIST, got %v", requests)
}

func TestManagedAppBaselineUsesNormalizedBuildSource(t *testing.T) {
	t.Parallel()

	app := model.App{
		Spec: model.AppSpec{
			Image:    "registry.pull.example/fugue-apps/demo:git-current",
			Replicas: 1,
		},
		BuildSource: &model.AppSource{
			Type:             model.AppSourceTypeUpload,
			UploadID:         "upload_current",
			ArchiveSHA256:    "sha256-current",
			ResolvedImageRef: "registry.push.example/fugue-apps/demo:git-current",
		},
	}

	testkit.Require(t, !managedAppBaselineNeedsRecovery(app), "expected normalized build source to satisfy managed app baseline")
}

func TestManagedAppBaselineRecoveryPreservesVerifiedCPU(t *testing.T) {
	t.Parallel()
	for _, rollout := range []bool{false, true} {
		stored := model.App{Spec: model.AppSpec{Image: "registry.example/service:one", Resources: &model.ResourceSpec{CPUMilliCores: 75, MemoryMebibytes: 128}}}
		template := int64(100)
		stored.Spec.CPURequestTemplateMilliCores = &template
		snapshot := model.App{Spec: model.AppSpec{Image: stored.Spec.Image, Resources: &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 128}}}
		if rollout {
			snapshot.Spec.RolloutIntent = model.AppRolloutIntentOnlineResourceUpdate
		}
		chosen, _ := selectManagedAppDesiredApp(snapshot, stored, false)
		testkit.Require(t, !(chosen.Spec.Resources.CPUMilliCores != 75 || chosen.Spec.CPURequestTemplateMilliCores == nil || *chosen.Spec.CPURequestTemplateMilliCores != 100), "baseline recovery lost verified CPU request")
		chosen.Spec.Resources.CPUMilliCores = 50
		*chosen.Spec.CPURequestTemplateMilliCores = 90
		testkit.Require(t, !(stored.Spec.Resources.CPUMilliCores != 75 || template != 100 || snapshot.Spec.Resources.CPUMilliCores != 100), "baseline recovery aliased another snapshot")
		active, _ := selectManagedAppDesiredApp(snapshot, stored, true)
		testkit.Require(t, !(active.Spec.Resources.CPUMilliCores != 100 || active.Spec.CPURequestTemplateMilliCores != nil), "active operation snapshot was rewritten")
	}
}

func TestSelectManagedAppDesiredAppPreservesCurrentOnlineRolloutSnapshot(t *testing.T) {
	t.Parallel()

	stored := model.App{
		ID:        "app_demo",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "demo",
		Source: &model.AppSource{
			Type:     model.AppSourceTypeDockerImage,
			ImageRef: "ghcr.io/example/demo:latest",
		},
		Spec: model.AppSpec{
			Image:                         "registry.fugue.internal:5000/fugue-apps/demo@sha256:abc",
			Ports:                         []int{8080},
			Replicas:                      1,
			RuntimeID:                     "runtime_demo",
			TerminationGracePeriodSeconds: 2100,
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode: model.AppPersistentStorageModeSharedProjectRWX,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"},
				},
			},
		},
	}
	managedSnapshot := stored
	managedSnapshot.Spec.RolloutIntent = model.AppRolloutIntentOnlineLifecycleUpdate

	selected, useStored := selectManagedAppDesiredApp(managedSnapshot, stored, false)
	testkit.Require(t, !useStored, "expected current online rollout snapshot to keep driving reconcile")
	if got := selected.Spec.RolloutIntent; got != model.AppRolloutIntentOnlineLifecycleUpdate {
		t.Fatalf("expected rollout intent to be preserved, got %q", got)
	}

	changedStored := stored
	changedStored.Spec.Image = "registry.fugue.internal:5000/fugue-apps/demo@sha256:def"
	selected, useStored = selectManagedAppDesiredApp(managedSnapshot, changedStored, false)
	testkit.Require(t, useStored, "expected stored app to win after a real desired-state change")
	if got := selected.Spec.Image; got != changedStored.Spec.Image {
		t.Fatalf("expected changed stored image %q, got %q", changedStored.Spec.Image, got)
	}
}

func TestSelectManagedAppDesiredAppPreservesCurrentOnlineResourceRolloutSnapshot(t *testing.T) {
	t.Parallel()

	stored := model.App{
		ID:        "app_demo",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "demo",
		Source: &model.AppSource{
			Type:     model.AppSourceTypeDockerImage,
			ImageRef: "ghcr.io/example/demo:latest",
		},
		Spec: model.AppSpec{
			Image:     "registry.fugue.internal:5000/fugue-apps/demo@sha256:abc",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
			Resources: &model.ResourceSpec{
				CPUMilliCores:   670,
				MemoryMebibytes: 512,
			},
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode: model.AppPersistentStorageModeSharedProjectRWX,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"},
				},
			},
		},
	}
	managedSnapshot := stored
	managedSnapshot.Spec.RolloutIntent = model.AppRolloutIntentOnlineResourceUpdate

	selected, useStored := selectManagedAppDesiredApp(managedSnapshot, stored, false)
	testkit.Require(t, !useStored, "expected current online resource rollout snapshot to keep driving reconcile")
	if got := selected.Spec.RolloutIntent; got != model.AppRolloutIntentOnlineResourceUpdate {
		t.Fatalf("expected resource rollout intent to be preserved, got %q", got)
	}

	changedStored := stored
	changedStored.Spec.Image = "registry.fugue.internal:5000/fugue-apps/demo@sha256:def"
	selected, useStored = selectManagedAppDesiredApp(managedSnapshot, changedStored, false)
	testkit.Require(t, useStored, "expected stored app to win after a non-resource desired-state change")
	if got := selected.Spec.Image; got != changedStored.Spec.Image {
		t.Fatalf("expected changed stored image %q, got %q", changedStored.Spec.Image, got)
	}
}

func TestSelectManagedAppDesiredAppPreservesCurrentOnlineImageRolloutSnapshot(t *testing.T) {
	t.Parallel()

	stored := model.App{
		ID:        "app_demo",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "demo",
		Source: &model.AppSource{
			Type:             model.AppSourceTypeDockerImage,
			ImageRef:         "ghcr.io/example/demo:latest",
			ResolvedImageRef: "registry.push.example/demo:image-new",
		},
		Spec: model.AppSpec{
			Image:        "registry.fugue.internal:5000/fugue-apps/demo@sha256:new",
			Ports:        []int{8080},
			Replicas:     1,
			RuntimeID:    "runtime_demo",
			RestartToken: "restart_new",
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode: model.AppPersistentStorageModeSharedProjectRWX,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml", SeedContent: "providers: []\n"},
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/home/data"},
				},
			},
		},
	}
	managedSnapshot := stored
	managedSnapshot.Spec.RolloutIntent = model.AppRolloutIntentOnlineImageUpdate

	selected, useStored := selectManagedAppDesiredApp(managedSnapshot, stored, false)
	testkit.Require(t, !useStored, "expected current online image rollout snapshot to keep driving reconcile")
	if got := selected.Spec.RolloutIntent; got != model.AppRolloutIntentOnlineImageUpdate {
		t.Fatalf("expected image rollout intent to be preserved, got %q", got)
	}

	changedStored := stored
	changedStored.Spec.Image = "registry.fugue.internal:5000/fugue-apps/demo@sha256:other"
	selected, useStored = selectManagedAppDesiredApp(managedSnapshot, changedStored, false)
	testkit.Require(t, useStored, "expected stored app to win after a newer image")
	if got := selected.Spec.Image; got != changedStored.Spec.Image {
		t.Fatalf("expected changed stored image %q, got %q", changedStored.Spec.Image, got)
	}
}

func TestSelectManagedAppDesiredAppPreservesStatelessOnlineImageRolloutSnapshot(t *testing.T) {
	t.Parallel()

	stored := model.App{
		ID:        "app_demo",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "demo",
		Source: &model.AppSource{
			Type:             model.AppSourceTypeDockerImage,
			ImageRef:         "ghcr.io/example/demo:latest",
			ResolvedImageRef: "registry.push.example/demo:image-new",
		},
		Spec: model.AppSpec{
			Image:     "registry.fugue.internal:5000/fugue-apps/demo@sha256:new",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}
	managedSnapshot := stored
	managedSnapshot.Spec.RolloutIntent = model.AppRolloutIntentOnlineImageUpdate

	selected, useStored := selectManagedAppDesiredApp(managedSnapshot, stored, false)
	testkit.Require(t, !useStored, "expected stateless online image rollout snapshot to keep driving reconcile")
	if got := selected.Spec.RolloutIntent; got != model.AppRolloutIntentOnlineImageUpdate {
		t.Fatalf("expected image rollout intent to be preserved, got %q", got)
	}

	changedStored := stored
	changedStored.Spec.Image = "registry.fugue.internal:5000/fugue-apps/demo@sha256:other"
	selected, useStored = selectManagedAppDesiredApp(managedSnapshot, changedStored, false)
	testkit.Require(t, useStored, "expected stored app to win after a newer stateless image")
	if got := selected.Spec.Image; got != changedStored.Spec.Image {
		t.Fatalf("expected changed stored image %q, got %q", changedStored.Spec.Image, got)
	}
}

func TestRefreshStoredManagedAppDesiredBeforeApplyUsesLatestOnlineRolloutSnapshot(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Online Resource Rollout")
	project := mustCreateProject(t, stateStore, tenant.ID, "Project A", "")
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.fugue.internal:5000/fugue-apps/demo@sha256:abc",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: model.DefaultManagedRuntimeID,
		Resources: &model.ResourceSpec{
			CPUMilliCores:   680,
			MemoryMebibytes: 768,
		},
	}, model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         "ghcr.io/example/demo:latest",
		ResolvedImageRef: "registry.push.example/fugue-apps/demo@sha256:abc",
	})
	mustNoErr(t, err)

	staleManaged, err := runtime.ManagedAppObjectFromMap(runtime.BuildManagedAppObject(app, runtime.SchedulingConstraints{
		NodeSelector: map[string]string{
			runtime.SharedPoolLabelKey: runtime.SharedPoolLabelValue,
		},
	}))
	mustNoErr(t, err)
	latestApp := app
	latestApp.Spec.RolloutIntent = model.AppRolloutIntentOnlineResourceUpdate
	latestManaged, err := runtime.ManagedAppObjectFromMap(runtime.BuildManagedAppObject(latestApp, runtime.SchedulingConstraints{
		NodeSelector: map[string]string{
			runtime.SharedPoolLabelKey: runtime.SharedPoolLabelValue,
			kubeHostnameLabelKey:       "node-a",
		},
	}))
	mustNoErr(t, err)
	latestManagedJSON, err := json.Marshal(latestManaged)
	mustNoErr(t, err)

	namespace := runtime.NamespaceForTenant(app.TenantID)
	managedName := runtime.ManagedAppResourceName(app)
	gotLatestManaged := false
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodGet && req.URL.Path == managedAppAPIPath(namespace, managedName) {
			gotLatestManaged = true
			return okJSONResponse(string(latestManagedJSON)), nil
		}
		t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
		return nil, nil
	})

	svc := &Service{Store: stateStore}
	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   namespace,
	}
	refreshedApp, refreshedManaged, skipApply, err := svc.refreshStoredManagedAppDesiredBeforeApply(
		context.Background(),
		client,
		namespace,
		staleManaged,
		runtime.AppFromManagedApp(staleManaged),
	)
	mustNoErr(t, err)
	testkit.Require(t, !skipApply, "expected reconcile to continue after active operation completed")
	testkit.Require(t, gotLatestManaged, "expected latest managed app snapshot to be fetched")
	if got := refreshedApp.Spec.RolloutIntent; got != model.AppRolloutIntentOnlineResourceUpdate {
		t.Fatalf("expected online resource rollout intent to be preserved, got %q", got)
	}
	if got := refreshedManaged.Spec.RolloutIntent; got != model.AppRolloutIntentOnlineResourceUpdate {
		t.Fatalf("expected managed rollout intent to be refreshed, got %q", got)
	}
	if got := refreshedManaged.Spec.Scheduling.NodeSelector[kubeHostnameLabelKey]; got != "node-a" {
		t.Fatalf("expected latest hostname pin to be preserved, got %q", got)
	}
}

func TestSelectManagedAppDesiredAppPreservesCurrentOnlineRestartRolloutSnapshot(t *testing.T) {
	t.Parallel()

	stored := model.App{
		ID:        "app_demo",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "demo",
		Source: &model.AppSource{
			Type:     model.AppSourceTypeDockerImage,
			ImageRef: "ghcr.io/example/demo:latest",
		},
		Spec: model.AppSpec{
			Image:        "registry.fugue.internal:5000/fugue-apps/demo@sha256:abc",
			Ports:        []int{8080},
			Replicas:     1,
			RuntimeID:    "runtime_demo",
			RestartToken: "restart_new",
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode: model.AppPersistentStorageModeSharedProjectRWX,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml", SeedContent: "providers: []\n"},
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/home/data"},
				},
			},
		},
	}
	managedSnapshot := stored
	managedSnapshot.Spec.RolloutIntent = model.AppRolloutIntentOnlineRestart

	selected, useStored := selectManagedAppDesiredApp(managedSnapshot, stored, false)
	testkit.Require(t, !useStored, "expected current online restart rollout snapshot to keep driving reconcile")
	if got := selected.Spec.RolloutIntent; got != model.AppRolloutIntentOnlineRestart {
		t.Fatalf("expected restart rollout intent to be preserved, got %q", got)
	}

	changedStored := stored
	changedStored.Spec.RestartToken = "restart_other"
	selected, useStored = selectManagedAppDesiredApp(managedSnapshot, changedStored, false)
	testkit.Require(t, useStored, "expected stored app to win after a newer restart token")
	if got := selected.Spec.RestartToken; got != changedStored.Spec.RestartToken {
		t.Fatalf("expected changed stored restart token %q, got %q", changedStored.Spec.RestartToken, got)
	}
}

func TestStoredManagedAppDesiredWithRolloutIntentFailsClosedForWorkspaceRWOStorage(t *testing.T) {
	t.Parallel()

	managedSnapshot := model.App{
		ID:        "app_demo",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "demo",
		Spec: model.AppSpec{
			Image:        "registry.fugue.internal:5000/fugue-apps/demo@sha256:abc",
			Ports:        []int{8080},
			Replicas:     1,
			RuntimeID:    "runtime_demo",
			RestartToken: "restart_old",
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode:             model.AppPersistentStorageModeMovableRWO,
				StorageClassName: model.AppStorageClassFugueWorkspaceRWO,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml", SeedContent: "providers: []\n", Mode: 0o644},
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/home/data"},
				},
			},
		},
	}
	storedDesired := managedSnapshot
	persistent := *managedSnapshot.Spec.PersistentStorage
	persistent.Mounts = append([]model.AppPersistentStorageMount(nil), managedSnapshot.Spec.PersistentStorage.Mounts...)
	storedDesired.Spec.PersistentStorage = &persistent
	storedDesired.Spec.RestartToken = "restart_new"
	storedDesired.Spec.PersistentStorage.Mounts[0].SeedContent = "providers:\n- openai\n"

	got := storedManagedAppDesiredWithRolloutIntent(managedSnapshot, storedDesired)
	testkit.Requiref(t, got.Spec.RolloutIntent == "", "expected no online rollout intent for workspace RWO storage, got %q", got.Spec.RolloutIntent)
	objects := runtime.BuildManagedAppChildObjects(got, runtime.SchedulingConstraints{}, runtime.ManagedAppOwnerReference(runtime.ManagedAppObject{}))
	deployment := controllerTestFirstObjectByKind(t, objects, "Deployment")
	spec, _ := deployment["spec"].(map[string]any)
	strategy, _ := spec["strategy"].(map[string]any)
	if gotStrategy := strategy["type"]; gotStrategy != "RollingUpdate" {
		t.Fatalf("expected workspace RWO config update to fail closed with RollingUpdate, got %#v", gotStrategy)
	}
	metadata, _ := deployment["metadata"].(map[string]any)
	annotations, _ := metadata["annotations"].(map[string]string)
	if gotClass := annotations["fugue.io/downtime-class"]; gotClass != "online-required" {
		t.Fatalf("expected online-required class, got %q", gotClass)
	}
	if gotReason := annotations["fugue.io/rollout-reason"]; gotReason != model.AppZeroDowntimeRequirementSourceServiceDefault {
		t.Fatalf("expected service-default rollout reason, got %q", gotReason)
	}
}

func TestStoredManagedAppDesiredWithRolloutIntentKeepsOnlineConfigUpdateForLocalRWOStorage(t *testing.T) {
	t.Parallel()

	managedSnapshot := model.App{
		ID:        "app_demo",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "demo",
		Spec: model.AppSpec{
			Image:        "registry.fugue.internal:5000/fugue-apps/demo@sha256:abc",
			Ports:        []int{8080},
			Replicas:     1,
			RuntimeID:    "runtime_demo",
			RestartToken: "restart_old",
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode:             model.AppPersistentStorageModeMovableRWO,
				StorageClassName: model.AppStorageClassFugueLocalRWO,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml", SeedContent: "providers: []\n", Mode: 0o644},
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/home/data"},
				},
			},
		},
	}
	storedDesired := managedSnapshot
	persistent := *managedSnapshot.Spec.PersistentStorage
	persistent.Mounts = append([]model.AppPersistentStorageMount(nil), managedSnapshot.Spec.PersistentStorage.Mounts...)
	storedDesired.Spec.PersistentStorage = &persistent
	storedDesired.Spec.RestartToken = "restart_new"
	storedDesired.Spec.PersistentStorage.Mounts[0].SeedContent = "providers:\n- openai\n"

	got := storedManagedAppDesiredWithRolloutIntent(managedSnapshot, storedDesired)
	testkit.Requiref(t, got.Spec.RolloutIntent == model.AppRolloutIntentOnlineConfigUpdate, "expected local RWO online config rollout intent, got %q", got.Spec.RolloutIntent)
	objects := runtime.BuildManagedAppChildObjects(got, runtime.SchedulingConstraints{}, runtime.ManagedAppOwnerReference(runtime.ManagedAppObject{}))
	deployment := controllerTestFirstObjectByKind(t, objects, "Deployment")
	spec, _ := deployment["spec"].(map[string]any)
	strategy, _ := spec["strategy"].(map[string]any)
	if gotStrategy := strategy["type"]; gotStrategy != "RollingUpdate" {
		t.Fatalf("expected local RWO config update to use RollingUpdate, got %#v", gotStrategy)
	}
	metadata, _ := deployment["metadata"].(map[string]any)
	annotations, _ := metadata["annotations"].(map[string]string)
	if gotClass := annotations["fugue.io/downtime-class"]; gotClass != "online-required" {
		t.Fatalf("expected online-required class, got %q", gotClass)
	}
	if gotReason := annotations["fugue.io/rollout-reason"]; gotReason != "config-file-only" {
		t.Fatalf("expected config-file-only rollout reason, got %q", gotReason)
	}
}

func TestStoredManagedAppDesiredWithRolloutIntentKeepsStorageStructureChangeFailClosed(t *testing.T) {
	t.Parallel()

	managedSnapshot := model.App{
		ID:        "app_demo",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "demo",
		Spec: model.AppSpec{
			Image:     "registry.fugue.internal:5000/fugue-apps/demo@sha256:abc",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode: model.AppPersistentStorageModeMovableRWO,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml", SeedContent: "providers: []\n", Mode: 0o644},
				},
			},
		},
	}
	storedDesired := managedSnapshot
	persistent := *managedSnapshot.Spec.PersistentStorage
	persistent.Mounts = append([]model.AppPersistentStorageMount(nil), managedSnapshot.Spec.PersistentStorage.Mounts...)
	storedDesired.Spec.PersistentStorage = &persistent
	storedDesired.Spec.PersistentStorage.Mounts[0].Path = "/home/config/api.yaml"
	storedDesired.Spec.PersistentStorage.Mounts[0].SeedContent = "providers:\n- openai\n"

	got := storedManagedAppDesiredWithRolloutIntent(managedSnapshot, storedDesired)
	testkit.Requiref(t, got.Spec.RolloutIntent == "", "expected no inferred rollout intent for storage structure change, got %q", got.Spec.RolloutIntent)
	objects := runtime.BuildManagedAppChildObjects(got, runtime.SchedulingConstraints{}, runtime.ManagedAppOwnerReference(runtime.ManagedAppObject{}))
	deployment := controllerTestFirstObjectByKind(t, objects, "Deployment")
	spec, _ := deployment["spec"].(map[string]any)
	strategy, _ := spec["strategy"].(map[string]any)
	if gotStrategy := strategy["type"]; gotStrategy != "RollingUpdate" {
		t.Fatalf("expected storage structure change to fail closed with RollingUpdate, got %#v", gotStrategy)
	}
}

func TestSelectManagedAppDesiredAppPreservesCurrentOnlineRolloutSnapshotDespiteSourceDrift(t *testing.T) {
	t.Parallel()

	stored := model.App{
		ID:        "app_demo",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "demo",
		Source: &model.AppSource{
			Type:             model.AppSourceTypeDockerImage,
			ImageRef:         "ghcr.io/example/demo:latest",
			ResolvedImageRef: "ghcr.io/example/demo@sha256:abc",
		},
		Spec: model.AppSpec{
			Image:     "registry.fugue.internal:5000/fugue-apps/demo@sha256:abc",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
			Env: map[string]string{
				"CONFIG_URL":       "http://file_url/api.yaml",
				"FUGUE_PROJECT_ID": "project_demo",
				"FUGUE_TOKEN":      "runtime-token",
			},
			TerminationGracePeriodSeconds: 2101,
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode: model.AppPersistentStorageModeSharedProjectRWX,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"},
				},
			},
		},
	}
	managedSnapshot := stored
	managedSnapshot.Spec.RolloutIntent = model.AppRolloutIntentOnlineLifecycleUpdate
	managedSnapshot.Source = &model.AppSource{
		Type:     model.AppSourceTypeDockerImage,
		ImageRef: "ghcr.io/example/demo:latest",
	}
	managedSnapshot.Spec.Env = map[string]string{
		"CONFIG_URL": "http://file_url/api.yaml",
	}

	selected, useStored := selectManagedAppDesiredApp(managedSnapshot, stored, false)
	testkit.Require(t, !useStored, "expected source and injected env drift to keep the current online rollout snapshot")
	if got := selected.Spec.RolloutIntent; got != model.AppRolloutIntentOnlineLifecycleUpdate {
		t.Fatalf("expected rollout intent to be preserved, got %q", got)
	}
}

func TestReconcileManagedAppObjectRefreshesStoredDesiredStateBeforeApply(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Refresh Desired")
	project := mustCreateProject(t, stateStore, tenant.ID, "Project A", "")
	latestSource := model.AppSource{
		Type:             model.AppSourceTypeUpload,
		UploadID:         "upload_latest",
		ArchiveSHA256:    "sha256-latest",
		ResolvedImageRef: "registry.push.example/fugue-apps/demo:git-latest",
	}
	latestApp, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.pull.example/fugue-apps/demo:git-latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, latestSource)
	mustNoErr(t, err)

	staleApp := latestApp
	staleApp.Spec.Image = "registry.pull.example/fugue-apps/demo:git-stale"
	model.SetAppSourceState(&staleApp, &model.AppSource{
		Type:             model.AppSourceTypeUpload,
		UploadID:         "upload_stale",
		ArchiveSHA256:    "sha256-stale",
		ResolvedImageRef: "registry.push.example/fugue-apps/demo:git-stale",
	}, &model.AppSource{
		Type:             model.AppSourceTypeUpload,
		UploadID:         "upload_stale",
		ArchiveSHA256:    "sha256-stale",
		ResolvedImageRef: "registry.push.example/fugue-apps/demo:git-stale",
	})
	managed, err := runtime.ManagedAppObjectFromMap(runtime.BuildManagedAppObject(staleApp, runtime.SchedulingConstraints{}))
	mustNoErr(t, err)

	namespace := runtime.NamespaceForTenant(latestApp.TenantID)
	managedName := runtime.ManagedAppResourceName(latestApp)
	deploymentName := runtime.RuntimeAppResourceName(latestApp)
	var recordedManagedApp map[string]any
	var recordedDeployment map[string]any

	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodPatch && strings.HasSuffix(req.URL.Path, "/status"):
			return okJSONResponse(`{}`), nil
		case req.Method == http.MethodPatch &&
			req.URL.Path == managedAppAPIPath(namespace, managedName) &&
			strings.HasPrefix(req.Header.Get("Content-Type"), "application/json-patch+json"):
			return okJSONResponse(`{}`), nil
		case req.Method == http.MethodPatch &&
			req.URL.Path == "/apis/apps/v1/namespaces/"+namespace+"/deployments/"+deploymentName &&
			strings.HasPrefix(req.Header.Get("Content-Type"), "application/json-patch+json"):
			return okJSONResponse(`{}`), nil
		case req.Method == http.MethodPatch:
			var body map[string]any
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&body))
			switch strings.TrimSpace(body["kind"].(string)) {
			case runtime.ManagedAppKind:
				recordedManagedApp = body
			case "Deployment":
				recordedDeployment = body
			}
			return okJSONResponse(`{}`), nil
		case req.Method == http.MethodGet && req.URL.Path == managedAppAPIPath(namespace, managedName):
			if recordedManagedApp == nil {
				data, err := json.Marshal(managed)
				mustNoErr(t, err)
				return okJSONResponse(string(data)), nil
			}
			data, err := json.Marshal(recordedManagedApp)
			mustNoErr(t, err)
			return okJSONResponse(string(data)), nil
		case req.Method == http.MethodGet && req.URL.Path == "/apis/apps/v1/namespaces/"+namespace+"/deployments/"+deploymentName:
			return notFoundJSONResponse(), nil
		case req.Method == http.MethodGet && req.URL.Path == "/apis/coordination.k8s.io/v1/namespaces/"+namespace+"/leases/"+managedName+"-fence":
			return notFoundJSONResponse(), nil
		case req.Method == http.MethodGet && req.URL.RawQuery != "":
			return okJSONResponse(`{"items":[]}`), nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})

	svc := &Service{
		Store:    stateStore,
		Renderer: runtime.Renderer{},
	}
	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   namespace,
	}

	mustNoErr(t, svc.reconcileManagedAppObject(context.Background(), client, managed))
	if got := managedAppSpecImage(recordedManagedApp); got != latestApp.Spec.Image {
		t.Fatalf("expected managed app image %q, got %q", latestApp.Spec.Image, got)
	}
	if got := deploymentContainerImage(recordedDeployment); got != latestApp.Spec.Image {
		t.Fatalf("expected deployment image %q, got %q", latestApp.Spec.Image, got)
	}
}

func TestReconcileManagedAppObjectRepairsIncompleteStoredGitHubSourceFromReadyManagedSnapshot(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Runtime Recovery")
	project := mustCreateProject(t, stateStore, tenant.ID, "Project A", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.pull.example/fugue-apps/demo:git-old",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyDockerfile,
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 8080,
	})
	mustNoErr(t, err)

	namespace := runtime.NamespaceForTenant(app.TenantID)
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Name:       runtime.ManagedAppResourceName(app),
			Namespace:  namespace,
			Generation: 1,
		},
		Spec: runtime.ManagedAppSpec{
			AppID:     app.ID,
			TenantID:  app.TenantID,
			ProjectID: app.ProjectID,
			Name:      app.Name,
			Source: &model.AppSource{
				Type:             model.AppSourceTypeGitHubPublic,
				RepoURL:          "https://github.com/example/demo",
				RepoBranch:       "main",
				BuildStrategy:    model.AppBuildStrategyDockerfile,
				CommitSHA:        "newcommit",
				ResolvedImageRef: "registry.push.example/fugue-apps/demo:git-newcommit",
			},
			AppSpec: model.AppSpec{
				Image:     "registry.pull.example/fugue-apps/demo:git-newcommit",
				Ports:     []int{8080},
				Replicas:  1,
				RuntimeID: "runtime_managed_shared",
			},
			Scheduling: runtime.SchedulingConstraints{},
		},
	}

	testRenderer := runtime.Renderer{}
	deployment, found := (&Service{Renderer: testRenderer}).expectedManagedAppDeployment(
		testRenderer.PrepareApp(runtime.AppFromManagedApp(managed)),
		managed.Spec.Scheduling,
	)
	testkit.Require(t, found, "expected managed app deployment")
	deployment.Metadata.Generation = 1
	deployment.Status.ObservedGeneration = 1
	deployment.Status.Replicas = 1
	deployment.Status.UpdatedReplicas = 1
	deployment.Status.ReadyReplicas = 1
	deployment.Status.AvailableReplicas = 1

	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodPatch && strings.HasSuffix(req.URL.Path, "/status"):
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodPatch:
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet && req.URL.Path == "/apis/apps/v1/namespaces/"+namespace+"/deployments/"+deployment.Metadata.Name:
			data, err := json.Marshal(deployment)
			mustNoErr(t, err)
			var raw map[string]any
			mustNoErr(t, json.Unmarshal(data, &raw))
			meta := objectMapField(raw, "metadata")
			meta["uid"] = "deployment-current"
			meta["labels"] = map[string]string{runtime.FugueLabelAppID: app.ID, runtime.FugueLabelTenantID: app.TenantID, runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue}
			data, _ = json.Marshal(raw)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(string(data))),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet && strings.Contains(req.URL.Path, "/leases/"):
			return &http.Response{
				StatusCode: http.StatusNotFound,
				Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","status":"Failure","message":"not found","reason":"NotFound","code":404}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet && req.URL.RawQuery != "":
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"items":[]}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet && strings.Contains(req.URL.Path, "/endpoints/"):
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"subsets":[{"addresses":[{"ip":"10.0.0.1"}]}]}`)),
				Header:     make(http.Header),
			}, nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
	}
	svc := &Service{
		Store: stateStore,
	}

	mustNoErr(t, svc.reconcileManagedAppObject(context.Background(), client, managed))

	updated, err := stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Require(t, updated.Source != nil, "expected source to be preserved after reconcile")
	if got := updated.Source.CommitSHA; got != "newcommit" {
		t.Fatalf("expected recovered commit newcommit, got %q", got)
	}
	if got := updated.Source.ResolvedImageRef; got != "registry.push.example/fugue-apps/demo:git-newcommit" {
		t.Fatalf("expected recovered resolved image, got %q", got)
	}
	if got := updated.Spec.Image; got != "registry.pull.example/fugue-apps/demo:git-newcommit" {
		t.Fatalf("expected recovered runtime image, got %q", got)
	}
}

func TestReconcileManagedAppObjectScalesDownUnrecoverableFailedSnapshot(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Failed Snapshot")
	project := mustCreateProject(t, stateStore, tenant.ID, "Project A", "")
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeUpload,
		UploadID:      "upload_demo",
		ArchiveSHA256: "sha256-demo",
		BuildStrategy: model.AppBuildStrategyDockerfile,
		CommitSHA:     "sha256-demo",
	})
	mustNoErr(t, err)

	namespace := runtime.NamespaceForTenant(app.TenantID)
	managedName := runtime.ManagedAppResourceName(app)
	deploymentName := runtime.RuntimeAppResourceName(app)
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Name:       managedName,
			Namespace:  namespace,
			Generation: 1,
		},
		Spec: runtime.ManagedAppSpec{
			AppID:     app.ID,
			TenantID:  app.TenantID,
			ProjectID: app.ProjectID,
			Name:      app.Name,
			Source: &model.AppSource{
				Type:             model.AppSourceTypeUpload,
				UploadID:         "upload_demo",
				ArchiveSHA256:    "sha256-demo",
				BuildStrategy:    model.AppBuildStrategyDockerfile,
				CommitSHA:        "sha256-demo",
				ResolvedImageRef: "registry.push.example/fugue-apps/demo:upload-sha256",
			},
			AppSpec: model.AppSpec{
				Image:     "registry.pull.example/fugue-apps/demo:upload-sha256",
				Ports:     []int{8080},
				Replicas:  1,
				RuntimeID: "runtime_managed_shared",
			},
			Scheduling: runtime.SchedulingConstraints{},
		},
		Status: runtime.ManagedAppStatus{
			Phase:           runtime.ManagedAppPhaseError,
			Message:         "pod demo container demo failed: Error: exit_code=1",
			DesiredReplicas: 1,
			ReadyReplicas:   0,
		},
	}

	deployment := kubeDeployment{}
	deployment.Metadata.Name = deploymentName
	deployment.Metadata.Generation = 1
	deployment.Status.ObservedGeneration = 1
	deployment.Status.Replicas = 1
	deployment.Status.UpdatedReplicas = 1
	deployment.Status.UnavailableReplicas = 1

	var recordedDisabledManagedApp map[string]any
	var scaledDeploymentReplicas *int
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == deploymentAPIPath(namespace, deploymentName):
			data, err := json.Marshal(deployment)
			mustNoErr(t, err)
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(data))), Header: make(http.Header)}, nil
		case req.Method == http.MethodGet && req.URL.Path == managedAppAPIPath(namespace, managedName):
			current := any(managed)
			if recordedDisabledManagedApp != nil {
				current = recordedDisabledManagedApp
			}
			data, err := json.Marshal(current)
			mustNoErr(t, err)
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(data))), Header: make(http.Header)}, nil
		case req.Method == http.MethodPatch && strings.HasSuffix(req.URL.Path, "/status"):
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`)), Header: make(http.Header)}, nil
		case req.Method == http.MethodPatch && req.URL.Path == deploymentAPIPath(namespace, deploymentName):
			var body struct {
				Spec struct {
					Replicas int `json:"replicas"`
				} `json:"spec"`
			}
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&body))
			scaledDeploymentReplicas = &body.Spec.Replicas
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`)), Header: make(http.Header)}, nil
		case req.Method == http.MethodPatch:
			var body map[string]any
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&body))
			if kind, _ := body["kind"].(string); kind == runtime.ManagedAppKind {
				recordedDisabledManagedApp = body
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`)), Header: make(http.Header)}, nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
	}
	svc := &Service{
		Store: stateStore,
	}

	mustNoErr(t, svc.reconcileManagedAppObject(context.Background(), client, managed))
	testkit.Require(t, recordedDisabledManagedApp != nil, "expected unrecoverable managed app snapshot to be disabled")
	spec, _ := recordedDisabledManagedApp["spec"].(map[string]any)
	appSpec, _ := spec["appSpec"].(map[string]any)
	if got := appSpec["replicas"]; got != float64(0) {
		t.Fatalf("expected managed app desired replicas to be 0, got %#v", got)
	}
	testkit.Requiref(t, !(scaledDeploymentReplicas == nil || *scaledDeploymentReplicas != 0), "expected deployment to be scaled to 0, got %#v", scaledDeploymentReplicas)
}

func TestValidateManagedAppDeployableImageRejectsPositiveReplicasWithoutImage(t *testing.T) {
	t.Parallel()

	err := validateManagedAppDeployableImage(model.App{
		ID: "app_empty",
		Spec: model.AppSpec{
			Replicas: 1,
		},
	})
	testkit.Require(t, err != nil, "expected missing image with positive replicas to be rejected")

	if err := validateManagedAppDeployableImage(model.App{
		ID: "app_disabled",
		Spec: model.AppSpec{
			Replicas: 0,
		},
	}); err != nil {
		t.Fatalf("expected disabled app without image to remain valid, got %v", err)
	}
}

func TestApplyManagedAppDesiredStateInjectsWorkloadIdentityOnlyIntoRuntimeObjects(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Workload Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "Project A", "")
	app, err := stateStore.CreateApp(tenant.ID, project.ID, "gateway", "", model.AppSpec{
		Image:     "ghcr.io/example/gateway:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Env: map[string]string{
			"APP_ENV":    "prod",
			"FUGUE_ONLY": "user-defined",
		},
	})
	mustNoErr(t, err)
	app.Route = &model.AppRoute{
		Hostname:  "gateway.example.com",
		PublicURL: "https://gateway.example.com",
	}

	namespace := runtime.NamespaceForTenant(app.TenantID)
	managedName := runtime.ManagedAppResourceName(app)
	deploymentName := runtime.RuntimeAppResourceName(app)

	var (
		recordedManagedApp map[string]any
		recordedDeployment map[string]any
	)

	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodPatch && strings.HasSuffix(req.URL.Path, "/status"):
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodPatch &&
			req.URL.Path == managedAppAPIPath(namespace, managedName) &&
			strings.HasPrefix(req.Header.Get("Content-Type"), "application/json-patch+json"):
			var patch []map[string]any
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&patch))
			if len(patch) != 1 || patch[0]["op"] != "replace" || patch[0]["path"] != "/spec" {
				t.Fatalf("expected managed app spec replacement patch, got %#v", patch)
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodPatch &&
			req.URL.Path == "/apis/apps/v1/namespaces/"+namespace+"/deployments/"+deploymentName &&
			strings.HasPrefix(req.Header.Get("Content-Type"), "application/json-patch+json"):
			var patch []map[string]any
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&patch))
			if len(patch) != 1 || patch[0]["op"] != "replace" || patch[0]["path"] != "/spec" {
				t.Fatalf("expected deployment spec replacement patch, got %#v", patch)
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodPatch:
			var body map[string]any
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&body))
			switch strings.TrimSpace(body["kind"].(string)) {
			case runtime.ManagedAppKind:
				recordedManagedApp = body
			case "Deployment":
				recordedDeployment = body
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet && req.URL.Path == managedAppAPIPath(namespace, managedName):
			if recordedManagedApp == nil {
				return &http.Response{
					StatusCode: http.StatusNotFound,
					Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","status":"Failure","message":"not found","reason":"NotFound","code":404}`)),
					Header:     make(http.Header),
				}, nil
			}
			data, err := json.Marshal(recordedManagedApp)
			mustNoErr(t, err)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(string(data))),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet && req.URL.Path == "/apis/apps/v1/namespaces/"+namespace+"/deployments/"+deploymentName:
			return &http.Response{
				StatusCode: http.StatusNotFound,
				Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","status":"Failure","message":"not found","reason":"NotFound","code":404}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet && req.URL.Path == "/apis/coordination.k8s.io/v1/namespaces/"+namespace+"/leases/"+managedName+"-fence":
			return &http.Response{
				StatusCode: http.StatusNotFound,
				Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","status":"Failure","message":"not found","reason":"NotFound","code":404}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet && req.URL.RawQuery != "":
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"items":[]}`)),
				Header:     make(http.Header),
			}, nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})

	svc := &Service{
		Store: stateStore,
		Renderer: runtime.Renderer{
			WorkloadIdentity: runtime.WorkloadIdentityConfig{
				APIBaseURL: "api.example.com",
				SigningKey: "signing-secret",
			},
			AppObservability: runtime.AppObservabilityConfig{
				Endpoint: "telemetry-agent.fugue-system.svc.cluster.local:7834",
			},
		},
		newKubeClient: func(namespace string) (*kubeClient, error) {
			return &kubeClient{
				client:      &http.Client{Transport: transport},
				baseURL:     "http://kube.test",
				bearerToken: "token",
				namespace:   namespace,
			}, nil
		},
	}

	mustNoErr(t, svc.applyManagedAppDesiredState(context.Background(), app, runtime.SchedulingConstraints{}))
	testkit.Require(t, recordedManagedApp != nil, "expected managed app object to be applied")
	testkit.Require(t, recordedDeployment != nil, "expected runtime deployment object to be applied")

	managedEnv := managedAppSpecEnv(recordedManagedApp)
	if got := managedEnv["APP_ENV"]; got != "prod" {
		t.Fatalf("expected managed app user env APP_ENV=prod, got %q", got)
	}
	if got := managedEnv["FUGUE_ONLY"]; got != "user-defined" {
		t.Fatalf("expected managed app user env FUGUE_ONLY=user-defined, got %q", got)
	}
	for _, key := range []string{
		"FUGUE_PROJECT_ID",
		"FUGUE_RUNTIME_ID",
		"FUGUE_API_URL",
		"FUGUE_APP_URL",
		"FUGUE_TOKEN",
		"FUGUE_OBSERVABILITY_ENDPOINT",
		"OTEL_EXPORTER_OTLP_ENDPOINT",
		"FUGUE_OBSERVABILITY_PROJECT_ID",
		"FUGUE_OBSERVABILITY_APP_ID",
		"FUGUE_OBSERVABILITY_RUNTIME_ID",
		"FUGUE_OBSERVABILITY_SERVICE_NAME",
	} {
		if got := managedEnv[key]; got != "" {
			t.Fatalf("expected managed app snapshot to omit injected %s, got %q", key, got)
		}
	}

	deploymentEnv := deploymentContainerEnv(recordedDeployment)
	if got := deploymentEnv["FUGUE_PROJECT_ID"]; got != project.ID {
		t.Fatalf("expected deployment FUGUE_PROJECT_ID %q, got %q", project.ID, got)
	}
	if got := deploymentEnv["FUGUE_RUNTIME_ID"]; got != app.Spec.RuntimeID {
		t.Fatalf("expected deployment FUGUE_RUNTIME_ID %q, got %q", app.Spec.RuntimeID, got)
	}
	if got := deploymentEnv["FUGUE_APP_URL"]; got != "https://gateway.example.com" {
		t.Fatalf("expected deployment FUGUE_APP_URL to be injected, got %q", got)
	}
	if got := deploymentEnv["FUGUE_OBSERVABILITY_ENDPOINT"]; got != "http://telemetry-agent.fugue-system.svc.cluster.local:7834" {
		t.Fatalf("expected deployment FUGUE_OBSERVABILITY_ENDPOINT to be injected, got %q", got)
	}
	if got := deploymentEnv["OTEL_EXPORTER_OTLP_ENDPOINT"]; got != "http://telemetry-agent.fugue-system.svc.cluster.local:7834" {
		t.Fatalf("expected deployment OTEL_EXPORTER_OTLP_ENDPOINT to be injected, got %q", got)
	}
	if got := deploymentEnv["FUGUE_OBSERVABILITY_PROJECT_ID"]; got != project.ID {
		t.Fatalf("expected deployment FUGUE_OBSERVABILITY_PROJECT_ID %q, got %q", project.ID, got)
	}
	if got := deploymentEnv["FUGUE_OBSERVABILITY_APP_ID"]; got != app.ID {
		t.Fatalf("expected deployment FUGUE_OBSERVABILITY_APP_ID %q, got %q", app.ID, got)
	}
	if got := deploymentEnv["FUGUE_OBSERVABILITY_RUNTIME_ID"]; got != app.Spec.RuntimeID {
		t.Fatalf("expected deployment FUGUE_OBSERVABILITY_RUNTIME_ID %q, got %q", app.Spec.RuntimeID, got)
	}
	if got := deploymentEnv["FUGUE_OBSERVABILITY_SERVICE_NAME"]; got != app.Name {
		t.Fatalf("expected deployment FUGUE_OBSERVABILITY_SERVICE_NAME %q, got %q", app.Name, got)
	}
	if _, exists := deploymentEnv["FUGUE_TOKEN"]; exists {
		t.Fatal("default deployment must not receive control-plane credentials")
	}
}

func TestApplyManagedAppDesiredStateOmitsDeploymentForDisabledAppWithoutImage(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Disabled Source Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "Project A", "")
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeUpload,
		UploadID:      "upload_demo",
		ArchiveSHA256: "sha256-demo",
		BuildStrategy: model.AppBuildStrategyDockerfile,
		CommitSHA:     "sha256-demo",
	})
	mustNoErr(t, err)
	app.Spec.Replicas = 0

	namespace := runtime.NamespaceForTenant(app.TenantID)
	managedName := runtime.ManagedAppResourceName(app)
	deploymentName := runtime.RuntimeAppResourceName(app)

	var (
		recordedManagedApp map[string]any
		recordedStatus     map[string]any
		appliedDeployment  bool
		appliedService     bool
		deletedDeployment  bool
	)

	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodPatch && strings.HasSuffix(req.URL.Path, "/status"):
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&recordedStatus))
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`)), Header: make(http.Header)}, nil
		case req.Method == http.MethodPatch &&
			req.URL.Path == managedAppAPIPath(namespace, managedName) &&
			strings.HasPrefix(req.Header.Get("Content-Type"), "application/json-patch+json"):
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`)), Header: make(http.Header)}, nil
		case req.Method == http.MethodPatch:
			var body map[string]any
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&body))
			switch strings.TrimSpace(body["kind"].(string)) {
			case runtime.ManagedAppKind:
				recordedManagedApp = body
			case "Deployment":
				appliedDeployment = true
			case "Service":
				appliedService = true
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`)), Header: make(http.Header)}, nil
		case req.Method == http.MethodGet && req.URL.Path == managedAppAPIPath(namespace, managedName):
			if recordedManagedApp == nil {
				return &http.Response{
					StatusCode: http.StatusNotFound,
					Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","status":"Failure","message":"not found","reason":"NotFound","code":404}`)),
					Header:     make(http.Header),
				}, nil
			}
			data, err := json.Marshal(recordedManagedApp)
			mustNoErr(t, err)
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(data))), Header: make(http.Header)}, nil
		case req.Method == http.MethodGet && req.URL.Path == deploymentAPIPath(namespace, deploymentName):
			return &http.Response{
				StatusCode: http.StatusNotFound,
				Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","status":"Failure","message":"not found","reason":"NotFound","code":404}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet && req.URL.Path == "/apis/coordination.k8s.io/v1/namespaces/"+namespace+"/leases/"+managedName+"-fence":
			return &http.Response{
				StatusCode: http.StatusNotFound,
				Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","status":"Failure","message":"not found","reason":"NotFound","code":404}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet && req.URL.Path == "/apis/apps/v1/namespaces/"+namespace+"/deployments" && req.URL.RawQuery != "":
			items := `[]`
			if !deletedDeployment {
				items = `[{"metadata":{"name":"` + deploymentName + `"}}]`
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"items":` + items + `}`)), Header: make(http.Header)}, nil
		case req.Method == http.MethodDelete && req.URL.Path == deploymentAPIPath(namespace, deploymentName):
			deletedDeployment = true
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`)), Header: make(http.Header)}, nil
		case req.Method == http.MethodGet && req.URL.RawQuery != "":
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"items":[]}`)), Header: make(http.Header)}, nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})

	svc := &Service{
		Store:    stateStore,
		Renderer: runtime.Renderer{},
		newKubeClient: func(namespace string) (*kubeClient, error) {
			return &kubeClient{
				client:      &http.Client{Transport: transport},
				baseURL:     "http://kube.test",
				bearerToken: "token",
				namespace:   namespace,
			}, nil
		},
	}

	mustNoErr(t, svc.applyManagedAppDesiredState(context.Background(), app, runtime.SchedulingConstraints{}))
	testkit.Require(t, recordedManagedApp != nil, "expected managed app desired state to be applied")
	testkit.Require(t, !appliedDeployment, "disabled app without image must not apply a deployment")
	testkit.Require(t, appliedService, "expected service object to remain applied")
	testkit.Require(t, deletedDeployment, "expected stale deployment to be deleted")
	statusSpec, _ := recordedStatus["status"].(map[string]any)
	if got := statusSpec["phase"]; got != runtime.ManagedAppPhaseDisabled {
		t.Fatalf("expected disabled status, got %#v", got)
	}
}

func TestApplyManagedAppDesiredStateUsesRequestedSchedulingWhenManagedAppReadIsStale(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Runtime Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "Project A", "")
	targetRuntime, _, err := stateStore.CreateRuntime(tenant.ID, "shared-us", model.RuntimeTypeManagedShared, "", nil)
	mustNoErr(t, err)
	imageRef := "registry.fugue.internal:5000/fugue-apps/demo:git-current"
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     imageRef,
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: targetRuntime.ID,
	}, model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         imageRef,
		ResolvedImageRef: imageRef,
	}, model.AppRoute{})
	mustNoErr(t, err)
	image, err := stateStore.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		AppID:           app.ID,
		ImageRef:        imageRef,
		CanonicalDigest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		LifecycleState:  model.ImageLifecycleLost,
	})
	mustNoErr(t, err)
	now := time.Now().UTC()
	if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        tenant.ID,
		AppID:           app.ID,
		NodeID:          "machine-target",
		RuntimeID:       "runtime_target_physical",
		ClusterNodeName: "worker-target",
		CacheEndpoint:   "http://worker-target.example.com:5000",
		Status:          model.ImageReplicaStatusStale,
		LastVerifiedAt:  &now,
	}); err != nil {
		t.Fatalf("upsert stale target replica: %v", err)
	}
	if _, err := stateStore.UpsertImageLocation(model.ImageLocation{
		TenantID:        tenant.ID,
		AppID:           app.ID,
		ImageRef:        imageRef,
		Digest:          image.CanonicalDigest,
		NodeID:          "machine-target",
		RuntimeID:       "runtime_target_physical",
		ClusterNodeName: "worker-target",
		CacheEndpoint:   "http://worker-target.example.com:5000",
		Status:          model.ImageLocationStatusPresent,
		LastSeenAt:      &now,
	}); err != nil {
		t.Fatalf("upsert target image location: %v", err)
	}
	namespace := runtime.NamespaceForTenant(app.TenantID)
	managedName := runtime.ManagedAppResourceName(app)
	deploymentName := runtime.RuntimeAppResourceName(app)
	targetScheduling := runtime.SchedulingConstraints{
		NodeSelector: map[string]string{
			runtime.SharedPoolLabelKey: runtime.SharedPoolLabelValue,
			kubeHostnameLabelKey:       "worker-target",
		},
	}
	staleManagedApp := runtime.BuildManagedAppObject(app, runtime.SchedulingConstraints{
		NodeSelector: map[string]string{
			runtime.SharedPoolLabelKey: runtime.SharedPoolLabelValue,
		},
	})

	var recordedDeployment map[string]any
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodPatch && strings.HasSuffix(req.URL.Path, "/status"):
			return okJSONResponse(`{}`), nil
		case req.Method == http.MethodPatch &&
			req.URL.Path == managedAppAPIPath(namespace, managedName) &&
			strings.HasPrefix(req.Header.Get("Content-Type"), "application/json-patch+json"):
			return okJSONResponse(`{}`), nil
		case req.Method == http.MethodPatch &&
			req.URL.Path == "/apis/apps/v1/namespaces/"+namespace+"/deployments/"+deploymentName &&
			strings.HasPrefix(req.Header.Get("Content-Type"), "application/json-patch+json"):
			return okJSONResponse(`{}`), nil
		case req.Method == http.MethodPatch:
			var body map[string]any
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&body))
			if strings.TrimSpace(body["kind"].(string)) == "Deployment" {
				recordedDeployment = body
			}
			return okJSONResponse(`{}`), nil
		case req.Method == http.MethodGet && req.URL.Path == managedAppAPIPath(namespace, managedName):
			data, err := json.Marshal(staleManagedApp)
			mustNoErr(t, err)
			return okJSONResponse(string(data)), nil
		case req.Method == http.MethodGet && req.URL.Path == "/apis/apps/v1/namespaces/"+namespace+"/deployments/"+deploymentName:
			return notFoundJSONResponse(), nil
		case req.Method == http.MethodGet && req.URL.Path == "/apis/coordination.k8s.io/v1/namespaces/"+namespace+"/leases/"+managedName+"-fence":
			return notFoundJSONResponse(), nil
		case req.Method == http.MethodGet && req.URL.RawQuery != "":
			return okJSONResponse(`{"items":[]}`), nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})

	svc := &Service{
		Store:    stateStore,
		Config:   config.ControllerConfig{ImageStoreMode: "distributed", ImageStoreMinReplicas: 2, ImageStoreTargetReplicas: 2},
		Renderer: runtime.Renderer{},
		newKubeClient: func(namespace string) (*kubeClient, error) {
			return &kubeClient{
				client:      &http.Client{Transport: transport},
				baseURL:     "http://kube.test",
				bearerToken: "token",
				namespace:   namespace,
			}, nil
		},
	}

	mustNoErr(t, svc.applyManagedAppDesiredState(context.Background(), app, targetScheduling))
	testkit.Require(t, recordedDeployment != nil, "expected runtime deployment object to be applied")
	if got := deploymentTemplateNodeSelector(recordedDeployment); !stringMapsEqual(got, targetScheduling.NodeSelector) {
		t.Fatalf("expected deployment to use target runtime scheduling, got %#v", got)
	}
	refreshedImage, err := stateStore.GetImage(image.ID, tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, refreshedImage.LifecycleState == model.ImageLifecycleAvailable, "expected target image location evidence to restore lost image, got %q", refreshedImage.LifecycleState)
}

func TestBackfillManagedAppSourceDoesNotOverrideManagedSnapshot(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID: "app_demo",
		Source: &model.AppSource{
			Type:           model.AppSourceTypeDockerImage,
			ComposeService: "managed",
		},
	}
	stored := model.App{
		Source: &model.AppSource{
			Type:           model.AppSourceTypeDockerImage,
			ComposeService: "store",
		},
	}

	backfillManagedAppSource(&app, stored)

	if got := app.Source.ComposeService; got != "managed" {
		t.Fatalf("expected managed snapshot source to win, got %q", got)
	}
}

func TestSummarizeManagedAppPodFailureReportsServiceProcessExit(t *testing.T) {
	t.Parallel()

	pod := kubePod{}
	pod.Metadata.Name = "demo-exited"
	pod.Spec.NodeName = "worker-1"
	pod.Status.Phase = "Succeeded"
	pod.Status.InitContainerStatuses = []kubeContainerStatus{{
		Name: "init-persistent-storage",
		State: kubeRuntimeState{
			Terminated: &kubeStateDetail{Reason: "Completed", ExitCode: 0},
		},
	}}
	pod.Status.ContainerStatuses = []kubeContainerStatus{{
		Name:  "demo",
		Ready: false,
		State: kubeRuntimeState{
			Terminated: &kubeStateDetail{Reason: "Completed", ExitCode: 0},
		},
	}}

	summary := summarizeManagedAppPodFailure(pod)
	testkit.Requiref(t, strings.Contains(summary, "process exited successfully instead of staying online"), "expected service process exit summary, got %q", summary)
}

func TestManagedAppCloudNativePGApplyContextSkipsExistingForOnlineIntent(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:         "ghcr.io/example/demo:latest",
			Ports:         []int{8080},
			Replicas:      1,
			RolloutIntent: model.AppRolloutIntentOnlineResourceUpdate,
		},
	}

	ctx := managedAppCloudNativePGApplyContext(context.Background(), app, false)
	testkit.Require(t, skipExistingCloudNativePGWrites(ctx), "expected online rollout to skip existing CloudNativePG writes")
	forcedCtx := managedAppCloudNativePGApplyContext(context.Background(), app, true)
	testkit.Require(t, !skipExistingCloudNativePGWrites(forcedCtx), "expected forced CloudNativePG write to override online rollout skip")
	lifecycleCtx := managedAppCloudNativePGApplyContext(withForceExistingCloudNativePGWrites(context.Background()), app, false)
	testkit.Require(t, !skipExistingCloudNativePGWrites(lifecycleCtx), "expected lifecycle-forced CloudNativePG write to override online rollout skip")
	testkit.Require(t, forceExistingCloudNativePGWrites(lifecycleCtx), "expected lifecycle force marker to survive apply context normalization")
	app.Spec.RolloutIntent = ""
	plainCtx := managedAppCloudNativePGApplyContext(context.Background(), app, false)
	testkit.Require(t, !skipExistingCloudNativePGWrites(plainCtx), "expected non-online rollout to allow CloudNativePG writes")
}

func managedAppSpecEnv(obj map[string]any) map[string]string {
	spec, _ := obj["spec"].(map[string]any)
	appSpec, _ := spec["appSpec"].(map[string]any)
	return stringMapFromAnyMap(appSpec["env"])
}

func managedAppSpecImage(obj map[string]any) string {
	spec, _ := obj["spec"].(map[string]any)
	appSpec, _ := spec["appSpec"].(map[string]any)
	image, _ := appSpec["image"].(string)
	return strings.TrimSpace(image)
}

func deploymentContainerImage(obj map[string]any) string {
	spec, _ := obj["spec"].(map[string]any)
	template, _ := spec["template"].(map[string]any)
	templateSpec, _ := template["spec"].(map[string]any)
	containers, _ := templateSpec["containers"].([]any)
	if len(containers) == 0 {
		return ""
	}
	container, _ := containers[0].(map[string]any)
	image, _ := container["image"].(string)
	return strings.TrimSpace(image)
}

func deploymentContainerEnv(obj map[string]any) map[string]string {
	spec, _ := obj["spec"].(map[string]any)
	template, _ := spec["template"].(map[string]any)
	templateSpec, _ := template["spec"].(map[string]any)
	containers, _ := templateSpec["containers"].([]any)
	if len(containers) == 0 {
		return map[string]string{}
	}
	container, _ := containers[0].(map[string]any)
	envList, _ := container["env"].([]any)
	env := make(map[string]string, len(envList))
	for _, raw := range envList {
		item, _ := raw.(map[string]any)
		name, _ := item["name"].(string)
		value, _ := item["value"].(string)
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		env[name] = value
	}
	return env
}

func controllerTestFirstObjectByKind(t *testing.T, objects []map[string]any, kind string) map[string]any {
	t.Helper()
	for _, object := range objects {
		if got, _ := object["kind"].(string); got == kind {
			return object
		}
	}
	t.Fatalf("expected object kind %s in %#v", kind, objects)
	return nil
}

func deploymentTemplateNodeSelector(obj map[string]any) map[string]string {
	spec, _ := obj["spec"].(map[string]any)
	template, _ := spec["template"].(map[string]any)
	templateSpec, _ := template["spec"].(map[string]any)
	return stringMapFromAnyMap(templateSpec["nodeSelector"])
}

func okJSONResponse(body string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(body)),
		Header:     make(http.Header),
	}
}

func notFoundJSONResponse() *http.Response {
	return &http.Response{
		StatusCode: http.StatusNotFound,
		Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","status":"Failure","message":"not found","reason":"NotFound","code":404}`)),
		Header:     make(http.Header),
	}
}

func stringMapFromAnyMap(raw any) map[string]string {
	items, _ := raw.(map[string]any)
	if len(items) == 0 {
		return map[string]string{}
	}
	out := make(map[string]string, len(items))
	for key, value := range items {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		switch typed := value.(type) {
		case string:
			out[key] = typed
		}
	}
	return out
}

func TestDeleteManagedAppResourcesIgnoresMissingCustomResourceAPIsForStatelessApps(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID:        "app_demo",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "sample-api-web-api",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/sample-api:v1",
			Ports:     []int{8000},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}

	var deleted []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodGet && (strings.HasPrefix(req.URL.Path, "/apis/postgresql.cnpg.io/") || strings.HasPrefix(req.URL.Path, "/apis/volsync.backube/")):
			return &http.Response{
				StatusCode: http.StatusNotFound,
				Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","status":"Failure","message":"the server could not find the requested resource","reason":"NotFound","code":404}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet:
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"items":[]}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodDelete:
			deleted = append(deleted, req.Method+" "+req.URL.Path)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "fugue-system",
	}

	svc := &Service{}
	mustNoErr(t, svc.deleteManagedAppResources(context.Background(), client, runtime.NamespaceForTenant(app.TenantID), app))

	want := []string{
		"DELETE /api/v1/namespaces/fg-tenant-demo/services/app-demo",
		"DELETE /apis/apps/v1/namespaces/fg-tenant-demo/deployments/app-demo",
	}
	sort.Strings(deleted)
	sort.Strings(want)
	testkit.Requiref(t, len(deleted) == len(want), "expected delete requests %v, got %v", want, deleted)
	for i := range want {
		if deleted[i] != want[i] {
			t.Fatalf("expected delete request %q, got %q", want[i], deleted[i])
		}
	}
}

func TestReconcileManagedAppObjectDeletesOrphanedManagedApp(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	namespace := runtime.NamespaceForTenant("tenant_demo")
	managedName := "app-demo"
	var patchedStatus runtime.ManagedAppStatus
	var patchedStatuses []runtime.ManagedAppStatus
	patches := 0
	var deleted []string
	var scaled []string

	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodPatch && req.URL.Path == managedAppAPIPath(namespace, managedName)+"/status":
			patches++
			var body struct {
				Status runtime.ManagedAppStatus `json:"status"`
			}
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&body))
			patchedStatus = body.Status
			patchedStatuses = append(patchedStatuses, body.Status)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodPatch && req.URL.Path == deploymentAPIPath(namespace, managedName):
			var body struct {
				Spec struct {
					Replicas int `json:"replicas"`
				} `json:"spec"`
			}
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&body))
			scaled = append(scaled, fmt.Sprintf("%s=%d", req.URL.Path, body.Spec.Replicas))
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet && (strings.HasPrefix(req.URL.Path, "/apis/postgresql.cnpg.io/") || strings.HasPrefix(req.URL.Path, "/apis/volsync.backube/")):
			return &http.Response{
				StatusCode: http.StatusNotFound,
				Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","status":"Failure","message":"the server could not find the requested resource","reason":"NotFound","code":404}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet:
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"items":[]}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodDelete:
			deleted = append(deleted, req.Method+" "+req.URL.Path)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "fugue-system",
	}
	var logs bytes.Buffer
	svc := &Service{
		Store:  stateStore,
		Logger: log.New(&logs, "", 0),
	}

	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{
			Name:       managedName,
			Namespace:  namespace,
			Generation: 1,
		},
		Spec: runtime.ManagedAppSpec{
			AppID:    "app_demo",
			TenantID: "tenant_demo",
			Name:     "demo",
			AppSpec: model.AppSpec{
				Image:     "ghcr.io/example/demo:latest",
				Ports:     []int{8080},
				Replicas:  1,
				RuntimeID: "runtime_demo",
			},
		},
	}

	mustNoErr(t, svc.reconcileManagedAppObject(context.Background(), client, managed))
	if !strings.Contains(logs.String(), "disabled orphan managed app") {
		t.Fatalf("expected initial orphan disable to be logged, got %q", logs.String())
	}
	logs.Reset()

	testkit.Requiref(t, patchedStatus.Phase == runtime.ManagedAppPhaseDisabled, "expected disabled orphan status phase %q, got %q", runtime.ManagedAppPhaseDisabled, patchedStatus.Phase)
	testkit.Requiref(t, !(!strings.Contains(patchedStatus.Message, "app not found in store") || !strings.Contains(patchedStatus.Message, "retained storage")), "expected orphan status message to mention missing store app, got %q", patchedStatus.Message)
	testkit.Requiref(t, len(patchedStatuses) == 2, "expected transitional and verified disabled status patches, got %+v", patchedStatuses)
	if patchedStatuses[0].Phase != runtime.ManagedAppPhaseProgressing || strings.Contains(strings.ToLower(patchedStatuses[0].Message), "retained storage") {
		t.Fatalf("expected first status to be non-adoptable shutdown progress, got %+v", patchedStatuses[0])
	}
	if !managedAppOrphanWorkloadZeroVerified(patchedStatuses[1]) {
		t.Fatalf("expected final disabled status to carry zero-workload proof, got %+v", patchedStatuses[1])
	}
	testkit.Requiref(t, !(len(scaled) != 1 || scaled[0] != deploymentAPIPath(namespace, managedName)+"=0"), "expected orphan reconcile to scale deployment to zero, got %v", scaled)
	testkit.Requiref(t, !(len(deleted) != 1 || deleted[0] != "DELETE /api/v1/namespaces/fg-tenant-demo/services/app-demo"), "expected orphan reconcile to delete only app service, got deletes %v", deleted)
	testkit.Requiref(t, patches == 2, "expected transitional and disabled status patches, got %d", patches)

	managed.Status = patchedStatus
	mustNoErr(t, svc.reconcileManagedAppObject(context.Background(), client, managed))
	testkit.Requiref(t, patches == 2, "expected unchanged disabled orphan status to skip patch, got %d patches", patches)
	if strings.Contains(logs.String(), "disabled orphan managed app") {
		t.Fatalf("expected unchanged disabled orphan status to skip repeated log, got %q", logs.String())
	}
}

func TestDisableMissingStoreManagedAppScaleFailureNeverPublishesAdoptableMarker(t *testing.T) {
	t.Parallel()

	const reason = "orphaned managed app: app not found in store; disabled workload and retained storage for audit"
	namespace := runtime.NamespaceForTenant("tenant_demo")
	managedName := "app-demo"
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Replicas: 1}}
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{Name: managedName, Namespace: namespace, Generation: 3},
		Status: runtime.ManagedAppStatus{
			Phase:              runtime.ManagedAppPhaseDisabled,
			Message:            reason,
			ReadyReplicas:      0,
			ObservedGeneration: 3,
		},
	}
	var statuses []runtime.ManagedAppStatus
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodPatch && req.URL.Path == managedAppAPIPath(namespace, managedName)+"/status":
			var body struct {
				Status runtime.ManagedAppStatus `json:"status"`
			}
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&body))
			statuses = append(statuses, body.Status)
			return okJSONResponse(`{}`), nil
		case req.Method == http.MethodPatch && req.URL.Path == deploymentAPIPath(namespace, managedName):
			return &http.Response{
				StatusCode: http.StatusInternalServerError,
				Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","message":"scale failed","code":500}`)),
				Header:     make(http.Header),
			}, nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})
	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   namespace,
	}

	err := (&Service{}).disableMissingStoreManagedApp(context.Background(), client, namespace, managed, app, reason)
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "scale orphan managed app deployment")), "expected scale failure, got %v", err)
	testkit.Requiref(t, len(statuses) == 2, "expected transitional then error status, got %+v", statuses)
	testkit.Requiref(t, !(statuses[0].Phase != runtime.ManagedAppPhaseProgressing || statuses[1].Phase != runtime.ManagedAppPhaseError), "expected progressing/error phases, got %+v", statuses)
	for _, status := range statuses {
		testkit.Requiref(t, !managedAppDisabledOrphanStatusCurrent(status, reason), "scale failure must not publish adoptable marker: %+v", status)
	}
}

func TestDisableMissingStoreManagedAppRemainingPodNeverPublishesAdoptableMarker(t *testing.T) {
	t.Parallel()

	const reason = "orphaned managed app: app not found in store; disabled workload and retained storage for audit"
	namespace := runtime.NamespaceForTenant("tenant_demo")
	managedName := "app-demo"
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Replicas: 1}}
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{Name: managedName, Namespace: namespace, Generation: 4},
		Status: runtime.ManagedAppStatus{
			Phase:              runtime.ManagedAppPhaseDisabled,
			Message:            reason,
			ReadyReplicas:      0,
			ObservedGeneration: 4,
		},
	}
	deployment := kubeDeployment{}
	deployment.Metadata.Name = managedName
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 2
	var statuses []runtime.ManagedAppStatus
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodPatch && req.URL.Path == managedAppAPIPath(namespace, managedName)+"/status":
			var body struct {
				Status runtime.ManagedAppStatus `json:"status"`
			}
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&body))
			statuses = append(statuses, body.Status)
			return okJSONResponse(`{}`), nil
		case req.Method == http.MethodPatch && req.URL.Path == deploymentAPIPath(namespace, managedName):
			return okJSONResponse(`{}`), nil
		case req.Method == http.MethodDelete && req.URL.Path == "/api/v1/namespaces/"+namespace+"/services/"+managedName:
			return okJSONResponse(`{}`), nil
		case req.Method == http.MethodGet && req.URL.Path == deploymentAPIPath(namespace, managedName):
			payload, err := json.Marshal(deployment)
			mustNoErr(t, err)
			return okJSONResponse(string(payload)), nil
		case req.Method == http.MethodGet && req.URL.Path == "/api/v1/namespaces/"+namespace+"/pods":
			pod := kubePod{}
			pod.Metadata.Name = "app-demo-live"
			payload, err := json.Marshal(kubePodList{Items: []kubePod{pod}})
			mustNoErr(t, err)
			return okJSONResponse(string(payload)), nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})
	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   namespace,
	}

	mustNoErr(t, (&Service{}).disableMissingStoreManagedApp(context.Background(), client, namespace, managed, app, reason))
	testkit.Requiref(t, len(statuses) == 1, "expected only non-adoptable transition status while pod remains, got %+v", statuses)
	if statuses[0].Phase != runtime.ManagedAppPhaseProgressing || strings.Contains(strings.ToLower(statuses[0].Message), "retained storage") {
		t.Fatalf("remaining pod must not publish adoptable marker: %+v", statuses[0])
	}
	if managedAppOrphanWorkloadZeroVerified(statuses[0]) {
		t.Fatalf("remaining pod must not publish zero-workload proof: %+v", statuses[0])
	}
}

func TestDisableMissingStoreManagedAppRevalidatesExistingAdoptableMarker(t *testing.T) {
	t.Parallel()

	const reason = "orphaned managed app: app not found in store; disabled workload and retained storage for audit"
	namespace := runtime.NamespaceForTenant("tenant_demo")
	managedName := "app-demo"
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Replicas: 1}}

	zeroDeployment := kubeDeployment{}
	zeroDeployment.Metadata.Name = managedName
	zeroDeployment.Metadata.Generation = 7
	zeroDeployment.Status.ObservedGeneration = 7
	recreatedDeployment := zeroDeployment
	recreatedDeployment.Status.Replicas = 1
	recreatedDeployment.Status.UpdatedReplicas = 1
	recreatedDeployment.Status.ReadyReplicas = 1
	recreatedDeployment.Status.AvailableReplicas = 1

	terminatingPod := kubePod{}
	terminatingPod.Metadata.Name = "app-demo-terminating"
	terminatingPod.Metadata.DeletionTimestamp = "2026-07-15T12:00:00Z"
	terminatingPod.Status.Phase = "Running"

	tests := []struct {
		name             string
		deployment       kubeDeployment
		pods             []kubePod
		wantPodListCalls int
	}{
		{
			name:       "deployment recreated at one replica",
			deployment: recreatedDeployment,
		},
		{
			name:             "terminating pod remains after deployment reaches zero",
			deployment:       zeroDeployment,
			pods:             []kubePod{terminatingPod},
			wantPodListCalls: 2,
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			managed := runtime.ManagedAppObject{
				Metadata: runtime.ManagedAppMeta{Name: managedName, Namespace: namespace, Generation: 9},
				Status: runtime.ManagedAppStatus{
					Phase:              runtime.ManagedAppPhaseDisabled,
					Message:            reason,
					ReadyReplicas:      0,
					ObservedGeneration: 9,
					Conditions: []runtime.ManagedAppCondition{{
						Type:   managedAppOrphanWorkloadZeroConditionType,
						Status: "True",
						Reason: "Verified",
					}},
				},
			}

			var statuses []runtime.ManagedAppStatus
			deploymentGets := 0
			podListGets := 0
			scalePatches := 0
			serviceDeletes := 0
			transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				switch {
				case req.Method == http.MethodPatch && req.URL.Path == managedAppAPIPath(namespace, managedName)+"/status":
					var body struct {
						Status runtime.ManagedAppStatus `json:"status"`
					}
					mustNoErr(t, json.NewDecoder(req.Body).Decode(&body))
					statuses = append(statuses, body.Status)
					return okJSONResponse(`{}`), nil
				case req.Method == http.MethodGet && req.URL.Path == deploymentAPIPath(namespace, managedName):
					deploymentGets++
					payload, err := json.Marshal(test.deployment)
					mustNoErr(t, err)
					return okJSONResponse(string(payload)), nil
				case req.Method == http.MethodGet && req.URL.Path == "/api/v1/namespaces/"+namespace+"/pods":
					podListGets++
					payload, err := json.Marshal(kubePodList{Items: test.pods})
					mustNoErr(t, err)
					return okJSONResponse(string(payload)), nil
				case req.Method == http.MethodPatch && req.URL.Path == deploymentAPIPath(namespace, managedName):
					scalePatches++
					return okJSONResponse(`{}`), nil
				case req.Method == http.MethodDelete && req.URL.Path == "/api/v1/namespaces/"+namespace+"/services/"+managedName:
					serviceDeletes++
					return okJSONResponse(`{}`), nil
				default:
					t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
					return nil, nil
				}
			})
			client := &kubeClient{
				client:      &http.Client{Transport: transport},
				baseURL:     "http://kube.test",
				bearerToken: "token",
				namespace:   namespace,
			}

			mustNoErr(t, (&Service{}).disableMissingStoreManagedApp(context.Background(), client, namespace, managed, app, reason))
			testkit.Requiref(t, len(statuses) == 1, "expected stale proof to be revoked without a new terminal marker, got %+v", statuses)
			status := statuses[0]
			testkit.Requiref(t, !(status.Phase != runtime.ManagedAppPhaseProgressing || managedAppOrphanWorkloadZeroVerified(status)), "expected non-adoptable progressing status after stale proof, got %+v", status)
			testkit.Requiref(t, !managedAppDisabledOrphanStatusCurrent(status, reason), "stale proof must not remain adoptable: %+v", status)
			testkit.Requiref(t, deploymentGets == 2, "expected workload proof before and after shutdown retry, got %d deployment reads", deploymentGets)
			testkit.Requiref(t, podListGets == test.wantPodListCalls, "expected %d pod-list reads, got %d", test.wantPodListCalls, podListGets)
			testkit.Requiref(t, !(scalePatches != 1 || serviceDeletes != 1), "expected shutdown retry after stale proof, got scale=%d service-delete=%d", scalePatches, serviceDeletes)
		})
	}
}

func TestManagedAppOrphanDeploymentAtZeroRequiresObservedZeroStatus(t *testing.T) {
	t.Parallel()

	testkit.Require(t, managedAppOrphanDeploymentAtZero(kubeDeployment{}, false), "expected a missing deployment to count as zero")
	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 1
	testkit.Require(t, !managedAppOrphanDeploymentAtZero(deployment, true), "expected stale deployment status to remain transitional")
	deployment.Status.ObservedGeneration = 2
	testkit.Require(t, managedAppOrphanDeploymentAtZero(deployment, true), "expected fully observed zero deployment status")
	deployment.Status.ReadyReplicas = 1
	testkit.Require(t, !managedAppOrphanDeploymentAtZero(deployment, true), "expected any ready replica to block orphan adoption marker")
}

func TestManagedAppOrphanWorkloadAtZeroIgnoresAndPrunesTerminalPods(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.July, 30, 12, 0, 0, 0, time.UTC)
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Replicas: 1}}
	namespace := runtime.NamespaceForTenant(app.TenantID)
	name := runtime.RuntimeAppResourceName(app)
	deployment := kubeDeployment{}
	deployment.Metadata.Name = name
	deployment.Metadata.Generation = 3
	deployment.Status.ObservedGeneration = 3

	deleted := 0
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == deploymentAPIPath(namespace, name):
			payload, err := json.Marshal(deployment)
			mustNoErr(t, err)
			return okJSONResponse(string(payload)), nil
		case req.Method == http.MethodGet && req.URL.Path == "/api/v1/namespaces/"+namespace+"/pods":
			if got := req.URL.Query().Get("labelSelector"); got != managedAppPodLabelSelector(app) {
				t.Fatalf("unexpected pod selector %q", got)
			}
			return okJSONResponse(`{"items":[
				{"metadata":{"name":"demo-evicted","uid":"pod-uid","creationTimestamp":"2026-07-20T10:00:00Z","labels":{"app.kubernetes.io/managed-by":"fugue","app.kubernetes.io/name":"demo","fugue.pro/app-id":"app_demo","fugue.pro/tenant-id":"tenant_demo"},"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"demo-rs","uid":"rs-uid","controller":true}]},"status":{"phase":"Failed","reason":"Evicted","conditions":[{"type":"DisruptionTarget","status":"True","lastTransitionTime":"2026-07-20T11:00:00Z"}]}},
				{"metadata":{"name":"demo-succeeded","creationTimestamp":"2026-07-20T10:00:00Z"},"status":{"phase":"Succeeded"}}
			]}`), nil
		case req.Method == http.MethodDelete && req.URL.Path == "/api/v1/namespaces/"+namespace+"/pods/demo-evicted":
			var options struct {
				Preconditions struct {
					UID string `json:"uid"`
				} `json:"preconditions"`
			}
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&options))
			if options.Preconditions.UID != "pod-uid" {
				t.Fatalf("expected exact UID precondition, got %q", options.Preconditions.UID)
			}
			deleted++
			return okJSONResponse(`{}`), nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})
	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   namespace,
	}
	service := &Service{now: func() time.Time { return now }, Logger: log.New(io.Discard, "", 0)}

	zero, err := service.managedAppOrphanWorkloadAtZero(context.Background(), client, namespace, app)
	mustNoErr(t, err)
	testkit.Require(t, zero, "expected terminal pods not to count as a live orphan workload")
	testkit.Requiref(t, deleted == 1, "expected the proven old Evicted pod to be pruned, got %d deletes", deleted)
}

func TestReconcileMissingStoreManagedPostgresLifecyclePatchesOnlyHibernationIntent(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID: "app_orphan_lifecycle", TenantID: "tenant_orphan_lifecycle", ProjectID: "project_orphan_lifecycle", Name: "retained",
		Spec: model.AppSpec{RuntimeID: "runtime_shared", Replicas: 0},
		BackingServices: []model.BackingService{{
			ID: "service_orphan_lifecycle", TenantID: "tenant_orphan_lifecycle", ProjectID: "project_orphan_lifecycle",
			Name: "retained-postgres", Type: model.BackingServiceTypePostgres, Provisioner: model.BackingServiceProvisionerManaged,
			Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{ServiceName: "retained-postgres", RuntimeID: "runtime_shared", Instances: 1, Suspended: true}},
		}},
		Bindings: []model.ServiceBinding{{ID: "binding_orphan_lifecycle", TenantID: "tenant_orphan_lifecycle", AppID: "app_orphan_lifecycle", ServiceID: "service_orphan_lifecycle"}},
	}
	managedMap := runtime.BuildManagedAppObject(app, runtime.SchedulingConstraints{})
	managed, err := runtime.ManagedAppObjectFromMap(managedMap)
	mustNoErr(t, err)
	managed.Metadata.UID = "managed-orphan-lifecycle-uid"
	managed.Metadata.Generation = 2
	clusterName := runtime.ManagedBackingServiceDeployments(app, managed.Spec.Scheduling)[0].ResourceName
	var hibernationPatches []map[string]any
	clusterGets := 0
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == cloudNativePGClusterAPIPath(runtime.NamespaceForTenant(app.TenantID), clusterName):
			clusterGets++
			if clusterGets == 1 {
				return okJSONResponse(fmt.Sprintf(`{"metadata":{"name":%q,"uid":"cluster-uid","resourceVersion":"42","generation":3,"annotations":{"%s":"off"},"ownerReferences":[{"apiVersion":"fugue.pro/v1alpha1","kind":"ManagedApp","name":%q,"uid":%q}]},"spec":{"instances":1},"status":{"readyInstances":1}}`, clusterName, runtime.CloudNativePGHibernationAnno, managed.Metadata.Name, managed.Metadata.UID)), nil
			}
			if clusterGets == 2 {
				return okJSONResponse(fmt.Sprintf(`{"metadata":{"name":%q,"uid":"cluster-uid","resourceVersion":"43","generation":3,"annotations":{"%s":"on"},"ownerReferences":[{"apiVersion":"fugue.pro/v1alpha1","kind":"ManagedApp","name":%q,"uid":%q}]},"spec":{"instances":1},"status":{"readyInstances":1}}`, clusterName, runtime.CloudNativePGHibernationAnno, managed.Metadata.Name, managed.Metadata.UID)), nil
			}
			return okJSONResponse(fmt.Sprintf(`{"metadata":{"name":%q,"uid":"cluster-uid","resourceVersion":"43","generation":3,"annotations":{"%s":"on"},"ownerReferences":[{"apiVersion":"fugue.pro/v1alpha1","kind":"ManagedApp","name":%q,"uid":%q}]},"spec":{"instances":1},"status":{"readyInstances":0,"conditions":[{"type":"%s","status":"True"}]}}`, clusterName, runtime.CloudNativePGHibernationAnno, managed.Metadata.Name, managed.Metadata.UID, runtime.CloudNativePGHibernationAnno)), nil
		case req.Method == http.MethodGet && req.URL.Path == cloudNativePGClusterCollectionAPIPath(runtime.NamespaceForTenant(app.TenantID)) && req.URL.Query().Get("watch") == "true":
			return okJSONResponse(`{"type":"MODIFIED","object":{}}`), nil
		case req.Method == http.MethodPatch && req.URL.Path == cloudNativePGClusterAPIPath(runtime.NamespaceForTenant(app.TenantID), clusterName):
			var patch map[string]any
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&patch))
			hibernationPatches = append(hibernationPatches, patch)
			return okJSONResponse(`{}`), nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token"}
	statuses, err := (&Service{}).reconcileMissingStoreManagedPostgresLifecycle(context.Background(), client, runtime.NamespaceForTenant(app.TenantID), managed, app)
	mustNoErr(t, err)
	testkit.Requiref(t, len(hibernationPatches) == 1, "expected one CNPG hibernation patch, got %+v", hibernationPatches)
	metadata := hibernationPatches[0]["metadata"].(map[string]any)
	testkit.Requiref(t, !(metadata["uid"] != "cluster-uid" || metadata["resourceVersion"] != "42"), "expected UID/resourceVersion-fenced hibernation patch, got %+v", metadata)
	annotations := metadata["annotations"].(map[string]any)
	if len(annotations) != 1 || annotations[runtime.CloudNativePGHibernationAnno] != runtime.CloudNativePGHibernationOn {
		t.Fatalf("expected hibernation-only annotation patch, got %+v", hibernationPatches[0])
	}
	testkit.Requiref(t, clusterGets == 3, "expected pre- and post-patch CNPG reads, got %d", clusterGets)
	testkit.Requiref(t, !(len(statuses) != 1 || statuses[0].Phase != model.ManagedPostgresRuntimePhaseSuspended || statuses[0].ReadyInstances != 0), "expected observed suspended zero-ready status from post-patch cluster, got %+v", statuses)
}

func TestReconcileMissingStoreManagedPostgresLifecycleSkipsNonOwnerCluster(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID: "app_non_owner", TenantID: "tenant_non_owner", ProjectID: "project_non_owner", Name: "retained",
		Spec: model.AppSpec{RuntimeID: "runtime_shared", Replicas: 0},
		BackingServices: []model.BackingService{{
			ID: "service_non_owner", TenantID: "tenant_non_owner", ProjectID: "project_non_owner",
			Name: "retained-postgres", Type: model.BackingServiceTypePostgres, Provisioner: model.BackingServiceProvisionerManaged,
			Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{ServiceName: "retained-postgres", RuntimeID: "runtime_shared", Instances: 1, Suspended: true}},
		}},
		Bindings: []model.ServiceBinding{{ID: "binding_non_owner", TenantID: "tenant_non_owner", AppID: "app_non_owner", ServiceID: "service_non_owner"}},
	}
	managedMap := runtime.BuildManagedAppObject(app, runtime.SchedulingConstraints{})
	managed, err := runtime.ManagedAppObjectFromMap(managedMap)
	mustNoErr(t, err)
	managed.Metadata.Name = runtime.ManagedAppResourceName(app)
	managed.Metadata.UID = "managed-non-owner-uid"
	clusterName := runtime.ManagedBackingServiceDeployments(app, managed.Spec.Scheduling)[0].ResourceName
	patches := 0
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == cloudNativePGClusterAPIPath(runtime.NamespaceForTenant(app.TenantID), clusterName):
			return okJSONResponse(fmt.Sprintf(`{"metadata":{"name":%q,"uid":"cluster-uid","resourceVersion":"42","generation":3,"annotations":{"%s":"off"},"ownerReferences":[{"apiVersion":"fugue.pro/v1alpha1","kind":"ManagedApp","name":"other-app","uid":"other-managed-uid"}]},"spec":{"instances":1},"status":{"readyInstances":1}}`, clusterName, runtime.CloudNativePGHibernationAnno)), nil
		case req.Method == http.MethodPatch && req.URL.Path == cloudNativePGClusterAPIPath(runtime.NamespaceForTenant(app.TenantID), clusterName):
			patches++
			return okJSONResponse(`{}`), nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token"}
	statuses, err := (&Service{}).reconcileMissingStoreManagedPostgresLifecycle(context.Background(), client, runtime.NamespaceForTenant(app.TenantID), managed, app)
	mustNoErr(t, err)
	testkit.Requiref(t, patches == 0, "non-owner cluster must never be patched, got %d patches", patches)
	testkit.Requiref(t, !(len(statuses) != 1 || statuses[0].Phase != model.ManagedPostgresRuntimePhaseError || !strings.Contains(statuses[0].Message, "ownership conflict")), "expected ownership-conflict status, got %+v", statuses)
}

func TestManagedAppStatusServingCurrentAllowsTerminalCleanupDuringStatusError(t *testing.T) {
	t.Parallel()

	managed := runtime.ManagedAppObject{Metadata: runtime.ManagedAppMeta{Generation: 7}}
	app := model.App{Spec: model.AppSpec{Replicas: 1}}
	status := runtime.ManagedAppStatus{
		Phase:              runtime.ManagedAppPhaseError,
		DesiredReplicas:    1,
		ReadyReplicas:      1,
		ObservedGeneration: 7,
	}
	testkit.Require(t, managedAppStatusServingCurrent(managed, status, app), "expected a current fully serving workload to permit old terminal-pod cleanup")
	status.ObservedGeneration = 6
	testkit.Require(t, !managedAppStatusServingCurrent(managed, status, app), "expected stale observed status to fail closed")
	status.ObservedGeneration = 7
	status.ReadyReplicas = 0
	testkit.Require(t, !managedAppStatusServingCurrent(managed, status, app), "expected a non-serving workload to fail closed")
}

func TestCurrentZeroDowntimeBlockPrunesOldEvictedPodAfterFreshReadyProof(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.July, 30, 12, 0, 0, 0, time.UTC)
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Replicas: 1}}
	namespace := runtime.NamespaceForTenant(app.TenantID)
	name := runtime.RuntimeAppResourceName(app)
	deployment := kubeDeployment{}
	deployment.Metadata.Name = name
	deployment.Metadata.Generation = 4
	deployment.Status.ObservedGeneration = 4
	deployment.Status.Replicas = 1
	deployment.Status.UpdatedReplicas = 1
	deployment.Status.ReadyReplicas = 1
	deployment.Status.AvailableReplicas = 1

	pod := kubePod{}
	pod.Metadata.Name = "demo-evicted"
	pod.Metadata.CreationTimestamp = now.Add(-49 * time.Hour)
	pod.Metadata.Labels = map[string]string{
		runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue,
		runtime.FugueLabelName:      runtime.RuntimeResourceName(app.Name),
		runtime.FugueLabelAppID:     app.ID,
		runtime.FugueLabelTenantID:  app.TenantID,
	}
	pod.ObservedUID = "pod-uid"
	pod.ObservedOwnerReferences = []kubePodOwnerReference{{
		APIVersion: "apps/v1",
		Kind:       "ReplicaSet",
		Name:       "demo-rs",
		UID:        "rs-uid",
		Controller: true,
	}}
	pod.Status.Phase = "Failed"
	pod.Status.Reason = "Evicted"
	pod.Status.Conditions = []kubePodCondition{{
		Type:               "DisruptionTarget",
		Status:             "True",
		Reason:             "TerminationByKubelet",
		LastTransitionTime: now.Add(-48 * time.Hour),
	}}

	deleted := false
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == deploymentAPIPath(namespace, name):
			payload, err := json.Marshal(deployment)
			mustNoErr(t, err)
			return okJSONResponse(string(payload)), nil
		case req.Method == http.MethodGet && req.URL.Path == "/api/v1/namespaces/"+namespace+"/pods":
			if got := req.URL.Query().Get("labelSelector"); got != managedAppPodLabelSelector(app) {
				t.Fatalf("unexpected pod selector %q", got)
			}
			return okJSONResponse(`{"items":[{"metadata":{"name":"demo-evicted","uid":"pod-uid","creationTimestamp":"2026-07-28T11:00:00Z","labels":{"app.kubernetes.io/managed-by":"fugue","app.kubernetes.io/name":"demo","fugue.pro/app-id":"app_demo","fugue.pro/tenant-id":"tenant_demo"},"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"demo-rs","uid":"rs-uid","controller":true}]},"status":{"phase":"Failed","reason":"Evicted","conditions":[{"type":"DisruptionTarget","status":"True","reason":"TerminationByKubelet","lastTransitionTime":"2026-07-28T12:00:00Z"}]}}]}`), nil
		case req.Method == http.MethodDelete && req.URL.Path == "/api/v1/namespaces/"+namespace+"/pods/"+pod.Metadata.Name:
			var options struct {
				Preconditions struct {
					UID string `json:"uid"`
				} `json:"preconditions"`
			}
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&options))
			if options.Preconditions.UID != pod.ObservedUID {
				t.Fatalf("expected UID precondition %q, got %q", pod.ObservedUID, options.Preconditions.UID)
			}
			deleted = true
			return okJSONResponse(`{}`), nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})
	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   namespace,
	}
	service := &Service{now: func() time.Time { return now }, Logger: log.New(io.Discard, "", 0)}

	mustNoErr(t, service.reconcileCurrentManagedAppZeroDowntimeBlock(context.Background(), client, namespace, app))
	testkit.Require(t, deleted, "expected the proven old Evicted pod to be pruned")
}

func TestCurrentZeroDowntimeBlockSkipsCleanupWithoutFreshReadyProof(t *testing.T) {
	t.Parallel()

	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Replicas: 1}}
	namespace := runtime.NamespaceForTenant(app.TenantID)
	name := runtime.RuntimeAppResourceName(app)
	deployment := kubeDeployment{}
	deployment.Metadata.Name = name
	deployment.Metadata.Generation = 4
	deployment.Status.ObservedGeneration = 3

	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodGet || req.URL.Path != deploymentAPIPath(namespace, name) {
			t.Fatalf("unready proof must not list or delete pods, got %s %s", req.Method, req.URL.String())
		}
		payload, err := json.Marshal(deployment)
		mustNoErr(t, err)
		return okJSONResponse(string(payload)), nil
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", namespace: namespace}
	service := &Service{Logger: log.New(io.Discard, "", 0)}

	mustNoErr(t, service.reconcileCurrentManagedAppZeroDowntimeBlock(context.Background(), client, namespace, app))
}
