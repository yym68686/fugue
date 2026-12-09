package controller

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestManagedPostgresPlacementMutationRejectsPVCOnlyEvidence(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Runtime Alignment Tenant")
	ownedRuntime, _, err := stateStore.CreateRuntime(tenant.ID, "owned-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	if err := stateStore.SyncManagedSharedLocationRuntimes([]map[string]string{{
		runtimepkg.LocationCountryCodeLabelKey: "us",
	}}); err != nil {
		t.Fatalf("sync shared location runtimes: %v", err)
	}

	runtimes, err := stateStore.ListRuntimes("", true)
	mustNoErr(t, err)

	sharedRuntimeID := ""
	for _, runtimeObj := range runtimes {
		if runtimeObj.Type != model.RuntimeTypeManagedShared {
			continue
		}
		if runtimeObj.Labels[runtimepkg.LocationCountryCodeLabelKey] == "us" {
			sharedRuntimeID = runtimeObj.ID
			break
		}
	}
	testkit.Require(t, sharedRuntimeID != "", "expected US managed shared runtime")

	app := model.App{
		ID:       "app_demo",
		TenantID: tenant.ID,
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:latest",
			RuntimeID: ownedRuntime.ID,
			Replicas:  1,
		},
		Bindings: []model.ServiceBinding{
			{
				ID:        "binding_pg",
				TenantID:  tenant.ID,
				AppID:     "app_demo",
				ServiceID: "svc_pg",
				Alias:     "postgres",
			},
		},
		BackingServices: []model.BackingService{
			{
				ID:          "svc_pg",
				TenantID:    tenant.ID,
				ProjectID:   "project_demo",
				OwnerAppID:  "app_demo",
				Name:        "demo-postgres",
				Type:        model.BackingServiceTypePostgres,
				Provisioner: model.BackingServiceProvisionerManaged,
				Status:      model.BackingServiceStatusActive,
				Spec: model.BackingServiceSpec{
					Postgres: &model.AppPostgresSpec{
						Database:    "demo",
						User:        "demo",
						Password:    "secret",
						ServiceName: "demo-postgres",
						RuntimeID:   ownedRuntime.ID,
						Instances:   1,
					},
				},
			},
		},
	}

	namespace := runtimepkg.NamespaceForTenant(app.TenantID)
	clusterName := "demo-postgres"
	primaryPodName := "demo-postgres-2"
	sharedNodeName := "instance-us-1"

	kubeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case cloudNativePGClusterAPIPath(namespace, clusterName):
			if err := json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name": clusterName,
				},
				"spec": map[string]any{
					"instances": 1,
				},
				"status": map[string]any{
					"currentPrimary": primaryPodName,
				},
			}); err != nil {
				t.Fatalf("encode cluster: %v", err)
			}
		case "/api/v1/namespaces/" + namespace + "/pods/" + primaryPodName:
			if err := json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name":              primaryPodName,
					"creationTimestamp": "2026-04-07T00:00:00Z",
				},
				"spec": map[string]any{
					"volumes": []map[string]any{
						{
							"name": "pgdata",
							"persistentVolumeClaim": map[string]any{
								"claimName": primaryPodName,
							},
						},
					},
				},
				"status": map[string]any{
					"phase": "Pending",
				},
			}); err != nil {
				t.Fatalf("encode pod: %v", err)
			}
		case "/api/v1/namespaces/" + namespace + "/persistentvolumeclaims/" + primaryPodName:
			if err := json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name": primaryPodName,
					"annotations": map[string]any{
						pvcSelectedNodeAnnotation: sharedNodeName,
					},
				},
				"spec": map[string]any{
					"volumeName": "pvc-demo",
				},
			}); err != nil {
				t.Fatalf("encode pvc: %v", err)
			}
		case "/api/v1/nodes/" + sharedNodeName:
			if err := json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name": sharedNodeName,
					"labels": map[string]any{
						runtimepkg.SharedPoolLabelKey:          runtimepkg.SharedPoolLabelValue,
						runtimepkg.LocationCountryCodeLabelKey: "us",
						kubeHostnameLabelKey:                   sharedNodeName,
					},
				},
			}); err != nil {
				t.Fatalf("encode node: %v", err)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer kubeServer.Close()

	svc := &Service{
		Store:  stateStore,
		Logger: log.New(io.Discard, "", 0),
		newKubeClient: func(namespace string) (*kubeClient, error) {
			return &kubeClient{
				client:      kubeServer.Client(),
				baseURL:     kubeServer.URL,
				bearerToken: "test",
				namespace:   namespace,
			}, nil
		},
	}

	_, changed, err := svc.managedPostgresPlacementMutationForObservedPrimary(context.Background(), app)
	mustNoErr(t, err)
	testkit.Require(t, !changed, "PVC selected-node evidence must not authorize a placement mutation without a serving Pod/IP witness")
}

func TestObservedManagedPostgresDesiredAppConsumesOfflineFailoverTarget(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Observed Failover Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "demo", "")
	if err := stateStore.SyncManagedSharedLocationRuntimes([]map[string]string{
		{runtimepkg.LocationCountryCodeLabelKey: "jp"},
		{runtimepkg.LocationCountryCodeLabelKey: "us"},
	}); err != nil {
		t.Fatalf("sync managed shared runtimes: %v", err)
	}
	runtimes, err := stateStore.ListRuntimes("", true)
	mustNoErr(t, err)
	sourceRuntimeID := ""
	targetRuntimeID := ""
	for _, runtimeObj := range runtimes {
		if runtimeObj.Type != model.RuntimeTypeManagedShared {
			continue
		}
		switch runtimeObj.Labels[runtimepkg.LocationCountryCodeLabelKey] {
		case "jp":
			sourceRuntimeID = runtimeObj.ID
		case "us":
			targetRuntimeID = runtimeObj.ID
		}
	}
	testkit.Requiref(t, !(sourceRuntimeID == "" || targetRuntimeID == ""), "expected managed shared source/target runtimes, got source=%q target=%q", sourceRuntimeID, targetRuntimeID)

	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: sourceRuntimeID,
		Resources: &model.ResourceSpec{
			CPUMilliCores:   100,
			MemoryMebibytes: 128,
		},
		Postgres: &model.AppPostgresSpec{
			ServiceName:                      "demo-postgres",
			RuntimeID:                        sourceRuntimeID,
			FailoverTargetRuntimeID:          targetRuntimeID,
			Instances:                        2,
			SynchronousReplicas:              1,
			PrimaryPlacementPendingRebalance: true,
			Resources: &model.ResourceSpec{
				CPUMilliCores:   100,
				MemoryMebibytes: 128,
			},
		},
	}, model.AppSource{
		Type:           model.AppSourceTypeGitHubPublic,
		RepoURL:        "https://github.com/example/demo",
		RepoBranch:     "main",
		BuildStrategy:  model.AppBuildStrategyDockerfile,
		DockerfilePath: "Dockerfile",
		CommitSHA:      "head",
	}, model.AppRoute{})
	mustNoErr(t, err)
	if err := stateStore.SyncManagedSharedLocationRuntimes([]map[string]string{
		{runtimepkg.LocationCountryCodeLabelKey: "us"},
	}); err != nil {
		t.Fatalf("resync managed shared runtimes: %v", err)
	}
	sourceRuntime, err := stateStore.GetRuntime(sourceRuntimeID)
	mustNoErr(t, err)
	testkit.Requiref(t, sourceRuntime.Status == model.RuntimeStatusOffline, "expected source runtime offline, got %q", sourceRuntime.Status)
	targetRuntime, err := stateStore.GetRuntime(targetRuntimeID)
	mustNoErr(t, err)
	testkit.Requiref(t, targetRuntime.Status == model.RuntimeStatusActive, "expected target runtime active, got %q", targetRuntime.Status)

	namespace := runtimepkg.NamespaceForTenant(app.TenantID)
	clusterName := "demo-postgres"
	primaryPodName := "demo-postgres-4"
	targetNodeName := "node-target"
	kubeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case cloudNativePGClusterAPIPath(namespace, clusterName):
			if err := json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name": clusterName,
				},
				"spec": map[string]any{
					"instances": 2,
				},
				"status": map[string]any{
					"readyInstances": 2,
					"currentPrimary": primaryPodName,
					"targetPrimary":  primaryPodName,
				},
			}); err != nil {
				t.Fatalf("encode cluster: %v", err)
			}
		case "/api/v1/namespaces/" + namespace + "/pods/" + primaryPodName:
			if err := json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name": primaryPodName,
				},
				"spec": map[string]any{
					"nodeName": targetNodeName,
				},
				"status": map[string]any{
					"phase":      "Running",
					"podIP":      "10.42.0.44",
					"conditions": []map[string]any{{"type": "Ready", "status": "True"}},
				},
			}); err != nil {
				t.Fatalf("encode pod: %v", err)
			}
		case "/api/v1/nodes/" + targetNodeName:
			if err := json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name": targetNodeName,
					"labels": map[string]any{
						runtimepkg.RuntimeIDLabelKey: targetRuntime.ID,
						kubeHostnameLabelKey:         targetNodeName,
					},
				},
			}); err != nil {
				t.Fatalf("encode node: %v", err)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer kubeServer.Close()

	svc := &Service{
		Store:  stateStore,
		Logger: log.New(io.Discard, "", 0),
		newKubeClient: func(namespace string) (*kubeClient, error) {
			return &kubeClient{
				client:      kubeServer.Client(),
				baseURL:     kubeServer.URL,
				bearerToken: "test",
				namespace:   namespace,
			}, nil
		},
	}

	updatedApp, changed, err := svc.observedManagedPostgresDesiredApp(context.Background(), app)
	mustNoErr(t, err)
	testkit.Require(t, changed, "expected observed managed postgres desired app to change state")

	postgres := store.OwnedManagedPostgresSpec(updatedApp)
	testkit.Require(t, postgres != nil, "expected updated app to retain managed postgres")
	if got := postgres.RuntimeID; got != targetRuntime.ID {
		t.Fatalf("expected postgres runtime %q, got %q", targetRuntime.ID, got)
	}
	if got := postgres.FailoverTargetRuntimeID; got != "" {
		t.Fatalf("expected failover target to be cleared, got %q", got)
	}
	if got := postgres.Instances; got != 1 {
		t.Fatalf("expected instances=1, got %d", got)
	}
	if got := postgres.SynchronousReplicas; got != 0 {
		t.Fatalf("expected synchronous replicas=0, got %d", got)
	}
	testkit.Require(t, !postgres.PrimaryPlacementPendingRebalance, "expected placement pending rebalance to be cleared")
	if got := postgres.PrimaryNodeName; got != targetNodeName {
		t.Fatalf("expected primary node %q, got %q", targetNodeName, got)
	}

	storedApp, err := stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	storedPostgres := store.OwnedManagedPostgresSpec(storedApp)
	testkit.Require(t, storedPostgres != nil, "expected stored app to retain managed postgres")
	if got := storedPostgres.RuntimeID; got != targetRuntime.ID {
		t.Fatalf("expected stored postgres runtime %q, got %q", targetRuntime.ID, got)
	}
	if got := storedPostgres.FailoverTargetRuntimeID; got != "" {
		t.Fatalf("expected stored failover target cleared, got %q", got)
	}
}

func TestObservedManagedPostgresDesiredAppCorrectsBoundSameRuntimeNode(t *testing.T) {
	t.Parallel()

	stateStore, app, service, runtimeObj := newBoundManagedPostgresPlacementControllerFixture(t)
	svc := managedPostgresPlacementControllerService(t, stateStore, app, service, runtimeObj.ID, "node-current")

	updated, changed, err := svc.observedManagedPostgresDesiredApp(context.Background(), app)
	mustNoErr(t, err)
	testkit.Require(t, changed, "expected same-runtime primary node correction")
	if updated.Spec.Postgres != nil {
		t.Fatalf("bound correction leaked postgres into app spec: %+v", updated.Spec.Postgres)
	}
	postgres := store.OwnedManagedPostgresSpec(updated)
	testkit.Requiref(t, !(postgres == nil || postgres.RuntimeID != runtimeObj.ID || postgres.PrimaryNodeName != "node-current"), "bound correction did not persist exact runtime/node: %+v", postgres)
	storedService, err := stateStore.GetBackingService(service.ID)
	mustNoErr(t, err)
	if got := storedService.Spec.Postgres.PrimaryNodeName; got != "node-current" {
		t.Fatalf("stored bound primary node = %q, want node-current", got)
	}
}

func TestObservedManagedPostgresDesiredAppRejectsUnconsumedRuntimeMismatch(t *testing.T) {
	t.Parallel()

	stateStore, app, service, sourceRuntime := newBoundManagedPostgresPlacementControllerFixture(t)
	observedRuntime, _, err := stateStore.CreateRuntime(app.TenantID, "observed-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	svc := managedPostgresPlacementControllerService(t, stateStore, app, service, observedRuntime.ID, "node-observed")

	updated, changed, err := svc.observedManagedPostgresDesiredApp(context.Background(), app)
	mustNoErr(t, err)
	testkit.Requiref(t, !changed, "runtime mismatch without legal failover consumption changed app: %+v", updated)
	storedService, err := stateStore.GetBackingService(service.ID)
	mustNoErr(t, err)
	if got := storedService.Spec.Postgres.RuntimeID; got != sourceRuntime.ID {
		t.Fatalf("rejected runtime mismatch changed desired runtime to %q", got)
	}
	if got := storedService.Spec.Postgres.PrimaryNodeName; got != "node-stored" {
		t.Fatalf("rejected runtime mismatch copied cross-runtime node %q", got)
	}
}

func TestAppWithBackingServicePostgresKeepsSwitchoverStageEphemeral(t *testing.T) {
	t.Parallel()

	stateStore, app, service, _ := newBoundManagedPostgresPlacementControllerFixture(t)
	stage := *model.CloneAppPostgresSpec(service.Spec.Postgres)
	stage.FailoverTargetRuntimeID = "runtime-target"
	stage.Instances = 2
	stage.SynchronousReplicas = 1
	rendered, err := appWithBackingServicePostgres(service.ID, app, stage)
	mustNoErr(t, err)
	renderedPostgres := store.OwnedManagedPostgresSpec(rendered)
	testkit.Requiref(t, !(renderedPostgres == nil || renderedPostgres.FailoverTargetRuntimeID != stage.FailoverTargetRuntimeID), "rendered stage did not contain target state: %+v", renderedPostgres)
	stored, err := stateStore.GetBackingService(service.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(stored.Spec.Postgres.FailoverTargetRuntimeID != "" || stored.Spec.Postgres.Instances != service.Spec.Postgres.Instances), "ephemeral stage changed persisted backing service: %+v", stored.Spec.Postgres)
}

func newBoundManagedPostgresPlacementControllerFixture(
	t *testing.T,
) (*store.Store, model.App, model.BackingService, model.Runtime) {
	t.Helper()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Bound Placement")
	project := mustCreateProject(t, stateStore, tenant.ID, "bound-placement", "")
	runtimeObj, _, err := stateStore.CreateRuntime(tenant.ID, "source-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	app, err := stateStore.CreateApp(tenant.ID, project.ID, "bound-placement", "", model.AppSpec{
		Image: "ghcr.io/example/bound:1", Replicas: 1, RuntimeID: runtimeObj.ID,
	})
	mustNoErr(t, err)
	service, err := stateStore.CreateBackingService(tenant.ID, project.ID, "bound-postgres", "", model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{
			Database: "bound", User: "bound", Password: "secret", ServiceName: "bound-postgres",
			RuntimeID: runtimeObj.ID, PrimaryNodeName: "node-stored", StorageSize: "1Gi", Instances: 1,
		},
	})
	mustNoErr(t, err)
	if _, err := stateStore.BindBackingService(tenant.ID, app.ID, service.ID, "postgres", nil); err != nil {
		t.Fatalf("bind placement service: %v", err)
	}
	app, err = stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	return stateStore, app, service, runtimeObj
}

func managedPostgresPlacementControllerService(
	t *testing.T,
	stateStore *store.Store,
	app model.App,
	service model.BackingService,
	observedRuntimeID, observedNodeName string,
) *Service {
	t.Helper()
	namespace := runtimepkg.NamespaceForTenant(app.TenantID)
	clusterName := model.NormalizePostgresServiceName(service.Spec.Postgres.ServiceName, "")
	primaryPod := clusterName + "-1"
	primaryIP := "10.42.0.51"
	kubeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case cloudNativePGClusterAPIPath(namespace, clusterName):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"name": clusterName},
				"spec":     map[string]any{"instances": 1},
				"status": map[string]any{
					"readyInstances": 1, "currentPrimary": primaryPod, "targetPrimary": primaryPod,
				},
			})
		case "/api/v1/namespaces/" + namespace + "/pods/" + primaryPod:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"name": primaryPod},
				"spec":     map[string]any{"nodeName": observedNodeName},
				"status": map[string]any{
					"phase": "Running", "podIP": primaryIP,
					"conditions": []map[string]any{{"type": "Ready", "status": "True"}},
				},
			})
		case "/api/v1/nodes/" + observedNodeName:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name":   observedNodeName,
					"labels": map[string]any{runtimepkg.RuntimeIDLabelKey: observedRuntimeID},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(kubeServer.Close)
	return &Service{
		Store: stateStore, Logger: log.New(io.Discard, "", 0),
		newKubeClient: func(namespace string) (*kubeClient, error) {
			return &kubeClient{
				client: kubeServer.Client(), baseURL: kubeServer.URL, bearerToken: "test", namespace: namespace,
			}, nil
		},
	}
}

func TestExecuteManagedOperationDeployDoesNotConsumeLivePostgresPlacement(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Deploy Alignment Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "demo", "")
	ownedRuntime, _, err := stateStore.CreateRuntime(tenant.ID, "owned-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	if err := stateStore.SyncManagedSharedLocationRuntimes([]map[string]string{{
		runtimepkg.LocationCountryCodeLabelKey: "us",
	}}); err != nil {
		t.Fatalf("sync shared location runtimes: %v", err)
	}

	runtimes, err := stateStore.ListRuntimes("", true)
	mustNoErr(t, err)
	sharedRuntimeID := ""
	for _, runtimeObj := range runtimes {
		if runtimeObj.Type != model.RuntimeTypeManagedShared {
			continue
		}
		if runtimeObj.Labels[runtimepkg.LocationCountryCodeLabelKey] == "us" {
			sharedRuntimeID = runtimeObj.ID
			break
		}
	}
	testkit.Require(t, sharedRuntimeID != "", "expected US managed shared runtime")

	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:old",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: ownedRuntime.ID,
		Postgres: &model.AppPostgresSpec{
			ServiceName: "demo-postgres",
			RuntimeID:   ownedRuntime.ID,
			Instances:   1,
		},
	}, model.AppSource{
		Type:           model.AppSourceTypeGitHubPublic,
		RepoURL:        "https://github.com/example/demo",
		RepoBranch:     "main",
		BuildStrategy:  model.AppBuildStrategyDockerfile,
		DockerfilePath: "Dockerfile",
		ComposeService: "web",
		CommitSHA:      "oldcommit",
	}, model.AppRoute{})
	mustNoErr(t, err)

	desiredSpec := app.Spec
	desiredSpec.Image = "ghcr.io/example/demo:new"
	desiredSource := *app.Source
	desiredSource.ComposeService = "api"
	desiredSource.CommitSHA = "newcommit"

	op, err := stateStore.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &desiredSpec,
		DesiredSource: &desiredSource,
	})
	mustNoErr(t, err)

	op, claimed, err := stateStore.TryClaimPendingOperation(op.ID)
	testkit.Requiref(t, !(err != nil || !claimed), "claim deploy op: claimed=%v err=%v", claimed, err)

	namespace := runtimepkg.NamespaceForTenant(app.TenantID)
	clusterName := "demo-postgres"
	primaryPodName := "demo-postgres-2"
	sharedNodeName := "instance-us-1"
	kubeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case cloudNativePGClusterAPIPath(namespace, clusterName):
			if err := json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name": clusterName,
				},
				"spec": map[string]any{
					"instances": 1,
				},
				"status": map[string]any{
					"currentPrimary": primaryPodName,
				},
			}); err != nil {
				t.Fatalf("encode cluster: %v", err)
			}
		case "/api/v1/namespaces/" + namespace + "/pods/" + primaryPodName:
			if err := json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name":              primaryPodName,
					"creationTimestamp": "2026-04-07T00:00:00Z",
				},
				"spec": map[string]any{
					"nodeName": sharedNodeName,
				},
				"status": map[string]any{
					"phase": "Running",
				},
			}); err != nil {
				t.Fatalf("encode pod: %v", err)
			}
		case "/api/v1/nodes/" + sharedNodeName:
			if err := json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name": sharedNodeName,
					"labels": map[string]any{
						runtimepkg.SharedPoolLabelKey:          runtimepkg.SharedPoolLabelValue,
						runtimepkg.LocationCountryCodeLabelKey: "us",
						kubeHostnameLabelKey:                   sharedNodeName,
					},
				},
			}); err != nil {
				t.Fatalf("encode node: %v", err)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer kubeServer.Close()

	svc := &Service{
		Store:    stateStore,
		Renderer: runtimepkg.Renderer{BaseDir: t.TempDir()},
		Logger:   log.New(io.Discard, "", 0),
		newKubeClient: func(namespace string) (*kubeClient, error) {
			return &kubeClient{
				client:      kubeServer.Client(),
				baseURL:     kubeServer.URL,
				bearerToken: "test",
				namespace:   namespace,
			}, nil
		},
	}

	mustNoErr(t, svc.executeManagedOperation(context.Background(), op))

	completedOp, err := stateStore.GetOperation(op.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, completedOp.Status == model.OperationStatusCompleted, "expected completed deploy op, got %q", completedOp.Status)

	storedApp, err := stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Require(t, storedApp.Source != nil, "expected deployed app source to be preserved")
	if got := storedApp.Source.CommitSHA; got != "newcommit" {
		t.Fatalf("expected app source commit newcommit, got %q", got)
	}
	if got := storedApp.Source.ComposeService; got != "api" {
		t.Fatalf("expected app compose service api, got %q", got)
	}
	ownedPostgres := store.OwnedManagedPostgresSpec(storedApp)
	testkit.Require(t, ownedPostgres != nil, "expected deployed app postgres backing service to be preserved")
	if got := ownedPostgres.RuntimeID; got != ownedRuntime.ID {
		t.Fatalf("active deploy consumed live postgres runtime %q; want stored runtime %q", got, ownedRuntime.ID)
	}

	manifestBytes, err := os.ReadFile(completedOp.ManifestPath)
	mustNoErr(t, err)
	manifest := string(manifestBytes)
	wantAlias := runtimepkg.ComposeServiceAliasName(app.ProjectID, "api")
	testkit.Requiref(t, strings.Contains(manifest, "name: "+wantAlias), "expected rendered manifest to include desired compose alias %q, got:\n%s", wantAlias, manifest)
	oldAlias := runtimepkg.ComposeServiceAliasName(app.ProjectID, "web")
	testkit.Requiref(t, !(oldAlias != "" && strings.Contains(manifest, "name: "+oldAlias)), "expected rendered manifest to stop using old compose alias %q", oldAlias)
}
