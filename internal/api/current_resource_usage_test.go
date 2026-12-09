package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestCurrentResourceUsageIsAggregatedAcrossNodesForAppsAndBackingServices(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Resource Usage Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	raiseManagedTestCap(t, s, tenant.ID)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "viewer", []string{"project.write"})

	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  2,
		RuntimeID: tenantSharedRuntimeID,
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
		},
	})
	mustNoErr(t, err)
	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(app.BackingServices) == 1, "expected one backing service, got %d", len(app.BackingServices))
	service := app.BackingServices[0]
	namespace := runtime.NamespaceForTenant(tenant.ID)

	kubeServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name": "node-a",
						},
						"status": map[string]any{
							"conditions": []map[string]string{
								{"type": "Ready", "status": "True"},
							},
						},
					},
					{
						"metadata": map[string]any{
							"name": "node-b",
						},
						"status": map[string]any{
							"conditions": []map[string]string{
								{"type": "Ready", "status": "True"},
							},
						},
					},
				},
			})
		case "/api/v1/persistentvolumes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					persistentVolumeFixture(namespace, "demo-shared-data", "local.csi.openebs.io"),
					persistentVolumeFixture(namespace, "demo-extra-data", "local.csi.openebs.io"),
					persistentVolumeFixture(namespace, "demo-postgres-data", "local.csi.openebs.io"),
				},
			})
		case "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name":      "demo-6c8f4f5d4f-a1",
							"namespace": namespace,
							"labels": map[string]string{
								runtime.FugueLabelName:      "demo",
								runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue,
								runtime.FugueLabelAppID:     app.ID,
							},
						},
						"spec": map[string]any{
							"nodeName": "node-a",
						},
						"status": map[string]any{
							"phase": "Running",
						},
					},
					{
						"metadata": map[string]any{
							"name":      "demo-6c8f4f5d4f-b2",
							"namespace": namespace,
							"labels": map[string]string{
								runtime.FugueLabelName:      "demo",
								runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue,
								runtime.FugueLabelAppID:     app.ID,
							},
						},
						"spec": map[string]any{
							"nodeName": "node-b",
						},
						"status": map[string]any{
							"phase": "Running",
						},
					},
					{
						"metadata": map[string]any{
							"name":      "demo-postgres-7f9d8c6d5d-p1",
							"namespace": namespace,
							"labels": map[string]string{
								runtime.FugueLabelName:             service.Spec.Postgres.ServiceName,
								runtime.FugueLabelManagedBy:        runtime.FugueLabelManagedByValue,
								runtime.FugueLabelComponent:        "postgres",
								runtime.FugueLabelBackingServiceID: service.ID,
							},
						},
						"spec": map[string]any{
							"nodeName": "node-b",
						},
						"status": map[string]any{
							"phase": "Running",
						},
					},
				},
			})
		case "/api/v1/nodes/node-a/proxy/stats/summary":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"node": map[string]any{
					"nodeName": "node-a",
				},
				"pods": []map[string]any{
					{
						"podRef": map[string]any{
							"name":      "demo-6c8f4f5d4f-a1",
							"namespace": namespace,
						},
						"cpu": map[string]any{
							"usageNanoCores": 300_000_000,
						},
						"memory": map[string]any{
							"workingSetBytes": 256 * 1024 * 1024,
						},
						"ephemeral-storage": map[string]any{
							"usedBytes": 1 * 1024 * 1024 * 1024,
						},
						"volume": []map[string]any{
							{
								"name": "shared-data",
								"pvcRef": map[string]any{
									"name":      "demo-shared-data",
									"namespace": namespace,
								},
								"usedBytes":     3 * 1024 * 1024 * 1024,
								"capacityBytes": 10 * 1024 * 1024 * 1024,
							},
							{
								"name": "extra-data",
								"pvcRef": map[string]any{
									"name": "demo-extra-data",
								},
								"usedBytes":     1 * 1024 * 1024 * 1024,
								"capacityBytes": 2 * 1024 * 1024 * 1024,
							},
							{
								"name":          "cache",
								"usedBytes":     8 * 1024 * 1024 * 1024,
								"capacityBytes": 10 * 1024 * 1024 * 1024,
							},
						},
					},
				},
			})
		case "/api/v1/nodes/node-b/proxy/stats/summary":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"node": map[string]any{
					"nodeName": "node-b",
				},
				"pods": []map[string]any{
					{
						"podRef": map[string]any{
							"name":      "demo-6c8f4f5d4f-b2",
							"namespace": namespace,
						},
						"cpu": map[string]any{
							"usageNanoCores": 450_000_000,
						},
						"memory": map[string]any{
							"workingSetBytes": 384 * 1024 * 1024,
						},
						"ephemeral-storage": map[string]any{
							"usedBytes": 2 * 1024 * 1024 * 1024,
						},
						"volume": []map[string]any{
							{
								"name": "shared-data",
								"pvcRef": map[string]any{
									"name":      "demo-shared-data",
									"namespace": namespace,
								},
								"usedBytes":     4 * 1024 * 1024 * 1024,
								"capacityBytes": 10 * 1024 * 1024 * 1024,
							},
						},
					},
					{
						"podRef": map[string]any{
							"name":      "demo-postgres-7f9d8c6d5d-p1",
							"namespace": namespace,
						},
						"cpu": map[string]any{
							"usageNanoCores": 200_000_000,
						},
						"memory": map[string]any{
							"workingSetBytes": 128 * 1024 * 1024,
						},
						"ephemeral-storage": map[string]any{
							"usedBytes": 4 * 1024 * 1024 * 1024,
						},
						"volume": []map[string]any{
							{
								"name": "database",
								"pvcRef": map[string]any{
									"name":      "demo-postgres-data",
									"namespace": namespace,
								},
								"availableBytes": 7 * 1024 * 1024 * 1024,
								"capacityBytes":  20 * 1024 * 1024 * 1024,
							},
						},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer kubeServer.Close()

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps", apiKey, nil, http.StatusOK)
	var listAppsResponse struct {
		Apps []model.App `json:"apps"`
	}
	mustDecodeJSON(t, recorder, &listAppsResponse)
	testkit.Requiref(t, len(listAppsResponse.Apps) == 1, "expected one app, got %#v", listAppsResponse.Apps)
	assertResourceUsageWithPersistentStorage(t, listAppsResponse.Apps[0].CurrentResourceUsage, 750, 640*1024*1024, 3*1024*1024*1024, 5*1024*1024*1024, 12*1024*1024*1024)
	if len(listAppsResponse.Apps[0].BackingServices) != 1 {
		t.Fatalf("expected one nested backing service, got %#v", listAppsResponse.Apps[0].BackingServices)
	}
	assertResourceUsageWithPersistentStorage(t, listAppsResponse.Apps[0].BackingServices[0].CurrentResourceUsage, 200, 128*1024*1024, 4*1024*1024*1024, 13*1024*1024*1024, 20*1024*1024*1024)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID, apiKey, nil, http.StatusOK)
	var getAppResponse struct {
		App model.App `json:"app"`
	}
	mustDecodeJSON(t, recorder, &getAppResponse)
	assertResourceUsageWithPersistentStorage(t, getAppResponse.App.CurrentResourceUsage, 750, 640*1024*1024, 3*1024*1024*1024, 5*1024*1024*1024, 12*1024*1024*1024)
	assertResourceUsageWithPersistentStorage(t, getAppResponse.App.BackingServices[0].CurrentResourceUsage, 200, 128*1024*1024, 4*1024*1024*1024, 13*1024*1024*1024, 20*1024*1024*1024)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/console/projects/"+project.ID, apiKey, nil, http.StatusOK)
	var consoleProjectResponse struct {
		Apps []model.App `json:"apps"`
	}
	mustDecodeJSON(t, recorder, &consoleProjectResponse)
	testkit.Requiref(t, !(len(consoleProjectResponse.Apps) != 1 || len(consoleProjectResponse.Apps[0].BackingServices) != 1), "expected one console app with one backing service, got %#v", consoleProjectResponse.Apps)
	assertResourceUsageWithPersistentStorage(t, consoleProjectResponse.Apps[0].CurrentResourceUsage, 750, 640*1024*1024, 3*1024*1024*1024, 5*1024*1024*1024, 12*1024*1024*1024)
	assertResourceUsageWithPersistentStorage(t, consoleProjectResponse.Apps[0].BackingServices[0].CurrentResourceUsage, 200, 128*1024*1024, 4*1024*1024*1024, 13*1024*1024*1024, 20*1024*1024*1024)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/bindings", apiKey, nil, http.StatusOK)
	var bindingsResponse struct {
		BackingServices []model.BackingService `json:"backing_services"`
	}
	mustDecodeJSON(t, recorder, &bindingsResponse)
	testkit.Requiref(t, len(bindingsResponse.BackingServices) == 1, "expected one binding backing service, got %#v", bindingsResponse.BackingServices)
	assertResourceUsageWithPersistentStorage(t, bindingsResponse.BackingServices[0].CurrentResourceUsage, 200, 128*1024*1024, 4*1024*1024*1024, 13*1024*1024*1024, 20*1024*1024*1024)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/backing-services", apiKey, nil, http.StatusOK)
	var listServicesResponse struct {
		BackingServices []model.BackingService `json:"backing_services"`
	}
	mustDecodeJSON(t, recorder, &listServicesResponse)
	testkit.Requiref(t, len(listServicesResponse.BackingServices) == 1, "expected one backing service, got %#v", listServicesResponse.BackingServices)
	assertResourceUsageWithPersistentStorage(t, listServicesResponse.BackingServices[0].CurrentResourceUsage, 200, 128*1024*1024, 4*1024*1024*1024, 13*1024*1024*1024, 20*1024*1024*1024)
}

func persistentVolumeFixture(namespace, claimName, provisioner string) map[string]any {
	return map[string]any{
		"metadata": map[string]any{
			"name": "pv-" + claimName,
			"annotations": map[string]string{
				"pv.kubernetes.io/provisioned-by": provisioner,
			},
		},
		"spec": map[string]any{
			"claimRef": map[string]string{
				"namespace": namespace,
				"name":      claimName,
			},
		},
		"status": map[string]string{"phase": "Bound"},
	}
}

func assertResourceUsageWithPersistentStorage(t *testing.T, usage *model.ResourceUsage, cpuMilliCores, memoryBytes, ephemeralStorageBytes, persistentStorageUsedBytes, persistentStorageCapacityBytes int64) {
	t.Helper()

	assertResourceUsage(t, usage, cpuMilliCores, memoryBytes, ephemeralStorageBytes)
	testkit.Requiref(t, !(usage.PersistentStorageUsedBytes == nil || *usage.PersistentStorageUsedBytes != persistentStorageUsedBytes), "expected persistent_storage_used_bytes=%d, got %#v", persistentStorageUsedBytes, usage)
	testkit.Requiref(t, !(usage.PersistentStorageCapacityBytes == nil || *usage.PersistentStorageCapacityBytes != persistentStorageCapacityBytes), "expected persistent_storage_capacity_bytes=%d, got %#v", persistentStorageCapacityBytes, usage)
}

func assertResourceUsage(t *testing.T, usage *model.ResourceUsage, cpuMilliCores, memoryBytes, ephemeralStorageBytes int64) {
	t.Helper()

	testkit.Require(t, usage != nil, "expected current_resource_usage to be populated")
	testkit.Requiref(t, !(usage.CPUMilliCores == nil || *usage.CPUMilliCores != cpuMilliCores), "expected cpu_millicores=%d, got %#v", cpuMilliCores, usage)
	testkit.Requiref(t, !(usage.MemoryBytes == nil || *usage.MemoryBytes != memoryBytes), "expected memory_bytes=%d, got %#v", memoryBytes, usage)
	testkit.Requiref(t, !(usage.EphemeralStorageBytes == nil || *usage.EphemeralStorageBytes != ephemeralStorageBytes), "expected ephemeral_storage_bytes=%d, got %#v", ephemeralStorageBytes, usage)
}

func TestListAppsAllowsSkippingOptionalOverlays(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Overlay Skip Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "viewer", []string{"project.write"})
	if _, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:    "ghcr.io/example/demo:latest",
		Ports:    []int{8080},
		Replicas: 1,
	}); err != nil {
		t.Fatalf("create app: %v", err)
	}

	managedStatusCalls := 0
	clusterInventoryCalls := 0

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	server.newManagedAppStatusClient = func() (*managedAppStatusClient, error) {
		managedStatusCalls++
		return nil, errors.New("unexpected managed status lookup")
	}
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		clusterInventoryCalls++
		return nil, errors.New("unexpected cluster inventory lookup")
	}

	recorder := performJSONRequest(
		t,
		server,
		http.MethodGet,
		"/v1/apps?include_live_status=false&include_resource_usage=false",
		apiKey,
		nil,
	)
	mustStatus(t, recorder, http.StatusOK)

	testkit.Requiref(t, managedStatusCalls == 0, "expected managed status overlay to be skipped, got %d calls", managedStatusCalls)
	testkit.Requiref(t, clusterInventoryCalls == 0, "expected resource usage overlay to be skipped, got %d calls", clusterInventoryCalls)

	var response struct {
		Apps []model.App `json:"apps"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, len(response.Apps) == 1, "expected one app, got %#v", response.Apps)
	if response.Apps[0].CurrentResourceUsage != nil {
		t.Fatalf("expected current_resource_usage to be omitted when disabled, got %#v", response.Apps[0].CurrentResourceUsage)
	}

	serverTiming := recorder.Header().Get("Server-Timing")
	testkit.Requiref(t, strings.Contains(serverTiming, "store_apps;dur="), "expected store_apps timing metric, got %q", serverTiming)
	testkit.Requiref(t, !strings.Contains(serverTiming, "live_status;dur="), "expected live_status timing metric to be absent, got %q", serverTiming)
	testkit.Requiref(t, !strings.Contains(serverTiming, "resource_usage;dur="), "expected resource_usage timing metric to be absent, got %q", serverTiming)
}

func TestListAppsSkipsLiveStatusOverlayByDefault(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Default Overlay Skip Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "viewer", []string{"project.write"})
	if _, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:    "ghcr.io/example/demo:latest",
		Ports:    []int{8080},
		Replicas: 1,
	}); err != nil {
		t.Fatalf("create app: %v", err)
	}

	managedStatusCalls := 0

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	server.newManagedAppStatusClient = func() (*managedAppStatusClient, error) {
		managedStatusCalls++
		return nil, errors.New("unexpected managed status lookup")
	}

	recorder := performJSONRequest(
		t,
		server,
		http.MethodGet,
		"/v1/apps?include_resource_usage=false",
		apiKey,
		nil,
	)
	mustStatus(t, recorder, http.StatusOK)

	testkit.Requiref(t, managedStatusCalls == 0, "expected managed status overlay to be skipped by default, got %d calls", managedStatusCalls)

	serverTiming := recorder.Header().Get("Server-Timing")
	testkit.Requiref(t, !strings.Contains(serverTiming, "live_status;dur="), "expected live_status timing metric to be absent by default, got %q", serverTiming)
}
