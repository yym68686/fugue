package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/runtime"
)

func TestListClusterNodesIncludesMetricsConditionsAndWorkloads(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}

	tenant, err := s.CreateTenant("Cluster Nodes Tenant")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	project, err := s.CreateProject(tenant.ID, "apps", "")
	if err != nil {
		t.Fatalf("create project: %v", err)
	}
	_, nodeSecret, err := s.CreateNodeKey(tenant.ID, "cluster-node")
	if err != nil {
		t.Fatalf("create node key: %v", err)
	}
	_, runtimeObj, err := s.BootstrapClusterNode(nodeSecret, "worker-1", "https://worker-1.example.com", map[string]string{"zone": "test-a"}, "", "")
	if err != nil {
		t.Fatalf("bootstrap cluster node: %v", err)
	}
	_, apiKey, err := s.CreateAPIKey(tenant.ID, "viewer", []string{"project.write"})
	if err != nil {
		t.Fatalf("create api key: %v", err)
	}
	raiseManagedTestCap(t, s, tenant.ID)
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: runtimeObj.ID,
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
		},
	})
	if err != nil {
		t.Fatalf("create app: %v", err)
	}
	app, err = s.GetApp(app.ID)
	if err != nil {
		t.Fatalf("get app: %v", err)
	}
	if len(app.BackingServices) != 1 {
		t.Fatalf("expected one backing service, got %d", len(app.BackingServices))
	}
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
							"name":              "worker-1",
							"creationTimestamp": "2026-03-25T00:00:00Z",
							"labels": map[string]string{
								"node-role.kubernetes.io/worker": "",
								"topology.kubernetes.io/region":  "ap-southeast-1",
								"topology.kubernetes.io/zone":    "ap-southeast-1a",
							},
						},
						"status": map[string]any{
							"addresses": []map[string]string{
								{"type": "InternalIP", "address": "10.0.0.10"},
								{"type": "ExternalIP", "address": "203.0.113.10"},
							},
							"conditions": []map[string]string{
								{
									"type":               "Ready",
									"status":             "True",
									"reason":             "KubeletReady",
									"message":            "kubelet is posting ready status",
									"lastTransitionTime": "2026-03-25T00:01:00Z",
								},
								{
									"type":               "MemoryPressure",
									"status":             "False",
									"reason":             "KubeletHasSufficientMemory",
									"message":            "kubelet has sufficient memory available",
									"lastTransitionTime": "2026-03-25T00:01:00Z",
								},
								{
									"type":               "DiskPressure",
									"status":             "False",
									"reason":             "KubeletHasNoDiskPressure",
									"message":            "kubelet has no disk pressure",
									"lastTransitionTime": "2026-03-25T00:01:00Z",
								},
								{
									"type":               "PIDPressure",
									"status":             "True",
									"reason":             "KubeletHasInsufficientPID",
									"message":            "kubelet has insufficient PID available",
									"lastTransitionTime": "2026-03-25T00:01:00Z",
								},
							},
							"capacity": map[string]string{
								"cpu":               "4",
								"memory":            "16Gi",
								"ephemeral-storage": "200Gi",
							},
							"allocatable": map[string]string{
								"cpu":               "3900m",
								"memory":            "15Gi",
								"ephemeral-storage": "180Gi",
							},
							"nodeInfo": map[string]string{
								"kubeletVersion":          "v1.32.2",
								"osImage":                 "Ubuntu 24.04.1 LTS",
								"kernelVersion":           "6.8.0",
								"containerRuntimeVersion": "containerd://2.0.0",
							},
						},
					},
				},
			})
		case "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name":      "demo-7b95d6b54f-z2f4g",
							"namespace": namespace,
							"labels": map[string]string{
								"app.kubernetes.io/name":       "demo",
								"app.kubernetes.io/managed-by": "fugue",
							},
						},
						"spec": map[string]any{
							"nodeName": "worker-1",
							"containers": []map[string]any{
								{
									"name": "demo",
									"resources": map[string]any{
										"requests": map[string]string{
											"cpu":               "100m",
											"memory":            "128Mi",
											"ephemeral-storage": "32Mi",
										},
									},
								},
							},
						},
						"status": map[string]any{
							"phase": "Running",
						},
					},
					{
						"metadata": map[string]any{
							"name":      "demo-postgres-65b74ff98f-9hf6x",
							"namespace": namespace,
							"labels": map[string]string{
								"app.kubernetes.io/name":       service.Spec.Postgres.ServiceName,
								"app.kubernetes.io/managed-by": "fugue",
								"app.kubernetes.io/component":  "postgres",
							},
						},
						"spec": map[string]any{
							"nodeName": "worker-1",
							"containers": []map[string]any{
								{
									"name": "postgres",
									"resources": map[string]any{
										"requests": map[string]string{
											"cpu":    "250m",
											"memory": "512Mi",
										},
									},
								},
							},
						},
						"status": map[string]any{
							"phase": "Running",
						},
					},
				},
			})
		case "/api/v1/nodes/worker-1/proxy/stats/summary":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"pods": []map[string]any{
					{
						"podRef": map[string]string{"namespace": namespace, "name": "demo-7b95d6b54f-z2f4g"},
						"cpu":    map[string]uint64{"usageNanoCores": 20_000_000},
						"memory": map[string]uint64{"workingSetBytes": 96 << 20},
					},
					{
						"podRef": map[string]string{"namespace": namespace, "name": "demo-postgres-65b74ff98f-9hf6x"},
						"cpu":    map[string]uint64{"usageNanoCores": 130_000_000},
						"memory": map[string]uint64{"workingSetBytes": 384 << 20},
					},
				},
				"node": map[string]any{
					"nodeName": "worker-1",
					"cpu": map[string]any{
						"usageNanoCores": 1_750_000_000,
					},
					"memory": map[string]any{
						"workingSetBytes": 8 * 1024 * 1024 * 1024,
					},
					"fs": map[string]any{
						"capacityBytes": 200 * 1024 * 1024 * 1024,
						"usedBytes":     50 * 1024 * 1024 * 1024,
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

	recorder := performJSONRequest(t, server, http.MethodGet, "/v1/cluster/nodes", apiKey, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d body=%s", http.StatusOK, recorder.Code, recorder.Body.String())
	}

	var response struct {
		ClusterNodes []model.ClusterNode `json:"cluster_nodes"`
	}
	mustDecodeJSON(t, recorder, &response)

	if len(response.ClusterNodes) != 1 {
		t.Fatalf("expected one cluster node, got %d", len(response.ClusterNodes))
	}
	node := response.ClusterNodes[0]

	if node.Name != "worker-1" {
		t.Fatalf("expected worker-1, got %q", node.Name)
	}
	if node.Status != "ready" {
		t.Fatalf("expected ready status, got %q", node.Status)
	}
	if node.Region != "ap-southeast-1" {
		t.Fatalf("expected region ap-southeast-1, got %q", node.Region)
	}
	if node.Zone != "ap-southeast-1a" {
		t.Fatalf("expected zone ap-southeast-1a, got %q", node.Zone)
	}
	if node.PublicIP != "203.0.113.10" {
		t.Fatalf("expected public ip 203.0.113.10, got %q", node.PublicIP)
	}
	if node.RuntimeID != runtimeObj.ID {
		t.Fatalf("expected runtime id %q, got %q", runtimeObj.ID, node.RuntimeID)
	}
	if node.TenantID != tenant.ID {
		t.Fatalf("expected tenant id %q, got %q", tenant.ID, node.TenantID)
	}

	if got := node.Conditions["MemoryPressure"].Status; got != "false" {
		t.Fatalf("expected MemoryPressure=false, got %q", got)
	}
	if got := node.Conditions["PIDPressure"].Status; got != "true" {
		t.Fatalf("expected PIDPressure=true, got %q", got)
	}

	if node.CPU == nil || node.CPU.CapacityMilliCores == nil || *node.CPU.CapacityMilliCores != 4000 {
		t.Fatalf("expected cpu capacity 4000m, got %#v", node.CPU)
	}
	if node.CPU.AllocatableMilliCores == nil || *node.CPU.AllocatableMilliCores != 3900 {
		t.Fatalf("expected cpu allocatable 3900m, got %#v", node.CPU)
	}
	if node.CPU.UsedMilliCores == nil || *node.CPU.UsedMilliCores != 1750 {
		t.Fatalf("expected cpu used 1750m, got %#v", node.CPU)
	}
	gotCPURequests := int64(-1)
	if node.CPU.RequestedMilliCores != nil {
		gotCPURequests = *node.CPU.RequestedMilliCores
	}
	if gotCPURequests != 350 {
		t.Fatalf("expected cpu requests 350m, got %dm (%#v)", gotCPURequests, node.CPU)
	}
	if node.CPU.SchedulableFreeMilliCores == nil || *node.CPU.SchedulableFreeMilliCores != 3550 {
		t.Fatalf("expected schedulable cpu free 3550m, got %#v", node.CPU)
	}

	memoryCapacity := int64(16 * 1024 * 1024 * 1024)
	memoryUsed := int64(8 * 1024 * 1024 * 1024)
	memoryRequested := int64(640 * 1024 * 1024)
	if node.Memory == nil || node.Memory.CapacityBytes == nil || *node.Memory.CapacityBytes != memoryCapacity {
		t.Fatalf("expected memory capacity %d, got %#v", memoryCapacity, node.Memory)
	}
	if node.Memory.UsedBytes == nil || *node.Memory.UsedBytes != memoryUsed {
		t.Fatalf("expected memory used %d, got %#v", memoryUsed, node.Memory)
	}
	if node.Memory.RequestedBytes == nil || *node.Memory.RequestedBytes != memoryRequested {
		t.Fatalf("expected memory requests %d, got %#v", memoryRequested, node.Memory)
	}

	storageCapacity := int64(200 * 1024 * 1024 * 1024)
	storageUsed := int64(50 * 1024 * 1024 * 1024)
	storageRequested := int64(32 * 1024 * 1024)
	if node.EphemeralStorage == nil || node.EphemeralStorage.CapacityBytes == nil || *node.EphemeralStorage.CapacityBytes != storageCapacity {
		t.Fatalf("expected storage capacity %d, got %#v", storageCapacity, node.EphemeralStorage)
	}
	if node.EphemeralStorage.UsedBytes == nil || *node.EphemeralStorage.UsedBytes != storageUsed {
		t.Fatalf("expected storage used %d, got %#v", storageUsed, node.EphemeralStorage)
	}
	if node.EphemeralStorage.RequestedBytes == nil || *node.EphemeralStorage.RequestedBytes != storageRequested {
		t.Fatalf("expected storage requests %d, got %#v", storageRequested, node.EphemeralStorage)
	}

	if len(node.Workloads) != 2 {
		t.Fatalf("expected two workloads, got %#v", node.Workloads)
	}

	appWorkload := node.Workloads[0]
	if appWorkload.Kind != model.ClusterNodeWorkloadKindApp {
		t.Fatalf("expected first workload kind app, got %#v", appWorkload)
	}
	if appWorkload.ID != app.ID {
		t.Fatalf("expected app workload id %q, got %q", app.ID, appWorkload.ID)
	}
	if appWorkload.PodCount != 1 || len(appWorkload.Pods) != 1 {
		t.Fatalf("expected one app pod, got %#v", appWorkload)
	}

	serviceWorkload := node.Workloads[1]
	if serviceWorkload.Kind != model.ClusterNodeWorkloadKindBackingService {
		t.Fatalf("expected second workload kind backing_service, got %#v", serviceWorkload)
	}
	if serviceWorkload.ID != service.ID {
		t.Fatalf("expected service workload id %q, got %q", service.ID, serviceWorkload.ID)
	}
	if serviceWorkload.PodCount != 1 || len(serviceWorkload.Pods) != 1 {
		t.Fatalf("expected one backing service pod, got %#v", serviceWorkload)
	}
	requireWorkloadMetric(t, appWorkload.RequestedCPUMilliCores, int64Ptr(100))
	requireWorkloadMetric(t, appWorkload.UsedCPUMilliCores, int64Ptr(20))
	requireWorkloadMetric(t, appWorkload.RequestedMemoryBytes, int64Ptr(128<<20))
	requireWorkloadMetric(t, appWorkload.UsedMemoryBytes, int64Ptr(96<<20))
	requireWorkloadMetric(t, serviceWorkload.RequestedCPUMilliCores, int64Ptr(250))
	requireWorkloadMetric(t, serviceWorkload.UsedCPUMilliCores, int64Ptr(130))
	requireWorkloadMetric(t, serviceWorkload.RequestedMemoryBytes, int64Ptr(512<<20))
	requireWorkloadMetric(t, serviceWorkload.UsedMemoryBytes, int64Ptr(384<<20))
}

func TestListClusterNodesIncludesSharedNodesHostingTenantWorkloads(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}

	tenant, err := s.CreateTenant("Shared Cluster Nodes Tenant")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	otherTenant, err := s.CreateTenant("Other Shared Cluster Nodes Tenant")
	if err != nil {
		t.Fatalf("create other tenant: %v", err)
	}

	project, err := s.CreateProject(tenant.ID, "apps", "")
	if err != nil {
		t.Fatalf("create project: %v", err)
	}
	otherProject, err := s.CreateProject(otherTenant.ID, "apps", "")
	if err != nil {
		t.Fatalf("create other project: %v", err)
	}

	_, apiKey, err := s.CreateAPIKey(tenant.ID, "viewer", []string{"project.write"})
	if err != nil {
		t.Fatalf("create api key: %v", err)
	}
	raiseManagedTestCap(t, s, tenant.ID)

	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
		},
	})
	if err != nil {
		t.Fatalf("create app: %v", err)
	}
	app, err = s.GetApp(app.ID)
	if err != nil {
		t.Fatalf("get app: %v", err)
	}
	if len(app.BackingServices) != 1 {
		t.Fatalf("expected one backing service, got %d", len(app.BackingServices))
	}
	service := app.BackingServices[0]

	otherApp, err := s.CreateApp(otherTenant.ID, otherProject.ID, "other-demo", "", model.AppSpec{
		Image:     "ghcr.io/example/other-demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	if err != nil {
		t.Fatalf("create other app: %v", err)
	}

	namespace := runtime.NamespaceForTenant(tenant.ID)
	otherNamespace := runtime.NamespaceForTenant(otherTenant.ID)

	kubeServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name":              "shared-tenant-node",
							"creationTimestamp": "2026-03-25T00:00:00Z",
							"labels": map[string]string{
								clusterNodeLabelCountryCode: "jp",
							},
							"annotations": map[string]string{
								clusterNodeAnnotationCountry: "Japan",
							},
						},
						"status": map[string]any{
							"conditions": []map[string]string{
								{
									"type":   "Ready",
									"status": "True",
								},
							},
						},
					},
					{
						"metadata": map[string]any{
							"name":              "shared-other-node",
							"creationTimestamp": "2026-03-25T00:00:01Z",
							"labels":            map[string]string{},
						},
						"status": map[string]any{
							"conditions": []map[string]string{
								{
									"type":   "Ready",
									"status": "True",
								},
							},
						},
					},
					{
						"metadata": map[string]any{
							"name":              "empty-node",
							"creationTimestamp": "2026-03-25T00:00:02Z",
							"labels":            map[string]string{},
						},
						"status": map[string]any{
							"conditions": []map[string]string{
								{
									"type":   "Ready",
									"status": "True",
								},
							},
						},
					},
				},
			})
		case "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name":      "demo-7b95d6b54f-z2f4g",
							"namespace": namespace,
							"labels": map[string]string{
								runtime.FugueLabelName:      "demo",
								runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue,
								runtime.FugueLabelAppID:     app.ID,
							},
						},
						"spec": map[string]any{
							"nodeName": "shared-tenant-node",
						},
						"status": map[string]any{
							"phase": "Running",
						},
					},
					{
						"metadata": map[string]any{
							"name":      "demo-postgres-65b74ff98f-9hf6x",
							"namespace": namespace,
							"labels": map[string]string{
								runtime.FugueLabelName:             service.Spec.Postgres.ServiceName,
								runtime.FugueLabelManagedBy:        runtime.FugueLabelManagedByValue,
								runtime.FugueLabelComponent:        "postgres",
								runtime.FugueLabelBackingServiceID: service.ID,
							},
						},
						"spec": map[string]any{
							"nodeName": "shared-tenant-node",
						},
						"status": map[string]any{
							"phase": "Running",
						},
					},
					{
						"metadata": map[string]any{
							"name":      "demo-7b95d6b54f-9x8w7",
							"namespace": namespace,
							"labels": map[string]string{
								runtime.FugueLabelName:      "demo",
								runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue,
								runtime.FugueLabelAppID:     app.ID,
							},
						},
						"spec": map[string]any{
							"nodeName": "empty-node",
						},
						"status": map[string]any{
							"phase": "Running",
						},
					},
					{
						"metadata": map[string]any{
							"name":      "other-demo-7b95d6b54f-z2f4g",
							"namespace": otherNamespace,
							"labels": map[string]string{
								runtime.FugueLabelName:      "other-demo",
								runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue,
								runtime.FugueLabelAppID:     otherApp.ID,
							},
						},
						"spec": map[string]any{
							"nodeName": "shared-other-node",
						},
						"status": map[string]any{
							"phase": "Running",
						},
					},
				},
			})
		default:
			if strings.HasPrefix(r.URL.Path, "/api/v1/nodes/") && strings.HasSuffix(r.URL.Path, "/proxy/stats/summary") {
				_ = json.NewEncoder(w).Encode(map[string]any{})
				return
			}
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

	recorder := performJSONRequest(t, server, http.MethodGet, "/v1/cluster/nodes", apiKey, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d body=%s", http.StatusOK, recorder.Code, recorder.Body.String())
	}

	var response struct {
		ClusterNodes []model.ClusterNode `json:"cluster_nodes"`
	}
	mustDecodeJSON(t, recorder, &response)

	if len(response.ClusterNodes) != 1 {
		t.Fatalf("expected one visible shared cluster node, got %#v", response.ClusterNodes)
	}

	node := response.ClusterNodes[0]
	if node.Name != tenantSharedClusterNodeName {
		t.Fatalf("expected %q, got %q", tenantSharedClusterNodeName, node.Name)
	}
	if node.Region != "Japan" {
		t.Fatalf("expected aggregated region label %q, got %q", "Japan", node.Region)
	}
	if node.RuntimeID != tenantSharedRuntimeID {
		t.Fatalf("expected shared node runtime id %q, got %q", tenantSharedRuntimeID, node.RuntimeID)
	}
	if node.TenantID != "" {
		t.Fatalf("expected shared node tenant id to stay empty, got %q", node.TenantID)
	}
	if len(node.Workloads) != 2 {
		t.Fatalf("expected two visible workloads on shared node, got %#v", node.Workloads)
	}

	if node.Workloads[0].Kind != model.ClusterNodeWorkloadKindApp || node.Workloads[0].ID != app.ID {
		t.Fatalf("expected first workload to be tenant app, got %#v", node.Workloads[0])
	}
	if node.Workloads[0].RuntimeID != "runtime_managed_shared" {
		t.Fatalf("expected app workload runtime id runtime_managed_shared, got %q", node.Workloads[0].RuntimeID)
	}
	if node.Workloads[0].PodCount != 2 || len(node.Workloads[0].Pods) != 2 {
		t.Fatalf("expected tenant app workload to merge both shared-cluster pods, got %#v", node.Workloads[0])
	}
	if node.Workloads[1].Kind != model.ClusterNodeWorkloadKindBackingService || node.Workloads[1].ID != service.ID {
		t.Fatalf("expected second workload to be tenant backing service, got %#v", node.Workloads[1])
	}
}

func TestListClusterNodesIncludesCNPGBackingServiceWorkloads(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}

	tenant, err := s.CreateTenant("CNPG Cluster Nodes Tenant")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	project, err := s.CreateProject(tenant.ID, "apps", "")
	if err != nil {
		t.Fatalf("create project: %v", err)
	}
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "worker-1", model.RuntimeTypeManagedOwned, "", nil)
	if err != nil {
		t.Fatalf("create runtime: %v", err)
	}
	_, apiKey, err := s.CreateAPIKey(tenant.ID, "viewer", []string{"project.write"})
	if err != nil {
		t.Fatalf("create api key: %v", err)
	}
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: runtimeObj.ID,
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
		},
	})
	if err != nil {
		t.Fatalf("create app: %v", err)
	}
	app, err = s.GetApp(app.ID)
	if err != nil {
		t.Fatalf("get app: %v", err)
	}
	if len(app.BackingServices) != 1 {
		t.Fatalf("expected one backing service, got %d", len(app.BackingServices))
	}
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
							"name":              "worker-1",
							"creationTimestamp": "2026-03-25T00:00:00Z",
							"labels": map[string]string{
								"node-role.kubernetes.io/worker": "",
								"topology.kubernetes.io/region":  "ap-east-1",
								"topology.kubernetes.io/zone":    "ap-east-1a",
							},
						},
						"status": map[string]any{
							"addresses": []map[string]string{
								{"type": "InternalIP", "address": "10.0.0.10"},
							},
							"conditions": []map[string]string{
								{
									"type":   "Ready",
									"status": "True",
								},
							},
						},
					},
				},
			})
		case "/api/v1/pods":
			switch r.URL.Query().Get("labelSelector") {
			case "":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"items": []map[string]any{
						{
							"metadata": map[string]any{
								"name": "demo-7b95d6b54f-z2f4g", "namespace": namespace,
								"labels": map[string]string{runtime.FugueLabelName: "demo", runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue, runtime.FugueLabelAppID: app.ID},
							},
							"spec":   map[string]any{"nodeName": "worker-1"},
							"status": map[string]any{"phase": "Running"},
						},
						{
							"metadata": map[string]any{
								"name":      service.Spec.Postgres.ServiceName + "-1",
								"namespace": namespace,
								"labels": map[string]string{
									"app.kubernetes.io/managed-by": "cloudnative-pg",
									"cnpg.io/cluster":              service.Spec.Postgres.ServiceName,
								},
							},
							"spec": map[string]any{
								"nodeName": "worker-1",
								"containers": []map[string]any{
									{
										"name": "postgres",
										"resources": map[string]any{
											"requests": map[string]string{
												"cpu":    "250m",
												"memory": "512Mi",
											},
										},
									},
								},
							},
							"status": map[string]any{
								"phase": "Running",
							},
						},
					},
				})
			case clusterNodeManagedPodLabelSelector:
				_ = json.NewEncoder(w).Encode(map[string]any{
					"items": []map[string]any{
						{
							"metadata": map[string]any{
								"name":      "demo-7b95d6b54f-z2f4g",
								"namespace": namespace,
								"labels": map[string]string{
									runtime.FugueLabelName:      "demo",
									runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue,
									runtime.FugueLabelAppID:     app.ID,
								},
							},
							"spec": map[string]any{
								"nodeName": "worker-1",
								"containers": []map[string]any{
									{
										"name": "demo",
										"resources": map[string]any{
											"requests": map[string]string{
												"cpu":               "100m",
												"memory":            "128Mi",
												"ephemeral-storage": "32Mi",
											},
										},
									},
								},
							},
							"status": map[string]any{
								"phase": "Running",
							},
						},
					},
				})
			case clusterNodeCNPGPodLabelSelector:
				_ = json.NewEncoder(w).Encode(map[string]any{
					"items": []map[string]any{
						{
							"metadata": map[string]any{
								"name":      service.Spec.Postgres.ServiceName + "-1",
								"namespace": namespace,
								"labels": map[string]string{
									"app.kubernetes.io/managed-by": "cloudnative-pg",
									"cnpg.io/cluster":              service.Spec.Postgres.ServiceName,
								},
							},
							"spec": map[string]any{
								"nodeName": "worker-1",
								"containers": []map[string]any{
									{
										"name": "postgres",
										"resources": map[string]any{
											"requests": map[string]string{
												"cpu":    "250m",
												"memory": "512Mi",
											},
										},
									},
								},
							},
							"status": map[string]any{
								"phase": "Running",
							},
						},
					},
				})
			default:
				t.Fatalf("unexpected pod selector %q", r.URL.Query().Get("labelSelector"))
			}
		default:
			if strings.HasPrefix(r.URL.Path, "/api/v1/nodes/") && strings.HasSuffix(r.URL.Path, "/proxy/stats/summary") {
				_ = json.NewEncoder(w).Encode(map[string]any{})
				return
			}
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

	recorder := performJSONRequest(t, server, http.MethodGet, "/v1/cluster/nodes", apiKey, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d body=%s", http.StatusOK, recorder.Code, recorder.Body.String())
	}

	var response struct {
		ClusterNodes []model.ClusterNode `json:"cluster_nodes"`
	}
	mustDecodeJSON(t, recorder, &response)

	if len(response.ClusterNodes) != 1 {
		t.Fatalf("expected one visible node, got %#v", response.ClusterNodes)
	}
	node := response.ClusterNodes[0]
	if len(node.Workloads) != 2 {
		t.Fatalf("expected app and backing service workloads, got %#v", node.Workloads)
	}

	serviceWorkload := node.Workloads[1]
	if serviceWorkload.Kind != model.ClusterNodeWorkloadKindBackingService {
		t.Fatalf("expected backing service workload, got %#v", serviceWorkload)
	}
	if serviceWorkload.ID != service.ID {
		t.Fatalf("expected backing service id %q, got %#v", service.ID, serviceWorkload)
	}
	if serviceWorkload.PodCount != 1 || len(serviceWorkload.Pods) != 1 {
		t.Fatalf("expected one CNPG pod, got %#v", serviceWorkload)
	}
}

func TestListClusterNodesIncludesAggregatedSharedClusterWithoutVisibleTenantWorkloads(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}

	tenant, err := s.CreateTenant("Shared Cluster Inventory Tenant")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	_, apiKey, err := s.CreateAPIKey(tenant.ID, "viewer", []string{"project.write"})
	if err != nil {
		t.Fatalf("create api key: %v", err)
	}

	kubeServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name":              "shared-a",
							"creationTimestamp": "2026-03-25T00:00:00Z",
							"labels": map[string]string{
								clusterNodeLabelCountryCode: "jp",
							},
							"annotations": map[string]string{
								clusterNodeAnnotationCountry: "Japan",
							},
						},
						"status": map[string]any{
							"conditions": []map[string]string{
								{
									"type":   "Ready",
									"status": "True",
								},
							},
						},
					},
					{
						"metadata": map[string]any{
							"name":              "shared-b",
							"creationTimestamp": "2026-03-25T00:00:01Z",
							"labels": map[string]string{
								clusterNodeLabelCountryCode: "us",
							},
							"annotations": map[string]string{
								clusterNodeAnnotationCountry: "United States",
							},
						},
						"status": map[string]any{
							"conditions": []map[string]string{
								{
									"type":   "Ready",
									"status": "True",
								},
							},
						},
					},
				},
			})
		case "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{},
			})
		default:
			if strings.HasPrefix(r.URL.Path, "/api/v1/nodes/") && strings.HasSuffix(r.URL.Path, "/proxy/stats/summary") {
				_ = json.NewEncoder(w).Encode(map[string]any{})
				return
			}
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

	recorder := performJSONRequest(t, server, http.MethodGet, "/v1/cluster/nodes", apiKey, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d body=%s", http.StatusOK, recorder.Code, recorder.Body.String())
	}

	var response struct {
		ClusterNodes []model.ClusterNode `json:"cluster_nodes"`
	}
	mustDecodeJSON(t, recorder, &response)

	if len(response.ClusterNodes) != 1 {
		t.Fatalf("expected one aggregated shared cluster node, got %#v", response.ClusterNodes)
	}

	node := response.ClusterNodes[0]
	if node.Name != tenantSharedClusterNodeName {
		t.Fatalf("expected %q, got %q", tenantSharedClusterNodeName, node.Name)
	}
	if node.Region != tenantSharedClusterRegion {
		t.Fatalf("expected aggregated region label %q, got %q", tenantSharedClusterRegion, node.Region)
	}
	if node.RuntimeID != tenantSharedRuntimeID {
		t.Fatalf("expected shared node runtime id %q, got %q", tenantSharedRuntimeID, node.RuntimeID)
	}
	if len(node.Workloads) != 0 {
		t.Fatalf("expected no visible workloads on aggregated shared cluster node, got %#v", node.Workloads)
	}

	runtimeObj, err := s.GetRuntime(tenantSharedRuntimeID)
	if err != nil {
		t.Fatalf("get managed shared runtime: %v", err)
	}
	if got := runtimeObj.Labels[runtime.LocationCountryCodeLabelKey]; got != "" {
		t.Fatalf("expected managed shared runtime to stay unconstrained, got country code %q", got)
	}
	runtimes, err := s.ListRuntimes(tenant.ID, false)
	if err != nil {
		t.Fatalf("list runtimes: %v", err)
	}
	foundJapanTarget := false
	for _, candidate := range runtimes {
		if candidate.ID == tenantSharedRuntimeID {
			continue
		}
		if candidate.Type == model.RuntimeTypeManagedShared && candidate.Labels[runtime.LocationCountryCodeLabelKey] == "jp" {
			foundJapanTarget = true
			break
		}
	}
	if !foundJapanTarget {
		t.Fatalf("expected selectable japan managed-shared runtime target, got %#v", runtimes)
	}
}

func TestListClusterNodesDoesNotAggregateForeignDedicatedNodesIntoSharedCluster(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}

	tenant, err := s.CreateTenant("Viewer Tenant")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	otherTenant, err := s.CreateTenant("Dedicated Node Tenant")
	if err != nil {
		t.Fatalf("create other tenant: %v", err)
	}
	_, apiKey, err := s.CreateAPIKey(tenant.ID, "viewer", []string{"project.write"})
	if err != nil {
		t.Fatalf("create api key: %v", err)
	}
	_, otherNodeSecret, err := s.CreateNodeKey(otherTenant.ID, "worker")
	if err != nil {
		t.Fatalf("create other tenant node key: %v", err)
	}
	_, otherRuntime, err := s.BootstrapClusterNode(otherNodeSecret, "other-worker", "https://other-worker.example.com", nil, "other-worker", "machine-foreign")
	if err != nil {
		t.Fatalf("bootstrap other tenant cluster node: %v", err)
	}

	kubeServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name":              "other-worker",
							"creationTimestamp": "2026-03-25T00:00:00Z",
							"labels": map[string]string{
								runtime.NodeModeLabelKey:  model.RuntimeTypeManagedOwned,
								runtime.RuntimeIDLabelKey: otherRuntime.ID,
							},
						},
						"status": map[string]any{
							"conditions": []map[string]string{
								{
									"type":   "Ready",
									"status": "True",
								},
							},
						},
					},
				},
			})
		case "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{},
			})
		default:
			if strings.HasPrefix(r.URL.Path, "/api/v1/nodes/") && strings.HasSuffix(r.URL.Path, "/proxy/stats/summary") {
				_ = json.NewEncoder(w).Encode(map[string]any{})
				return
			}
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

	recorder := performJSONRequest(t, server, http.MethodGet, "/v1/cluster/nodes", apiKey, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d body=%s", http.StatusOK, recorder.Code, recorder.Body.String())
	}

	var response struct {
		ClusterNodes []model.ClusterNode `json:"cluster_nodes"`
	}
	mustDecodeJSON(t, recorder, &response)

	if len(response.ClusterNodes) != 0 {
		t.Fatalf("expected foreign dedicated node to stay hidden, got %#v", response.ClusterNodes)
	}
}

func TestListRuntimesSyncsManagedSharedLocationTargetsFromClusterInventory(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}

	tenant, err := s.CreateTenant("Runtime Viewer")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	_, apiKey, err := s.CreateAPIKey(tenant.ID, "viewer", []string{"project.write"})
	if err != nil {
		t.Fatalf("create api key: %v", err)
	}

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				switch {
				case req.Method == http.MethodGet && req.URL.Path == "/api/v1/nodes":
					return jsonHTTPResponse(http.StatusOK, map[string]any{
						"items": []map[string]any{
							{
								"metadata": map[string]any{
									"name":              "shared-hk",
									"creationTimestamp": "2026-03-29T00:00:00Z",
									"labels": map[string]string{
										clusterNodeLabelCountryCode: "hk",
									},
									"annotations": map[string]string{
										clusterNodeAnnotationCountry: "Hong Kong",
									},
								},
								"status": map[string]any{
									"conditions": []map[string]string{{"type": "Ready", "status": "True"}},
								},
							},
							{
								"metadata": map[string]any{
									"name":              "shared-jp",
									"creationTimestamp": "2026-03-29T00:00:01Z",
									"labels": map[string]string{
										clusterNodeLabelCountryCode: "jp",
									},
									"annotations": map[string]string{
										clusterNodeAnnotationCountry: "Japan",
									},
								},
								"status": map[string]any{
									"conditions": []map[string]string{{"type": "Ready", "status": "True"}},
								},
							},
						},
					}), nil
				case req.Method == http.MethodGet && req.URL.Path == "/api/v1/pods":
					return jsonHTTPResponse(http.StatusOK, map[string]any{"items": []any{}}), nil
				case req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/proxy/stats/summary"):
					return jsonHTTPResponse(http.StatusOK, map[string]any{"node": map[string]any{}}), nil
				default:
					return jsonHTTPResponse(http.StatusNotFound, map[string]any{"error": "not found"}), nil
				}
			})},
			baseURL:     "https://kube.test",
			bearerToken: "test-token",
		}, nil
	}

	recorder := performJSONRequest(t, server, http.MethodGet, "/v1/runtimes", apiKey, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d body=%s", http.StatusOK, recorder.Code, recorder.Body.String())
	}

	var response struct {
		Runtimes []model.Runtime `json:"runtimes"`
	}
	mustDecodeJSON(t, recorder, &response)

	foundBase := false
	foundHongKong := false
	foundJapan := false
	for _, runtimeObj := range response.Runtimes {
		if runtimeObj.ID == tenantSharedRuntimeID {
			foundBase = true
			if got := runtimeObj.Labels[runtime.LocationCountryCodeLabelKey]; got != "" {
				t.Fatalf("expected base managed shared runtime to stay unconstrained, got country code %q", got)
			}
			continue
		}
		if runtimeObj.Type != model.RuntimeTypeManagedShared {
			continue
		}
		switch runtimeObj.Labels[runtime.LocationCountryCodeLabelKey] {
		case "hk":
			foundHongKong = true
		case "jp":
			foundJapan = true
		}
	}

	if !foundBase || !foundHongKong || !foundJapan {
		t.Fatalf("expected runtime list to expose base/hk/jp managed-shared targets, got %#v", response.Runtimes)
	}
}

func TestListClusterNodesCollapsesDuplicateManagedOwnedNodesForSameMachine(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}

	tenant, err := s.CreateTenant("Duplicate Cluster Nodes Tenant")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	_, nodeSecret, err := s.CreateNodeKey(tenant.ID, "cluster-node")
	if err != nil {
		t.Fatalf("create node key: %v", err)
	}
	_, staleRuntime, err := s.BootstrapClusterNode(nodeSecret, "alicehk2", "https://alicehk2.example.com", nil, "alicehk2", "stale-store-fingerprint")
	if err != nil {
		t.Fatalf("bootstrap stale cluster node: %v", err)
	}
	_, currentRuntime, err := s.BootstrapClusterNode(nodeSecret, "fortedrape8", "https://fortedrape8.example.com", nil, "fortedrape8", "machine-123")
	if err != nil {
		t.Fatalf("bootstrap current cluster node: %v", err)
	}
	_, apiKey, err := s.CreateAPIKey(tenant.ID, "viewer", []string{"project.write"})
	if err != nil {
		t.Fatalf("create api key: %v", err)
	}

	kubeServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name":              "alicehk2",
							"creationTimestamp": "2026-03-25T00:00:00Z",
							"labels": map[string]string{
								runtime.NodeModeLabelKey:  model.RuntimeTypeManagedOwned,
								runtime.RuntimeIDLabelKey: staleRuntime.ID,
							},
						},
						"status": map[string]any{
							"conditions": []map[string]string{
								{"type": "Ready", "status": "False"},
							},
							"nodeInfo": map[string]string{
								"machineID": "machine-123",
							},
						},
					},
					{
						"metadata": map[string]any{
							"name":              "fortedrape8",
							"creationTimestamp": "2026-03-25T00:02:00Z",
							"labels": map[string]string{
								runtime.NodeModeLabelKey:  model.RuntimeTypeManagedOwned,
								runtime.RuntimeIDLabelKey: currentRuntime.ID,
							},
						},
						"status": map[string]any{
							"conditions": []map[string]string{
								{"type": "Ready", "status": "True"},
							},
							"nodeInfo": map[string]string{
								"machineID": "machine-123",
							},
						},
					},
				},
			})
		case "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		case "/api/v1/nodes/alicehk2/proxy/stats/summary", "/api/v1/nodes/fortedrape8/proxy/stats/summary":
			_ = json.NewEncoder(w).Encode(map[string]any{"node": map[string]any{}})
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

	recorder := performJSONRequest(t, server, http.MethodGet, "/v1/cluster/nodes", apiKey, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d body=%s", http.StatusOK, recorder.Code, recorder.Body.String())
	}

	var response struct {
		ClusterNodes []model.ClusterNode `json:"cluster_nodes"`
	}
	mustDecodeJSON(t, recorder, &response)

	if len(response.ClusterNodes) != 1 {
		t.Fatalf("expected one deduped cluster node, got %d body=%s", len(response.ClusterNodes), recorder.Body.String())
	}
	node := response.ClusterNodes[0]
	if node.Name != "fortedrape8" {
		t.Fatalf("expected current node fortedrape8, got %q", node.Name)
	}
	if node.Status != "ready" {
		t.Fatalf("expected current node ready, got %q", node.Status)
	}
	if node.RuntimeID != currentRuntime.ID {
		t.Fatalf("expected current runtime id %q, got %q", currentRuntime.ID, node.RuntimeID)
	}
}

func TestResolveClusterNodePublicIPFallsBackToRuntimeEndpoint(t *testing.T) {
	t.Parallel()

	node := model.ClusterNode{
		Name:       "worker-1",
		InternalIP: "10.0.0.10",
		ExternalIP: "100.64.0.10",
	}
	runtimeObj := model.Runtime{
		Endpoint: "https://203.0.113.20",
	}

	if got := resolveClusterNodePublicIP(node, &runtimeObj); got != "203.0.113.20" {
		t.Fatalf("expected runtime endpoint public ip, got %q", got)
	}
}

func TestKubeNodePublicIPPrefersExplicitLabel(t *testing.T) {
	t.Parallel()

	node := kubeNode{}
	node.Metadata.Labels = map[string]string{
		clusterNodeLabelPublicIP: "198.51.100.12",
	}
	node.Status.Addresses = []struct {
		Type    string `json:"type"`
		Address string `json:"address"`
	}{
		{Type: "ExternalIP", Address: "100.64.0.10"},
	}

	if got := kubeNodePublicIP(node); got != "198.51.100.12" {
		t.Fatalf("expected labeled public ip, got %q", got)
	}
}

func TestListClusterNodesAllowsSkippingManagedLocationSync(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}

	tenant, err := s.CreateTenant("Cluster Nodes Sync Skip Tenant")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	_, apiSecret, err := s.CreateAPIKey(tenant.ID, "viewer", []string{"project.write"})
	if err != nil {
		t.Fatalf("create api key: %v", err)
	}

	kubeServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name":              "worker-1",
							"creationTimestamp": "2026-03-25T00:00:00Z",
							"labels": map[string]string{
								"node-role.kubernetes.io/worker": "",
								"topology.kubernetes.io/region":  "ap-southeast-1",
							},
						},
						"status": map[string]any{
							"addresses": []map[string]string{
								{"type": "InternalIP", "address": "10.0.0.10"},
							},
							"conditions": []map[string]string{
								{
									"type":               "Ready",
									"status":             "True",
									"reason":             "KubeletReady",
									"message":            "kubelet is posting ready status",
									"lastTransitionTime": "2026-03-25T00:01:00Z",
								},
							},
							"capacity":    map[string]string{},
							"allocatable": map[string]string{},
							"nodeInfo":    map[string]string{},
						},
					},
				},
			})
		case "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []map[string]any{}})
		case "/api/v1/nodes/worker-1/proxy/stats/summary":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"node": map[string]any{
					"nodeName": "worker-1",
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

	req := httptest.NewRequest(http.MethodGet, "/v1/cluster/nodes?sync_locations=false", nil)
	req.Header.Set("Authorization", "Bearer "+apiSecret)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d body=%s", http.StatusOK, recorder.Code, recorder.Body.String())
	}

	serverTiming := recorder.Header().Get("Server-Timing")
	if !strings.Contains(serverTiming, "cluster_inventory;dur=") {
		t.Fatalf("expected cluster_inventory timing metric, got %q", serverTiming)
	}
	if strings.Contains(serverTiming, "runtime_sync;dur=") {
		t.Fatalf("expected runtime_sync timing metric to be absent, got %q", serverTiming)
	}
}

func TestKubeNodeRegionFallbacksToGeolocatedCountry(t *testing.T) {
	t.Parallel()

	if got := kubeNodeRegion(
		map[string]string{clusterNodeLabelCountryCode: "us"},
		map[string]string{clusterNodeAnnotationCountry: "United States"},
	); got != "United States" {
		t.Fatalf("expected annotation-backed country name, got %q", got)
	}

	if got := kubeNodeRegion(
		map[string]string{clusterNodeLabelCountryCode: "hk"},
		map[string]string{clusterNodeAnnotationCountry: "Hong Kong SAR China"},
	); got != "Hong Kong" {
		t.Fatalf("expected normalized hong kong country name, got %q", got)
	}

	if got := kubeNodeRegion(
		map[string]string{clusterNodeLabelRegion: "us-central1"},
		map[string]string{clusterNodeAnnotationCountry: "United States"},
	); got != "us-central1" {
		t.Fatalf("expected explicit topology region to win, got %q", got)
	}

	if got := kubeNodeRegion(
		map[string]string{clusterNodeLabelCountryCode: "de"},
		nil,
	); got != "DE" {
		t.Fatalf("expected country code fallback, got %q", got)
	}
}

func TestBuildClusterNodeStorageStatsReconcilesStaleNodeCapacity(t *testing.T) {
	summaryCapacity := uint64(31_461_457_920)
	summaryUsed := uint64(11_341_619_200)

	node := kubeNode{}
	node.Status.Capacity = map[string]string{
		"ephemeral-storage": "10088732Ki",
	}
	node.Status.Allocatable = map[string]string{
		"ephemeral-storage": "9814318482",
	}

	stats := buildClusterNodeStorageStats(node, &kubeNodeSummary{
		Node: kubeNodeSummaryNode{
			FS: kubeNodeSummaryFS{
				CapacityBytes: &summaryCapacity,
				UsedBytes:     &summaryUsed,
			},
		},
	}, int64Ptr(0))
	if stats == nil {
		t.Fatal("expected storage stats")
	}

	const wantCapacity = int64(31_461_457_920)
	const wantAllocatable = int64(29_888_385_001)
	const wantUsed = int64(11_341_619_200)
	const wantPercent = 36.0

	if stats.CapacityBytes == nil || *stats.CapacityBytes != wantCapacity {
		t.Fatalf("expected reconciled storage capacity %d, got %#v", wantCapacity, stats)
	}
	if stats.AllocatableBytes == nil || *stats.AllocatableBytes != wantAllocatable {
		t.Fatalf("expected reconciled storage allocatable %d, got %#v", wantAllocatable, stats)
	}
	if stats.UsedBytes == nil || *stats.UsedBytes != wantUsed {
		t.Fatalf("expected storage used %d, got %#v", wantUsed, stats)
	}
	if stats.UsagePercent == nil || *stats.UsagePercent != wantPercent {
		t.Fatalf("expected storage usage percent %.1f, got %#v", wantPercent, stats)
	}
	if *stats.UsedBytes > *stats.CapacityBytes {
		t.Fatalf("expected used bytes <= capacity after reconciliation, got %#v", stats)
	}
}

func TestBuildClusterNodeCapturesRuntimeImageFilesystemStats(t *testing.T) {
	t.Parallel()

	imageCapacity := uint64(40_000)
	imageUsed := uint64(36_500)
	node := kubeNode{}
	node.Metadata.Name = "worker-imagefs-hot"

	built := buildClusterNode(node, &kubeNodeSummary{
		Node: kubeNodeSummaryNode{
			Runtime: kubeNodeSummaryRuntime{
				ImageFS: kubeNodeSummaryFS{
					CapacityBytes: &imageCapacity,
					UsedBytes:     &imageUsed,
				},
			},
		},
	}, nil, false)

	if built.ImageFilesystem == nil {
		t.Fatal("expected image filesystem stats")
	}
	if built.ImageFilesystem.CapacityBytes == nil || *built.ImageFilesystem.CapacityBytes != int64(imageCapacity) {
		t.Fatalf("expected image filesystem capacity %d, got %#v", imageCapacity, built.ImageFilesystem)
	}
	if built.ImageFilesystem.UsedBytes == nil || *built.ImageFilesystem.UsedBytes != int64(imageUsed) {
		t.Fatalf("expected image filesystem used %d, got %#v", imageUsed, built.ImageFilesystem)
	}
	if built.ImageFilesystem.UsagePercent == nil || *built.ImageFilesystem.UsagePercent != 91.3 {
		t.Fatalf("expected image filesystem usage percent 91.3, got %#v", built.ImageFilesystem)
	}
}

func TestLoadClusterNodeInventoryReturnsStaleSnapshotWhileBackgroundRefreshUpdatesCache(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}

	var summaryCalls atomic.Int32
	kubeServer := newClusterNodeInventoryTestServer("fresh-node", &summaryCalls)
	defer kubeServer.Close()

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}
	var cacheClock atomic.Int64
	cacheClock.Store(time.Now().Add(-defaultClusterNodeInventoryCacheTTL - time.Second).UnixNano())
	server.clusterNodeInventoryCache = newClusterInventory(defaultClusterNodeInventoryCacheTTL, func() time.Time {
		return time.Unix(0, cacheClock.Load())
	})
	server.clusterNodeInventoryCache.Set([]clusterNodeSnapshot{
		{
			node: model.ClusterNode{Name: "stale-node"},
		},
	})
	cacheClock.Store(time.Now().UnixNano())

	snapshots, err := server.loadClusterNodeInventory(context.Background())
	if err != nil {
		t.Fatalf("load cluster node inventory: %v", err)
	}
	if len(snapshots) != 1 || snapshots[0].node.Name != "stale-node" {
		t.Fatalf("expected stale snapshot immediately, got %#v", snapshots)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if refreshed, ok := server.clusterNodeInventoryCache.Get(); ok &&
			len(refreshed) == 1 && refreshed[0].node.Name == "fresh-node" {
			if summaryCalls.Load() == 0 {
				t.Fatal("expected background refresh to read node summaries")
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatal("expected background refresh to replace stale cluster inventory")
}

func TestStartBackgroundWarmersPreloadsClusterNodeInventory(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}

	kubeServer := newClusterNodeInventoryTestServer("warm-node", nil)
	defer kubeServer.Close()

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	warmersDone := server.StartBackgroundWarmers(ctx)
	defer func() { cancel(); <-warmersDone }()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if snapshots, ok := server.clusterNodeInventoryCache.Get(); ok &&
			len(snapshots) == 1 && snapshots[0].node.Name == "warm-node" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatal("expected background warmers to preload cluster inventory")
}

func TestFetchClusterNodeInventoryClosesIdleKubeConnections(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}

	kubeServer := newClusterNodeInventoryTestServer("close-idle-node", nil)
	defer kubeServer.Close()

	kubeClient := kubeServer.Client()
	tracker := &closeTrackingTransport{base: kubeClient.Transport}
	kubeClient.Transport = tracker

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeClient,
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	snapshots, err := server.fetchClusterNodeInventory(context.Background())
	if err != nil {
		t.Fatalf("fetch cluster node inventory: %v", err)
	}
	if len(snapshots) != 1 || snapshots[0].node.Name != "close-idle-node" {
		t.Fatalf("expected fetched node snapshot, got %#v", snapshots)
	}
	if tracker.closeCount.Load() == 0 {
		t.Fatal("expected cluster node inventory refresh to close idle kubernetes connections")
	}
}

type closeTrackingTransport struct {
	base       http.RoundTripper
	closeCount atomic.Int32
}

func (t *closeTrackingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return t.base.RoundTrip(r)
}

func (t *closeTrackingTransport) CloseIdleConnections() {
	t.closeCount.Add(1)
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

func newClusterNodeInventoryTestServer(nodeName string, summaryCalls *atomic.Int32) *httptest.Server {
	return httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name":              nodeName,
							"creationTimestamp": "2026-04-14T00:00:00Z",
							"labels": map[string]string{
								"topology.kubernetes.io/region": "ap-east-1",
								"topology.kubernetes.io/zone":   "ap-east-1a",
							},
						},
						"status": map[string]any{
							"addresses": []map[string]string{
								{"type": "InternalIP", "address": "10.0.0.10"},
							},
							"conditions": []map[string]string{
								{"type": "Ready", "status": "True"},
							},
						},
					},
				},
			})
		case "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []map[string]any{}})
		default:
			if strings.HasPrefix(r.URL.Path, "/api/v1/nodes/") && strings.HasSuffix(r.URL.Path, "/proxy/stats/summary") {
				if summaryCalls != nil {
					summaryCalls.Add(1)
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"node": map[string]any{
						"nodeName": nodeName,
					},
				})
				return
			}
			http.NotFound(w, r)
		}
	}))
}
