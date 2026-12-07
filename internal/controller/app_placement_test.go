package controller

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
)

func TestSelectManagedSharedAppNodePreservesReadyNodeAbovePlacementBudget(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID: "app_demo", Name: "demo",
		Spec: model.AppSpec{
			Replicas: 1,
			Resources: &model.ResourceSpec{
				CPUMilliCores:   100,
				MemoryMebibytes: 128,
			},
		},
	}
	selector := map[string]string{
		runtimepkg.SharedPoolLabelKey:          runtimepkg.SharedPoolLabelValue,
		runtimepkg.LocationCountryCodeLabelKey: "de",
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []map[string]any{
				{
					"metadata": map[string]any{"name": runtimepkg.RuntimeAppResourceName(app) + "-abc"},
					"spec": map[string]any{
						"nodeName":   "node-a",
						"containers": []map[string]any{{"resources": map[string]any{"requests": map[string]any{"cpu": "100m", "memory": "128Mi"}}}},
					},
					"status": map[string]any{"phase": "Running", "conditions": []map[string]any{{"type": "Ready", "status": "True"}}},
				},
				{
					"metadata": map[string]any{"name": "other-app-abc"},
					"spec": map[string]any{
						"nodeName":   "node-a",
						"containers": []map[string]any{{"resources": map[string]any{"requests": map[string]any{"cpu": "100m", "memory": "900Mi"}}}},
					},
					"status": map[string]any{"phase": "Running"},
				},
			}})
		case "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []map[string]any{{"metadata": map[string]any{"name": "node-a"}}}})
		case "/api/v1/nodes/node-a":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"name": "node-a", "labels": selector},
				"status": map[string]any{
					"allocatable": map[string]any{"cpu": "1", "memory": "1Gi"},
					"conditions":  []map[string]any{{"type": "Ready", "status": "True"}, {"type": "DiskPressure", "status": "False"}},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := &kubeClient{client: server.Client(), baseURL: server.URL, bearerToken: "test"}
	svc := &Service{newKubeClient: func(string) (*kubeClient, error) { return client, nil }}
	nodeName, found, err := svc.selectManagedSharedAppNode(context.Background(), app, selector)
	if err != nil {
		t.Fatalf("select shared app node: %v", err)
	}
	if !found || nodeName != "node-a" {
		t.Fatalf("expected serving node-a to remain pinned, got node=%q found=%t", nodeName, found)
	}
}

func TestManagedSharedAppPlacementUsesCPUOnlyAsRankingWeight(t *testing.T) {
	t.Parallel()

	candidate := managedSharedNodeCandidate{
		allocatableCPUMilli:    1000,
		requestedCPUMilli:      5000,
		allocatableMemoryBytes: 4 * 1024 * 1024 * 1024,
	}
	request := managedSharedNodeRequests{cpuMilli: 500, memoryBytes: 512 * 1024 * 1024}
	if !managedSharedNodeCandidateFitsPolicy(candidate, request, appPlacementPolicy{cpuOvercommitRatio: 1, memoryRequestRatio: 0.9}) {
		t.Fatal("expected CPU request pressure not to eliminate an otherwise safe placement candidate")
	}
}

func TestManagedSchedulingConstraintsForAppAuditFastPath(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	if err := stateStore.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}
	tenant, err := stateStore.CreateTenant("demo-tenant")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	rt, _, err := stateStore.CreateRuntime(tenant.ID, "shared-de", model.RuntimeTypeManagedShared, "de", nil)
	if err != nil {
		t.Fatalf("create runtime: %v", err)
	}
	app := model.App{
		ID:       "app_demo",
		TenantID: tenant.ID,
		Name:     "demo",
		Spec: model.AppSpec{
			RuntimeID: rt.ID,
			Replicas:  1,
			Image:     "registry.example/demo:v1",
			Resources: &model.ResourceSpec{
				CPUMilliCores:   100,
				MemoryMebibytes: 128,
			},
		},
	}
	renderer := runtimepkg.Renderer{}
	base := runtimepkg.SchedulingForRuntime(rt)
	pinnedSelector := map[string]string{}
	for k, v := range base.NodeSelector {
		pinnedSelector[k] = v
	}
	pinnedSelector[kubeHostnameLabelKey] = "node-a"
	prepared := renderer.PrepareApp(app)
	releaseKey := renderer.ManagedAppReleaseKey(prepared, runtimepkg.SchedulingConstraints{
		NodeSelector: pinnedSelector,
		Tolerations:  base.Tolerations,
	})
	deploymentPath := "/apis/apps/v1/namespaces/" + runtimepkg.NamespaceForTenant(app.TenantID) + "/deployments/" + runtimepkg.RuntimeAppResourceName(app)

	runCase := func(t *testing.T, ctx context.Context, nodeUnschedulable bool, deploymentFound bool, wantPodsCalls int, wantNode string) {
		t.Helper()
		podsCalls := 0
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case deploymentPath:
				if !deploymentFound {
					http.NotFound(w, r)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"metadata": map[string]any{
						"name": runtimepkg.RuntimeAppResourceName(app),
						"annotations": map[string]any{
							runtimepkg.FugueAnnotationReleaseKey: releaseKey,
						},
					},
					"spec": map[string]any{
						"replicas": 1,
						"template": map[string]any{
							"spec": map[string]any{
								"nodeName":     "",
								"nodeSelector": pinnedSelector,
								"tolerations":  base.Tolerations,
								"containers": []map[string]any{
									{"name": "app", "image": "registry.example/demo:v1"},
								},
							},
						},
					},
					"status": map[string]any{
						"replicas":          1,
						"readyReplicas":     1,
						"availableReplicas": 1,
						"updatedReplicas":   1,
					},
				})
			case "/api/v1/nodes/node-a":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"metadata": map[string]any{"name": "node-a", "labels": pinnedSelector},
					"spec":     map[string]any{"unschedulable": nodeUnschedulable},
					"status": map[string]any{
						"allocatable": map[string]any{"cpu": "2", "memory": "4Gi"},
						"conditions":  []map[string]any{{"type": "Ready", "status": "True"}, {"type": "DiskPressure", "status": "False"}},
					},
				})
			case "/api/v1/pods":
				podsCalls++
				_ = json.NewEncoder(w).Encode(map[string]any{"items": []map[string]any{}})
			case "/api/v1/nodes":
				_ = json.NewEncoder(w).Encode(map[string]any{"items": []map[string]any{{"metadata": map[string]any{"name": "node-a"}}}})
			default:
				http.NotFound(w, r)
			}
		}))
		defer server.Close()

		client := &kubeClient{client: server.Client(), baseURL: server.URL, bearerToken: "test"}
		svc := &Service{
			Store:         stateStore,
			Renderer:      renderer,
			newKubeClient: func(string) (*kubeClient, error) { return client, nil },
		}
		got, err := svc.managedSchedulingConstraintsForApp(ctx, app)
		if err != nil {
			t.Fatalf("managedSchedulingConstraintsForApp: %v", err)
		}
		if podsCalls != wantPodsCalls {
			t.Fatalf("expected /api/v1/pods calls=%d, got %d", wantPodsCalls, podsCalls)
		}
		if got.NodeSelector[kubeHostnameLabelKey] != wantNode {
			t.Fatalf("expected pinned node %q, got %q", wantNode, got.NodeSelector[kubeHostnameLabelKey])
		}
	}

	t.Run("audit fast-path hit skips pods list", func(t *testing.T) {
		runCase(t, context.Background(), false, true, 0, "node-a")
	})
	t.Run("schedulingOperationKey bypasses fast-path", func(t *testing.T) {
		ctx := context.WithValue(context.Background(), schedulingOperationKey{}, "op_123")
		runCase(t, ctx, false, true, 1, "node-a")
	})
	t.Run("managedAppApplySourceOperation bypasses fast-path", func(t *testing.T) {
		ctx := withManagedAppApplySource(context.Background(), managedAppApplySourceOperation, "op_456")
		runCase(t, ctx, false, true, 1, "node-a")
	})
	t.Run("unschedulable node falls back to pods list", func(t *testing.T) {
		runCase(t, context.Background(), true, true, 1, "")
	})
	t.Run("missing deployment falls back to pods list", func(t *testing.T) {
		runCase(t, context.Background(), false, false, 1, "node-a")
	})
}

func TestPreserveStatelessManagedSharedPlacementForAudit(t *testing.T) {
	t.Parallel()

	if schedulingOperationContextActive(context.Background()) {
		t.Fatal("background context must not be treated as active operation context")
	}
	if !schedulingOperationContextActive(context.WithValue(context.Background(), schedulingOperationKey{}, "op_123")) {
		t.Fatal("schedulingOperationKey must mark operation context active")
	}
	if !schedulingOperationContextActive(withManagedAppApplySource(context.Background(), managedAppApplySourceOperation, "op_456")) {
		t.Fatal("managedAppApplySourceOperation with op ID must mark operation context active")
	}
	if schedulingOperationContextActive(withManagedAppApplySource(context.Background(), managedAppApplySourceBackgroundReconcile, "")) {
		t.Fatal("background reconcile apply source must not mark operation context active")
	}

	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Replicas: 1,
			Image:    "registry.example/demo:v1",
			Resources: &model.ResourceSpec{
				CPUMilliCores:   100,
				MemoryMebibytes: 128,
			},
		},
	}
	renderer := runtimepkg.Renderer{}
	base := runtimepkg.SchedulingConstraints{
		NodeSelector: map[string]string{
			runtimepkg.SharedPoolLabelKey:          runtimepkg.SharedPoolLabelValue,
			runtimepkg.LocationCountryCodeLabelKey: "de",
		},
	}
	pinnedSelector := map[string]string{
		runtimepkg.SharedPoolLabelKey:          runtimepkg.SharedPoolLabelValue,
		runtimepkg.LocationCountryCodeLabelKey: "de",
		kubeHostnameLabelKey:                   "node-a",
	}
	prepared := renderer.PrepareApp(app)
	releaseKey := renderer.ManagedAppReleaseKey(prepared, runtimepkg.SchedulingConstraints{NodeSelector: pinnedSelector})
	deploymentPath := "/apis/apps/v1/namespaces/" + runtimepkg.NamespaceForTenant(app.TenantID) + "/deployments/" + runtimepkg.RuntimeAppResourceName(app)

	tests := []struct {
		name              string
		deploymentFound   bool
		readyReplicas     int
		releaseKey        string
		nodeReady         string
		nodeUnschedulable bool
		wantOK            bool
	}{
		{name: "healthy pinned deployment hits fast path", deploymentFound: true, readyReplicas: 1, releaseKey: releaseKey, nodeReady: "True", wantOK: true},
		{name: "missing deployment misses fast path", deploymentFound: false, readyReplicas: 1, releaseKey: releaseKey, nodeReady: "True", wantOK: false},
		{name: "unready deployment misses fast path", deploymentFound: true, readyReplicas: 0, releaseKey: releaseKey, nodeReady: "True", wantOK: false},
		{name: "release key drift misses fast path", deploymentFound: true, readyReplicas: 1, releaseKey: "stale-key", nodeReady: "True", wantOK: false},
		{name: "unschedulable node misses fast path", deploymentFound: true, readyReplicas: 1, releaseKey: releaseKey, nodeReady: "True", nodeUnschedulable: true, wantOK: false},
		{name: "not-ready node misses fast path", deploymentFound: true, readyReplicas: 1, releaseKey: releaseKey, nodeReady: "False", wantOK: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			podsCalls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case deploymentPath:
					if !tc.deploymentFound {
						http.NotFound(w, r)
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{
						"metadata": map[string]any{
							"name":        runtimepkg.RuntimeAppResourceName(app),
							"annotations": map[string]any{runtimepkg.FugueAnnotationReleaseKey: tc.releaseKey},
						},
						"spec": map[string]any{
							"replicas": 1,
							"template": map[string]any{
								"spec": map[string]any{
									"nodeSelector": pinnedSelector,
									"containers":   []map[string]any{{"name": "app", "image": "registry.example/demo:v1"}},
								},
							},
						},
						"status": map[string]any{
							"replicas":          1,
							"readyReplicas":     tc.readyReplicas,
							"availableReplicas": tc.readyReplicas,
							"updatedReplicas":   1,
						},
					})
				case "/api/v1/nodes/node-a":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"metadata": map[string]any{"name": "node-a", "labels": pinnedSelector},
						"spec":     map[string]any{"unschedulable": tc.nodeUnschedulable},
						"status": map[string]any{
							"conditions": []map[string]any{{"type": "Ready", "status": tc.nodeReady}, {"type": "DiskPressure", "status": "False"}},
						},
					})
				case "/api/v1/pods":
					podsCalls++
					http.Error(w, "should not list pods in fast path", http.StatusInternalServerError)
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			client := &kubeClient{client: server.Client(), baseURL: server.URL, bearerToken: "test"}
			svc := &Service{
				Renderer:      renderer,
				newKubeClient: func(string) (*kubeClient, error) { return client, nil },
			}
			got, ok := svc.preserveStatelessManagedSharedPlacementForAudit(context.Background(), app, base)
			if ok != tc.wantOK {
				t.Fatalf("ok=%v, want %v", ok, tc.wantOK)
			}
			if podsCalls != 0 {
				t.Fatalf("expected 0 /api/v1/pods calls, got %d", podsCalls)
			}
			if tc.wantOK && got.NodeSelector[kubeHostnameLabelKey] != "node-a" {
				t.Fatalf("expected preserved node-a, got %+v", got.NodeSelector)
			}
		})
	}
}
