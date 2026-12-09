package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func deployBillingUsageTestApp(
	t *testing.T,
	s *store.Store,
	tenantID,
	projectID,
	name string,
	spec model.AppSpec,
) model.App {
	t.Helper()

	app, err := s.CreateApp(tenantID, projectID, name, "", spec)
	mustNoErr(t, err)

	deploySpec := app.Spec
	op, err := s.CreateOperation(model.Operation{
		TenantID:    tenantID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &deploySpec,
	})
	mustNoErr(t, err)

	if _, err := s.CompleteManagedOperation(op.ID, "/tmp/"+name+".yaml", "done"); err != nil {
		t.Fatalf("complete deploy operation: %v", err)
	}

	deployed, err := s.GetApp(app.ID)
	mustNoErr(t, err)

	return deployed
}

func TestHandleGetBillingCurrentUsageOnlyCountsInternalClusterWorkloads(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Billing Usage Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	managedOwnedRuntime, _, err := s.CreateRuntime(tenant.ID, "tenant-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "billing-viewer", []string{"billing.write"})

	sharedApp := deployBillingUsageTestApp(t, s, tenant.ID, project.ID, "shared-app", model.AppSpec{
		Image:     "ghcr.io/example/shared:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: tenantSharedRuntimeID,
		Postgres: &model.AppPostgresSpec{
			Database:  "shared",
			User:      "shared",
			Password:  "secret",
			RuntimeID: managedOwnedRuntime.ID,
		},
	})
	testkit.Requiref(t, len(sharedApp.BackingServices) == 1, "expected one backing service for shared app, got %#v", sharedApp.BackingServices)
	sharedService := sharedApp.BackingServices[0]

	byoApp := deployBillingUsageTestApp(t, s, tenant.ID, project.ID, "byo-app", model.AppSpec{
		Image:     "ghcr.io/example/byo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: managedOwnedRuntime.ID,
	})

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
				},
			})
		case "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name":      "shared-app-pod",
							"namespace": namespace,
							"labels": map[string]string{
								runtime.FugueLabelName:      sharedApp.Name,
								runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue,
								runtime.FugueLabelAppID:     sharedApp.ID,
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
							"name":      "shared-postgres-pod",
							"namespace": namespace,
							"labels": map[string]string{
								runtime.FugueLabelName:             sharedService.Spec.Postgres.ServiceName,
								runtime.FugueLabelManagedBy:        runtime.FugueLabelManagedByValue,
								runtime.FugueLabelComponent:        "postgres",
								runtime.FugueLabelBackingServiceID: sharedService.ID,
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
							"name":      "byo-app-pod",
							"namespace": namespace,
							"labels": map[string]string{
								runtime.FugueLabelName:      byoApp.Name,
								runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue,
								runtime.FugueLabelAppID:     byoApp.ID,
							},
						},
						"spec": map[string]any{
							"nodeName": "node-a",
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
							"name":      "shared-app-pod",
							"namespace": namespace,
						},
						"cpu": map[string]any{
							"usageNanoCores": 100_000_000,
						},
						"memory": map[string]any{
							"workingSetBytes": 128 * 1024 * 1024,
						},
						"ephemeral-storage": map[string]any{
							"usedBytes": 1 * 1024 * 1024 * 1024,
						},
					},
					{
						"podRef": map[string]any{
							"name":      "shared-postgres-pod",
							"namespace": namespace,
						},
						"cpu": map[string]any{
							"usageNanoCores": 200_000_000,
						},
						"memory": map[string]any{
							"workingSetBytes": 256 * 1024 * 1024,
						},
						"ephemeral-storage": map[string]any{
							"usedBytes": 2 * 1024 * 1024 * 1024,
						},
					},
					{
						"podRef": map[string]any{
							"name":      "byo-app-pod",
							"namespace": namespace,
						},
						"cpu": map[string]any{
							"usageNanoCores": 300_000_000,
						},
						"memory": map[string]any{
							"workingSetBytes": 512 * 1024 * 1024,
						},
						"ephemeral-storage": map[string]any{
							"usedBytes": 3 * 1024 * 1024 * 1024,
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

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/billing", apiKey, nil, http.StatusOK)

	var response struct {
		Billing model.TenantBillingSummary `json:"billing"`
	}
	mustDecodeJSON(t, recorder, &response)
	assertResourceUsage(t, response.Billing.CurrentUsage, 100, 128*1024*1024, 1*1024*1024*1024)
	_, bootstrapKey := mustCreateAPIKey(t, s, tenant.ID, "snapshot-admin", []string{"platform.admin"})
	aggregateReq := httptest.NewRequest(http.MethodGet, "/v1/billing/summaries?tenant_ids="+tenant.ID, nil)
	aggregateReq.Header.Set("Authorization", "Bearer "+bootstrapKey)
	aggregateResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(aggregateResponse, aggregateReq)
	mustStatus(t, aggregateResponse, http.StatusOK)
	var aggregate struct {
		Billings []model.TenantBillingSummary `json:"billings"`
	}
	mustNoErr(t, json.Unmarshal(aggregateResponse.Body.Bytes(), &aggregate))
	testkit.Requiref(t, len(aggregate.Billings) == 1, "incomplete billing aggregate: %+v", aggregate)
	assertResourceUsage(t, aggregate.Billings[0].CurrentUsage, 100, 128*1024*1024, 1*1024*1024*1024)
}

func TestGetBillingAllowsSkippingCurrentUsageAggregation(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Billing No Usage Tenant")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "billing-viewer", []string{"billing.write"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		t.Fatal("expected live usage aggregation to be skipped")
		return nil, nil
	}

	req := httptest.NewRequest(http.MethodGet, "/v1/billing?include_current_usage=false", nil)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)

	var response struct {
		Billing model.TenantBillingSummary `json:"billing"`
	}
	mustDecodeJSON(t, recorder, &response)
	if response.Billing.CurrentUsage != nil {
		t.Fatalf("expected current usage to be omitted, got %#v", response.Billing.CurrentUsage)
	}
}
