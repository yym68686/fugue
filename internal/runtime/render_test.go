package runtime

import (
	"fugue/internal/testkit"
	"testing"

	"fugue/internal/model"
)

func TestRendererInjectsMetadataWithoutDefaultToken(t *testing.T) {
	t.Parallel()
	renderer := Renderer{WorkloadIdentity: WorkloadIdentityConfig{APIBaseURL: "api.example.com", SigningKey: "signing-secret"}, AppObservability: AppObservabilityConfig{Endpoint: "fugue-telemetry-agent.fugue-system.svc.cluster.local:7834"}}
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", ProjectID: "project_demo", Name: "demo", Route: &model.AppRoute{Hostname: "demo.example.com", PublicURL: "https://demo.example.com"}, Spec: model.AppSpec{RuntimeID: "runtime_hk", Env: map[string]string{"APP_ENV": "production"}}}
	rendered := renderer.PrepareApp(app)
	testkit.Equal(t, rendered.Spec.Env["APP_ENV"], "production")
	testkit.Equal(t, rendered.Spec.Env["FUGUE_API_URL"], "https://api.example.com")
	testkit.Equal(t, rendered.Spec.Env["FUGUE_BASE_URL"], "https://api.example.com")
	testkit.Equal(t, rendered.Spec.Env["FUGUE_TENANT_ID"], "tenant_demo")
	testkit.Equal(t, rendered.Spec.Env["FUGUE_PROJECT_ID"], "project_demo")
	testkit.Equal(t, rendered.Spec.Env["FUGUE_RUNTIME_ID"], "runtime_hk")
	testkit.Equal(t, rendered.Spec.Env["FUGUE_APP_HOSTNAME"], "demo.example.com")
	testkit.Equal(t, rendered.Spec.Env["FUGUE_APP_URL"], "https://demo.example.com")
	testkit.Equal(t, rendered.Spec.Env["FUGUE_OBSERVABILITY_ENDPOINT"], "http://fugue-telemetry-agent.fugue-system.svc.cluster.local:7834")
	testkit.Equal(t, rendered.Spec.Env["OTEL_EXPORTER_OTLP_ENDPOINT"], "http://fugue-telemetry-agent.fugue-system.svc.cluster.local:7834")
	testkit.Equal(t, rendered.Spec.Env["FUGUE_OBSERVABILITY_TENANT_ID"], "tenant_demo")
	testkit.Equal(t, rendered.Spec.Env["FUGUE_OBSERVABILITY_PROJECT_ID"], "project_demo")
	testkit.Equal(t, rendered.Spec.Env["FUGUE_OBSERVABILITY_APP_ID"], "app_demo")
	testkit.Equal(t, rendered.Spec.Env["FUGUE_OBSERVABILITY_RUNTIME_ID"], "runtime_hk")
	testkit.Equal(t, rendered.Spec.Env["FUGUE_OBSERVABILITY_SERVICE_NAME"], "demo")
	if _, exists := rendered.Spec.Env["FUGUE_TOKEN"]; exists {
		t.Fatal("renderer must not issue a default workload token")
	}
}

func TestRendererDoesNotCarryForwardReservedToken(t *testing.T) {
	t.Parallel()
	renderer := Renderer{WorkloadIdentity: WorkloadIdentityConfig{APIBaseURL: "api.example.com", SigningKey: "signing-secret"}}
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", ProjectID: "project_demo", Name: "demo", Spec: model.AppSpec{RuntimeID: "runtime_hk", Env: map[string]string{"FUGUE_TOKEN": "stale-token"}}}
	if _, exists := renderer.PrepareApp(app).Spec.Env["FUGUE_TOKEN"]; exists {
		t.Fatal("renderer must not carry forward an old token")
	}
}
