package projectrouteplan

import (
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/testkit"
)

func TestHostPlanPreservesDomainOwnerAndUnrelatedRoutes(t *testing.T) {
	const host = "app.example.test"
	base := contract.ProjectHostRouteInputs{
		Project: model.Project{ID: "project-a", TenantID: "tenant-a"},
		Domain: model.AppDomain{Hostname: host, TenantID: "tenant-a", AppID: "owner", Status: model.AppDomainStatusVerified,
			DNSStatus: model.AppDomainDNSStatusReady, TLSStatus: model.AppDomainTLSStatusReady},
		Apps: []model.App{
			{ID: "owner", TenantID: "tenant-a", ProjectID: "project-a", Spec: model.AppSpec{Ports: []int{8080}, Replicas: 1}},
			{ID: "api", TenantID: "tenant-a", ProjectID: "project-a", Spec: model.AppSpec{Ports: []int{8080}, Replicas: 1}},
			{ID: "foreign", TenantID: "tenant-b", ProjectID: "project-b", Spec: model.AppSpec{Ports: []int{8080}, Replicas: 1}},
		},
		Table: model.ProjectRouteTable{Entrypoints: []model.ProjectRouteEntrypoint{
			{Domain: "other.example.test", Routes: []model.ProjectRouteEntrypointRoute{{AppID: "owner", PathPrefix: "/other"}}},
		}},
	}
	edit := model.ProjectHostRouteEdit{Hostname: host, Paths: map[string]string{"/api": "api"}}
	plan, next, changed, err := Build(base, edit)
	testkit.Requiref(t, !(err != nil || !changed || plan.After["/"] != "owner" || plan.After["/api"] != "api"), "unexpected plan: %+v, changed=%t, err=%v", plan, changed, err)
	testkit.Requiref(t, !(len(base.Table.Entrypoints) != 1 || len(next.Entrypoints) != 2 || next.Entrypoints[0].Domain != "other.example.test" || next.Entrypoints[0].Routes[0].PathPrefix != "/other"), "updated the original or another hostname: %+v", next)
	edit.Paths = map[string]string{"/": "api"}
	if _, _, _, err := Build(base, edit); !errors.Is(err, ErrOwnerPath) {
		t.Fatalf("expected the last owner route to be protected, got %v", err)
	}
	edit.Paths = map[string]string{"/api": "foreign"}
	if _, _, _, err := Build(base, edit); !errors.Is(err, contract.ErrNotFound) {
		t.Fatalf("expected a foreign application to be rejected, got %v", err)
	}
}
