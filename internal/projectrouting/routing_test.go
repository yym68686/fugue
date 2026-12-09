package projectrouting

import (
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/testkit"
)

func TestHostProjectionKeepsAliasesAndIgnoresOtherHosts(t *testing.T) {
	table := model.ProjectRouteTable{
		ProjectID: "project-a",
		Domains: []model.ProjectRouteDomain{
			{Name: "web", Hostname: "a.example.test"},
			{Name: "other", Hostname: "b.example.test"},
		},
		Entrypoints: []model.ProjectRouteEntrypoint{
			{Domain: "web", Routes: []model.ProjectRouteEntrypointRoute{{AppID: "web", PathPrefix: "/"}}},
			{Domain: "other", Routes: []model.ProjectRouteEntrypointRoute{{AppID: "api", PathPrefix: "/api"}}},
			{Routes: []model.ProjectRouteEntrypointRoute{{AppID: "api", PathPrefix: "/wrong-host"}}},
		},
	}
	scoped, err := ForHost(table, "a.example.test")
	testkit.Requiref(t, !(err != nil || len(scoped.Domains) != 1 || len(scoped.Entrypoints) != 1 || scoped.Entrypoints[0].Domain != "a.example.test"), "unexpected hostname projection: %+v, %v", scoped, err)
	table.Domains[1].Name = "web"
	if _, err := ForHost(table, "a.example.test"); !errors.Is(err, contract.ErrConflict) {
		t.Fatalf("ambiguous hostname alias: %v", err)
	}
}

func TestLookupKeepsProjectAndPathBoundary(t *testing.T) {
	apps := []model.App{
		{ID: "web", ProjectID: "project-a", Spec: model.AppSpec{Ports: []int{8080}}},
		{ID: "api", ProjectID: "project-a", Spec: model.AppSpec{Ports: []int{8081}}},
		{ID: "foreign", ProjectID: "project-b", Spec: model.AppSpec{Ports: []int{8082}}},
	}
	table := model.ProjectRouteTable{
		ProjectID: "project-a",
		Entrypoints: []model.ProjectRouteEntrypoint{{Domain: "a.example.test", Routes: []model.ProjectRouteEntrypointRoute{
			{AppID: "web", PathPrefix: "/"},
			{AppID: "api", PathPrefix: "/api"},
			{AppID: "foreign", PathPrefix: "/api/private"},
		}}},
	}
	if _, err := CompileBindings(table, apps); !errors.Is(err, contract.ErrNotFound) {
		t.Fatalf("expected foreign app to be rejected, got %v", err)
	}
	for path, expected := range map[string]string{"/api/private/items": "api", "/apiv2": "web"} {
		app, ok := FindApp(apps, []model.ProjectRouteTable{table}, "A.EXAMPLE.TEST.", path, false)
		testkit.Checkf(t, !(!ok || app.ID != expected), "path %s resolved to %q, want %q", path, app.ID, expected)
	}
	if _, ok := FindApp(apps, []model.ProjectRouteTable{table}, "a.example.test", "/api/items", true); ok {
		t.Fatal("exact lookup accepted a prefix match")
	}
}
