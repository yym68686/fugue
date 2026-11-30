package controller

import (
	"context"
	"io"
	"log"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/sourceimport"
)

func githubTopologyFixture() sourceimport.NormalizedTopology {
	return sourceimport.NormalizedTopology{
		SourceKind: sourceimport.TopologySourceKindCompose,
		Services: []sourceimport.ComposeService{
			{
				Name: "site", Kind: sourceimport.ComposeServiceKindApp, BuildStrategy: model.AppBuildStrategyDockerfile,
				DockerfilePath: "Dockerfile", BuildContextDir: ".", InternalPort: 80,
				DependsOn: []string{"upstream"},
				DependencyRules: map[string]sourceimport.ComposeDependency{"upstream": {
					Condition: sourceimport.ComposeDependencyHealthy, Required: true,
				}},
			},
			{
				Name: "upstream", Kind: sourceimport.ComposeServiceKindApp, BuildStrategy: model.AppBuildStrategyDockerfile,
				DockerfilePath: "server/Dockerfile", BuildContextDir: "server", InternalPort: 8080,
				Healthcheck: &sourceimport.ServiceHealthcheck{Test: []string{"CMD", "true"}},
			},
		},
	}
}

func githubTopologyApp(id, dockerfile, directory string, port int) model.App {
	return model.App{
		ID: id, Name: "name-" + id, TenantID: "tenant", ProjectID: "project",
		Spec: model.AppSpec{Image: "registry.example.org/repo:old", RuntimeID: "runtime_managed_shared", Ports: []int{port}, Replicas: 1,
			Env: map[string]string{"UPSTREAM": "https://existing.example.org"}},
		Source: &model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/fixture/cohort",
			RepoBranch: "main", CommitSHA: "previous", BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: dockerfile, BuildContextDir: directory},
	}
}

func TestExistingGitHubTopologyMatchesCurrentAppsAndPreservesPort(t *testing.T) {
	topology := githubTopologyFixture()
	plan, err := sourceimport.AnalyzeNormalizedTopology(topology, "")
	if err != nil {
		t.Fatal(err)
	}
	web := githubTopologyApp("site-id", "./Dockerfile", "", 80)
	api := githubTopologyApp("upstream-id", "server/Dockerfile", "./server", 8081)
	existing := []model.App{web, api}
	results := planExistingGitHubTopology(plan, existing, "target")
	upstream := results[api.ID]
	if upstream.preview == nil || upstream.preview.Service != "upstream" || upstream.checks == nil || upstream.checks.Readiness == nil {
		t.Fatalf("upstream readiness was not planned: %+v", upstream)
	}
	if !upstream.checks.GitHubCanonicalServiceOnly {
		t.Fatal("an existing app with no Compose service must keep its Kubernetes service names")
	}
	site := results[web.ID]
	if site.preview == nil || site.preview.Phase != "ready" || site.preview.DependencyApps["upstream"] != api.ID {
		t.Fatalf("site plan: %+v", site)
	}
	want := []model.AppStartupTCPDependency{{Host: runtime.RuntimeAppServiceName(api), Port: 8081}}
	if !reflect.DeepEqual(site.checks.StartupEndpoints, want) {
		t.Fatalf("planned endpoints = %+v, want %+v", site.checks.StartupEndpoints, want)
	}
	duplicate := githubTopologyApp("other-id", "server/Dockerfile", "server", 8080)
	existing = append(existing, duplicate)
	results = planExistingGitHubTopology(plan, existing, "target")
	for _, app := range existing {
		got := results[app.ID]
		if got.preview == nil || got.preview.Phase != "needs_confirmation" || got.checks != nil {
			t.Fatalf("ambiguous component member %s: %+v", app.ID, got)
		}
	}
	existing[2].Spec.Replicas = 0
	existing[2].Source.ComposeService = "upstream"
	results = planExistingGitHubTopology(plan, existing, "target")
	if got := results[web.ID]; got.checks == nil || got.preview.DependencyApps["upstream"] != api.ID {
		t.Fatalf("disabled app should not be included in the GitHub release: %+v", got)
	}
}

func TestExistingGitHubTopologyDoesNotMatchAcrossFamilyOrCreateBacking(t *testing.T) {
	topology := githubTopologyFixture()
	topology.Services[1].DependsOn = []string{"database"}
	topology.Services[1].DependencyRules = map[string]sourceimport.ComposeDependency{"database": {Condition: sourceimport.ComposeDependencyHealthy, Required: true}}
	topology.Services = append(topology.Services, sourceimport.ComposeService{
		Name: "database", ServiceType: model.BackingServiceTypePostgres, BackingService: true,
		Healthcheck: &sourceimport.ServiceHealthcheck{Test: []string{"CMD", "true"}},
	})
	plan, err := sourceimport.AnalyzeNormalizedTopology(topology, "")
	if err != nil {
		t.Fatal(err)
	}
	site := githubTopologyApp("site-id", "Dockerfile", ".", 80)
	api := githubTopologyApp("api-id", "server/Dockerfile", "server", 8080)
	results := planExistingGitHubTopology(plan, []model.App{site}, "target")
	if got := results[site.ID]; got.preview == nil || got.checks != nil || !strings.Contains(got.preview.Message, "unambiguous") {
		t.Fatalf("accepted an app outside this family: %+v", got)
	}
	existing := []model.App{site, api}
	results = planExistingGitHubTopology(plan, existing, "target")
	if got := results[api.ID]; got.preview == nil || got.checks != nil || !strings.Contains(got.preview.Message, "database") {
		t.Fatalf("accepted unbound database: %+v", got)
	}
	api.BackingServices = []model.BackingService{{Type: model.BackingServiceTypePostgres, Spec: model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{ServiceName: "existing-postgres"},
	}}}
	existing[1] = api
	results = planExistingGitHubTopology(plan, existing, "target")
	want := []model.AppStartupTCPDependency{{Host: "existing-postgres", Port: 5432}}
	if got := results[api.ID]; got.checks == nil || !reflect.DeepEqual(got.checks.StartupEndpoints, want) {
		t.Fatalf("existing database endpoint not preserved: %+v", got)
	}
}

func TestGitHubTopologySyncQueuesBothBuildsAtOneHeadAndSavesPreview(t *testing.T) {
	st := newStoreTestDatabase(t, "")
	if err := st.Init(); err != nil {
		t.Fatal(err)
	}
	tenant, err := st.CreateTenant("Fixture")
	if err != nil {
		t.Fatal(err)
	}
	project, err := st.CreateProject(tenant.ID, "fixture", "")
	if err != nil {
		t.Fatal(err)
	}
	create := func(fixture model.App) model.App {
		t.Helper()
		app, createErr := st.CreateImportedApp(tenant.ID, project.ID, fixture.Name, "", fixture.Spec, *fixture.Source, model.AppRoute{})
		if createErr != nil {
			t.Fatal(createErr)
		}
		return app
	}
	site := create(githubTopologyApp("web", "Dockerfile", ".", 80))
	api := create(githubTopologyApp("api", "server/Dockerfile", "server", 8080))
	headRequests, inspectionRequests := 0, 0
	svc := &Service{Store: st, Logger: log.New(io.Discard, "", 0), Config: config.ControllerConfig{GitHubSyncTimeout: time.Second},
		latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) {
			headRequests++
			return "previous", "main", nil
		},
		inspectGitHubReleaseTopology: func(_ context.Context, _, _, branch, commit string) (sourceimport.NormalizedTopology, error) {
			inspectionRequests++
			if branch != "main" || commit != "previous" {
				t.Fatalf("inspection was not pinned: %s %s", branch, commit)
			}
			return githubTopologyFixture(), nil
		},
	}
	if err := svc.syncGitHubApps(context.Background()); err != nil {
		t.Fatal(err)
	}
	if headRequests != 1 || inspectionRequests != 1 {
		t.Fatalf("head requests=%d, topology requests=%d", headRequests, inspectionRequests)
	}
	ops, err := st.ListActiveOperations()
	if err != nil || len(ops) != 2 {
		t.Fatalf("wanted both builds pending, got %d operations: %v", len(ops), err)
	}
	for _, op := range ops {
		if op.Type != model.OperationTypeImport || op.DesiredSource.CommitSHA != "previous" ||
			op.DesiredSpec.ComposeRuntime == nil || !op.DesiredSpec.ComposeRuntime.GitHubTopologyManaged ||
			op.DesiredSpec.Env["UPSTREAM"] != "https://existing.example.org" {
			t.Fatalf("wrong queued build for %s", op.AppID)
		}
		if op.AppID == site.ID && op.DesiredSpec.ComposeRuntime.GitHubDependencyApps["upstream"] != api.ID {
			t.Fatal("site release not bound to existing upstream")
		}
	}
	app, err := st.GetAppMetadata(site.ID)
	if err != nil || app.Status.SourceSync == nil || app.Status.SourceSync.Topology == nil ||
		app.Status.SourceSync.Topology.DependencyApps["upstream"] != api.ID {
		t.Fatalf("missing persisted topology preview: %+v, %v", app.Status.SourceSync, err)
	}
}
