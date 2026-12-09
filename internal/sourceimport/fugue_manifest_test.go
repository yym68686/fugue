package sourceimport

import (
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInspectFugueManifestFromRepoParsesExplicitTopology(t *testing.T) {
	repoDir := t.TempDir()
	mustNoErr(t, os.MkdirAll(filepath.Join(repoDir, "apps", "api"), 0o755))
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Dockerfile"), []byte("FROM scratch\nEXPOSE 3000\n"), 0o644))
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "apps", "api", "Dockerfile"), []byte("FROM scratch\nEXPOSE 8000\n"), 0o644))
	manifest := `version: 1
primary_service: web
services:
  web:
    public: true
    port: 3000
    build:
      strategy: dockerfile
      context: .
      dockerfile: Dockerfile
    env:
      API_BASE_URL: http://api:8000/v1
    depends_on:
      - api
    startup_tcp_dependencies:
      - host: api.fixture.svc.cluster.local
        port: 8000
  api:
    port: 8000
    build:
      strategy: dockerfile
      context: apps/api
      dockerfile: Dockerfile
    environment:
      DATABASE_URL: postgresql://demo:secret@db:5432/demo
    depends_on:
      - db
  db:
    type: postgres
    image: postgres:17.6-alpine
    database: demo
    user: demo
    password: secret
    service_name: explicit-db
`
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "fugue.yaml"), []byte(manifest), 0o644))

	parsed := testkit.Must(inspectFugueManifestFromRepo(clonedGitHubRepo{
		RepoOwner:      "example",
		RepoName:       "demo",
		RepoDir:        repoDir,
		Branch:         "main",
		CommitSHA:      "abcdef123456",
		DefaultAppName: "demo",
	}))(t)
	testkit.Requiref(t, parsed.ManifestPath == "fugue.yaml", "unexpected manifest path: %q", parsed.ManifestPath)
	testkit.Requiref(t, parsed.PrimaryService == "web", "unexpected primary service: %q", parsed.PrimaryService)
	testkit.Requiref(t, len(parsed.Services) == 3, "expected 3 services, got %d", len(parsed.Services))

	var apiService, dbService, webService ComposeService
	for _, service := range parsed.Services {
		switch service.Name {
		case "api":
			apiService = service
		case "db":
			dbService = service
		case "web":
			webService = service
		}
	}

	testkit.Requiref(t, !(webService.Kind != ComposeServiceKindApp || !webService.Published), "unexpected web service: %+v", webService)
	testkit.Requiref(t, !(webService.DockerfilePath != "Dockerfile" || webService.BuildContextDir != "." || webService.InternalPort != 3000), "unexpected web build inputs: %+v", webService)
	if dependencies := webService.StartupTCPDependencies; len(dependencies) != 1 ||
		dependencies[0].Host != "api.fixture.svc.cluster.local" || dependencies[0].Port != 8000 {
		t.Fatalf("unexpected startup TCP dependencies: %+v", dependencies)
	}
	testkit.Requiref(t, !(apiService.Kind != ComposeServiceKindApp || apiService.DockerfilePath != "apps/api/Dockerfile" || apiService.BuildContextDir != "apps/api" || apiService.InternalPort != 8000), "unexpected api service: %+v", apiService)
	testkit.Requiref(t, !(dbService.Kind != ComposeServiceKindPostgres || dbService.Postgres == nil), "unexpected db service: %+v", dbService)
	testkit.Requiref(t, dbService.Postgres.ServiceName == "explicit-db", "unexpected explicit postgres service name: %q", dbService.Postgres.ServiceName)
	if dbService.Postgres.Database != "demo" || dbService.Postgres.User != "demo" || dbService.Postgres.Password != "secret" {
		t.Fatalf("unexpected postgres spec: %+v", *dbService.Postgres)
	}
}

func TestInspectFugueManifestV2ParsesProjectPolicies(t *testing.T) {
	repoDir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Dockerfile"), []byte("FROM scratch\nEXPOSE 3000\n"), 0o644))
	manifest := `version: 2
project:
  name: demo
  description: v2 demo
services:
  web:
    public: true
    port: 3000
    role: browser
    build:
      context: .
      dockerfile: Dockerfile
  api:
    port: 8000
    build:
      context: .
      dockerfile: Dockerfile
    env:
      APP_PUBLIC_URL: ${FUGUE_ENTRYPOINT_ORIGIN:browser}
      PASSKEY_RP_ID: ${FUGUE_ENTRYPOINT_HOST:browser}
      PASSKEY_ORIGINS: ${FUGUE_ENTRYPOINT_ORIGIN:browser}
entrypoints:
  - name: browser
    routes:
      - path: /
        service: web
observability:
  dataocean:
    enabled: true
release:
  rollback:
    auto: true
intent:
  availability: 99.9%
  region_preference: [hk]
  budget_monthly_usd: 20
`
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "fugue.yaml"), []byte(manifest), 0o644))
	parsed := testkit.Must(inspectFugueManifestFromRepo(clonedGitHubRepo{RepoDir: repoDir, RepoOwner: "example", RepoName: "demo", Branch: "main", CommitSHA: "abcdef123456", DefaultAppName: "demo"}))(t)
	testkit.Requiref(t, !(parsed.Version != 2 || parsed.Project == nil || parsed.Project.Name != "demo" || parsed.Observability == nil || parsed.Release == nil || parsed.Intent == nil), "unexpected v2 metadata: %+v", parsed)
	plan := testkit.Must(AnalyzeNormalizedTopology(parsed.Topology(), ""))(t)
	env, _ := testkit.Must2(ResolveTopologyServiceEnvironment(plan, "api", TopologyDeployment{ServicePublicHosts: map[string]string{"web": "demo.fugue.pro"}}))(t)
	testkit.Requiref(t, !(env["APP_PUBLIC_URL"] != "https://demo.fugue.pro" || env["PASSKEY_RP_ID"] != "demo.fugue.pro" || env["PASSKEY_ORIGINS"] != "https://demo.fugue.pro"), "unexpected v2 runtime references: %#v", env)
}

func TestInspectFugueManifestParsesGeneratedEnv(t *testing.T) {
	repoDir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Dockerfile"), []byte("FROM scratch\nEXPOSE 3000\n"), 0o644))
	manifest := `version: 1
services:
  web:
    public: true
    port: 3000
    build:
      context: .
      dockerfile: Dockerfile
    generated_env:
      APP_SECRET:
        generate: random
        encoding: hex
        length: 16
      SESSION_KEY: {}
      TOKEN_FROM_LIST: random
`
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "fugue.yaml"), []byte(manifest), 0o644))

	parsed := testkit.Must(inspectFugueManifestFromRepo(clonedGitHubRepo{
		RepoOwner:      "example",
		RepoName:       "demo",
		RepoDir:        repoDir,
		Branch:         "main",
		CommitSHA:      "abcdef123456",
		DefaultAppName: "demo",
	}))(t)
	testkit.Requiref(t, len(parsed.Services) == 1, "expected 1 service, got %d", len(parsed.Services))
	generated := parsed.Services[0].GeneratedEnv
	if got := generated["APP_SECRET"]; got.Generate != "random" || got.Encoding != "hex" || got.Length != 16 {
		t.Fatalf("unexpected APP_SECRET generated env spec: %+v", got)
	}
	if got := generated["SESSION_KEY"]; got.Generate != "random" || got.Encoding != "base64url" || got.Length != 32 {
		t.Fatalf("unexpected SESSION_KEY generated env spec: %+v", got)
	}
	if got := generated["TOKEN_FROM_LIST"]; got.Generate != "random" || got.Encoding != "base64url" || got.Length != 32 {
		t.Fatalf("unexpected TOKEN_FROM_LIST generated env spec: %+v", got)
	}
}

func TestInspectFugueManifestParsesDomainsAndEntrypoints(t *testing.T) {
	repoDir := t.TempDir()
	mustNoErr(t, os.MkdirAll(filepath.Join(repoDir, "api"), 0o755))
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Dockerfile"), []byte("FROM scratch\nEXPOSE 3000\n"), 0o644))
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "api", "Dockerfile"), []byte("FROM scratch\nEXPOSE 8080\n"), 0o644))
	manifest := `version: 1
primary_service: web
domains:
  - name: app
    host: https://App.Example.COM/
    tls: managed
    owner_service: api
entrypoints:
  - name: api
    path: /api/*
    backend: api
services:
  web:
    public: true
    build:
      context: .
      dockerfile: Dockerfile
  api:
    build:
      context: api
      dockerfile: Dockerfile
`
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "fugue.yaml"), []byte(manifest), 0o644))

	parsed := testkit.Must(inspectFugueManifestFromRepo(clonedGitHubRepo{
		RepoOwner:      "example",
		RepoName:       "demo",
		RepoDir:        repoDir,
		Branch:         "main",
		CommitSHA:      "abcdef123456",
		DefaultAppName: "demo",
	}))(t)
	testkit.Requiref(t, len(parsed.Domains) == 1, "expected one domain, got %+v", parsed.Domains)
	domain := parsed.Domains[0]
	testkit.Requiref(t, !(domain.Name != "app" || domain.Host != "app.example.com" || domain.TLS != "managed" || domain.OwnerService != "api"), "unexpected domain: %+v", domain)
	testkit.Requiref(t, !(len(parsed.Entrypoints) != 1 || len(parsed.Entrypoints[0].Routes) != 1), "expected one entrypoint route, got %+v", parsed.Entrypoints)
	entrypoint := parsed.Entrypoints[0]
	route := entrypoint.Routes[0]
	testkit.Requiref(t, !(entrypoint.Name != "api" || entrypoint.Domain != "app"), "unexpected entrypoint header: %+v", entrypoint)
	testkit.Requiref(t, !(route.Path != "/api" || route.PathPrefix != "/api" || route.Service != "api"), "unexpected entrypoint route: %+v", route)
	topology := parsed.Topology()
	testkit.Requiref(t, !(len(topology.Domains) != 1 || topology.Domains[0].OwnerService != "api"), "expected topology to carry domains, got %+v", topology.Domains)
	testkit.Requiref(t, !(len(topology.Entrypoints) != 1 || topology.Entrypoints[0].Routes[0].PathPrefix != "/api"), "expected topology to carry entrypoints, got %+v", topology.Entrypoints)
}

func TestInspectFugueManifestParsesNestedEntrypointRoutes(t *testing.T) {
	repoDir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Dockerfile"), []byte("FROM scratch\nEXPOSE 3000\n"), 0o644))
	manifest := `version: 1
primary_service: api
entrypoints:
  - name: api
    routes:
      - path_prefix: /api
        service: api
      - path: /metrics
        service: metrics
services:
  api:
    public: true
    build:
      context: .
      dockerfile: Dockerfile
  metrics:
    build:
      context: .
      dockerfile: Dockerfile
`
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "fugue.yaml"), []byte(manifest), 0o644))

	parsed := testkit.Must(inspectFugueManifestFromRepo(clonedGitHubRepo{
		RepoOwner:      "example",
		RepoName:       "demo",
		RepoDir:        repoDir,
		Branch:         "main",
		CommitSHA:      "abcdef123456",
		DefaultAppName: "demo",
	}))(t)
	testkit.Requiref(t, len(parsed.Entrypoints) == 1, "expected one entrypoint, got %+v", parsed.Entrypoints)
	entrypoint := parsed.Entrypoints[0]
	testkit.Requiref(t, len(entrypoint.Routes) == 2, "expected two nested routes, got %+v", entrypoint.Routes)
	testkit.Requiref(t, !(entrypoint.Routes[0].PathPrefix != "/api" || entrypoint.Routes[0].Service != "api"), "unexpected first nested route: %+v", entrypoint.Routes[0])
	testkit.Requiref(t, !(entrypoint.Routes[1].PathPrefix != "/metrics" || entrypoint.Routes[1].Service != "metrics"), "unexpected second nested route: %+v", entrypoint.Routes[1])
}

func TestInspectFugueManifestRejectsMultiplePublicServicesWithoutPrimary(t *testing.T) {
	repoDir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Dockerfile"), []byte("FROM scratch\nEXPOSE 3000\n"), 0o644))
	manifest := `version: 1
services:
  web:
    public: true
    build:
      context: .
      dockerfile: Dockerfile
  admin:
    public: true
    build:
      context: .
      dockerfile: Dockerfile
`
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "fugue.yaml"), []byte(manifest), 0o644))

	_, err := inspectFugueManifestFromRepo(clonedGitHubRepo{
		RepoOwner:      "example",
		RepoName:       "demo",
		RepoDir:        repoDir,
		Branch:         "main",
		CommitSHA:      "abcdef123456",
		DefaultAppName: "demo",
	})
	testkit.Require(t, err != nil, "expected multiple public services to be rejected")
}

func TestInspectFugueManifestAllowsSinglePublicServiceWithoutPrimary(t *testing.T) {
	repoDir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Dockerfile"), []byte("FROM scratch\nEXPOSE 3000\n"), 0o644))
	manifest := `version: 1
services:
  web:
    public: true
    build:
      context: .
      dockerfile: Dockerfile
  worker:
    build:
      context: .
      dockerfile: Dockerfile
`
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "fugue.yaml"), []byte(manifest), 0o644))

	parsed := testkit.Must(inspectFugueManifestFromRepo(clonedGitHubRepo{
		RepoOwner:      "example",
		RepoName:       "demo",
		RepoDir:        repoDir,
		Branch:         "main",
		CommitSHA:      "abcdef123456",
		DefaultAppName: "demo",
	}))(t)
	testkit.Requiref(t, parsed.PrimaryService == "web", "expected inferred primary service web, got %q", parsed.PrimaryService)
}

func TestInspectFugueManifestSupportsBackgroundWorkers(t *testing.T) {
	repoDir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Dockerfile"), []byte("FROM scratch\nEXPOSE 3000\n"), 0o644))
	manifest := `version: 1
primary_service: web
services:
  web:
    public: true
    build:
      context: .
      dockerfile: Dockerfile
  worker:
    network_mode: background
    build:
      context: .
      dockerfile: Dockerfile
`
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "fugue.yaml"), []byte(manifest), 0o644))

	parsed := testkit.Must(inspectFugueManifestFromRepo(clonedGitHubRepo{
		RepoOwner:      "example",
		RepoName:       "demo",
		RepoDir:        repoDir,
		Branch:         "main",
		CommitSHA:      "abcdef123456",
		DefaultAppName: "demo",
	}))(t)

	var workerService ComposeService
	for _, service := range parsed.Services {
		if service.Name == "worker" {
			workerService = service
			break
		}
	}
	testkit.Require(t, workerService.Name != "", "expected worker service to be present")
	testkit.Requiref(t, workerService.NetworkMode == "background", "expected worker network mode background, got %q", workerService.NetworkMode)
	testkit.Requiref(t, workerService.InternalPort == 0, "expected worker internal port to be cleared for background mode, got %d", workerService.InternalPort)
}

func TestInspectFugueManifestRejectsPublicBackgroundService(t *testing.T) {
	repoDir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Dockerfile"), []byte("FROM scratch\nEXPOSE 3000\n"), 0o644))
	manifest := `version: 1
services:
  web:
    public: true
    network_mode: background
    build:
      context: .
      dockerfile: Dockerfile
`
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "fugue.yaml"), []byte(manifest), 0o644))

	_, err := inspectFugueManifestFromRepo(clonedGitHubRepo{
		RepoOwner:      "example",
		RepoName:       "demo",
		RepoDir:        repoDir,
		Branch:         "main",
		CommitSHA:      "abcdef123456",
		DefaultAppName: "demo",
	})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "public=true")), "expected public/background conflict error, got %v", err)
}

func TestInspectFugueManifestParsesTemplateMetadata(t *testing.T) {
	repoDir := t.TempDir()
	mustNoErr(t, os.MkdirAll(filepath.Join(repoDir, "apps", "web"), 0o755))
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "apps", "web", "Dockerfile"), []byte("FROM scratch\nEXPOSE 3000\n"), 0o644))
	manifest := `version: 1
primary_service: web
template:
  name: Starter storefront
  slug: starter-storefront
  description: Deploy a ready-made storefront.
  docs_url: https://docs.example.com/storefront
  demo_url: https://demo.example.com/storefront
  default_runtime: runtime_edge_hk
  source_mode: github
  variables:
    - key: NEXT_PUBLIC_API_BASE_URL
      label: API base URL
      description: Public API endpoint.
      default: https://api.example.com
      required: true
    - key: SESSION_SECRET
      label: Session secret
      description: Used to sign cookies.
      generate: password
      secret: true
services:
  web:
    public: true
    build:
      strategy: dockerfile
      context: apps/web
      dockerfile: Dockerfile
`
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "fugue.yaml"), []byte(manifest), 0o644))

	parsed := testkit.Must(inspectFugueManifestFromRepo(clonedGitHubRepo{
		RepoOwner:      "example",
		RepoName:       "storefront",
		RepoDir:        repoDir,
		Branch:         "main",
		CommitSHA:      "abcdef123456",
		DefaultAppName: "storefront",
	}))(t)
	testkit.Require(t, parsed.Template != nil, "expected template metadata to be parsed")
	testkit.Requiref(t, parsed.Template.Slug == "starter-storefront", "unexpected template slug: %q", parsed.Template.Slug)
	testkit.Requiref(t, parsed.Template.Name == "Starter storefront", "unexpected template name: %q", parsed.Template.Name)
	testkit.Requiref(t, parsed.Template.DefaultRuntime == "runtime_edge_hk", "unexpected default runtime: %q", parsed.Template.DefaultRuntime)
	testkit.Requiref(t, parsed.Template.SourceMode == "github", "unexpected source mode: %q", parsed.Template.SourceMode)
	testkit.Requiref(t, len(parsed.Template.Variables) == 2, "expected 2 template variables, got %d", len(parsed.Template.Variables))
	testkit.Requiref(t, !(parsed.Template.Variables[0].Key != "NEXT_PUBLIC_API_BASE_URL" || parsed.Template.Variables[0].DefaultValue != "https://api.example.com" || !parsed.Template.Variables[0].Required), "unexpected first template variable: %+v", parsed.Template.Variables[0])
	testkit.Requiref(t, !(parsed.Template.Variables[1].Key != "SESSION_SECRET" || parsed.Template.Variables[1].Generate != "password" || !parsed.Template.Variables[1].Secret), "unexpected second template variable: %+v", parsed.Template.Variables[1])
}

func TestInspectFugueManifestParsesBackingServicesAndBindings(t *testing.T) {
	repoDir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Dockerfile"), []byte("FROM scratch\nEXPOSE 3000\n"), 0o644))
	manifest := `version: 1
primary_service: api
services:
  api:
    public: true
    build:
      strategy: dockerfile
      context: .
      dockerfile: Dockerfile
    bindings:
      - db
      - cache
backing_services:
  db:
    type: postgres
    image: postgres:17.6-alpine
    owner_service: api
  cache:
    service_type: redis
    image: redis:7-alpine
`
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "fugue.yaml"), []byte(manifest), 0o644))

	parsed := testkit.Must(inspectFugueManifestFromRepo(clonedGitHubRepo{
		RepoOwner:      "example",
		RepoName:       "demo",
		RepoDir:        repoDir,
		Branch:         "main",
		CommitSHA:      "abcdef123456",
		DefaultAppName: "demo",
	}))(t)
	testkit.Requiref(t, len(parsed.Services) == 3, "expected 3 services, got %d", len(parsed.Services))

	var apiService, dbService, cacheService ComposeService
	for _, service := range parsed.Services {
		switch service.Name {
		case "api":
			apiService = service
		case "db":
			dbService = service
		case "cache":
			cacheService = service
		}
	}

	testkit.Requiref(t, len(apiService.Bindings) == 2, "expected explicit api bindings, got %+v", apiService.Bindings)
	testkit.Requiref(t, !(dbService.Kind != ComposeServiceKindPostgres || !dbService.BackingService || dbService.OwnerService != "api"), "unexpected db service: %+v", dbService)
	testkit.Requiref(t, !(cacheService.Kind != ComposeServiceKindApp || cacheService.ServiceType != ServiceTypeRedis || !cacheService.BackingService), "unexpected cache service: %+v", cacheService)
	testkit.Requiref(t, len(parsed.InferenceReport) != 0, "expected inference report, got %+v", parsed)
}

func TestInspectFugueManifestMergesPersistentStorageSettings(t *testing.T) {
	repoDir := t.TempDir()
	mustNoErr(t, os.MkdirAll(filepath.Join(repoDir, "state"), 0o755))
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Dockerfile"), []byte("FROM scratch\nEXPOSE 8080\n"), 0o644))
	manifest := `version: 1
services:
  gateway:
    public: true
    build:
      strategy: dockerfile
      context: .
      dockerfile: Dockerfile
    volumes:
      - ./state:/data/argus
    persistent_storage:
      storage_size: 512Mi
      storage_class_name: fast-rwo
`
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "fugue.yaml"), []byte(manifest), 0o644))

	parsed := testkit.Must(inspectFugueManifestFromRepo(clonedGitHubRepo{
		RepoOwner:      "example",
		RepoName:       "demo",
		RepoDir:        repoDir,
		Branch:         "main",
		CommitSHA:      "abcdef123456",
		DefaultAppName: "demo",
	}))(t)
	testkit.Requiref(t, len(parsed.Services) == 1, "expected 1 service, got %d", len(parsed.Services))
	service := parsed.Services[0]
	testkit.Require(t, service.PersistentStorage != nil, "expected persistent storage to be present")
	testkit.Equal(t, service.PersistentStorage.StorageSize, "512Mi", "expected storage size 512Mi, got")
	testkit.Equal(t, service.PersistentStorage.StorageClassName, "fast-rwo", "expected storage class fast-rwo, got")
	testkit.Requiref(t, !(len(service.PersistentStorage.Mounts) != 1 || service.PersistentStorage.Mounts[0].Path != "/data/argus"), "expected imported volume mount to remain attached, got %+v", service.PersistentStorage.Mounts)
}

func TestInspectFugueManifestParsesNetworkPolicy(t *testing.T) {
	repoDir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "Dockerfile"), []byte("FROM scratch\nEXPOSE 7777\n"), 0o644))
	manifest := `version: 1
services:
  runtime:
    network_mode: internal
    port: 7777
    build:
      context: .
    network_policy:
      egress:
        mode: restricted
        allow_dns: true
        allow_public_internet: true
        allow_backing_services: true
        allow_apps:
          - app_id: app_gateway
            ports: [8080]
      ingress:
        mode: restricted
        allow_apps:
          - app_id: app_gateway
            ports: [7777]
`
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "fugue.yaml"), []byte(manifest), 0o644))

	parsed := testkit.Must(inspectFugueManifestFromRepo(clonedGitHubRepo{
		RepoOwner:      "example",
		RepoName:       "demo",
		RepoDir:        repoDir,
		Branch:         "main",
		CommitSHA:      "abcdef123456",
		DefaultAppName: "demo",
	}))(t)
	testkit.Requiref(t, len(parsed.Services) == 1, "expected 1 service, got %d", len(parsed.Services))
	policy := parsed.Services[0].NetworkPolicy
	testkit.Requiref(t, !(policy == nil || policy.Egress == nil || policy.Ingress == nil), "expected network policy to be parsed, got %+v", policy)
	testkit.Equal(t, policy.Egress.Mode, "restricted", "expected egress mode restricted, got")
	if !policy.Egress.AllowDNS || !policy.Egress.AllowPublicInternet {
		t.Fatalf("expected DNS and public internet egress, got %+v", *policy.Egress)
	}
	if !policy.Egress.AllowBackingServices {
		t.Fatalf("expected backing service egress, got %+v", *policy.Egress)
	}
	testkit.Requiref(t, !(len(policy.Egress.AllowApps) != 1 || policy.Egress.AllowApps[0].AppID != "app_gateway" || len(policy.Egress.AllowApps[0].Ports) != 1 || policy.Egress.AllowApps[0].Ports[0] != 8080), "unexpected egress app allow list: %+v", policy.Egress.AllowApps)
	testkit.Requiref(t, !(len(policy.Ingress.AllowApps) != 1 || policy.Ingress.AllowApps[0].Ports[0] != 7777), "unexpected ingress app allow list: %+v", policy.Ingress.AllowApps)
}
