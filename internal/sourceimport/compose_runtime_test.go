package sourceimport

import (
	"reflect"
	"strings"
	"testing"

	"fugue/internal/model"

	"gopkg.in/yaml.v3"
)

func TestComposeHealthDependencyRuntime(t *testing.T) {
	var raw struct {
		DependsOn   any `yaml:"depends_on"`
		Healthcheck any `yaml:"healthcheck"`
	}
	if err := yaml.Unmarshal([]byte(`depends_on:
  api: {condition: service_healthy}
  missing: {required: false, condition: service_healthy}
  cache: {condition: service_started}
healthcheck:
  test: [CMD-SHELL, 'check $${PORT}']
  interval: 1500ms
  timeout: 3s
  retries: 5
`), &raw); err != nil {
		t.Fatal(err)
	}
	rules, err := parseComposeDependencyRules(raw.DependsOn)
	if err != nil {
		t.Fatal(err)
	}
	if rules["api"] != (ComposeDependency{Condition: ComposeDependencyHealthy, Required: true}) || rules["missing"].Required {
		t.Fatalf("lost long-form dependency rule: %#v", rules)
	}
	web := ComposeService{Name: "web", Kind: ComposeServiceKindApp, DependsOn: composeDependencyNames(rules), DependencyRules: rules}
	api := ComposeService{Name: "api", Kind: ComposeServiceKindApp, Healthcheck: parseComposeHealthcheck(raw.Healthcheck, nil)}
	cache := ComposeService{Name: "cache", Kind: ComposeServiceKindApp}
	plan, err := AnalyzeNormalizedTopology(NormalizedTopology{Services: []ComposeService{web, api, cache}}, "")
	if err != nil {
		t.Fatal(err)
	}
	if got := TopologyDeployDependencies(plan, web.Name); !reflect.DeepEqual(got, []string{"api", "cache"}) {
		t.Fatalf("blocking dependencies: %v", got)
	}
	deploy := TopologyDeployment{ServiceHosts: map[string]string{"api": "project-api", "cache": "project-cache"}, ServicePorts: map[string]int{"api": 9000, "cache": 6379}}
	checks, err := ResolveTopologyServiceRuntime(plan, web, deploy)
	if err != nil || !reflect.DeepEqual(checks.HealthyServices, []string{"api"}) ||
		!reflect.DeepEqual(checks.StartupEndpoints, []model.AppStartupTCPDependency{{Host: "project-api", Port: 9000}}) {
		t.Fatalf("runtime dependency: %#v, %v", checks, err)
	}
	checks, err = ResolveTopologyServiceRuntime(plan, api, deploy)
	if err != nil || !reflect.DeepEqual(checks.Readiness, &model.AppExecReadiness{Command: []string{"/bin/sh", "-c", "check ${PORT}"}, PeriodSeconds: 2, TimeoutSeconds: 3, FailureThreshold: 5}) {
		t.Fatalf("readiness: %#v, %v", checks, err)
	}
}

func TestComposeHealthDependencyRejectsUnsupportedIntent(t *testing.T) {
	for _, tc := range []struct {
		name, condition, want string
		health                *ServiceHealthcheck
	}{
		{"absent", ComposeDependencyHealthy, "enabled topology healthcheck", nil},
		{"disabled", ComposeDependencyHealthy, "enabled topology healthcheck", &ServiceHealthcheck{Disable: true}},
		{"invalid", ComposeDependencyHealthy, "invalid healthcheck", &ServiceHealthcheck{Test: []string{"CMD"}}},
		{"job", ComposeDependencyCompleted, "one-shot job", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			consumer := ComposeService{Name: "consumer", Kind: ComposeServiceKindApp, DependsOn: []string{"provider"},
				DependencyRules: map[string]ComposeDependency{"provider": {Condition: tc.condition, Required: true}}}
			provider := ComposeService{Name: "provider", Kind: ComposeServiceKindApp, Healthcheck: tc.health}
			_, err := AnalyzeNormalizedTopology(NormalizedTopology{Services: []ComposeService{consumer, provider}}, "")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected %q, got %v", tc.want, err)
			}
		})
	}
	a := ComposeService{Name: "a", Kind: ComposeServiceKindApp, DependsOn: []string{"b"}}
	b := ComposeService{Name: "b", Kind: ComposeServiceKindApp, DependsOn: []string{"a"}}
	if _, err := AnalyzeNormalizedTopology(NormalizedTopology{Services: []ComposeService{a, b}}, ""); err == nil || !strings.Contains(err.Error(), "cyclic") {
		t.Fatalf("dependency cycle was accepted: %v", err)
	}
}

func TestComposeHealthManagedPostgresUsesManagedEndpoint(t *testing.T) {
	api := ComposeService{Name: "api", Kind: ComposeServiceKindApp, DependsOn: []string{"db"},
		DependencyRules: map[string]ComposeDependency{"db": {Condition: ComposeDependencyHealthy, Required: true}}}
	db := ComposeService{Name: "db", Kind: ComposeServiceKindPostgres, ServiceType: ServiceTypePostgres, BackingService: true}
	plan, err := AnalyzeNormalizedTopology(NormalizedTopology{Services: []ComposeService{api, db}}, "")
	if err != nil {
		t.Fatal(err)
	}
	checks, err := ResolveTopologyServiceRuntime(plan, api, TopologyDeployment{ManagedPostgresByOwner: map[string]model.AppPostgresSpec{"api": {ServiceName: "managed-db"}}})
	if err != nil || len(checks.HealthyServices) != 0 || !reflect.DeepEqual(checks.StartupEndpoints, []model.AppStartupTCPDependency{{Host: "managed-db", Port: 5432}}) {
		t.Fatalf("managed dependency: %#v, %v", checks, err)
	}
}
