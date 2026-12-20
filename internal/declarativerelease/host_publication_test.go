package declarativerelease

import "testing"

func TestHostPublicationCoversOnlyCompiledSources(t *testing.T) {
	registry := testRegistry()
	before := HostPublication{Schema: "fugue.edge-host-publication/v1", Generation: 5, Arch: "amd64"}
	after := before
	after.Generation++
	compiled := map[string]bool{
		"internal/observability/transport.go": true,
		"internal/observability/rules.lua":    true,
	}
	changed := []string{HostIntentPath, "internal/observability/transport.go", "internal/observability/rules.lua"}
	plan, err := BuildHostPlan(registry, testSHA1, testSHA2, changed, before, after, compiled)
	if err != nil || plan.Host == nil || len(plan.Host.ChangedPaths) != 2 || plan.Host.ChangedPaths[0] != "internal/observability/rules.lua" || len(plan.Releases) != 0 {
		t.Fatalf("package-only plan: %+v %v", plan, err)
	}
	for _, extra := range []string{"internal/api/router.go", "internal/observability/other/control.go", "internal/observability/uncompiled.lua", registry.Components[1].ManifestPath} {
		if _, err = BuildHostPlan(registry, testSHA1, testSHA2, append(changed, extra), before, after, compiled); err == nil {
			t.Errorf("package claimed %s without its intent", extra)
		}
	}
	if _, err = BuildHostPlan(registry, testSHA1, testSHA2, changed, before, before, compiled); err == nil {
		t.Error("replayed host publication")
	}
	if _, err = BuildHostPlan(registry, testSHA1, testSHA2, changed[1:], before, after, compiled); err == nil {
		t.Error("unrequested host publication")
	}
	if _, err = BuildPlan(registry, testSHA1, testSHA2, changed); err == nil {
		t.Error("accepted a package without verifying its source graph")
	}
	plan, err = BuildHostPlan(registry, testSHA1, testSHA2, append(changed, "internal/api/router.go", registry.Components[0].IntentPath), before, after, compiled)
	if err != nil || plan.Host == nil || len(plan.Releases) != 1 || plan.Releases[0].ComponentID != "api" {
		t.Fatalf("independent API intent lost: %+v %v", plan, err)
	}
}
