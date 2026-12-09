package platformconfig

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/routebinding"
	"fugue/internal/routeproof"
	"fugue/internal/testkit"
)

func dnsReadinessFixture() CompileRequest {
	r := placementFixture()
	r.Policy.DNSReadiness = &DNSReadinessPolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 5, FactFreshnessSeconds: 120, MaxConcurrency: 8, MaxProbes: 4096}
	r.RuntimeSnapshot.DNSEdgeEndpoints = []DNSEdgeEndpoint{
		{EdgeID: "edge-a", EdgeGroupID: "edge-group-a", ObservedAt: *r.RuntimeSnapshot.CapturedAt, A: []string{"93.184.216.34"}, AAAA: []string{"2606:4700:4700::1111"}},
		{EdgeID: "edge-b", EdgeGroupID: "edge-group-b", ObservedAt: *r.RuntimeSnapshot.CapturedAt, A: []string{"93.184.216.35"}, AAAA: []string{"2606:4700:4700::1001"}},
	}
	r.RuntimeSnapshot.DNSPlacements[0].Candidates[0].EdgeGroupID = "edge-group-a"
	r.RuntimeSnapshot.DNSPlacements[0].Candidates[1].EdgeGroupID = "edge-group-b"
	rebindPlacement(&r)
	return r
}

func TestDNSReadinessPlanMatchesSharedRouteProjectionWithoutRenewingValues(t *testing.T) {
	r := dnsReadinessFixture()
	raw, _ := json.Marshal(r)
	compiled, err := Compile(r)
	mustNoErr(t, err)
	var plan DNSReadinessPlan
	b, _ := json.Marshal(compiled.DNSArtifact.Content["readiness_plan"])
	json.Unmarshal(b, &plan)
	testkit.Requiref(t, !(len(plan.Probes) != 4 || len(plan.Records) != 1 || len(plan.Records[0].Targets) != 4), "missing endpoint requirements: %+v", plan)
	projected, err := ProjectRouteArtifact(compiled.RouteArtifact)
	mustNoErr(t, err)
	for _, p := range plan.Probes {
		route := projected.Routes[0]
		digest, err := routeproof.Digest(routebinding.FromIntent(route, p.EdgeGroupID))
		testkit.Require(t, !(err != nil || p.RouteDigest != digest || p.Hostname != route.Hostname || p.Path != route.PathPrefix), "compiler and executor proof disagree", err)
	}
	records := flattenedRecords(t, compiled)
	later, err := DNSRecordsAt(records, r.RuntimeSnapshot.CapturedAt.Add(time.Minute))
	testkit.Require(t, !(err != nil || len(later) != 0), "readiness requirements revived expired DNS values", err)
	after, _ := json.Marshal(r)
	testkit.Require(t, string(raw) == string(after), "compile changed intent or facts")
	slices.Reverse(r.RuntimeSnapshot.DNSEdgeEndpoints)
	r.CreatedAt = time.Now()
	replay, err := Compile(r)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(compiled.DNSArtifact.Content, replay.DNSArtifact.Content)), "readiness plan depends on enumeration or wall clock", err)
	r.RuntimeSnapshot.DNSEdgeEndpoints[0].ObservedAt = r.RuntimeSnapshot.DNSEdgeEndpoints[0].ObservedAt.Add(-time.Hour)
	changed, err := Compile(r)
	mustNoErr(t, err)
	testkit.Require(t, !(compiled.Lineage.IntentDigest != changed.Lineage.IntentDigest || compiled.Lineage.PolicyDigest != changed.Lineage.PolicyDigest || compiled.Lineage.InputSnapshotDigest == changed.Lineage.InputSnapshotDigest || !reflect.DeepEqual(compiled.DNSArtifact.Content["readiness_plan"], changed.DNSArtifact.Content["readiness_plan"])), "endpoint observation became readiness or altered stable requirements")
}

func TestDNSReadinessRejectsAmbiguityAndBindsAllDependencyPaths(t *testing.T) {
	r := dnsReadinessFixture()
	route := r.Intent.Routes[0]
	route.PathPrefix = "/api"
	r.Intent.Routes = append(r.Intent.Routes, route)
	routes, err := ResolveRouteOrigins(r.Intent.Routes, r.RuntimeSnapshot, r.Policy)
	mustNoErr(t, err)
	plan, err := CompileDNSReadiness(r.Intent, routes, r.RuntimeSnapshot, r.Policy)
	mustNoErr(t, err)
	testkit.Require(t, len(plan.Probes) == 8, "missing shared-host dependency")
	for _, target := range plan.Records[0].Targets {
		testkit.Require(t, len(target.ProbeIDs) == 2, "partial route dependency authorized")
	}
	for name, mutate := range map[string]func(*CompileRequest){
		"future endpoint": func(r *CompileRequest) {
			r.RuntimeSnapshot.DNSEdgeEndpoints[0].ObservedAt = r.RuntimeSnapshot.CapturedAt.Add(time.Second)
		},
		"duplicate owner": func(r *CompileRequest) {
			r.RuntimeSnapshot.DNSEdgeEndpoints[1].A = r.RuntimeSnapshot.DNSEdgeEndpoints[0].A
		},
		"private endpoint": func(r *CompileRequest) { r.RuntimeSnapshot.DNSEdgeEndpoints[0].A = []string{"10.0.0.1"} },
		"budget":           func(r *CompileRequest) { r.Policy.DNSReadiness.MaxProbes = 1 },
		"missing policy":   func(r *CompileRequest) { r.Policy.DNSReadiness = nil },
		"unbounded policy": func(r *CompileRequest) { r.Policy.DNSReadiness.MaxConcurrency = 17 },
	} {
		t.Run(name, func(t *testing.T) {
			r := dnsReadinessFixture()
			mutate(&r)
			if _, err := CompileDNSReadiness(r.Intent, []CompiledRoute{{RouteIntent: r.Intent.Routes[0]}}, r.RuntimeSnapshot, r.Policy); err == nil {
				t.Fatal("invalid readiness input accepted")
			}
		})
	}
	plan.Probes[0].RouteDigest = "sha256:" + strings.Repeat("z", 64)
	plan.Probes[0].ID, _ = DNSReadinessProbeID(plan.Probes[0])
	if err := ValidateDNSReadinessPlan(plan, r.Policy.DNSReadiness); err == nil {
		t.Fatal("invalid proof digest accepted")
	}
}

func TestDNSReadinessRequirementsRetainExplicitInactiveState(t *testing.T) {
	r := dnsReadinessFixture()
	r.Intent.Routes[0].Enabled = false
	r.Intent.Routes[0].Status = model.EdgeRouteStatusDisabled
	r.Intent.DNS[0].RecordKind = model.EdgeDNSRecordKindCustomDomainTarget
	r.Policy.DNSRouteStateConstraints = []DNSRouteStateConstraint{{RecordKind: model.EdgeDNSRecordKindCustomDomainTarget, InactiveBehavior: "serve_error_page"}}
	routes := []CompiledRoute{{RouteIntent: r.Intent.Routes[0]}}
	plan, err := CompileDNSReadiness(r.Intent, routes, r.RuntimeSnapshot, r.Policy)
	mustNoErr(t, err)
	testkit.Require(t, len(plan.Probes) != 0, "inactive error-page proof missing")
	for _, p := range plan.Probes {
		testkit.Require(t, p.State == model.EdgeRouteStatusDisabled, "inactive route treated as active")
	}
	r.Policy.DNSRouteStateConstraints = nil
	plan, err = CompileDNSReadiness(r.Intent, routes, r.RuntimeSnapshot, r.Policy)
	testkit.Require(t, !(err != nil || len(plan.Probes) != 0), "implicit inactive DNS authorization", err)
}
