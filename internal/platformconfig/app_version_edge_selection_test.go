package platformconfig

import (
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"slices"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestPlanAppVersionEdgeSelectionMatchesFullCompiler(t *testing.T) {
	r := edgeSelectionFixture()
	r.Intent.Scope, r.Policy.Scope = GlobalScopeKey, GlobalScopeKey
	app := &r.Intent.Routes[1]
	for i := range r.Intent.Routes {
		row := &r.Intent.Routes[i]
		row.RuntimeID, row.ServicePort = "cluster", 8080
		row.UpstreamKind = model.EdgeRouteUpstreamKindKubernetesService
		row.UpstreamScope = model.EdgeRouteUpstreamScopeCluster
		row.Status = model.EdgeRouteStatusActive
		row.DeploymentGeneration = "image-a"
	}
	old := TrafficPolicyConstraint{ID: "policy", TenantID: app.TenantID, AppID: app.AppID,
		Mode: model.AppTrafficModeSingle, StableReleaseID: "stable", StableWeight: 100}
	r.Policy.TrafficConstraints = []TrafficPolicyConstraint{old}
	r.RuntimeSnapshot.Releases = []ReleaseObservation{
		{ID: "stable", TenantID: app.TenantID, AppID: app.AppID, RuntimeID: app.RuntimeID, Status: model.EdgeRouteStatusActive,
			UpstreamURL: "http://stable:8080", DeploymentGeneration: "image-a", ObservedAt: *r.RuntimeSnapshot.CapturedAt},
		{ID: "candidate", TenantID: app.TenantID, AppID: app.AppID, RuntimeID: app.RuntimeID, Status: model.EdgeRouteStatusActive,
			UpstreamURL: "http://candidate:8080", DeploymentGeneration: "image-b", ObservedAt: *r.RuntimeSnapshot.CapturedAt},
	}
	compile := func() (model.PlatformArtifact, []CompiledRoute, PolicySnapshot) {
		t.Helper()
		rebindPlacement(&r)
		c, err := Compile(r)
		mustNoErr(t, err)
		var p struct {
			Routes []CompiledRoute `json:"routes"`
			Policy PolicySnapshot  `json:"policy"`
		}
		raw, err := json.Marshal(c.RouteArtifact.Content)
		testkit.Require(t, !(err != nil || json.Unmarshal(raw, &p) != nil || len(p.Routes) != 2 || p.Routes[1].AppID != app.AppID), "unexpected fixture routes", err)
		return c.RouteArtifact, p.Routes, p.Policy
	}
	base, before, policy := compile()
	wanted := old
	wanted.Mode, wanted.CandidateReleaseID, wanted.StableWeight, wanted.CandidateWeight = model.AppTrafficModeCanary, "candidate", 80, 20
	r.Policy.TrafficConstraints = []TrafficPolicyConstraint{wanted}
	for i := range r.Intent.Routes {
		r.Intent.Routes[i].DeploymentGeneration = "image-b"
	}
	full, after, _ := compile()
	got, err := PlanAppVersionEdgeSelection(r.Intent, base, policy, wanted, app.RuntimeID, app.DeploymentGeneration, before, after)
	mustNoErr(t, err)
	expected, err := AppVersionEdgeSelectionGrants(full)
	testkit.Requiref(t, !(err != nil || !reflect.DeepEqual(got, expected)), "scoped grants differ from full compiler: got %+v want %+v: %v", got, expected, err)
	prior, err := AppVersionEdgeSelectionGrants(base)
	testkit.Require(t, !(err != nil || len(prior) != 1 || len(got) != 1 || len(got[0].RequiredRouteDigestsByCell) != 2), "fixture must exercise two cells", err)
	for cell, digests := range prior[0].RequiredRouteDigestsByCell {
		current := got[0].RequiredRouteDigestsByCell[cell]
		testkit.Require(t, !(len(digests) != 2 || len(current) != 2 || slices.ContainsFunc(current, func(d string) bool { return slices.Contains(digests, d) })), "version change failed to replace both path proofs", cell)
	}
	stale := base
	stale.Content = maps.Clone(base.Content)
	stale.Content["edge_selection_grants"] = expected
	if _, err := PlanAppVersionEdgeSelection(r.Intent, stale, policy, wanted, app.RuntimeID, app.DeploymentGeneration, before, after); !errors.Is(err, ErrAppVersionChangeNotIsolated) {
		t.Fatal("grant from a different predecessor was accepted", err)
	}
}
