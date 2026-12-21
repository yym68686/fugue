package edgecontrol

import (
	"testing"
	"time"

	"fugue/internal/model"
)

// Two readers of the same group may install a new publication a few
// seconds apart. A read or upload can use both readers in that interval.
func TestGroupDecisionDuringIndependentPublication(t *testing.T) {
	const group = "edge-group-neutral"
	now := time.Date(2026, 8, 4, 9, 0, 0, 0, time.UTC)
	inventory := groupInventoryFixture(group, "a", "epoch-one", "inventory-one", false)
	original := routeIntentFixture()
	original.Routes[0].CachePolicyID = "public-assets"
	original.Routes[1].PinnedEdgeGroupID = group
	original.CachePolicies = []model.CachePolicy{{ID: "public-assets", TTLSeconds: 120}}
	reader := &shadowInventoryReader{snapshots: map[string]GroupInventorySnapshot{group: inventory}}
	compiler := GroupShadowCompiler{Inventory: reader, Ledger: NewMemoryGroupShadowLedger(), Now: func() time.Time { return now }}
	publish := func(s model.EdgeRouteIntentSnapshot) model.EdgeRouteBundle {
		t.Helper()
		batch, err := compiler.Reconcile(t.Context(), s, []string{group})
		if err != nil || batch.Succeeded != 1 || len(batch.Results) != 1 {
			t.Fatalf("compile group: %+v, %v", batch, err)
		}
		head, found, err := compiler.Ledger.Head(t.Context(), group)
		if err != nil || !found || head.Bundle == nil || len(head.Bundle.Routes) != 2 {
			t.Fatalf("expected two installed routes: found=%t err=%v", found, err)
		}
		return *head.Bundle
	}
	first := publish(original)
	stable, other := first.Routes[0], first.Routes[1]
	if stable.CachePolicyID == "" || stable.DecisionID == "" || other.DecisionID == "" {
		t.Fatal("missing policy or decision")
	}
	next := original
	next.Generation = "independent-rollout"
	next.Routes = append([]model.EdgeRouteIntent(nil), original.Routes...)
	next.Routes[1].Generation = "replacement"
	next.Routes[1].UpstreamURL = "http://replacement.mesh:8080"
	changed := publish(next)
	if changed.Version == first.Version || changed.PreviousGeneration != first.Version {
		t.Fatal("group publication did not advance")
	}
	if changed.Routes[1].DecisionID == other.DecisionID {
		t.Fatal("replaced route kept its old dispatch decision")
	}
	if got := changed.Routes[0]; got.RouteGeneration != stable.RouteGeneration || got.DecisionID != stable.DecisionID {
		t.Errorf("unrelated publication denied an unchanged route: same generation=%v, same decision=%v", got.RouteGeneration == stable.RouteGeneration, got.DecisionID == stable.DecisionID)
	}
	check := func(name string, s model.EdgeRouteIntentSnapshot) {
		t.Helper()
		s.Generation = "snapshot-" + name
		bundle := publish(s)
		if bundle.Routes[0].DecisionID == stable.DecisionID {
			t.Errorf("%s reused a retired decision", name)
		}
		if bundle.Routes[1].DecisionID != other.DecisionID {
			t.Errorf("%s affected unrelated route", name)
		}
	}
	policy := original
	policy.CachePolicies = append([]model.CachePolicy(nil), original.CachePolicies...)
	policy.CachePolicies[0].BypassOnAuthorization = true
	check("cache-rule", policy)
	tls := original
	tls.TLSAllowlist = append([]model.EdgeTLSAllowlistEntry(nil), original.TLSAllowlist...)
	for i := range tls.TLSAllowlist {
		if tls.TLSAllowlist[i].Hostname == stable.Hostname {
			tls.TLSAllowlist[i].TLSStatus = "pending"
		}
	}
	check("domain-authorization", tls)
	grant := original
	grant.Routes = append([]model.EdgeRouteIntent(nil), original.Routes...)
	grant.Routes[0].Generation = "new-authorization"
	check("route-renewal-with-new-generation", grant)
	inventory.ActiveEpoch.FenceSequence++
	reader.snapshots[group] = inventory
	fenced := publish(original)
	if fenced.Routes[0].DecisionID == stable.DecisionID || fenced.Routes[1].DecisionID == other.DecisionID {
		t.Error("new execution fence kept a decision from the prior inventory")
	}
}

func TestGroupDecisionReplayPreservesOriginalScope(t *testing.T) {
	store, group, now, intent := compileInputFixture(t, true)
	if compileInputRun(t, store, group, now, intent).Succeeded != 1 {
		t.Fatal("could not capture the current compilation")
	}
	state, err := store.readGroupState(store.groupStatePath(group), group)
	if err != nil || len(state.RetentionInputs) != 1 {
		t.Fatalf("expected one retained compilation: %v", err)
	}
	input := state.RetentionInputs[0]
	if input.Schema != groupCompileInputSchema || validateGroupCompileInput(input, group) != nil {
		t.Fatal("new capture did not replay with route-scoped decisions")
	}

	// These are the output digests of the original v1 compiler on this
	// neutral input. Only replay is tested here, without any attestation.
	input.Attestation = nil
	input.Schema = groupCompileInputV1
	if validateGroupCompileInput(input, group) == nil {
		t.Fatal("current publication was accepted under the historical schema")
	}
	const legacyBundle = "edgegroupbundle_51430958df736a541216ffda1f1a2e865c53f181cfb5de573c1c9f2b4d8c814c"
	input.Entry.BundleGeneration = legacyBundle
	input.Entry.LastSuccessfulBundleGeneration = legacyBundle
	bundle := input.Entry.Bundle
	bundle.Version = legacyBundle
	bundle.Generation = legacyBundle
	bundle.Routes[0].DecisionID = "edgegroupdecision_824b480bd8db310d8fd06ad0e1ed1447eaaa348942dc85cd0774a67a02ed7570"
	if err := validateGroupCompileInput(input, group); err != nil {
		t.Fatalf("original snapshot-scoped decision no longer replays: %v", err)
	}
	input.Schema = groupCompileInputSchema
	if validateGroupCompileInput(input, group) == nil {
		t.Fatal("legacy decision was accepted under the current schema")
	}
	input.Schema = "unknown"
	if validateGroupCompileInput(input, group) == nil {
		t.Fatal("unrecognized compilation history was accepted")
	}
}
