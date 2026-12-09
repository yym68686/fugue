package dnsserver

import (
	"encoding/json"
	"reflect"
	"testing"

	"fugue/internal/platformconfig"
	"fugue/internal/testfixture/celldns"
	"fugue/internal/testkit"
)

func TestCompactDNSPublicationInputsRetainsBindingAndComparison(t *testing.T) {
	a := celldns.Compile(t, celldns.TransitionRequest(t)).DNSArtifact
	raw, err := json.Marshal(a.Content)
	mustNoErr(t, err)
	var original, equivalent, changed dnsServingPayload
	for _, p := range []*dnsServingPayload{&original, &equivalent, &changed} {
		testkit.NoErr(t, json.Unmarshal(raw, p))
		testkit.NoErr(t, populateDNSCellBindings(p))
	}
	oldBindings := original.previousBindings
	oldCells := original.cellBindings
	// An ancillary envelope change must still block bridge equivalence, even
	// when the derived release bindings themselves happen to be identical.
	changed.PreviousTrafficPublication.Route.Metadata["publisher_note"] = "different-publisher"
	for _, p := range []*dnsServingPayload{&original, &equivalent, &changed} {
		testkit.NoErr(t, compactDNSPublicationInputs(p))
		testkit.Require(t, !(p.PreviousTrafficPublication != nil || p.CellRoutePublications != nil), "duplicate publication graph retained")
	}
	testkit.Require(t, !(!reflect.DeepEqual(original.previousBindings, oldBindings) || !reflect.DeepEqual(original.cellBindings, oldCells)), "compaction changed proof bindings")
	testkit.Require(t, !(!reflect.DeepEqual(original, equivalent) || reflect.DeepEqual(original, changed)), "compaction weakened exact source comparison")
	if err = platformconfig.ValidateDNSCellPlan(a); err != nil {
		t.Fatal("compaction mutated authenticated artifact", err)
	}
}
