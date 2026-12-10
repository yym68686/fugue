package api

import (
	"encoding/json"
	"testing"
	"time"

	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestDynamicQualityRestoreRetainsHistoricalProofLifetime(t *testing.T) {
	receipt, route := businessPublicationFixture(t)
	route.BusinessExploration = nil
	route.PathPrefix = ""
	at := receipt.Snapshot.CapturedAt
	selection := testkit.Must(compileBoundPhysicalQualitySelection(receipt, at))(t)
	raw, _ := json.Marshal(receipt)
	projection, _, _, _ := physicalQueryProjectionFixture(t)
	projection.Intent.Generation = "intent-a"
	fact := projection.RuntimeSnapshot.DNSSelections[0]
	fact.PhysicalSelection = selection
	fact.PhysicalEvidence = raw
	snapshot := platformconfig.RuntimeSnapshot{IntentGeneration: "intent-a", PolicyGeneration: "policy-a", DNSSelections: []platformconfig.DNSSelectionObservation{fact}}
	job := dynamicQualityJob{NodeID: fact.NodeID, Key: fact.NodeID + "\x00" + fact.Hostname, EvidenceHostname: route.Hostname, Route: route}
	s, parent, _ := qualityRestoreInputFixture(t, snapshot)
	s.restorePublishedQualityEvidenceAt(projection, []dynamicQualityJob{job}, parent, func() time.Time { return at.Add(time.Minute) })
	digest := testkit.Must(newDynamicQualityContextReader(projection, []dynamicQualityJob{job})(job))(t)
	compiled, _, why := s.dynamicQuality.UsableSelection(job.Key, digest, nil, route.Policy, at.Add(time.Minute))
	testkit.Require(t, why == "", "historical route lease incorrectly limited restored quality evidence", why)
	testkit.Require(t, !(compiled.Selection == nil || !compiled.ProofFreshUntil.Equal(at.Add(599*time.Second))), "restored receipt lost its quality proof-age bound", compiled.ProofFreshUntil)
	if _, _, why := s.dynamicQuality.UsableSelection(job.Key, digest, nil, route.Policy, at.Add(599*time.Second+time.Nanosecond)); why != "network_evidence_unavailable" {
		t.Fatal("expired learning proof remained eligible", why)
	}
}
