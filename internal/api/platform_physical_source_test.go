package api

import (
	"encoding/json"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestPhysicalSelectionChangeTriggersProducerWithoutEvidenceOnlyChurn(t *testing.T) {
	projection, policy, selections, now := physicalQueryProjectionFixture(t)
	mustNoErr(t, applyPhysicalDNSSelections(&projection, policy, selections, now))
	before, err := platformProducerSourceDigest(projection, "authority-a")
	mustNoErr(t, err)
	clone := func() platformIntentProjectionResponse {
		raw, _ := json.Marshal(projection)
		var copied platformIntentProjectionResponse
		mustNoErr(t, json.Unmarshal(raw, &copied))
		return copied
	}
	changed := clone()
	selection := changed.RuntimeSnapshot.DNSSelections[0].PhysicalSelection
	selection.PrimaryEdgeID, selection.OrderedEdgeIDs = "edge-a", []string{"edge-a", "edge-b"}
	after, err := platformProducerSourceDigest(changed, "authority-a")
	testkit.Require(t, !(err != nil || before == after), "new physical primary does not trigger a producer publication", err)
	refreshed := clone()
	selection = refreshed.RuntimeSnapshot.DNSSelections[0].PhysicalSelection
	selection.CapturedAt = now.Add(time.Minute)
	selection.DNSReceiptID = "new-real-answer"
	refreshed.RuntimeSnapshot.DNSSelections[0].PhysicalEvidence = json.RawMessage(`{"new":"network-observations"}`)
	after, err = platformProducerSourceDigest(refreshed, "authority-a")
	testkit.Require(t, !(err != nil || before != after), "fresh evidence with unchanged order causes producer churn", err)
}
