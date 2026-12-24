package api

import (
	"testing"

	"fugue/internal/hostenrollment"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
)

func TestFleetMaintenancePreviewAndPredecessors(t *testing.T) {
	d := hostenrollment.DNSMaintenance{Action: "exclude", Node: "sender", Receiver: "peer", Address: "192.0.2.14", Group: "group", Invocation: "accepted", Boot: "boot", Precondition: model.PlatformProducerReconfiguration{
		PreviousPolicy: model.PlatformPublicationPrecondition{FencingToken: 7}, ServingFull: model.PlatformPublicationPrecondition{FencingToken: 14}, VerificationEvidenceHash: "evidence"}}
	b := edgeDNSBaseline{status: edgeDNSStatus{Verified: true, Evidence: "evidence", Producer: d.Precondition.PreviousPolicy, Full: d.Precondition.ServingFull},
		selected: hostenrollment.Selection{Boot: d.Boot, Address: d.Address, Group: d.Group, Receiver: hostenrollment.Receiver{Invocation: d.Invocation}}}
	if !b.matches(d) {
		t.Fatal("current verified baseline rejected")
	}
	for _, change := range []string{"gray", "unverified", "producer", "full", "evidence", "boot", "invocation"} {
		v := b
		switch change {
		case "gray":
			v.status.GrayPending = true
		case "unverified":
			v.status.Verified = false
		case "producer":
			v.status.Producer.FencingToken++
		case "full":
			v.status.Full.FencingToken++
		case "evidence":
			v.status.Evidence = "new"
		case "boot":
			v.selected.Boot = "other"
		case "invocation":
			v.selected.Receiver.Invocation = "other"
		}
		if v.matches(d) {
			t.Fatalf("accepted a changed %s", change)
		}
	}
	base := platformIntentProjectionResponse{BusinessSnapshotRevision: "revision", Intent: platformconfig.PlatformIntent{SchemaVersion: platformconfig.SchemaVersion}, Policy: platformconfig.PolicySnapshot{SchemaVersion: platformconfig.SchemaVersion, Generation: "before", DNSAnswerRules: []platformconfig.DNSAnswerRule{{SelectionMode: "physical"}}}}
	peer := platformconfig.DNSEdgeEndpoint{EdgeID: d.Receiver, EdgeGroupID: d.Group, A: []string{"192.0.2.13"}}
	sender := platformconfig.DNSEdgeEndpoint{EdgeID: d.Node, EdgeGroupID: d.Group, A: []string{d.Address}}
	base.RuntimeSnapshot.DNSEdgeEndpoints = []platformconfig.DNSEdgeEndpoint{peer, sender}
	if err := summarizeRuntimePreview(&base); err != nil {
		t.Fatal(err)
	}
	next := base
	next.RuntimeSnapshot.DNSEdgeEndpoints = []platformconfig.DNSEdgeEndpoint{peer}
	next.Policy.Generation = "after"
	next.Policy.DNSAnswerRules = []platformconfig.DNSAnswerRule{{SelectionMode: "ready"}}
	if err := summarizeRuntimePreview(&next); err != nil {
		t.Fatal(err)
	}
	if value, err := checkMaintenancePreviews(d, base, next); err != nil || value == "" {
		t.Fatal("safe exclusion rejected", err)
	}
	for _, change := range []string{"peer", "still_admitted", "accounting", "intent", "other_hold", "policy", "issue"} {
		v := next
		switch change {
		case "peer":
			v.RuntimeSnapshot.DNSEdgeEndpoints = nil
		case "still_admitted":
			v.RuntimeSnapshot.DNSEdgeEndpoints = base.RuntimeSnapshot.DNSEdgeEndpoints
		case "accounting":
			v.RuntimeSummary = nil
		case "intent":
			v.Intent.Scope = "foreign"
		case "other_hold":
			v.hostedAddressHolds = []platformconfig.HostedAddressHold{{EdgeID: d.Receiver}}
		case "policy":
			v.Policy.MinimumHealthyEdges++
		case "issue":
			v.Issues = []platformProjectionIssue{{Code: "missing"}}
		}
		if _, err := checkMaintenancePreviews(d, base, v); err == nil {
			t.Fatalf("accepted an unsafe preview %s", change)
		}
	}
	d.Action = "restore"
	if _, err := checkMaintenancePreviews(d, next, base); err != nil {
		t.Fatal("admission preview rejected", err)
	}
	if _, err := checkMaintenancePreviews(d, next, next); err == nil {
		t.Fatal("accepted restore without a sender")
	}
}
