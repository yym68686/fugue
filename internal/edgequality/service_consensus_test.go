package edgequality

import (
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
)

func consensusFixture(t *testing.T, secondWinner bool) Snapshot {
	t.Helper()
	receipts := []Receipt{}
	for _, hostname := range []string{"first.example.test", "second.example.test"} {
		snapshot := networkFixture()
		snapshot.Policy.Version = DeliveryNetworkPolicyVersion
		snapshot.Hostname, snapshot.DNSHostname = hostname, "alias.example.test"
		snapshot.ActualDNSReceipt = json.RawMessage(`{"z":1,"a":{"z":2,"a":3}}`)
		for index := range snapshot.Observations {
			observation := &snapshot.Observations[index]
			observation.Hostname = hostname
			observation.ClientNetworkMS, observation.ServiceNetworkMS = number(180), number(10)
			observation.DownloadBPS = number(20000)
			if observation.EdgeID == "edge-b" && (secondWinner || hostname == "first.example.test") {
				observation.DownloadBPS = number(1 << 20)
			}
		}
		receipt := testkit.Must(Capture(snapshot))(t)
		receipts = append(receipts, receipt)
	}
	root := testkit.Must(ServiceConsensusSnapshot("alias.example.test", receipts))(t)
	return root
}

func TestSharedServiceAliasRequiresUnanimousSustainedWinner(t *testing.T) {
	for _, unanimous := range []bool{false, true} {
		snapshot := consensusFixture(t, unanimous)
		receipt := testkit.Must(Capture(snapshot))(t)
		testkit.Require(t, !(unanimous && (receipt.Result.Hypothesis != "switch" || receipt.Result.ProposedEdgeID != "edge-b") || !unanimous && receipt.Result.Hypothesis != "hold"), "shared alias changed before all owners approved", receipt.Result)
		testkit.NoErr(t, testkit.Err(Replay(receipt)))
		raw, _ := json.Marshal(receipt)
		var reordered any
		_ = json.Unmarshal(raw, &reordered)
		raw, _ = json.Marshal(reordered)
		var exported Receipt
		_ = json.Unmarshal(raw, &exported)
		testkit.NoErr(t, testkit.Err(Replay(exported)), "canonical nested export broke offline replay")
	}
}

func TestSharedServiceAliasRejectsRebindingAndNestedOrOmittedEvidence(t *testing.T) {
	snapshot := consensusFixture(t, true)
	for _, edit := range []func(*Snapshot){
		func(value *Snapshot) { value.ServiceReceipts = value.ServiceReceipts[:1] },
		func(value *Snapshot) { value.ServiceReceipts[1] = value.ServiceReceipts[0] },
		func(value *Snapshot) { value.CurrentEdgeID = "edge-b" },
		func(value *Snapshot) { value.Hostname = "foreign.example.test" },
		func(value *Snapshot) { value.Candidates[0].RouteGeneration = "invented" },
		func(value *Snapshot) {
			value.ServiceReceipts[0].Snapshot.ServiceReceipts = []Receipt{value.ServiceReceipts[1]}
		},
		func(value *Snapshot) {
			value.ServiceReceipts[0].Snapshot.ActualDNSReceipt = json.RawMessage(`{"different":true}`)
		},
	} {
		raw, _ := json.Marshal(snapshot)
		var changed Snapshot
		_ = json.Unmarshal(raw, &changed)
		edit(&changed)
		testkit.WantErr(t, testkit.Err(Capture(changed)), "shared-service binding was bypassed")
	}
}

func TestSharedServiceConsensusKeepsDistinctPathsAndTrafficClasses(t *testing.T) {
	prior := consensusFixture(t, true)
	receipts := []Receipt{}
	for index, child := range prior.ServiceReceipts {
		snapshot := child.Snapshot
		snapshot.Hostname, snapshot.DNSHostname = "app.example.test", ""
		snapshot.PathPrefix, snapshot.TrafficClass = "/", "dynamic_api"
		if index == 1 {
			snapshot.PathPrefix, snapshot.TrafficClass = "/stream", "streaming"
		}
		for position := range snapshot.Observations {
			snapshot.Observations[position].Hostname, snapshot.Observations[position].TrafficClass = snapshot.Hostname, snapshot.TrafficClass
		}
		receipt := testkit.Must(Capture(snapshot))(t)
		receipts = append(receipts, receipt)
	}
	root, err := ServiceConsensusSnapshot("app.example.test", receipts)
	testkit.NoErr(t, err)
	receipt, err := Capture(root)
	testkit.Require(t, !(err != nil || receipt.Result.Hypothesis != "switch" || receipt.Result.ProposedEdgeID != "edge-b"), "complete route consensus did not preserve independent classes", receipt.Result, err)
	testkit.NoErr(t, testkit.Err(Replay(receipt)))
	testkit.Require(t, len(receipt.Result.Candidates[0].Metrics) == len(receipts[0].Result.Candidates[0].Metrics)+len(receipts[1].Result.Candidates[0].Metrics), "same-host path metrics overwrote each other")
}

func pairedConsensusFixture(t *testing.T, secondServiceLoses bool) Snapshot {
	t.Helper()
	receipts := []Receipt{}
	for index, hostname := range []string{"first.example.test", "second.example.test"} {
		snapshot := latencyFixture()
		snapshot.Hostname, snapshot.DNSHostname = hostname, "alias.example.test"
		snapshot.ActualDNSReceipt = json.RawMessage(`{"decision_id":"paired-test"}`)
		for i := range snapshot.Observations {
			snapshot.Observations[i].Hostname = hostname
			if secondServiceLoses && index == 1 && snapshot.Observations[i].EdgeID == "edge-b" {
				snapshot.Observations[i].ClientNetworkMS = number(260)
			}
		}
		probeReportsForSnapshot(t, &snapshot, "", "")
		receipt := testkit.Must(Capture(snapshot))(t)
		receipts = append(receipts, receipt)
	}
	return testkit.Must(ServiceConsensusSnapshot("alias.example.test", receipts))(t)
}

func TestSharedServicePairedConsensusUsesMajorityAcrossEveryOwner(t *testing.T) {
	snapshot := pairedConsensusFixture(t, false)
	receipt := testkit.Must(Capture(snapshot))(t)
	if receipt.Result.Hypothesis != "switch" || receipt.Result.ProposedEdgeID != "edge-b" || receipt.Result.SustainedBuckets != 2 {
		t.Fatalf("two-window wins did not survive shared-owner consensus: %+v", receipt.Result)
	}
	testkit.NoErr(t, testkit.Err(Replay(receipt)))

	snapshot = pairedConsensusFixture(t, true)
	if result := testkit.Must(Capture(snapshot))(t).Result; result.Hypothesis != "hold" {
		t.Fatalf("one disagreeing service owner was ignored: %+v", result)
	}

	snapshot = pairedConsensusFixture(t, false)
	child := snapshot.ServiceReceipts[0].Snapshot
	child.LatencyComparison.Version = model.PairedLatencyV2
	snapshot.ServiceReceipts[0] = testkit.Must(Capture(child))(t)
	if _, err := ServiceConsensusSnapshot(snapshot.Hostname, snapshot.ServiceReceipts); err == nil {
		t.Fatal("different comparison versions were accepted across owners")
	}
	child.LatencyComparison = nil
	snapshot.ServiceReceipts[0] = testkit.Must(Capture(child))(t)
	if _, err := ServiceConsensusSnapshot(snapshot.Hostname, snapshot.ServiceReceipts); err == nil {
		t.Fatal("mixed legacy and paired service receipts were accepted")
	}
}
