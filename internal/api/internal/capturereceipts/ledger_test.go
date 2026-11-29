package capturereceipts

import (
	"sync"
	"testing"
	"time"
)

func TestCaptureHistoryKeepsFailureBudgetAndDetachedSnapshots(t *testing.T) {
	var ledger Ledger[uint64, uint64, uint64, uint64]
	first := ledger.Start()
	ledger.Finish(first, "dns-runtime-facts", true)
	for range CaptureLimit {
		sequence := ledger.Start()
		ledger.Finish(sequence, "agent-request", false)
	}
	before := ledger.Snapshot()
	ledger.Finish(ledger.Start(), "agent-request", true)
	after := ledger.Snapshot()
	if before.Captures.Receipts[0] != 2 || after.Captures.Receipts[0] != 3 || after.Captures.Evicted != 2 {
		t.Fatalf("capture retention or snapshot changed: before=%+v after=%+v", before.Captures, after.Captures)
	}
	if after.DNSFailures.Total != 1 || after.DNSFailures.Receipts[0] != first || after.AgentFailures.Total != 1 {
		t.Fatalf("failure budgets changed: DNS=%+v agent=%+v", after.DNSFailures, after.AgentFailures)
	}
}

func TestFailureSequencesTrackTheirOwnStreams(t *testing.T) {
	var ledger Ledger[uint64, uint64, uint64, uint64]
	stamp := func(row *uint64, sequence uint64) { *row = sequence }
	ledger.CompleteDNSPreflight(0, true, stamp)
	ledger.CompleteDNSPreflight(0, false, stamp)

	var workers sync.WaitGroup
	for range TrafficLimit + 1 {
		workers.Go(func() {
			ledger.RecordTrafficFailure(0, func(row *uint64, sequence uint64, _ time.Time) { stamp(row, sequence) })
			ledger.RecordConsumerFailure(0, stamp)
		})
	}
	workers.Wait()
	state := ledger.Snapshot()
	if state.DNSPreflightCompleted != 2 || state.DNSPreflightFailures.Total != 1 || state.DNSPreflightFailures.Receipts[0] != 2 {
		t.Fatalf("preflight completion sequence changed: %+v", state)
	}
	if state.TrafficFailures.Evicted != 1 || state.TrafficFailures.Total != TrafficLimit+1 || state.ConsumerFailures.Total != TrafficLimit+1 {
		t.Fatalf("unexpected totals: traffic=%+v consumer=%+v", state.TrafficFailures, state.ConsumerFailures)
	}
	for index, sequence := range state.TrafficFailures.Receipts {
		if sequence != uint64(index+2) {
			t.Fatalf("traffic receipt %d is out of order: %d", index, sequence)
		}
	}
	for index, sequence := range state.ConsumerFailures.Receipts {
		if sequence != uint64(index+1) {
			t.Fatalf("consumer receipt %d is out of order: %d", index, sequence)
		}
	}
}
