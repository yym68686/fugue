package capturereceipts

import (
	"fugue/internal/testkit"
	"sync"
	"testing"
	"time"
)

type testReceipt uint64

func (r testReceipt) CloneReceipt() testReceipt                { return r }
func (r testReceipt) WithSequence(sequence uint64) testReceipt { return testReceipt(sequence) }
func (r testReceipt) WithObservation(sequence uint64, _ time.Time) testReceipt {
	return testReceipt(sequence)
}

func TestCaptureHistoryKeepsFailureBudgetAndDetachedSnapshots(t *testing.T) {
	var ledger Ledger[testReceipt, testReceipt, testReceipt, testReceipt]
	first := ledger.Start()
	ledger.Finish(testReceipt(first), "dns-runtime-facts", true)
	for range CaptureLimit {
		sequence := ledger.Start()
		ledger.Finish(testReceipt(sequence), "agent-request", false)
	}
	before := ledger.Snapshot()
	ledger.Finish(testReceipt(ledger.Start()), "agent-request", true)
	after := ledger.Snapshot()
	testkit.Requiref(t, !(before.Captures.Receipts[0] != 2 || after.Captures.Receipts[0] != 3 || after.Captures.Evicted != 2), "capture retention or snapshot changed: before=%+v after=%+v", before.Captures, after.Captures)
	testkit.Requiref(t, !(after.DNSFailures.Total != 1 || after.DNSFailures.Receipts[0] != testReceipt(first) || after.AgentFailures.Total != 1), "failure budgets changed: DNS=%+v agent=%+v", after.DNSFailures, after.AgentFailures)
}

func TestFailureSequencesTrackTheirOwnStreams(t *testing.T) {
	var ledger Ledger[testReceipt, testReceipt, testReceipt, testReceipt]
	ledger.CompleteDNSPreflight(0, true)
	ledger.CompleteDNSPreflight(0, false)

	var workers sync.WaitGroup
	for range TrafficLimit + 1 {
		workers.Go(func() {
			ledger.RecordTrafficFailure(0)
			ledger.RecordConsumerFailure(0)
		})
	}
	workers.Wait()
	state := ledger.Snapshot()
	testkit.Requiref(t, !(state.DNSPreflightCompleted != 2 || state.DNSPreflightFailures.Total != 1 || state.DNSPreflightFailures.Receipts[0] != 2), "preflight completion sequence changed: %+v", state)
	testkit.Requiref(t, !(state.TrafficFailures.Evicted != 1 || state.TrafficFailures.Total != TrafficLimit+1 || state.ConsumerFailures.Total != TrafficLimit+1), "unexpected totals: traffic=%+v consumer=%+v", state.TrafficFailures, state.ConsumerFailures)
	for index, sequence := range state.TrafficFailures.Receipts {
		testkit.Requiref(t, sequence == testReceipt(index+2), "traffic receipt %d is out of order: %d", index, sequence)
	}
	for index, sequence := range state.ConsumerFailures.Receipts {
		testkit.Requiref(t, sequence == testReceipt(index+1), "consumer receipt %d is out of order: %d", index, sequence)
	}
}
