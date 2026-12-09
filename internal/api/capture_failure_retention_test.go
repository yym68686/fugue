package api

import (
	"context"
	"errors"
	"fugue/internal/testkit"
	"testing"
)

func TestAgentFailureReceiptsSurviveUnrelatedSuccessfulReads(t *testing.T) {
	s := &Server{}
	_, failure := s.beginCaptureTrace(context.Background(), "agent-request")
	s.finishCaptureTrace(failure, "grant_constraint", errors.New("private-error"), 0, 1)
	for range captureReceiptLimit * 3 {
		_, success := s.beginCaptureTrace(context.Background(), "dns-runtime-facts")
		s.finishCaptureTrace(success, "ready", nil, 0, 0)
	}
	snapshot := s.captureSnapshot().(map[string]any)
	for _, row := range snapshot["receipts"].([]captureReceipt) {
		testkit.Require(t, row.Kind != "agent-request", "fixture did not evict the original shared receipt")
	}
	failures, ok := snapshot["agent_failures"].(map[string]any)
	testkit.Require(t, ok, "Agent failure evidence was evicted by unrelated DNS reads")
	rows := failures["receipts"].([]captureReceipt)
	testkit.Require(t, !(len(rows) != 1 || rows[0].Sequence != failure.receipt.Sequence || rows[0].Outcome != "grant_constraint" || failures["total"] != uint64(1) || failures["evicted"] != uint64(0)), "failure evidence lost or misattributed", failures)
	for range captureReceiptLimit + 2 {
		_, next := s.beginCaptureTrace(context.Background(), "agent-request")
		s.finishCaptureTrace(next, "authority", errors.New("private-error"), 0, 1)
	}
	testkit.Require(t, rows[0].Sequence == failure.receipt.Sequence, "later eviction mutated a returned failure snapshot")
	failures = s.captureSnapshot().(map[string]any)["agent_failures"].(map[string]any)
	testkit.Require(t, !(len(failures["receipts"].([]captureReceipt)) != captureReceiptLimit || failures["total"] != uint64(captureReceiptLimit+3) || failures["evicted"] != uint64(3)), "failure evidence retention is unbounded or unaccounted", failures)
}

func TestAgentFailureReceiptsDoNotClassifyOtherCaptureKindsAsRequests(t *testing.T) {
	s := &Server{}
	for _, kind := range []string{"agent-preview", "agent-internal", "dns-runtime-facts"} {
		_, trace := s.beginCaptureTrace(context.Background(), kind)
		s.finishCaptureTrace(trace, "authority", errors.New("private-error"), 0, 1)
	}
	_, trace := s.beginCaptureTrace(context.Background(), "agent-request")
	s.finishCaptureTrace(trace, "ok", nil, 1, 1)
	failures, ok := s.captureSnapshot().(map[string]any)["agent_failures"].(map[string]any)
	testkit.Require(t, !(!ok || failures["total"] != uint64(0) || len(failures["receipts"].([]captureReceipt)) != 0), "preview, internal, DNS or successful reads were counted as Agent failures", failures)
}

func TestCaptureSnapshotCannotRewriteRetainedEvidence(t *testing.T) {
	s := &Server{}
	ctx, trace := s.beginCaptureTrace(context.Background(), "dns-runtime-facts")
	observeCapture(ctx, captureEvent{Stage: "original", Mismatches: []string{"fence"},
		DNSReplacement: &captureDNSReplacement{Base: "state_replaced"}})
	finished := s.finishCaptureTrace(trace, "authority", errors.New("private-error"), 0, 1)
	finished.Events[0].Mismatches[0] = "changed by request"
	first := s.captures.Snapshot()
	first.Captures.Receipts[0].Events[0].DNSReplacement.Base = "changed by snapshot"
	first.DNSFailures.Receipts[0].Events[0].Stage = "changed by failure snapshot"
	retained := s.captures.Snapshot()
	for _, observed := range []captureReceipt{retained.Captures.Receipts[0], retained.DNSFailures.Receipts[0]} {
		event := observed.Events[0]
		testkit.Requiref(t, !(event.Stage != "original" || event.Mismatches[0] != "fence" || event.DNSReplacement.Base != "state_replaced"), "retained capture was rewritten: %+v", event)
	}
}
