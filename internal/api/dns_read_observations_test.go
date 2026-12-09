package api

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/runtimeobservation"
	"fugue/internal/testkit"
)

func TestDNSReadDatabaseCorrelationSeparatesSiblingCaptures(t *testing.T) {
	s := &Server{}
	db := &runtimeobservation.DatabaseRecorder{}
	base, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	parent := runtimeobservation.WithDatabaseOperation(base, "http-request")
	parentID := runtimeobservation.DatabaseOperationFromContext(parent).ID
	deadline, _ := base.Deadline()
	var want [2]uint64
	var queryContexts [2]context.Context
	var workers sync.WaitGroup
	for i := range want {
		workers.Add(1)
		go func() {
			defer workers.Done()
			ctx, trace := s.beginDNSRuntimeFactsCapture(parent)
			op := runtimeobservation.DatabaseOperationFromContext(ctx)
			want[i] = op.ID
			testkit.Checkf(t, !(op.ID == 0 || op.Parent != parentID || op.Name != "dns-runtime-facts"), "capture has no distinct child operation: %+v", op)
			readCtx, finish := startDNSReadPhase(ctx, dnsReadAuthorityRecheck)
			if got, ok := readCtx.Deadline(); !ok || got != deadline || readCtx.Done() != base.Done() {
				t.Error("correlation changed the caller budget")
			}
			queryContexts[i] = readCtx
			finish()
			s.finishCaptureTrace(trace, "authority_recheck", context.DeadlineExceeded, 0, 0)
		}()
	}
	workers.Wait()
	testkit.Requiref(t, want[0] != want[1], "sibling reads share a database operation: %v", want)
	// Exercise the real recorder serially so its intentionally best-effort
	// contention policy cannot make the identity assertions flaky.
	for _, ctx := range queryContexts {
		fact := db.StartQuery(ctx, 1, 1, time.Time{}, "SELECT 1", nil)
		db.FinishQuery(fact, context.DeadlineExceeded)
	}
	snapshot, err := db.Snapshot(t.Context())
	mustNoErr(t, err)
	failureView := snapshot.(map[string]any)["failures"].(map[string]any)
	testkit.Require(t, failureView["total"] == uint64(2), "missing observed driver failures", failureView)
	receipts := s.captureSnapshot().(map[string]any)["dns_failures"].(map[string]any)["receipts"].([]captureReceipt)
	seen := map[uint64]bool{}
	for _, receipt := range receipts {
		seen[receipt.DatabaseOperationID] = true
	}
	for _, id := range want {
		testkit.Require(t, seen[id], "failure receipt lost the driver operation ID", id)
	}
	rows := failureView["receipts"].([]runtimeobservation.DatabaseFailureFact)
	testkit.Require(t, !(len(rows) != len(want) || rows[0].Operation.ID == rows[1].Operation.ID), "missing distinct database failures", rows)
	for _, row := range rows {
		testkit.Require(t, seen[row.Operation.ID], "driver failure cannot join its DNS capture", row.Operation)
	}
	ctx, trace := s.beginDNSRuntimeFactsCapture(context.Background())
	if op := runtimeobservation.DatabaseOperationFromContext(ctx); op.ID == 0 || op.Parent != 0 || trace.receipt.DatabaseOperationID != op.ID {
		t.Fatal("background DNS read cannot join its database activity", op)
	}
}

func TestDNSReadTimingsAggregateExactWallIntervalsWithoutChangingContext(t *testing.T) {
	s := &Server{}
	ctx, trace := s.beginCaptureTrace(context.Background(), "dns-runtime-facts")
	at := trace.receipt.StartedAt
	deadline := at.Add(10 * time.Second)
	trace.observeDNSReadStage(dnsReadInitialSource, dnsReadAssignmentResolution, at.Add(time.Second), at.Add(3*time.Second), deadline, true)
	trace.observeDNSReadStage(dnsReadInitialSource, dnsReadAssignmentResolution, at.Add(4*time.Second), at.Add(11*time.Second), deadline, true)
	// Completion order is not start order; bounds must still retain the first
	// actual start and latest finish, not the last callback's offsets.
	trace.observeDNSReadStage(dnsReadInitialSource, dnsReadAssignmentResolution, at.Add(2*time.Second), at.Add(2500*time.Millisecond), deadline, true)
	trace.observeDNSReadStage(dnsReadAuthorityRecheck, dnsReadConsumerInventory, at.Add(12*time.Second), at.Add(13*time.Second), deadline, true)
	trace.observeDNSReadStage(dnsReadValidation, dnsReadTotal, at.Add(14*time.Second), at.Add(15*time.Second), time.Time{}, false)
	phaseCtx, finish := startDNSReadPhase(ctx, dnsReadBackend)
	testkit.Require(t, !(phaseCtx.Done() != ctx.Done() || phaseCtx.Err() != ctx.Err()), "phase changed cancellation")
	finish()
	s.finishCaptureTrace(trace, "authority_recheck", errDNSRuntimeFacts, 0, 0)
	rows := captureReceipts(t, s)
	testkit.Require(t, !(len(rows) != 1 || len(rows[0].DNSRead) != 4 || len(rows[0].Events) != 0 || rows[0].Dropped != 0), "timings interfered with rejection events or fixed retention", rows)
	want := dnsReadStageObservation{Phase: "initial_source", Stage: "assignment_resolution", Calls: 3,
		ElapsedMillis: 9500, MaxMillis: 7000, HasDeadline: true, FirstStartOffset: 1000,
		LastFinishOffset: 11000, FirstRemainingMillis: 9000, LastRemainingMillis: -1000}
	if rows[0].DNSRead[0] != want {
		t.Fatal("lost exact aggregate timing", rows[0].DNSRead[0], want)
	}
	recheck := rows[0].DNSRead[2]
	testkit.Require(t, !(recheck.FirstRemainingMillis != -2000 || recheck.LastRemainingMillis != -3000 || recheck.Calls != 1 || !recheck.HasDeadline), "expired budget clamped to zero or confused with no deadline", recheck)
	unbounded := rows[0].DNSRead[3]
	testkit.Require(t, !(unbounded.HasDeadline || unbounded.FirstRemainingMillis != 0 || unbounded.LastRemainingMillis != 0), "unbounded context invented a deadline", unbounded)
	before := append([]dnsReadStageObservation(nil), rows[0].DNSRead...)
	trace.observeDNSReadStage(dnsReadInitialSource, dnsReadTotal, at, at.Add(time.Hour), deadline, true)
	testkit.Require(t, reflect.DeepEqual(before, rows[0].DNSRead), "late timing rewrote completed receipt")
}

func TestDNSReadTimingsPreserveDeadlineCancellationAndShortCircuit(t *testing.T) {
	s := &Server{}
	parent, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	ctx, trace := s.beginCaptureTrace(parent, "dns-runtime-facts")
	ctx, finish := startDNSReadPhase(ctx, dnsReadAuthorityRecheck)
	wantDeadline, _ := parent.Deadline()
	gotDeadline, ok := ctx.Deadline()
	testkit.Require(t, !(!ok || gotDeadline != wantDeadline || ctx.Done() != parent.Done()), "phase changed request budget")
	cancel()
	testkit.Require(t, ctx.Err() == context.Canceled, "phase hid cancellation")
	finish()
	s.finishCaptureTrace(trace, "authority_recheck", errDNSRuntimeFacts, 0, 0)
	row := captureReceipts(t, s)[0].DNSRead[0]
	testkit.Require(t, !(row.Phase != "authority_recheck" || row.Stage != "total" || !row.HasDeadline || row.Calls != 1), "cancellation lost timing", row)
	// No recorder means no context method is invoked, including Err/Deadline.
	counted := &dnsRecheckContext{Context: context.Background(), err: context.DeadlineExceeded}
	startDNSReadStage(counted, dnsReadTotal)()
	testkit.Require(t, counted.reads == 0, "disabled timing evaluated context.Err")
}

func TestDNSReadTimingsBoundedConcurrentAndRetainedWithFailure(t *testing.T) {
	s := &Server{}
	for range dnsCaptureFailureLimit + 1 {
		ctx, trace := s.beginCaptureTrace(context.Background(), "dns-runtime-facts")
		at := trace.receipt.StartedAt
		var workers sync.WaitGroup
		for range 4 {
			workers.Add(1)
			go func() {
				defer workers.Done()
				for phase := range dnsReadPhaseCount {
					for stage := range dnsReadStageCount {
						trace.observeDNSReadStage(phase, stage, at, at.Add(time.Millisecond), at.Add(time.Second), true)
					}
				}
			}()
		}
		workers.Wait()
		trace.observeDNSReadStage(dnsReadPhaseCount, dnsReadTotal, at, at, at, true)
		trace.observeDNSReadStage(dnsReadInitialSource, dnsReadStageCount, at, at, at, true)
		for range captureEventLimit + 1 {
			observeCapture(ctx, captureEvent{Stage: "authority_recheck_rejected", Rejection: "context"})
		}
		s.finishCaptureTrace(trace, "authority_recheck", errDNSRuntimeFacts, 0, 0)
	}
	for range captureReceiptLimit + 1 {
		_, trace := s.beginCaptureTrace(context.Background(), "agent-request")
		at := trace.receipt.StartedAt
		trace.observeDNSReadStage(dnsReadInitialSource, dnsReadTotal, at, at, at, true)
		s.finishCaptureTrace(trace, "ready", nil, 0, 0)
	}
	snapshot := s.captureSnapshot().(map[string]any)
	failures := snapshot["dns_failures"].(map[string]any)
	testkit.Require(t, !(failures["total"] != uint64(dnsCaptureFailureLimit+1) || failures["evicted"] != uint64(1)), "failure accounting changed", failures)
	for _, receipt := range failures["receipts"].([]captureReceipt) {
		testkit.Require(t, !(len(receipt.DNSRead) != int(dnsReadPhaseCount)*int(dnsReadStageCount) || len(receipt.Events) != captureEventLimit || receipt.Dropped != 1), "timings consumed rejection-event budget or exceeded bounds", receipt)
		for _, row := range receipt.DNSRead {
			testkit.Require(t, !(row.Calls != 4 || row.ElapsedMillis != 4 || row.MaxMillis != 1), "concurrent updates lost", row)
		}
	}
	for _, receipt := range snapshot["receipts"].([]captureReceipt) {
		testkit.Require(t, len(receipt.DNSRead) == 0, "non-DNS read retained DNS timings")
	}
	raw, err := json.Marshal(snapshot)
	testkit.Require(t, !(err != nil || len(raw) > 1<<20 || strings.Contains(string(raw), "private-")), "observation exceeded socket budget or privacy boundary", len(raw), err)
}
