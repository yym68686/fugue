package producerobservation

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"fugue/internal/platformproducer"
	"fugue/internal/testkit"
)

func TestProducerRuntimeCanceledWorkerRemainsUntilReturn(t *testing.T) {
	r := New()
	ctx, cancel := context.WithCancel(t.Context())
	managerReturned := r.Manager()
	workerReturned := r.Worker(ctx, platformproducer.Scope)
	inputReturned := r.Input(platformproducer.Scope)
	before := r.Snapshot(false, false, nil)
	testkit.Require(t, !(before.Workers.Active != 1 || before.NewInput.Active != 1 || len(before.ActiveWorkers) != 1 || before.ActiveWorkers[0].CancellationSeen), "live worker is absent", before)
	cancel()
	during := r.Snapshot(false, false, nil)
	testkit.Require(t, !(during.Workers.Active != 1 || during.NewInput.Active != 1 || !during.ActiveWorkers[0].CancellationSeen), "cancellation was mistaken for exit", during)
	secondReturned := r.Worker(t.Context(), platformproducer.Scope)
	if got := r.Snapshot(false, false, nil); got.Workers.Active != 2 || len(got.ActiveWorkers) != 2 || got.Scopes[0].Workers.Active != 2 {
		t.Fatal("overlapping lifetimes collapsed", got)
	}
	inputReturned()
	workerReturned()
	workerReturned()
	secondReturned()
	managerReturned()
	after := r.Snapshot(false, false, nil)
	testkit.Require(t, !(!after.TrackingComplete || after.Workers.Active != 0 || after.Workers.Returned != 2 || after.NewInput.Returned != 1 || after.Managers.Returned != 1 || len(after.ActiveWorkers) != 0), "returned lifetimes were not joined", after)
	after.Scopes[0].Scope = "mutated-copy"
	testkit.Require(t, r.Snapshot(false, false, nil).Scopes[0].Scope == platformproducer.Scope, "caller mutated retained observation state")
}
func TestProducerRuntimeBoundedOverflowNeverBecomesCompleteZero(t *testing.T) {
	r := New()
	for i := range 33 {
		r.Input(fmt.Sprintf("%s:cell-%d", platformproducer.Scope, i))()
	}
	returns := []func(){}
	for range 129 {
		returns = append(returns, r.Worker(t.Context(), platformproducer.Scope+":cell-0"))
	}
	active := r.Snapshot(false, false, nil)
	testkit.Require(t, !(active.TrackingComplete || len(active.Scopes) != 32 || len(active.ActiveWorkers) != 128 || active.Workers.Active != 129), "observation exceeded bounds or hid omitted work", active)
	for _, returned := range returns {
		returned()
	}
	zero := r.Snapshot(false, false, nil)
	raw, err := json.Marshal(zero)
	testkit.Require(t, !(err != nil || len(raw) > 65536 || zero.TrackingComplete || zero.NewInput.Active != 0 || zero.Workers.Active != 0), "overflow became a complete empty roster or unbounded response", len(raw), err, zero)
}
