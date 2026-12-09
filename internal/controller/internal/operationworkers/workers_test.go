package operationworkers

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestCanceledLaneDoesNotReachClaim(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	runner := Runner{Claim: func() (model.Operation, bool, error) {
		t.Fatal("canceled lane reached the claim port")
		return model.Operation{}, false, nil
	}}
	launch := func(func()) { t.Fatal("canceled lane launched work") }
	for _, mode := range []func(func()){nil, launch} {
		if err := runner.runPending(ctx, mode); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled lane returned %v", err)
		}
	}
}

func TestShutdownJoinsAnOperationClaimedWhileCancellationArrives(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	wait := func(event <-chan struct{}, why string) {
		t.Helper()
		select {
		case <-event:
		case <-time.After(5 * time.Second):
			t.Fatal(why)
		}
	}
	claiming, finishClaim := make(chan struct{}), make(chan struct{})
	processing, finishOperation := make(chan struct{}), make(chan struct{})
	joined := make(chan struct{})
	var claimOnce, operationOnce sync.Once
	releaseClaim := func() { claimOnce.Do(func() { close(finishClaim) }) }
	releaseOperation := func() { operationOnce.Do(func() { close(finishOperation) }) }
	runner := Runner{
		Claim: func() (model.Operation, bool, error) {
			close(claiming)
			<-finishClaim
			return model.Operation{ID: "fixture-operation"}, true, nil
		},
		Handle: func(ctx context.Context, op model.Operation) error {
			if op.ID != "fixture-operation" || !errors.Is(ctx.Err(), context.Canceled) {
				t.Errorf("claimed operation lost its canceled epoch: %q %v", op.ID, ctx.Err())
			}
			close(processing)
			<-finishOperation
			return ctx.Err()
		},
	}
	wakeups, stop := runner.Start(ctx, time.Hour, 0)
	t.Cleanup(func() {
		cancel()
		releaseClaim()
		releaseOperation()
		stop()
	})
	Trigger(wakeups...)
	wait(claiming, "dispatcher did not reach the durable claim")
	cancel()
	go func() { stop(); close(joined) }()
	releaseClaim()
	wait(processing, "claimed operation was dropped during shutdown")
	select {
	case <-joined:
		t.Fatal("shutdown returned before the claimed operation was settled")
	default:
	}
	releaseOperation()
	wait(joined, "shutdown did not wait for the registered operation")
}

func TestTriggerCoalescesAndIgnoresUnconfiguredWakeups(t *testing.T) {
	wake := make(chan struct{}, 1)
	Trigger(nil, wake, wake)
	testkit.Require(t, len(wake) == 1, "duplicate triggers were not coalesced")
}
