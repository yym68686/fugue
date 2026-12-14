// Package queuetest drives a single worker turn in isolated PostgreSQL fixtures.
package queuetest

import (
	"fmt"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationqueue"
	"fugue/internal/operationqueue/policy"
)

// Claim runs the real scheduler, including its pre-claim transitions.
func Claim(repo operationqueue.Repository, lane operationqueue.Lane) (model.Operation, bool, error) {
	var q operationqueue.Queue
	return q.Claim(repo, lane, nil, nil)
}

// Start runs the worker responsible for the fixture's operation. Never silently
// use a different operation if the fixture has queued other work first.
func Start(repo operationqueue.Repository, want model.Operation) (model.Operation, bool, error) {
	var q operationqueue.Queue
	var clock func() time.Time
	if want.RetryAt != nil {
		clock = func() time.Time { return *want.RetryAt }
	}
	op, ok, err := q.Claim(repo, policy.LaneFor(want), clock, nil)
	if err == nil && ok && op.ID != want.ID {
		return model.Operation{}, false, fmt.Errorf("worker claimed %s, expected %s", op.ID, want.ID)
	}
	return op, ok, err
}

// MustStart returns the durable attempt to pass to the executor.
func MustStart(t testing.TB, repo operationqueue.Repository, op model.Operation) model.Operation {
	t.Helper()
	claimed, ok, err := Start(repo, op)
	if err != nil || !ok {
		t.Fatalf("claim %s %s: claimed=%t err=%v", op.Type, op.ID, ok, err)
	}
	return claimed
}

// FailCurrent seeds a terminal fixture using the actual snapshot, including
// any claim performed by a previous worker turn. Never used by executors.
func FailCurrent(s interface {
	GetOperation(string) (model.Operation, error)
	FailActiveOperation(model.Operation, string) (model.Operation, error)
}, id, message string) (model.Operation, error) {
	op, err := s.GetOperation(id)
	if err != nil {
		return model.Operation{}, err
	}
	return s.FailActiveOperation(op, message)
}
