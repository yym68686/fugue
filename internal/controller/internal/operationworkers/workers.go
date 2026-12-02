// Package operationworkers owns the lifecycle of one Controller operation lane.
// It is given only the lane's claim and execution functions, not a Store.
package operationworkers

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"fugue/internal/model"
)

type Stage string

const (
	Dispatch Stage = "dispatch"
	Drain    Stage = "drain"
	Execute  Stage = "execute"
)

type Runner struct {
	Claim   func() (model.Operation, bool, error)
	Handle  func(context.Context, model.Operation) error
	OnError func(Stage, model.Operation, error)
}

type epochKey struct{}

type epoch struct {
	ctx   context.Context
	tasks sync.WaitGroup
}

func (e *epoch) start(run func()) {
	e.tasks.Add(1)
	go func() {
		defer e.tasks.Done()
		run()
	}()
}

// StartChild runs maintenance in the epoch that claimed the operation, not
// under the operation's own deadline. The call must come from an operation
// still running in that epoch. Direct callers retain the background fallback.
func StartChild(operation context.Context, run func(context.Context)) {
	if owner, ok := operation.Value(epochKey{}).(*epoch); ok {
		owner.start(func() { run(owner.ctx) })
		return
	}
	go run(context.Background())
}

// Start returns a coalescing wakeup for each lane worker. A nonpositive count
// is the existing unbounded mode: one dispatcher and a task per claimed
// operation. Stop cancels and joins the entire epoch, including its children.
func (r Runner) Start(parent context.Context, poll time.Duration, count int) ([]chan struct{}, func()) {
	worker, cancel := context.WithCancel(parent)
	owner := &epoch{ctx: worker}
	ctx := context.WithValue(worker, epochKey{}, owner)
	stage := Drain
	var launch func(func())
	if count <= 0 {
		count, stage, launch = 1, Dispatch, owner.start
	}
	wakeups := make([]chan struct{}, 0, count)
	for range count {
		wake := make(chan struct{}, 1)
		wakeups = append(wakeups, wake)
		owner.start(func() {
			ticker := time.NewTicker(poll)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-wake:
				case <-ticker.C:
				}
				r.report(stage, model.Operation{}, r.runPending(ctx, launch))
			}
		})
	}
	return wakeups, func() { cancel(); owner.tasks.Wait() }
}

func Trigger(wakeups ...chan struct{}) {
	for _, wake := range wakeups {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

func (r Runner) DrainPending(ctx context.Context) error {
	return r.runPending(ctx, nil)
}

func (r Runner) runPending(ctx context.Context, launch func(func())) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		op, found, err := r.Claim()
		if err != nil {
			return fmt.Errorf("claim pending operation: %w", err)
		}
		if !found {
			return nil
		}
		if launch != nil {
			// The dispatcher is still in the epoch, so shutdown cannot
			// return between the durable claim and registration here.
			launch(func() { r.report(Execute, op, r.Handle(ctx, op)) })
		} else if err := r.Handle(ctx, op); err != nil {
			return err
		}
	}
}

func (r Runner) report(stage Stage, op model.Operation, err error) {
	if r.OnError != nil && err != nil && !errors.Is(err, context.Canceled) {
		r.OnError(stage, op, err)
	}
}
