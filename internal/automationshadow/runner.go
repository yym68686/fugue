package automationshadow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"fugue/internal/store/contract"
)

const lockName = "automation-shadow-control-loop"

type Checkpoints interface {
	ReadAutomationShadowCursor(context.Context) ([]byte, error)
	CompareAndSwapAutomationShadowCursor(context.Context, []byte, []byte) (bool, error)
}

type LeadershipStore interface {
	Checkpoints
	WithAdvisoryLock(context.Context, string, func() error) (bool, error)
}

type Runner struct {
	Store                 LeadershipStore
	Evaluator             Evaluator
	OwnsWriter            func(context.Context) (bool, error)
	SetLeader             func(bool)
	RecordContention      func()
	RecordLeadershipError func(error)
	RecordRun             func(time.Time, time.Duration, RunSummary, error)
	CheckWorkerInputs     func(context.Context) error
	checkpoints           Checkpoints
	recordPass            func(context.Context, bool) error
}

// Run elects a scheduler and resumes its persisted evaluation cursors.
func (r Runner) Run(ctx context.Context) {
	r.run(ctx, func(run func(Runner) error) (bool, error) {
		return r.Store.WithAdvisoryLock(ctx, lockName, func() error { return run(r) })
	})
}

// RunWorker keeps the same evaluator and cursor semantics as the embedded API,
// but binds all worker writes to the session holding the scheduler lock.
// buildEvaluator must bind the intent, dispatch and audit writes to session.
func (r Runner) RunWorker(ctx context.Context, scheduler PostgresScheduler, buildEvaluator func(PostgresShadowSession) Evaluator) {
	r.OwnsWriter = scheduler.OwnsWriter
	r.run(ctx, func(run func(Runner) error) (bool, error) {
		return scheduler.WithLeadership(ctx, func(session PostgresShadowSession) error {
			leader := r
			leader.OwnsWriter = session.OwnsWriter
			leader.Evaluator = buildEvaluator(session)
			leader.checkpoints = session
			leader.recordPass = session.recordPass
			return run(leader)
		})
	})
}

func (r Runner) run(ctx context.Context, acquire func(func(Runner) error) (bool, error)) {
	interval := r.Evaluator.Interval
	if interval <= 0 {
		interval = DefaultInterval
	}
	retryInterval := min(5*time.Second, max(time.Second, interval))
	for ctx.Err() == nil {
		owned, err := r.ownsWriter(ctx)
		if owned && err == nil {
			acquired, lockErr := acquire(func(leader Runner) error {
				if r.SetLeader != nil {
					r.SetLeader(true)
					defer r.SetLeader(false)
				}
				return leader.runLeader(ctx, interval)
			})
			err = lockErr
			if ctx.Err() == nil && err == nil && !acquired && r.RecordContention != nil {
				r.RecordContention()
			}
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil && r.RecordLeadershipError != nil {
			r.RecordLeadershipError(err)
		}
		if !wait(ctx, retryInterval) {
			return
		}
	}
}

func (r Runner) ownsWriter(ctx context.Context) (bool, error) {
	check, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return r.OwnsWriter(check)
}

func (r Runner) runLeader(ctx context.Context, interval time.Duration) error {
	checkpoints := r.checkpoints
	if checkpoints == nil {
		checkpoints = r.Store
	}
	load, cancel := context.WithTimeout(ctx, 5*time.Second)
	cursor, persisted, err := LoadCursor(load, checkpoints)
	cancel()
	if err != nil {
		return err
	}
	for ctx.Err() == nil {
		owned, err := r.ownsWriter(ctx)
		if err != nil || !owned {
			return err
		}
		started := time.Now().UTC()
		var summary RunSummary
		var nextInterval time.Duration
		if r.CheckWorkerInputs != nil {
			check, cancel := context.WithTimeout(ctx, 5*time.Second)
			err = r.CheckWorkerInputs(check)
			cancel()
		}
		if err == nil {
			summary, nextInterval, err = r.Evaluator.RunOnce(ctx, started, cursor)
		}
		if ctx.Err() != nil {
			return nil
		}
		save, cancel := context.WithTimeout(ctx, 5*time.Second)
		next, saveErr := SaveCursor(save, checkpoints, cursor, persisted)
		if saveErr == nil && r.recordPass != nil {
			saveErr = r.recordPass(save, err == nil)
		}
		cancel()
		if r.RecordRun != nil {
			r.RecordRun(started, time.Since(started), summary, errors.Join(err, saveErr))
		}
		if saveErr != nil {
			return saveErr
		}
		persisted = next
		if nextInterval <= 0 {
			nextInterval = interval
		}
		if !wait(ctx, nextInterval) {
			return nil
		}
	}
	return nil
}

func wait(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func LoadCursor(ctx context.Context, db Checkpoints) (Cursor, []byte, error) {
	stored, err := db.ReadAutomationShadowCursor(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("read automation shadow cursor: %w", err)
	}
	cursor := Cursor{}
	if len(stored) != 0 {
		if err := json.Unmarshal(stored, &cursor); err != nil || cursor == nil {
			return nil, nil, errors.New("invalid persisted automation shadow cursor")
		}
	}
	return cursor, stored, nil
}

func SaveCursor(ctx context.Context, db Checkpoints, cursor Cursor, previous []byte) ([]byte, error) {
	next, err := json.Marshal(cursor)
	if err != nil {
		return nil, fmt.Errorf("encode automation shadow cursor: %w", err)
	}
	if bytes.Equal(next, previous) {
		return previous, nil
	}
	updated, err := db.CompareAndSwapAutomationShadowCursor(ctx, previous, next)
	if err != nil {
		return nil, fmt.Errorf("commit automation shadow cursor: %w", err)
	}
	if !updated {
		return nil, fmt.Errorf("commit automation shadow cursor: %w", contract.ErrConflict)
	}
	return next, nil
}
