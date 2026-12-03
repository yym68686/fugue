package platformproducer

import (
	"context"
	"log"
	"sync"
	"time"

	"fugue/internal/model"
)

type PendingHostCapture = func(Policy, model.PlatformArtifactRelease)

// Scheduler runs the existing publication cadence. Callers supply their own
// capture and reconciliation implementation under the shared scope locks.
type Scheduler struct {
	Log                  *log.Logger
	ListScopes           func() ([]string, error)
	WithScopeLock        func(context.Context, string, func(context.Context, func() error) error) (bool, error)
	CurrentPolicyRelease func(string) (string, error)
	Reconcile            func(context.Context, string, PendingHostCapture) (time.Duration, error)
	StartPendingCapture  func(context.Context, string) (PendingHostCapture, func())
	TrackScope           func(context.Context, string) func()
	RunOfflineRecovery   func(context.Context)
}

func (s Scheduler) Run(ctx context.Context) {
	s.run(ctx, WaitForPoll)
}

func (s Scheduler) run(ctx context.Context, wait func(context.Context, time.Duration) bool) {
	// Each authority has its own scheduling and lock. A cell's unavailable
	// dependencies cannot stall legacy publication or another cell's recovery.
	var workers sync.WaitGroup
	defer workers.Wait()
	type scopeWorker struct {
		cancel   context.CancelFunc
		done     <-chan struct{}
		stopping bool
	}
	started := map[string]*scopeWorker{}
	defer func() {
		for _, worker := range started {
			worker.cancel()
		}
	}()
	start := func(scope string) {
		workerCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		started[scope] = &scopeWorker{cancel: cancel, done: done}
		returned := s.TrackScope(workerCtx, scope)
		workers.Add(1)
		go func() {
			defer workers.Done()
			defer close(done)
			defer returned()
			s.runScope(workerCtx, scope)
		}()
	}
	start(Scope)
	workers.Add(1)
	go func() { defer workers.Done(); s.RunOfflineRecovery(ctx) }()
	for ctx.Err() == nil {
		scopes, err := s.ListScopes()
		if err != nil {
			if s.Log != nil {
				s.Log.Printf("platform producer discovery unavailable; retaining existing workers: %v", err)
			}
		} else {
			wanted := map[string]bool{Scope: true}
			for _, scope := range scopes {
				wanted[scope] = true
			}
			for scope, worker := range started {
				select {
				case <-worker.done:
					delete(started, scope)
				default:
					// A reappearing scope waits for the canceled round and
					// its pending capture to actually return, not merely for
					// cancellation or loss of its database lock.
					if !wanted[scope] && !worker.stopping {
						worker.stopping = true
						worker.cancel()
					}
				}
			}
			for _, scope := range scopes {
				if _, exists := started[scope]; exists {
					continue
				}
				start(scope)
			}
		}
		if !wait(ctx, pollInterval) {
			return
		}
	}
}

const pollInterval = 30 * time.Second

func (s Scheduler) runScope(ctx context.Context, scope string) {
	for ctx.Err() == nil {
		_, err := s.WithScopeLock(ctx, scope, func(ctx context.Context, checkSession func() error) error {
			leaderCtx, cancelLeader := context.WithCancel(ctx)
			if s.Log != nil {
				s.Log.Printf("platform configuration producer leadership acquired scope=%s", scope)
			}
			var nextRun time.Time
			// Pending whole-release observation must keep its own cadence.
			// Host captures are coalesced, canceled and joined with this leader.
			kick, stop := s.StartPendingCapture(leaderCtx, scope)
			defer func() {
				cancelLeader()
				stop()
			}()
			lastAuthority := ""
			failures := 0
			for ctx.Err() == nil {
				if err := checkSession(); err != nil {
					return err
				}
				authority, readErr := s.CurrentPolicyRelease(scope)
				if readErr != nil {
					if s.Log != nil {
						s.Log.Printf("platform configuration producer policy unavailable scope=%s: %v", scope, readErr)
					}
				} else if authority != lastAuthority || !time.Now().Before(nextRun) {
					if authority != lastAuthority {
						failures = 0
					}
					interval, err := s.Reconcile(leaderCtx, scope, kick)
					if err != nil {
						failures = min(failures+1, 4)
					} else {
						failures = 0
					}
					if err != nil && s.Log != nil {
						s.Log.Printf("platform configuration producer failed scope=%s; retaining release: %v", scope, err)
					}
					lastAuthority, nextRun = authority, time.Now().Add(nextInterval(interval, scope, failures))
				}
				// Observe policy changes even if compilation happens infrequently.
				if !WaitForPoll(ctx, pollInterval) {
					break
				}
			}
			return nil
		})
		if err != nil && ctx.Err() == nil && s.Log != nil {
			s.Log.Printf("platform configuration producer leadership unavailable scope=%s: %v", scope, err)
		}
		if !WaitForPoll(ctx, pollInterval) {
			return
		}
	}
}

func WaitForPoll(ctx context.Context, interval time.Duration) bool {
	timer := time.NewTimer(max(pollInterval, interval))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
