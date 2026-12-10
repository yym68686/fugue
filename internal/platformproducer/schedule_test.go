package platformproducer

import (
	"context"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestSchedulerRetainsScopeLocksUntilPendingWorkHasStopped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const cell = Scope + ":cell-us"
	reconciled := make(chan string, 2)
	stopped := map[string]chan struct{}{Scope: make(chan struct{}), cell: make(chan struct{})}
	unlocked := make(chan string, 2)
	returned := make(chan string, 2)
	offlineStopped := make(chan struct{})
	done := make(chan struct{})
	wait := func() string {
		t.Helper()
		select {
		case scope := <-reconciled:
			return scope
		case <-time.After(2 * time.Second):
			t.Fatal("both scopes did not reconcile independently")
			return ""
		}
	}
	scheduler := Scheduler{
		ListScopes: func() ([]string, error) { return []string{cell}, nil },
		WithScopeLock: func(ctx context.Context, scope string, held func(context.Context, func() error) error) (bool, error) {
			err := held(ctx, func() error { return nil })
			select {
			case <-stopped[scope]:
			default:
				t.Errorf("scope lock %s was released before its pending capture stopped", scope)
			}
			unlocked <- scope
			return true, err
		},
		CurrentPolicyRelease: func(scope string) (string, error) { return "release-" + scope, nil },
		Reconcile: func(_ context.Context, scope string, capture PendingHostCapture) (time.Duration, error) {
			capture(Policy{}, model.PlatformArtifactRelease{})
			return time.Minute, nil
		},
		StartPendingCapture: func(_ context.Context, scope string) (PendingHostCapture, func()) {
			return func(Policy, model.PlatformArtifactRelease) { reconciled <- scope }, func() { close(stopped[scope]) }
		},
		TrackScope: func(_ context.Context, scope string) func() { return func() { returned <- scope } },
		RunOfflineRecovery: func(ctx context.Context) {
			<-ctx.Done()
			close(offlineStopped)
		},
	}
	go func() {
		defer close(done)
		scheduler.Run(ctx)
	}()
	scopes := map[string]bool{wait(): true, wait(): true}
	testkit.Requiref(t, !(!scopes[Scope] || !scopes[cell] || len(unlocked) != 0), "unexpected reconciliation or early lock release: %v", scopes)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("scheduler did not join its scoped and offline workers")
	}
	testkit.Require(t, !(len(returned) != 2 || len(unlocked) != 2), "scheduler returned before cleaning up both scopes")
	locks := map[string]bool{<-unlocked: true, <-unlocked: true}
	testkit.Requiref(t, !(!locks[Scope] || !locks[cell]), "scheduler changed lock scopes: %v", locks)
	select {
	case <-offlineStopped:
	default:
		t.Fatal("scheduler returned before stopping offline recovery")
	}
}

func TestSchedulerNeverRestartsScopeWhileCanceledCaptureStillReturns(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const cell = Scope + ":cell-test"
	rounds := make(chan bool)
	listed := make(chan struct{})
	started, exited := make(chan struct{}, 2), make(chan struct{}, 2)
	entered := make(chan struct{}, 2)
	stopping := make(chan struct{}, 2)
	releaseOld := make(chan struct{})
	done := make(chan struct{})
	recv := func(signal <-chan struct{}, message string) {
		t.Helper()
		select {
		case <-signal:
		case <-time.After(2 * time.Second):
			t.Fatal(message)
		}
	}
	s := Scheduler{
		ListScopes: func() ([]string, error) {
			select {
			case present := <-rounds:
				if present {
					return []string{cell}, nil
				}
			case <-ctx.Done():
			}
			return nil, nil
		},
		WithScopeLock: func(ctx context.Context, _ string, run func(context.Context, func() error) error) (bool, error) {
			return true, run(ctx, func() error { return nil })
		},
		CurrentPolicyRelease: func(scope string) (string, error) { return scope, nil },
		Reconcile:            func(context.Context, string, PendingHostCapture) (time.Duration, error) { return time.Minute, nil },
		StartPendingCapture: func(_ context.Context, scope string) (PendingHostCapture, func()) {
			if scope == cell {
				entered <- struct{}{}
			}
			return nil, func() {
				if scope == cell {
					stopping <- struct{}{}
					<-releaseOld
				}
			}
		},
		TrackScope: func(_ context.Context, scope string) func() {
			if scope != cell {
				return func() {}
			}
			started <- struct{}{}
			return func() { exited <- struct{}{} }
		},
		RunOfflineRecovery: func(ctx context.Context) { <-ctx.Done() },
	}
	go func() {
		defer close(done)
		s.run(ctx, func(ctx context.Context, _ time.Duration) bool {
			select {
			case listed <- struct{}{}:
				return true
			case <-ctx.Done():
				return false
			}
		})
	}()
	defer func() {
		select {
		case <-releaseOld:
		default:
			close(releaseOld)
		}
	}()
	set := func(present bool) {
		t.Helper()
		select {
		case rounds <- present:
		case <-time.After(2 * time.Second):
			t.Fatal("scope discovery stopped")
		}
		recv(listed, "scope discovery did not complete")
	}
	set(true)
	recv(started, "initial scope was not scheduled")
	recv(entered, "initial scope did not enter its capture")
	set(false)
	recv(stopping, "removed scope did not start draining")
	set(true)
	select {
	case <-started:
		t.Fatal("scope restarted before its old attempt returned")
	default:
	}
	close(releaseOld)
	recv(exited, "canceled scope did not return")
	// Closing its private done channel follows TrackScope's callback, so
	// allow another discovery pass if the manager observes that event first.
	deadline := time.Now().Add(2 * time.Second)
	for len(started) == 0 && time.Now().Before(deadline) {
		set(true)
	}
	recv(started, "scope was not eligible to restart after its old attempt returned")
	cancel()
	recv(done, "scheduler did not stop")
}
