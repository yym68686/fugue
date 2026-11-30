// Package hostedpaths coordinates hosted-path discovery and input capture.
package hostedpaths

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
)

// CaptureAllowed identifies the continuously serving global producer that can
// schedule hosted-path work while its ordinary publication is pending.
func CaptureAllowed(scope string, policy platformproducer.Policy) bool {
	return scope == platformproducer.Scope && policy.Mode == "serving" &&
		policy.Serving != nil && !policy.Serving.SinglePublication &&
		policy.InputSource == "business-static-intent" && policy.TargetScope == platformconfig.GlobalScopeKey &&
		policy.PublicationRole == "" && policy.DNSPolicyArtifactID != ""
}

// CaptureGate permits at most one full input capture at a time. An ordinary
// capture cancels a host-only capture and retries after that capture returns.
// The gate grants no durable participation or publication authority.
type CaptureGate struct {
	mu         sync.Mutex
	busy       bool
	cancelHost context.CancelFunc
}

func (g *CaptureGate) Enter(ctx context.Context, hostOnly bool) (context.Context, func(), bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if ctx.Err() != nil {
		return ctx, nil, false
	}
	if g.busy {
		if !hostOnly && g.cancelHost != nil {
			g.cancelHost()
		}
		return ctx, nil, false
	}
	g.busy = true
	if hostOnly {
		ctx, g.cancelHost = context.WithCancel(ctx)
	}
	return ctx, func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.cancelHost != nil {
			g.cancelHost()
		}
		g.cancelHost = nil
		g.busy = false
	}, true
}

type Job struct {
	Policy    platformproducer.Policy
	Authority model.PlatformArtifactRelease
}

type PendingInputs struct {
	ReadWakeHint      func(context.Context) (string, error)
	OpenObservation   func(context.Context) func()
	Capture           func(context.Context, Job) error
	ReportReadFailure func(error)
	ReportDeferred    func(Job, error)
}

// StartPending runs the elected producer's host-only capture scheduler. Retry
// state belongs to the serial worker and is reset with its leadership.
func (g *CaptureGate) StartPending(ctx context.Context, scope string, inputs PendingInputs) (func(platformproducer.Policy, model.PlatformArtifactRelease), func()) {
	if scope != platformproducer.Scope {
		return nil, func() {}
	}
	var last string
	var retry time.Time
	return queue(ctx, func(ctx context.Context, j Job) {
		if !CaptureAllowed(scope, j.Policy) {
			return
		}
		defer inputs.OpenObservation(ctx)()
		read, cancel := context.WithTimeout(ctx, 5*time.Second)
		hint, err := inputs.ReadWakeHint(read)
		cancel()
		if err != nil {
			if ctx.Err() == nil && inputs.ReportReadFailure != nil {
				inputs.ReportReadFailure(err)
			}
			return
		}
		if hint == "" {
			return
		}
		key := j.Authority.ID + "|" + hint
		if key == last && time.Now().Before(retry) {
			return
		}
		input, release, acquired := g.Enter(ctx, true)
		if !acquired {
			return
		}
		defer release()
		err = inputs.Capture(input, j)
		// A cancelled capture must not suppress the next eligible attempt.
		if input.Err() != nil {
			return
		}
		last = key
		wait := 5 * time.Minute
		if err != nil {
			wait = time.Minute
		}
		retry = time.Now().Add(wait)
		if err != nil && ctx.Err() == nil && inputs.ReportDeferred != nil {
			inputs.ReportDeferred(j, err)
		}
	})
}

// queue coalesces ticks into one worker for the elected producer. Stopping
// joins the active capture before the caller returns leadership.
func queue(parent context.Context, run func(context.Context, Job)) (func(platformproducer.Policy, model.PlatformArtifactRelease), func()) {
	ctx, cancel := context.WithCancel(parent)
	jobs := make(chan Job, 1)
	var busy atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case job := <-jobs:
				if ctx.Err() != nil {
					return
				}
				run(ctx, job)
				busy.Store(false)
			}
		}
	}()
	return func(policy platformproducer.Policy, authority model.PlatformArtifactRelease) {
		if ctx.Err() != nil || !busy.CompareAndSwap(false, true) {
			return
		}
		select {
		case jobs <- Job{Policy: policy, Authority: authority}:
		case <-ctx.Done():
			busy.Store(false)
		}
	}, func() { cancel(); wg.Wait() }
}
