package migration

import (
	"context"
	"sync"
	"time"
)

const endpointProbeInterval = time.Second

type endpointSampler struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	begin  chan struct{}
	start  sync.Once
	stop   sync.Once
	probe  func(context.Context) bool
	record func(EndpointObservation)
	timing EndpointObservation
}

type EndpointObservation struct {
	samples           int
	lastSuccess       time.Time
	lastBeforeFailure time.Time
	firstFailure      time.Time
	lastFailure       time.Time
	firstRecovery     time.Time
	unavailableReason string
}

// ObserveEndpoint owns the cutover probe window. The caller supplies a
// verified stable endpoint probe and an operation-scoped evidence writer.
func ObserveEndpoint(ctx context.Context, resuming bool, probe func(context.Context) bool, record func(EndpointObservation)) EndpointTiming {
	ctx, cancel := context.WithCancel(ctx)
	sampler := &endpointSampler{
		ctx: ctx, cancel: cancel, done: make(chan struct{}), begin: make(chan struct{}),
		probe: probe, record: record,
	}
	switch {
	case resuming:
		sampler.timing.unavailableReason = "controller resumed after an uncertain write; original probe window is unavailable"
	case probe == nil:
		sampler.timing.unavailableReason = "stable Service identity or address could not be verified"
	default:
		go sampler.sample()
		return sampler
	}
	sampler.probe = nil
	close(sampler.done)
	return sampler
}

func (s *endpointSampler) MarkCutover() {
	s.start.Do(func() {
		if s.probe != nil {
			if s.probe(s.ctx) {
				s.timing.add(time.Now().UTC(), true)
			} else {
				s.timing.unavailableReason = "stable Service SQL probe did not pass before image replacement"
			}
		}
		close(s.begin)
	})
}

func (s *endpointSampler) sample() {
	defer close(s.done)
	select {
	case <-s.ctx.Done():
		return
	case <-s.begin:
	}
	if s.timing.lastSuccess.IsZero() {
		return
	}
	ticker := time.NewTicker(endpointProbeInterval)
	defer ticker.Stop()
	for s.timing.firstRecovery.IsZero() {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			ok := s.probe(s.ctx)
			if s.ctx.Err() == nil {
				s.timing.add(time.Now().UTC(), ok)
			}
		}
	}
}

func (s *endpointSampler) StopAndRecord() {
	s.stop.Do(func() {
		s.cancel()
		// Complete or suppress the synchronous baseline before reading its result.
		s.start.Do(func() {})
		<-s.done
		s.record(s.timing)
	})
}

func (t *EndpointObservation) add(at time.Time, success bool) {
	t.samples++
	switch {
	case t.firstFailure.IsZero() && success:
		t.lastSuccess = at
	case t.firstFailure.IsZero():
		t.lastBeforeFailure, t.firstFailure, t.lastFailure = t.lastSuccess, at, at
	case t.firstRecovery.IsZero() && success:
		t.firstRecovery = at
	case t.firstRecovery.IsZero():
		t.lastFailure = at
	}
}

func (t EndpointObservation) Evidence() (string, map[string]any) {
	status := "not_observed"
	fields := map[string]any{"samples": t.samples, "probe_interval_ms": int(endpointProbeInterval.Milliseconds())}
	if !t.lastBeforeFailure.IsZero() {
		fields["last_success_before_failure"] = t.lastBeforeFailure
	}
	if !t.firstFailure.IsZero() {
		fields["first_failed_probe"], fields["last_failed_probe"] = t.firstFailure, t.lastFailure
		status = "incomplete"
	}
	if !t.firstRecovery.IsZero() {
		fields["first_recovered_probe"] = t.firstRecovery
		if !t.lastBeforeFailure.IsZero() {
			fields["observed_failure_to_recovery_ms"] = t.firstRecovery.Sub(t.firstFailure).Milliseconds()
			status = "sampled"
		}
	}
	if t.unavailableReason != "" {
		fields["reason"] = t.unavailableReason
	}
	fields["status"] = status
	return status, fields
}
