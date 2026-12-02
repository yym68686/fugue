// Package observation runs bounded Passive ASN observations. Authorization
// and checkpoint I/O belong to the caller's adapters.
package observation

import (
	"context"
	"slices"
	"sync"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/frontnetwork"
	"fugue/internal/passiveasn/checkpoint"
)

// State is a zero-ready observation owner; it must not be copied after use.
type State struct {
	mu       sync.Mutex
	window   Window
	failures int64
}

type Window struct {
	ObservedAt, BGPSourceAt                                          time.Time
	Coverage                                                         edgequality.PassiveASNCoverage
	Rules, Edges, CappedEdges, Retained, Preferring, Saturated       int
	DNSNodes, DNSReads, DNSAnswers, DNSECS, DNSASNHints, DNSVerified int
	DNSWireVerified                                                  int

	Fleet []FleetEdge
}

type FleetEdge struct {
	ID, Status string
	Samples    int
	Stats      *frontnetwork.PassiveStats
	Ranks      []FleetStatus
}

type FleetStatus = checkpoint.FleetStatus

func (s *State) publish(window Window) {
	window.Coverage.FleetEstimates = nil // The rendered snapshot carries no checkpoint evidence.
	window.Fleet = slices.Clone(window.Fleet)
	for i := range window.Fleet {
		edge := &window.Fleet[i]
		if edge.Stats != nil {
			stats := *edge.Stats
			edge.Stats = &stats
		}
		edge.Ranks = slices.Clone(edge.Ranks)
	}
	s.mu.Lock()
	s.window = window
	s.mu.Unlock()
}

type AdvisoryLock func(context.Context, func() error) (bool, error)
type Observe func(context.Context, time.Time) (Window, error)

// ExecuteWindow distinguishes a completed pass from a standby or contended replica.
type ExecuteWindow func(context.Context, time.Time) (Window, bool, error)
type Logger func(string, ...any)

func WithLock(lock AdvisoryLock, observe Observe) ExecuteWindow {
	return func(ctx context.Context, at time.Time) (Window, bool, error) {
		var window Window
		admitted, err := lock(ctx, func() error {
			var err error
			window, err = observe(ctx, at)
			return err
		})
		return window, admitted, err
	}
}

// Run schedules observations and publishes only completed windows.
func (s *State) Run(ctx context.Context, execute ExecuteWindow, logf Logger) {
	ticker := time.NewTicker(edgequality.PassiveASNInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		s.runWindow(ctx, execute, logf)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *State) runWindow(ctx context.Context, execute ExecuteWindow, logf Logger) {
	run, cancel := context.WithTimeout(ctx, 30*time.Second)
	window, admitted, err := execute(run, time.Now().UTC())
	cancel()
	if admitted && err == nil {
		s.publish(window)
	}
	if err != nil && ctx.Err() == nil {
		s.mu.Lock()
		s.failures++
		s.mu.Unlock()
		if logf != nil {
			logf("passive ASN shadow retained previous results: %v", err)
		}
	}
}
