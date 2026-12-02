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
type Logger func(string, ...any)

// Run schedules observations and publishes only completed windows.
func (s *State) Run(ctx context.Context, lock AdvisoryLock, observe Observe, logf Logger) {
	ticker := time.NewTicker(edgequality.PassiveASNInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		s.runWindow(ctx, lock, observe, logf)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *State) runWindow(ctx context.Context, lock AdvisoryLock, observe Observe, logf Logger) {
	run, cancel := context.WithTimeout(ctx, 30*time.Second)
	_, err := lock(run, func() error {
		window, err := observe(run, time.Now().UTC())
		if err == nil {
			s.publish(window)
		}
		return err
	})
	cancel()
	if err != nil && ctx.Err() == nil {
		s.mu.Lock()
		s.failures++
		s.mu.Unlock()
		if logf != nil {
			logf("passive ASN shadow retained previous results: %v", err)
		}
	}
}
