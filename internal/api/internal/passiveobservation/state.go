// Package passiveobservation owns the API's process-local passive ASN
// snapshots and observation loop. Authorization and checkpoint I/O are adapters.
package passiveobservation

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/frontnetwork"
	"fugue/internal/passiveasn"
)

// State is a zero-ready observation owner; it must not be copied after use.
type State struct {
	mu        sync.Mutex
	window    Window
	failures  int64
	ris       atomic.Pointer[passiveasn.Index]
	resolvers atomic.Pointer[passiveasn.ResolverSources]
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

type FleetStatus struct {
	Rank, Live passiveasn.FleetRank
	Historical time.Time
}

// Mapping returns a lookup tied to an immutable snapshot, not its mutable holder.
func (s *State) Mapping() (func(netip.Prefix) uint32, time.Time) {
	lookup, at, _ := s.MappingSnapshot()
	return lookup, at
}

func (s *State) MappingSnapshot() (func(netip.Prefix) uint32, time.Time, string) {
	index := s.ris.Load()
	if index == nil {
		return nil, time.Time{}, ""
	}
	return index.Lookup, index.SourceAt, index.Digest
}

// Resolvers returns a copy; callers can safely use the prefixes in publications.
func (s *State) Resolvers() (passiveasn.ResolverSources, bool) {
	sources := s.resolvers.Load()
	if sources == nil {
		return passiveasn.ResolverSources{}, false
	}
	return passiveasn.ResolverSources{PublishedAt: sources.PublishedAt, Prefixes: slices.Clone(sources.Prefixes)}, true
}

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

// Run refreshes read-only mapping inputs and publishes only completed windows.
func (s *State) Run(ctx context.Context, lock AdvisoryLock, observe Observe, logf Logger) {
	go s.refresh(ctx, logf)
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

func (s *State) replaceMapping(index *passiveasn.Index) bool {
	next := *index // The index owns the unexported routing tables.
	for {
		previous := s.ris.Load()
		if previous != nil && next.SourceAt.Before(previous.SourceAt) {
			return false
		}
		if s.ris.CompareAndSwap(previous, &next) {
			return true
		}
	}
}

func (s *State) replaceResolvers(sources *passiveasn.ResolverSources) {
	next := passiveasn.ResolverSources{PublishedAt: sources.PublishedAt, Prefixes: slices.Clone(sources.Prefixes)}
	for {
		previous := s.resolvers.Load()
		if previous != nil && next.PublishedAt.Before(previous.PublishedAt) {
			return
		}
		if s.resolvers.CompareAndSwap(previous, &next) {
			return
		}
	}
}

func (s *State) refresh(ctx context.Context, logf Logger) {
	for ctx.Err() == nil {
		run, cancel := context.WithTimeout(ctx, 75*time.Second)
		index, err := passiveasn.FetchRIS(run, time.Now().UTC())
		cancel()
		interval := 6 * time.Hour
		if err == nil && !s.replaceMapping(index) {
			err = errors.New("RIS snapshot moved backwards")
		}
		if err != nil && ctx.Err() == nil {
			interval = 15 * time.Minute
			if logf != nil {
				logf("passive ASN bulk mapping refresh failed: %v", err)
			}
		}
		if sources, err := passiveasn.FetchResolverSources(ctx, time.Now().UTC()); err == nil {
			s.replaceResolvers(sources)
		} else if ctx.Err() == nil {
			interval = 15 * time.Minute
			if logf != nil {
				logf("passive ASN resolver trust refresh failed: %v", err)
			}
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
