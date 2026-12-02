package observation

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"sync/atomic"
	"time"

	"fugue/internal/passiveasn"
)

// Sources caches read-only inputs for serving and observation. It cannot
// collect Front samples or advance a checkpoint. Do not copy after use.
type Sources struct {
	ris       atomic.Pointer[passiveasn.Index]
	resolvers atomic.Pointer[passiveasn.ResolverSources]
}

// Mapping returns a lookup tied to an immutable snapshot, not its mutable holder.
func (s *Sources) Mapping() (func(netip.Prefix) uint32, time.Time) {
	index := s.ris.Load()
	if index == nil {
		return nil, time.Time{}
	}
	return index.Lookup, index.SourceAt
}

// Resolvers returns a copy; callers can safely use the prefixes in publications.
func (s *Sources) Resolvers() (passiveasn.ResolverSources, bool) {
	sources := s.resolvers.Load()
	if sources == nil {
		return passiveasn.ResolverSources{}, false
	}
	return passiveasn.ResolverSources{PublishedAt: sources.PublishedAt, Prefixes: slices.Clone(sources.Prefixes)}, true
}

func (s *Sources) replaceMapping(index *passiveasn.Index) bool {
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

func (s *Sources) replaceResolvers(sources *passiveasn.ResolverSources) {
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

// Run refreshes the independent read-only inputs until canceled.
func (s *Sources) Run(ctx context.Context, logf Logger) {
	s.run(ctx, logf, true)
}

// RunMapping refreshes only bulk BGP input used by the independent observer.
// Resolver trust remains a serving-side input and is not needed by the worker.
func (s *Sources) RunMapping(ctx context.Context, logf Logger) {
	s.run(ctx, logf, false)
}

func (s *Sources) run(ctx context.Context, logf Logger, refreshResolvers bool) {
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
		if refreshResolvers {
			if sources, err := passiveasn.FetchResolverSources(ctx, time.Now().UTC()); err == nil {
				s.replaceResolvers(sources)
			} else if ctx.Err() == nil {
				interval = 15 * time.Minute
				if logf != nil {
					logf("passive ASN resolver trust refresh failed: %v", err)
				}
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
