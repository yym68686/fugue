package passiveobservation

import (
	"bytes"
	"context"
	"errors"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/frontnetwork"
	"fugue/internal/passiveasn"
	"fugue/internal/testkit"
)

func TestObservationRetainsLastCompleteWindow(t *testing.T) {
	var state State
	ctx := context.Background()
	locked := func(_ context.Context, run func() error) (bool, error) { return true, run() }
	skipped := func(_ context.Context, _ func() error) (bool, error) { return false, nil }
	observeAt := time.Unix(1000, 0)
	first := Window{ObservedAt: observeAt, DNSWireVerified: 8}
	state.runWindow(ctx, locked, func(context.Context, time.Time) (Window, error) { return first, nil }, nil)
	state.runWindow(ctx, locked, func(context.Context, time.Time) (Window, error) {
		return Window{ObservedAt: observeAt.Add(time.Minute)}, errors.New("checkpoint rejected")
	}, nil)
	state.runWindow(ctx, skipped, func(context.Context, time.Time) (Window, error) {
		t.Fatal("another replica owns the observation lock")
		return Window{}, nil
	}, nil)
	got := metricsOf(&state)
	for _, want := range []string{
		"fugue_edge_passive_asn_errors_total 1.000000",
		"fugue_edge_passive_asn_last_observed_timestamp_seconds 1000.000000",
		`fugue_edge_passive_asn_observation{kind="dns_wire_verified"} 8.000000`,
	} {
		testkit.Checkf(t, strings.Contains(got, want+"\n"), "missing metric %q in %s", want, got)
	}
}

func TestPublishedSnapshotHasNoWritableAliases(t *testing.T) {
	var state State
	at := time.Unix(1000, 0)
	stats := &frontnetwork.PassiveStats{Eligible: 7}
	ranks := []FleetStatus{{Rank: passiveasn.FleetRank{Family: 4, Tier: 2, Basis: "fixture"}}}
	fleet := []FleetEdge{{ID: "edge-a", Status: "ready", Stats: stats, Ranks: ranks}}
	state.publish(Window{ObservedAt: at, Fleet: fleet})
	stats.Eligible = 0
	ranks[0].Rank.Tier = 0
	fleet[0].ID = "changed"
	if got := metricsOf(&state); !strings.Contains(got, `fugue_edge_passive_front_observation{edge="edge-a",kind="eligible_total"} 7`) ||
		!strings.Contains(got, `fugue_edge_passive_fleet_rank{basis="fixture",edge="edge-a",family="4"} 2`) || strings.Contains(got, "changed") {
		t.Fatalf("published metrics changed after edits to the input: %s", got)
	}

	prefix := netip.MustParsePrefix("8.8.8.0/24")
	source := &passiveasn.ResolverSources{PublishedAt: at, Prefixes: []netip.Prefix{prefix}}
	state.replaceResolvers(source)
	source.Prefixes[0] = netip.Prefix{}
	got, ok := state.Resolvers()
	testkit.Requiref(t, !(!ok || got.Prefixes[0] != prefix), "resolver snapshot was not initialized: %+v", got)
	got.Prefixes[0] = netip.Prefix{}
	state.replaceResolvers(&passiveasn.ResolverSources{PublishedAt: at.Add(-time.Second)})
	got, _ = state.Resolvers()
	testkit.Requiref(t, got.Prefixes[0] == prefix, "caller or stale source changed the trusted prefixes: %+v", got)

	next := &passiveasn.Index{SourceAt: at}
	testkit.Require(t, state.replaceMapping(next), "first mapping rejected")
	next.SourceAt = at.Add(-time.Second)
	testkit.Require(t, !state.replaceMapping(next), "stale mapping replaced newer evidence")
	if lookup, sourceAt := state.Mapping(); lookup == nil || !sourceAt.Equal(at) {
		t.Fatalf("mapping timestamp was not isolated: %s", sourceAt)
	}
}

func TestConcurrentRefreshKeepsNewestInput(t *testing.T) {
	var state State
	var group sync.WaitGroup
	for i := range 32 {
		group.Go(func() {
			at := time.Unix(int64(i+1), 0)
			state.replaceMapping(&passiveasn.Index{SourceAt: at})
			state.replaceResolvers(&passiveasn.ResolverSources{PublishedAt: at})
			_, _ = state.Mapping()
			_, _ = state.Resolvers()
		})
	}
	group.Wait()
	at := time.Unix(32, 0)
	_, sourceAt := state.Mapping()
	resolvers, _ := state.Resolvers()
	testkit.Requiref(t, !(!sourceAt.Equal(at) || !resolvers.PublishedAt.Equal(at)), "refresh moved backwards: mapping=%s resolvers=%s", sourceAt, resolvers.PublishedAt)
}

func metricsOf(state *State) string {
	var b bytes.Buffer
	state.WriteMetrics(&b)
	return b.String()
}
