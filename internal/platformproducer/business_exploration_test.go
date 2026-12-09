package platformproducer

import (
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestBusinessExplorationConfigurationHasIndependentSingleRouteBoundary(t *testing.T) {
	prior := ProjectionPolicyInput{Generation: "before", Scope: "global", DNSQueryPolicy: &platformconfig.DNSQueryPolicy{RankingMode: "active"}}
	route := platformconfig.PhysicalQualityRoute{Hostname: "app.example.test", PathPrefix: "/", TrafficClass: "streaming", BusinessExploration: &model.BusinessEdgeExplorationPolicy{IntentID: "intent-a", Mode: "observe", CandidateEdgeIDs: []string{"edge-a", "edge-b"}, ExpiresAt: time.Now().UTC().Add(-time.Minute)}}
	next := cloneBusinessProjectionPolicy(prior)
	next.Generation = "after"
	next.DNSQueryPolicy.PhysicalRoutes = []platformconfig.PhysicalQualityRoute{route}
	if err := validateBusinessExplorationDelta(prior, next); err != nil {
		t.Fatal("independent enrollment rejected", err)
	}
	for _, mode := range []string{"adaptive", "paused", "remove"} {
		changed := cloneBusinessProjectionPolicy(next)
		changed.Generation = "next-" + mode
		if mode == "remove" {
			changed.DNSQueryPolicy.PhysicalRoutes = nil
		} else {
			changed.DNSQueryPolicy.PhysicalRoutes[0].BusinessExploration.Mode = mode
			testkit.Require(t, validateBusinessExplorationDelta(next, changed) != nil, "changed intent reused sticky-stop identity")
			changed.DNSQueryPolicy.PhysicalRoutes[0].BusinessExploration.IntentID = "intent-" + mode
		}
		if err := validateBusinessExplorationDelta(next, changed); err != nil {
			t.Fatal("independent stage or recovery rejected", mode, err)
		}
	}
	for _, scenario := range []string{"unchanged", "two_routes", "unrelated_constraint", "legacy_only", "ownership"} {
		changed := cloneBusinessProjectionPolicy(next)
		changed.Generation = "changed"
		switch scenario {
		case "unchanged":
			changed = cloneBusinessProjectionPolicy(prior)
			changed.Generation = "changed"
		case "two_routes":
			other := route
			other.Hostname = "other.example.test"
			changed.DNSQueryPolicy.PhysicalRoutes = append(changed.DNSQueryPolicy.PhysicalRoutes, other)
		case "unrelated_constraint":
			changed.DNSQueryPolicy.ECSEnabled = true
		case "legacy_only":
			changed.DNSQueryPolicy.PhysicalRoutes[0].BusinessExploration = nil
		case "ownership":
			changed.Scope = "other"
		}
		testkit.Require(t, validateBusinessExplorationDelta(prior, changed) != nil, "accepted broad configuration change", scenario)
	}
	testkit.Require(t, next.DNSQueryPolicy.PhysicalRoutes[0].BusinessExploration.Mode == "observe", "validation mutated independent configuration")
}

func TestBusinessExplorationRemovalRequiresExpiredLease(t *testing.T) {
	expires := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	prior := ProjectionPolicyInput{Generation: "before", Scope: "global", DNSQueryPolicy: &platformconfig.DNSQueryPolicy{RankingMode: "active", PhysicalRoutes: []platformconfig.PhysicalQualityRoute{{
		Hostname: "app.example.test", BusinessExploration: &model.BusinessEdgeExplorationPolicy{IntentID: "intent-a", ExpiresAt: expires},
	}}}}
	for _, scenario := range []struct {
		name string
		now  time.Time
	}{
		{name: "before expiry", now: expires.Add(-time.Nanosecond)},
		{name: "at expiry", now: expires},
		{name: "after expiry", now: expires.Add(time.Nanosecond)},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			next := cloneBusinessProjectionPolicy(prior)
			next.Generation = "after"
			next.DNSQueryPolicy.PhysicalRoutes = nil
			err := validateBusinessExplorationDeltaAt(prior, next, scenario.now)
			testkit.Require(t, !(!scenario.now.Before(expires) && err != nil), "expired intent could not be retired", err)
			testkit.Require(t, !(scenario.now.Before(expires) && err == nil), "active intent was retireable")
		})
	}
}
