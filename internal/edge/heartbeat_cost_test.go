package edge

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"fugue/internal/config"
)

func BenchmarkStableHeartbeat(b *testing.B) {
	s := NewService(config.EdgeConfig{EdgeID: "local", EdgeGroupID: "region"}, nil)
	bundle := testBundle("current")
	base := bundle.Routes[0]
	bundle.Routes = nil
	for i := range 240 {
		route := base
		route.Hostname = fmt.Sprintf("route-%03d.example.test", i)
		route.EdgeGroupID = s.Config.EdgeGroupID
		bundle.Routes = append(bundle.Routes, route)
		s.recordProxyObservation(edgeProxyObservation{Host: route.Hostname, Route: route, Method: http.MethodPost, StatusCode: 200, Duration: time.Second, TTFB: time.Second / 2, Upload: true, Proxied: true})
	}
	s.recordSyncSuccess(bundle, "current", time.Now(), false)
	s.commitHeartbeatPerformanceBaseline(s.metricSnapshot().Metrics)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if samples := s.edgePerformanceSamplesForHeartbeat(s.heartbeatSnapshot()); len(samples) != 0 {
			b.Fatalf("unchanged counters emitted %d samples", len(samples))
		}
	}
}

func TestHeartbeatBaselineIsImmutableUntilAcknowledged(t *testing.T) {
	s := NewService(config.EdgeConfig{EdgeID: "local", EdgeGroupID: "region"}, nil)
	bundle := testBundle("current")
	route := bundle.Routes[0]
	s.recordSyncSuccess(bundle, "current", time.Now(), false)
	observation := edgeProxyObservation{Host: route.Hostname, Route: route, Method: http.MethodGet, StatusCode: 200, Duration: time.Second, Proxied: true}
	s.recordProxyObservation(observation)
	first := s.heartbeatSnapshot()
	if len(s.edgePerformanceSamplesForHeartbeat(first)) != 1 {
		t.Fatal("first sample not reported")
	}
	if len(s.edgePerformanceSamplesForHeartbeat(s.heartbeatSnapshot())) != 1 {
		t.Fatal("unacknowledged heartbeat lost counters")
	}
	s.recordProxyObservation(observation)
	s.commitHeartbeatPerformanceBaseline(first.Metrics)
	next := s.heartbeatSnapshot()
	if len(s.edgePerformanceSamplesForHeartbeat(next)) != 1 {
		t.Fatal("request during publication lost")
	}
	s.commitHeartbeatPerformanceBaseline(next.Metrics)
	s.metrics.CaddyRouteCount = 42
	steady := s.heartbeatSnapshot()
	if steady.Metrics.CaddyRouteCount != 42 || len(s.edgePerformanceSamplesForHeartbeat(steady)) != 0 {
		t.Fatal("stale readiness or duplicate samples")
	}
}

func TestHeartbeatKeepsObservedRouteAcrossPublication(t *testing.T) {
	s := NewService(config.EdgeConfig{EdgeID: "local", EdgeGroupID: "region"}, nil)
	bundle := testBundle("first")
	route := bundle.Routes[0]
	route.RouteGeneration = "old"
	route.RuntimeEdgeGroupID = "edge-group-country-a"
	bundle.Routes[0] = route
	s.recordSyncSuccess(bundle, "first", time.Now(), false)
	obs := edgeProxyObservation{Host: route.Hostname, Route: route, Method: http.MethodPost, StatusCode: 200, Proxied: true, Duration: time.Second, ResponseBytes: 90}
	s.recordProxyObservation(obs)
	first := s.heartbeatSnapshot()
	check := func(snapshot metricSnapshot, gen, region string, n int) {
		t.Helper()
		samples := s.edgePerformanceSamplesForHeartbeat(snapshot)
		if len(samples) != 1 {
			t.Fatalf("expected one sample, got %d", len(samples))
		}
		got := samples[0]
		if got.RouteGeneration != gen || got.RuntimeRegion != region || got.SampleCount != n || got.ResponseBytes != int64(90*n) {
			t.Fatalf("sample generation=%q region=%q requests=%d bytes=%d, want %q %q %d %d", got.RouteGeneration, got.RuntimeRegion, got.SampleCount, got.ResponseBytes, gen, region, n, n*90)
		}
	}
	next := testBundle("second")
	next.Routes[0].RouteGeneration = "new"
	next.Routes[0].RuntimeEdgeGroupID = "edge-group-country-b"
	s.recordSyncSuccess(next, "second", time.Now(), false)
	check(first, "old", "a", 1)
	// A heartbeat can still be in flight when a new observation arrives.
	obs.Route = next.Routes[0]
	s.recordProxyObservation(obs)
	check(first, "old", "a", 1)
	check(s.heartbeatSnapshot(), "", "", 2)
	s.commitHeartbeatPerformanceBaseline(first.Metrics)
	check(s.heartbeatSnapshot(), "new", "b", 1)
	// A late completion on the previous route must not relabel this batch.
	obs.Route = route
	s.recordProxyObservation(obs)
	mixed := s.heartbeatSnapshot()
	check(mixed, "", "", 2)
	s.commitHeartbeatPerformanceBaseline(mixed.Metrics)
	route.RouteGeneration = "older"
	obs.Route = route
	s.recordProxyObservation(obs)
	obs.Route.RouteGeneration = "newest"
	s.recordProxyObservation(obs)
	check(s.heartbeatSnapshot(), "", "a", 2)
	for i := range 200 {
		obs.Route.RouteGeneration = fmt.Sprintf("publication-%d", i)
		s.recordProxyObservation(obs)
	}
	current := s.heartbeatSnapshot()
	if n := len(current.Metrics.performanceRoutes); n != 1 {
		t.Fatalf("repeated publication grew one route to %d performance keys", n)
	}
	check(current, "", "a", 202)
}
