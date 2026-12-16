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
