package edge

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/routeprobe"
	"fugue/internal/routeproof"
)

func TestProbeEvidenceSharedOnlyForIdenticalQuestionsWithinObservation(t *testing.T) {
	s := NewService(config.EdgeConfig{EdgeID: "edge", EdgeGroupID: "group"}, nil)
	r := model.EdgeRouteBinding{Hostname: "app.example.test", PathPrefix: "/", AppID: "app", TenantID: "tenant", EdgeGroupID: "group", Status: "active", RoutePolicy: model.EdgeRoutePolicyEnabled, UpstreamURL: "http://127.0.0.1:6060"}
	other := r
	other.PathPrefix = "/other"
	bundle := model.EdgeRouteBundle{Version: "publication", Routes: []model.EdgeRouteBinding{r, r, other}}
	policy := &platformconfig.ReadinessProbePolicy{ProbeIntervalSeconds: 10, ProbeTimeoutSeconds: 1, FactFreshnessSeconds: 30, MaxConcurrency: 1, MaxProbes: 3}
	calls := 0
	probe := func(_ context.Context, route model.EdgeRouteBinding, _ time.Duration) (routeprobe.Proof, error) {
		calls++
		digest, err := routeproof.Digest(route)
		return routeprobe.Proof{Digest: digest, Version: bundle.Version, EdgeID: "edge", GroupID: "group", CheckedAt: time.Now(), ValidUntil: time.Now().Add(time.Minute)}, err
	}
	for i := 1; i <= 2; i++ {
		results, err := s.observePlatformServingRoutes(t.Context(), bundle, policy, probe)
		if err != nil || calls != 2*i || len(results) != 2 || results[0].Digest == results[1].Digest {
			t.Fatalf("observation %d: calls=%d results=%d err=%v", i, calls, len(results), err)
		}
	}
	policy.MaxProbes = 2
	if _, err := s.observePlatformServingRoutes(t.Context(), bundle, policy, probe); err == nil || calls != 4 {
		t.Fatal("dedup bypassed signed input bound")
	}
}

func BenchmarkSuccessfulRouteProof(b *testing.B) {
	svc := NewService(config.EdgeConfig{EdgeID: "edge", EdgeGroupID: "group"}, nil)
	route := model.EdgeRouteBinding{Hostname: "app.example.test", PathPrefix: "/", AppID: "app", TenantID: "tenant", EdgeGroupID: "group", Status: "active", RoutePolicy: model.EdgeRoutePolicyEnabled, UpstreamURL: "http://127.0.0.1:6060"}
	svc.recordSyncSuccess(model.EdgeRouteBundle{Version: "bundle", ValidUntil: time.Now().Add(time.Hour), Routes: []model.EdgeRouteBinding{route}}, "bundle", time.Now(), false)
	req := httptest.NewRequest("HEAD", "https://app.example.test/", nil)
	req.Header.Set(routeproof.RequestHeader, "1")
	req.Header.Set(routeproof.NonceHeader, "0123456789abcdef0123456789abcdef")
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		rec := httptest.NewRecorder()
		svc.handleRouteProof(rec, req)
		if rec.Code != http.StatusNoContent {
			b.Fatal(rec.Code)
		}
	}
}
