package edgenetwork

import (
	"fugue/internal/model"
	"fugue/internal/testkit"
	"strings"
	"testing"
	"time"
)

func TestPassiveEdgeNetworkReadIsCrossHostAndEdgeBounded(t *testing.T) {
	store := testRepository(t)
	now := time.Now().UTC().Truncate(time.Microsecond)
	makeSample := func(id, host, edge string, at time.Time) model.EdgeNetworkSample {
		rtt := 5.0
		return model.EdgeNetworkSample{ID: id, Hostname: host, EdgeID: edge, EdgeGroupID: "group-a", RouteDigest: "sha256:" + strings.Repeat("a", 64), PathPrefix: "/", TrafficClass: "streaming", BundleVersion: "bundle", Source: "public_front_tcp_info_v1", ObservedAt: at, ClientNetwork: &model.EdgeClientNetworkSample{StartedAt: at, ObservedAt: at, ConnectionID: id, Slot: "a", Scope: "tcp_peer:198.51.100.0/24", TCPInfoAvailable: true, RTTMS: &rtt}}
	}
	first := makeSample("first", "a.example.test", "edge-a", now.Add(-time.Minute))
	second := makeSample("second", "b.example.test", "edge-a", now)
	upstream := makeSample("upstream", "b.example.test", "edge-a", now)
	upstream.Source, upstream.ClientNetwork, upstream.ServiceTarget = "service_endpoint_tcp_info_v1", nil, "fixture.tenant.svc.cluster.local:1234"
	rtt := 1.25
	upstream.ServiceRTTMS = &rtt
	testkit.NoErr(t, store.RecordEdgeNetworkSamples(t.Context(), []model.EdgeNetworkSample{first, second, upstream, makeSample("other", "a.example.test", "edge-b", now), makeSample("old", "a.example.test", "edge-a", now.Add(-time.Hour))}, time.Time{}))
	value, count, latest, err := store.ServiceRTT(t.Context(), "edge-a", now.Add(-time.Minute), now.Add(time.Second))
	if err != nil || count != 1 || value != rtt || !latest.Equal(now) {
		t.Fatalf("unexpected service RTT %v, %d, %s, %v", value, count, latest, err)
	}
	_, count, _, err = store.ServiceRTT(t.Context(), "edge-b", now.Add(-time.Minute), now.Add(time.Second))
	if err != nil || count != 0 {
		t.Fatal("public TCP or another edge counted as internal service traffic")
	}
	for limit := 1; limit <= 3; limit++ {
		got, err := store.ListPassiveEdgeNetworkSamples(t.Context(), []string{"edge-a"}, now.Add(-5*time.Minute), now.Add(time.Second), limit)
		testkit.Requiref(t, !(err != nil || len(got) != min(limit, 2) || got[0].ID != second.ID || limit > 1 && got[1].ID != first.ID), "limit %d: %+v %v", limit, got, err)
	}
	got, err := store.ListPassiveEdgeNetworkSamples(t.Context(), []string{"edge-b", "edge-a"}, now.Add(-5*time.Minute), now.Add(time.Second), 1)
	testkit.Requiref(t, !(err != nil || len(got) != 2 || got[0].ID != second.ID || got[1].ID != "other"), "one edge exhausted batch: %+v %v", got, err)
	history, err := store.ListPassiveEdgeNetworkSamples(t.Context(), []string{"edge-a"}, now.Add(-5*time.Minute), now, 1)
	testkit.Requiref(t, !(err != nil || len(history) != 1 || history[0].ID != first.ID), "new observations crowded out the historical window: %+v %v", history, err)
}
