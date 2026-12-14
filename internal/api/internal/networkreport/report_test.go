package networkreport

import (
	"encoding/json"
	"fugue/internal/model"
	"net/netip"
	"strings"
	"testing"
	"time"
)

func TestIndependentConnectionWindows(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	r := New(now, "15m", "", "")
	a := r.Add("a")
	r.Add("b")
	makeSample := func(id string, ms float64, segments uint32) model.EdgeNetworkSample {
		c := &model.EdgeClientNetworkSample{
			Backend:      &model.EdgeClientNetworkBackend{Namespace: "system", PodName: "pod", PodUID: "one", PodVersion: "1", ServiceName: "public", ServiceUID: "service", ServiceVersion: "1", EndpointsDigest: "sha256:" + strings.Repeat("a", 64)},
			ConnectionID: id, Slot: "a", Scope: "tcp_peer:198.51.100.0/24", StartedAt: now.Add(-time.Minute), ObservedAt: now.Add(-time.Second), RTTMS: &ms, TCPInfoAvailable: true,
			DeliveryBaseline: &model.EdgeClientDeliveryCounters{ObservedAt: now.Add(-time.Second * 5), DataSegmentsOut: 500, RetransmittedSegments: 200},
			Delivery:         &model.EdgeClientDeliveryCounters{ObservedAt: now.Add(-time.Second), DataSegmentsOut: 500 + segments, RetransmittedSegments: 202, BytesAcked: 65536, BusyMicroseconds: 1000000, DeliveryRateBytesPerSecond: 80000},
		}
		return model.EdgeNetworkSample{ID: id, Source: model.EdgeNetworkPassiveFrontSource, EdgeID: id, EdgeGroupID: "group", ObservedAt: c.ObservedAt, ClientNetwork: c}
	}
	first, second := makeSample("a", 25, 20), makeSample("b", 75, 180)
	r.TCP([]model.EdgeNetworkSample{first, first, second, {}}, func(netip.Prefix) (string, string) { return "AS1234", "" })
	if got := r.Summary["retransmission_ratio"]; got.Samples != 2 || got.Value != 0.02 {
		t.Errorf("duplicate or unweighted windows: %+v", got)
	}
	if r.Summary["rtt_ms"].Value != 50 || a.Metrics["delivery_bytes_sec"].Value != 65536 || len(a.Peers) != 1 || a.Peers[0].Connections != 1 {
		t.Fatalf("incorrect TCP observations: %+v", a)
	}
	raw, _ := json.Marshal(r)
	if strings.Contains(string(raw), "198.51.") {
		t.Fatal("raw cohort leaked")
	}
}
func TestRequestMeasurementsAndThreshold(t *testing.T) {
	now := time.Now().UTC()
	for _, key := range []string{"15m", "1h", "6h", "24h", "7d"} {
		r := New(now, key, "edge", "2000")
		n := r.Add("edge")
		if len(n.Series) > 30 || !strings.Contains(r.RequestQuery(), "max_read_gap_ms>2000") {
			t.Fatal("window or threshold missing")
		}
		r.Requests([]map[string]any{{"bucket": "node", "physical": "edge", "requests": 9.0, "uploads": 2.0, "stalled": 1.0, "last_upload": float64(now.Unix()), "latest": float64(now.Unix()), "reads": []any{125.0, 9900.0, 95000.0}, "gap": 5900.0},
			{"bucket": "h2", "physical": "edge", "requests": 3.0, "latest": float64(now.Unix())}})
		if n.Metrics["stall_ratio"].Value != 0.5 || n.Metrics["read_p95_ms"].Value != 9900 || n.Protocol("h2").Metrics["share"].Value != 1.0/3 {
			t.Fatalf("incorrect aggregation %+v", n)
		}
		if _, ok := n.Protocol("h2").Metrics["stall_ratio"]; ok {
			t.Error("no uploads should remain unknown")
		}
		if _, ok := n.Metrics["dispatch_p95_ms"]; ok {
			t.Error("unsupported dispatch timing became a measured zero")
		}
	}
	if New(now, "7d", "edge", "0") != nil || New(now, "365d", "edge", "") != nil {
		t.Error("unbounded window or threshold")
	}
}
func TestInterfaceScopeAndFreshness(t *testing.T) {
	now := time.Unix(1800000120, 0).UTC()
	r := New(now, "1h", "a", "")
	a, b := r.Add("a"), r.Add("b")
	row := func(name, key, value string) series {
		return series{Labels: map[string]string{"node": name, "interface": "en0", "reading": key}, Value: []any{0, value}}
	}
	r.Interfaces(Series{row("a", "outbound_bps", "148.5"), row("a", "stamp_outbound_bps", "1800000100"), row("b", "outbound_bps", "42"), row("b", "stamp_outbound_bps", "1700000000")})
	r.Finish()
	if a.Metrics["outbound_bps"].Value != 148.5 || len(b.Metrics) != 0 || r.Summary["outbound_bps"].Value != 148.5 {
		t.Fatal("stale or missing sample accepted")
	}
}

func TestBandwidthHistorySurvivesCurrentCollectionFailure(t *testing.T) {
	now := time.Unix(1800000120, 0).UTC()
	r := New(now, "1h", "node", "")
	n := r.Add("node")
	at := r.Start(now).Add(-300 * time.Second)
	r.Interfaces(Series{{Labels: map[string]string{"node": "node", "interface": "ens3", "reading": "inbound_bps"}, Values: [][2]any{{float64(at.Unix()), "360"}}}})
	if _, ok := n.Metrics["inbound_bps"]; ok || r.Point(n, at.Add(-300*time.Second))["inbound_bps"].Value != 360 {
		t.Fatal("freshness of the live rate must not override the historic evaluation")
	}
}

func TestFrontSocketMetricsAreScopedToTheirOwnLeg(t *testing.T) {
	var view Connections
	if err := json.Unmarshal([]byte(`{"count":2,"active":[{"protocol":"https","client_tcp_info":{"tcp_info_available":true,"tcp_rtt_us":90000,"tcp_notsent_bytes":450,"tcp_total_rto":2},"worker_tcp_info":{"tcp_info_available":true,"tcp_rtt_us":500,"tcp_notsent_bytes":0}},{"protocol":"http","client_tcp_info":{"tcp_info_available":true,"tcp_notsent_bytes":999}}]}`), &view); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	n := New(now, "15m", "node", "").Add("node")
	n.Live(view, now)
	for key, want := range map[string]float64{"tcp_connections": 2, "public_queue_bytes": 450, "internal_queue_bytes": 0, "rto_count": 2, "internal_rtt_ms": 0.5} {
		if got := n.Metrics[key]; got.Samples != 1 || got.Value != want {
			t.Fatalf("%s = %+v, want %g", key, got, want)
		}
	}
}
