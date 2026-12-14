package api

import (
	"context"
	"fugue/internal/api/internal/networkreport"
	"fugue/internal/model"
	"net/http"
	"testing"
	"time"
)

func TestNetworkQualityAccessAndPartialAvailability(t *testing.T) {
	_, s, tenant, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	const path = "/v1/admin/cluster/network"
	mustJSONRequest(t, s, http.MethodGet, path, tenant, nil, http.StatusForbidden)
	for _, bad := range []string{"?node=..%2Fnode", "?window=1y", "?stall_ms=30000"} {
		mustJSONRequest(t, s, http.MethodGet, path+bad, admin, nil, http.StatusBadRequest)
	}
	_, err := s.clusterNodeInventoryCache.Load(context.Background(), func(context.Context) ([]clusterNodeSnapshot, error) {
		return []clusterNodeSnapshot{{node: model.ClusterNode{Name: "edge"}}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	mustJSONRequest(t, s, http.MethodGet, path+"?node=missing", admin, nil, http.StatusNotFound)
	res := mustJSONRequest(t, s, http.MethodGet, path+"?window=6h&node=edge", admin, nil, http.StatusOK)
	var report networkreport.Report
	mustDecodeJSON(t, res, &report)
	if len(report.Nodes) != 1 || report.Nodes[0].Name != "edge" || len(report.Unavailable) < 2 || report.Generated.Sub(report.Since) != 6*time.Hour || len(report.Summary) != 0 {
		t.Fatalf("unexpected degraded projection: %+v", report)
	}
	if res.Header().Get("Cache-Control") != "private, no-store" {
		t.Error("private diagnostics must not be cached")
	}
}

func TestNetworkProtocolEvidenceDoesNotCrossTransports(t *testing.T) {
	now := time.Now().UTC()
	report := networkreport.New(now, "15m", "edge", "")
	n := report.Add("edge")
	advertised := true
	live := liveNetwork{
		configured: map[string]bool{"h2": true, "h3": true},
		ready:      map[string]bool{"h2": true, "h3": true},
		h2:         &networkHandshake{success: true, altSvc: &advertised, rtt: 25},
		h3:         &networkHandshake{},
		metrics:    map[string]float64{"fugue_http3_responses_total": 76, "fugue_http3_connections": 0, "fugue_edge_flow_slow_uploads": 3},
	}
	live.apply(n, now)
	h2, h3 := n.Protocol("h2"), n.Protocol("h3")
	if h3.Reachable == nil || *h3.Reachable || h3.Ready == nil || !*h3.Ready || h3.Listening != nil || h3.AltSvc != nil || h2.AltSvc == nil || !*h2.AltSvc {
		t.Fatal("pod readiness, handshake and announcement must be independent")
	}
	if _, ok := h3.Metrics["rtt_ms"]; ok || h2.Metrics["rtt_ms"].Value != 25 || h3.Metrics["listener_responses"].Value != 76 || h3.Requests != nil || h3.Metrics["active_connections"].Samples != 1 || n.Metrics["slow_uploads"].Value != 3 {
		t.Fatal("TCP or cumulative observations leaked into QUIC window")
	}
}
