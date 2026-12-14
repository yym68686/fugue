package api

import (
	"context"
	"fugue/internal/api/internal/networkreport"
	"fugue/internal/model"
	"io"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"net/http"
	"strings"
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

func TestListenerProbeHostMatchesOnlyServingQUICSelection(t *testing.T) {
	node := model.EdgeNode{ID: "n", PublicIPv4: "192.0.2.5"}
	service := corev1.Service{Spec: corev1.ServiceSpec{Selector: map[string]string{"route": "public"}, ExternalIPs: []string{node.PublicIPv4}, Ports: []corev1.ServicePort{{Port: 443, Protocol: corev1.ProtocolUDP}}}}
	listener := func(name, route, domain string) corev1.Pod {
		return corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"fugue.io/edge-node": "n", "route": route}},
			Spec:   corev1.PodSpec{NodeName: "n", Containers: []corev1.Container{{Name: "http3", Env: []corev1.EnvVar{{Name: "FUGUE_HTTP3_NAME", Value: domain}}}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	}
	current := listener("current", "public", "service.example.test")
	standby := listener("other", "staging", "old.example.test")
	host := func(pods ...corev1.Pod) string {
		var state liveNetwork
		selected := state.observeServices(node, []corev1.Service{service}, pods)
		return listenerProbeHost(pods, selected, node.ID)
	}
	if host(current, standby) != "service.example.test" || host(standby) != "" {
		t.Fatal("standby or wrong TLS identity selected")
	}
	for _, domain := range []string{"", "203.0.113.1", "invalid/host", "another.example.test"} {
		if host(current, listener("other", "public", domain)) != "" {
			t.Fatalf("ambiguous host %q accepted", domain)
		}
	}
	if networkProbe(context.Background(), node.PublicIPv4, "", "h3", node.ID) != nil {
		t.Fatal("missing SNI must not count as a failed handshake")
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if networkProbe(canceled, node.PublicIPv4, "api.example.test", "h2", node.ID) != nil {
		t.Fatal("parent cancellation must not count as a failed handshake")
	}
	report := networkreport.New(time.Now(), "1h", node.ID, "")
	n := report.Add(node.ID)
	live := liveNetwork{configured: map[string]bool{"h2": true, "h3": true}, h2: &networkHandshake{host: "api.example.test", success: true}}
	live.apply(n, time.Now())
	if n.Protocol("h2").ProbeHost != "api.example.test" || n.Protocol("h3").Reachable != nil {
		t.Fatal("unverified QUIC identity must not suppress independent HTTP/2 evidence")
	}
}

func TestNetworkWorkerHealthReaderIsPrivateAndIndependent(t *testing.T) {
	old := workerMetricsTransport
	t.Cleanup(func() { workerMetricsTransport = old })
	workerMetricsTransport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Authorization") != "" || r.URL.Path != "/metrics" || r.Method != http.MethodGet {
			t.Error("unexpected Worker request")
		}
		if _, ok := r.Context().Deadline(); !ok {
			t.Error("missing read deadline")
		}
		switch r.URL.Host {
		case "10.0.0.1:9000":
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("fugue_edge_flow_slow_responses 0\nfugue_edge_flow_slow_uploads 3\nfugue_http3_responses_total 4\n"))}, nil
		case "10.0.0.2:9000":
			return nil, context.DeadlineExceeded
		case "10.0.0.3:9000":
			return &http.Response{StatusCode: 302, Header: http.Header{"Location": []string{"http://redirect.invalid/"}}, Body: http.NoBody}, nil
		default:
			t.Errorf("unexpected metrics target %v", r.URL.Host)
			return nil, io.EOF
		}
	})
	var pods []corev1.Pod
	for _, ip := range []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "192.0.2.9", "127.0.0.1", "169.254.12.2"} {
		pods = append(pods, corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"fugue.io/edge-node": "n"}},
			Spec:       corev1.PodSpec{NodeName: "n", Containers: []corev1.Container{{Name: "edge", Ports: []corev1.ContainerPort{{Name: "health", ContainerPort: 9000}}}}},
			Status:     corev1.PodStatus{PodIP: ip, Phase: corev1.PodRunning}})
	}
	var live liveNetwork
	live.readFlowMetrics(context.Background(), nil, model.EdgeNode{ID: "n"}, pods, nil)
	if len(live.metrics) != 2 || live.metrics["fugue_edge_flow_slow_uploads"] != 3 || live.metrics["fugue_edge_flow_slow_responses"] != 0 {
		t.Fatalf("timeout, redirects or unrelated counters corrupted flow observations: %v", live.metrics)
	}
}
