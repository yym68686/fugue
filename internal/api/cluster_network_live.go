package api

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"fugue/internal/api/internal/networkreport"
	"fugue/internal/kubeauth"
	"fugue/internal/model"
	"fugue/internal/tlsissuance"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
)

type liveNetwork struct {
	h2, h3      *networkHandshake
	connections *networkreport.Connections
	configured  map[string]bool
	ready       map[string]bool
	metrics     map[string]float64
}

func (live liveNetwork) apply(n *networkreport.Node, now time.Time) {
	if live.connections != nil {
		n.Live(*live.connections, now)
	}
	for _, key := range []string{"h2", "h3"} {
		if live.configured == nil {
			continue
		}
		p := n.Protocol(key)
		enabled := live.configured[key]
		p.Configured = &enabled
		p.Observed = &now
		test := live.h2
		if key == "h3" {
			test = live.h3
		}
		if test != nil {
			p.ProbeHost = test.host
			if key == "h2" {
				p.AltSvc = test.altSvc
			}
			if test.success {
				p.Listening = &test.success
			}
			p.Reachable = &test.success
			success := 0.0
			if test.success {
				success = 1
			}
			p.Metrics.Set("handshake_ratio", success, 1, now)
			p.Metrics.Set("connection_failure_ratio", 1-success, 1, now)
			if test.success && test.rtt > 0 {
				p.Metrics.Set("rtt_ms", test.rtt, 1, now)
			}
		}
		if ready, ok := live.ready[key]; ok {
			p.Ready = &ready
		}
		if key == "h3" {
			for src, metric := range http3Readings {
				if v, ok := live.metrics[src]; ok {
					p.Metrics.Set(metric, v, 1, now)
				}
			}
		}
	}
	for src, key := range map[string]string{"fugue_edge_flow_slow_uploads": "slow_uploads", "fugue_edge_flow_slow_responses": "slow_downloads"} {
		if v, ok := live.metrics[src]; ok {
			n.Metrics.Set(key, v, 1, now)
		}
	}
}

func (s *Server) liveClusterNetwork(parent context.Context, name string) liveNetwork {
	var live liveNetwork
	nodes, _, err := s.store.ListActiveEdgeNodes("")
	if err != nil {
		return live
	}
	pos := slices.IndexFunc(nodes, func(node model.EdgeNode) bool { return node.ID == name })
	if pos < 0 || s.newClusterNodeClient == nil {
		return live
	}
	node := nodes[pos]
	ctx, cancel := context.WithTimeout(kubeauth.WithObservationSite(parent, kubeauth.ObservePublicFront), 4*time.Second)
	defer cancel()
	client, err := s.newClusterNodeClient()
	if err != nil {
		return live
	}
	defer client.closeIdleConnections()

	var probes sync.WaitGroup
	var quicHost string
	if client.shared {
		services, ok := sharedAPIKubeReadInformer.listNamespaceServices(s.controlPlaneNamespace, labels.Everything())
		pods, found := sharedAPIKubeReadInformer.listNamespacePodsOnNode(s.controlPlaneNamespace, name, "")
		if ok && found {
			selected := live.observeServices(node, services, pods)
			quicHost = listenerProbeHost(pods, selected, node.ID)
			probes.Go(func() { live.readFlowMetrics(ctx, client, node, pods, selected) })
		}
	}
	if live.configured["h2"] {
		probes.Go(func() {
			live.h2 = networkProbe(ctx, node.PublicIPv4, firstNonEmpty(quicHost, s.apiPublicDomain), "h2", name)
		})
	}
	if live.configured["h3"] {
		probes.Go(func() { live.h3 = networkProbe(ctx, node.PublicIPv4, quicHost, "h3", name) })
	}
	probes.Go(func() {
		binding, err := s.resolvePublicFrontBinding(ctx, client, node)
		if err != nil {
			return
		}
		var connections networkreport.Connections
		if !readNetworkPod(ctx, client, binding.proxyPath+"/edge/tcp-connections", func(r io.Reader) bool {
			return json.NewDecoder(r).Decode(&connections) == nil
		}) {
			return
		}
		if _, err := binding.verifiedBackend(ctx, client, node); err == nil {
			live.connections = &connections
		}
	})
	probes.Wait()
	return live
}

var http3Readings = map[string]string{
	"fugue_http3_connections":          "active_connections",
	"fugue_http3_requests_active":      "listener_active_requests",
	"fugue_http3_responses_total":      "listener_responses",
	"fugue_http3_forward_errors_total": "listener_forward_errors",
}

func (live *liveNetwork) observeServices(node model.EdgeNode, services []corev1.Service, pods []corev1.Pod) map[string]bool {
	live.configured = map[string]bool{}
	live.ready = map[string]bool{}

	h3Pods := map[string]bool{}
	for _, svc := range services {
		if svc.DeletionTimestamp != nil || len(svc.Spec.Selector) == 0 || node.PublicIPv4 == "" || !slices.Contains(svc.Spec.ExternalIPs, node.PublicIPv4) {
			continue
		}
		for _, port := range svc.Spec.Ports {
			if port.Port != 443 {
				continue
			}
			protocol := "h2"
			if port.Protocol == corev1.ProtocolUDP {
				protocol = "h3"
			} else if port.Protocol != corev1.ProtocolTCP {
				continue
			}
			live.configured[protocol] = true
			for _, pod := range pods {
				if !labels.SelectorFromSet(svc.Spec.Selector).Matches(labels.Set(pod.Labels)) || pod.DeletionTimestamp != nil {
					continue
				}
				if protocol == "h3" {
					h3Pods[pod.Name] = true
				}
				for _, c := range pod.Status.Conditions {
					if c.Type == corev1.PodReady {
						live.ready[protocol] = live.ready[protocol] || c.Status == corev1.ConditionTrue
					}
				}
			}
		}
	}
	return h3Pods
}

// A single-authority listener can reject the API domain even when healthy.
// Compare both transports with its declared SNI. Never dial a supplied host.
func listenerProbeHost(pods []corev1.Pod, selected map[string]bool, node string) string {
	var host string
	for _, pod := range pods {
		if !selected[pod.Name] || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning || pod.Labels["fugue.io/edge-node"] != node || pod.Spec.NodeName != node {
			continue
		}
		var name string
		for _, container := range pod.Spec.Containers {
			if container.Name != "http3" {
				continue
			}
			for _, env := range container.Env {
				if env.Name == "FUGUE_HTTP3_NAME" {
					if name != "" || env.ValueFrom != nil {
						return ""
					}
					name = strings.ToLower(env.Value)
				}
			}
		}
		if !tlsissuance.ValidHostname(name) || (host != "" && host != name) {
			return ""
		}
		if _, err := netip.ParseAddr(name); err == nil {
			return ""
		}
		host = name
	}
	return host
}

func (live *liveNetwork) readFlowMetrics(parent context.Context, client *clusterNodeClient, node model.EdgeNode, pods []corev1.Pod, h3Pods map[string]bool) {
	ctx, cancel := context.WithTimeout(parent, 2500*time.Millisecond)
	defer cancel()
	live.metrics = map[string]float64{}
	var mu sync.Mutex
	var reads sync.WaitGroup
	slots := make(chan struct{}, 4)
	for _, pod := range pods {
		if pod.Spec.NodeName != node.ID || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning || pod.Labels["fugue.io/edge-node"] != node.ID {
			continue
		}
		for _, c := range pod.Spec.Containers {
			if (c.Name != "http3" || !h3Pods[pod.Name]) && c.Name != "edge-worker" && c.Name != "edge" {
				continue
			}
			for _, p := range c.Ports {
				if p.Name != "health" {
					continue
				}

				select {
				case slots <- struct{}{}:
				case <-ctx.Done():
					reads.Wait()
					return
				}
				reads.Go(func() {
					defer func() { <-slots }()
					values := map[string]float64{}
					read := func(r io.Reader) bool { return scanFlowMetrics(r, c.Name == "http3", values) }
					if c.Name == "http3" {
						path := "/api/v1/namespaces/" + url.PathEscape(pod.Namespace) + "/pods/" + url.PathEscape(pod.Name) + ":" + strconv.Itoa(int(p.ContainerPort)) + "/proxy/metrics"
						if !readNetworkPod(ctx, client, path, read) {
							return
						}
					} else if !readWorkerMetrics(ctx, pod, p.ContainerPort, read) {
						return
					}
					mu.Lock()
					defer mu.Unlock()
					for k, v := range values {
						live.metrics[k] += v
					}
				})
				break
			}
		}
	}
	reads.Wait()
}

func scanFlowMetrics(r io.Reader, quic bool, values map[string]float64) bool {
	scan := bufio.NewScanner(r)
	for scan.Scan() {
		f := strings.Fields(scan.Text())
		if len(f) != 2 {
			continue
		}
		if quic {
			if _, ok := http3Readings[f[0]]; !ok {
				continue
			}
		} else if f[0] != "fugue_edge_flow_slow_responses" && f[0] != "fugue_edge_flow_slow_uploads" {
			continue
		}
		if v, err := strconv.ParseUint(f[1], 10, 64); err == nil {
			values[f[0]] = float64(v)
		}
	}
	return scan.Err() == nil
}

// Worker ingress admits the API pod, not a Kubernetes proxy. Use the
// private health port without a proxy, redirects or Kubernetes credentials.
var workerMetricsTransport http.RoundTripper = &http.Transport{DisableKeepAlives: true}

func readWorkerMetrics(ctx context.Context, pod corev1.Pod, port int32, read func(io.Reader) bool) bool {
	ip, err := netip.ParseAddr(pod.Status.PodIP)
	if err != nil || !ip.IsPrivate() || pod.Spec.HostNetwork || port < 1 || port > 65535 {
		return false
	}
	address := netip.AddrPortFrom(ip, uint16(port))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address.String()+"/metrics", nil)
	if err != nil {
		return false
	}
	return readNetworkResponse(http.Client{Transport: workerMetricsTransport}, req, read)
}

// These private debug endpoints include addresses. Decode only aggregate
// counters, never return or log the upstream response.
func readNetworkPod(ctx context.Context, c *clusterNodeClient, path string, read func(io.Reader) bool) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return false
	}
	req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	return readNetworkResponse(*c.client, req, read)
}

func readNetworkResponse(client http.Client, req *http.Request, read func(io.Reader) bool) bool {
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	res, err := client.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return false
	}
	limited := &io.LimitedReader{R: res.Body, N: 4 << 20}
	return read(limited) && limited.N > 0
}
