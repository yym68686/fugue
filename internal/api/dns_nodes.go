package api

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/store"

	miekgdns "github.com/miekg/dns"
)

const (
	defaultDNSDelegationMinHealthyNodes = 2
	defaultDNSDelegationPlanTTL         = 300
	defaultDNSPreflightTimeout          = 3 * time.Second
)

type dnsHeartbeatRequest struct {
	DNSNodeID              string            `json:"dns_node_id"`
	PhysicalNodeID         string            `json:"physical_node_id,omitempty"`
	EdgeGroupID            string            `json:"edge_group_id"`
	PublicHostname         string            `json:"public_hostname,omitempty"`
	PublicIPv4             string            `json:"public_ipv4,omitempty"`
	PublicIPv6             string            `json:"public_ipv6,omitempty"`
	MeshIP                 string            `json:"mesh_ip,omitempty"`
	Zone                   string            `json:"zone"`
	DNSBundleVersion       string            `json:"dns_bundle_version,omitempty"`
	ServingGeneration      string            `json:"serving_generation,omitempty"`
	LKGGeneration          string            `json:"lkg_generation,omitempty"`
	LastGoodGeneration     string            `json:"last_good_generation,omitempty"`
	CacheCorruptGeneration string            `json:"cache_corrupt_generation,omitempty"`
	RecordCount            int               `json:"record_count"`
	CacheStatus            string            `json:"cache_status,omitempty"`
	MaxStaleExceeded       bool              `json:"max_stale_exceeded,omitempty"`
	CacheWriteErrors       uint64            `json:"cache_write_errors,omitempty"`
	CacheLoadErrors        uint64            `json:"cache_load_errors,omitempty"`
	BundleSyncErrors       uint64            `json:"bundle_sync_errors,omitempty"`
	QueryCount             uint64            `json:"query_count,omitempty"`
	QueryErrorCount        uint64            `json:"query_error_count,omitempty"`
	QueryRCodeCounts       map[string]uint64 `json:"query_rcode_counts,omitempty"`
	QueryQTypeCounts       map[string]uint64 `json:"query_qtype_counts,omitempty"`
	ListenAddr             string            `json:"listen_addr,omitempty"`
	UDPAddr                string            `json:"udp_addr,omitempty"`
	TCPAddr                string            `json:"tcp_addr,omitempty"`
	UDPListen              bool              `json:"udp_listen,omitempty"`
	TCPListen              bool              `json:"tcp_listen,omitempty"`
	Status                 string            `json:"status"`
	Healthy                bool              `json:"healthy"`
	LastError              string            `json:"last_error,omitempty"`
}

type dnsDelegationProbeFunc func(context.Context, model.DNSNode, string, string) dnsDelegationProbeResult

type dnsParentNSLookupFunc func(context.Context, string) ([]string, error)

type dnsDelegationProbeResult struct {
	UDP53Reachable bool
	TCP53Reachable bool
	ProbeAnswers   []string
	LastError      string
}

func (s *Server) handleListDNSNodes(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdminMessage(w, r, "only platform admin can inspect DNS nodes")
	if !ok {
		return
	}
	nodes, err := s.store.ListDNSNodes(r.URL.Query().Get("edge_group_id"))
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if nodePolicies, err := s.loadClusterNodePolicyStatuses(r.Context(), principal); err == nil {
		nodes = activeDNSNodesForPolicy(nodes, nodePolicies)
	} else if s.log != nil {
		s.log.Printf("dns node inventory continuing without node policy filter: %v", err)
	}
	nodes, err = s.dnsInventoryServingFacts(r.Context(), nodes)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	nodes = freshDNSNodes(nodes, time.Now().UTC())
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"nodes": nodes})
}

func (s *Server) handleGetDNSNode(w http.ResponseWriter, r *http.Request) {
	if _, ok := requirePlatformAdminMessage(w, r, "only platform admin can inspect DNS nodes"); !ok {
		return
	}
	node, err := s.store.GetDNSNode(r.PathValue("dns_node_id"))
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	nodes, err := s.dnsInventoryServingFacts(r.Context(), []model.DNSNode{node})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"node": nodes[0]})
}

func (s *Server) handleDNSHeartbeat(w http.ResponseWriter, r *http.Request) {
	authContext, ok := s.authorizeEdgeRequest(w, r)
	if !ok {
		return
	}
	var req dnsHeartbeatRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := authContext.Constrain(&req.DNSNodeID, &req.EdgeGroupID); err != nil {
		httpx.WriteError(w, http.StatusForbidden, err.Error())
		return
	}
	allowed, err := s.enforceScopedDNSNode(authContext, req.DNSNodeID, req.EdgeGroupID, req.Zone)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if !allowed {
		httpx.WriteError(w, http.StatusForbidden, "dns token cannot access another DNS zone")
		return
	}
	status := model.NormalizeEdgeHealthStatus(req.Status)
	if status == "" {
		httpx.WriteError(w, http.StatusBadRequest, "status must be unknown, healthy, degraded, or unhealthy")
		return
	}
	req = s.enrichDNSHeartbeatFromClusterNode(r.Context(), req)
	node, err := s.store.UpdateDNSHeartbeat(model.DNSNode{
		ID:                req.DNSNodeID,
		PhysicalNodeID:    req.PhysicalNodeID,
		EdgeGroupID:       req.EdgeGroupID,
		PublicHostname:    req.PublicHostname,
		PublicIPv4:        req.PublicIPv4,
		PublicIPv6:        req.PublicIPv6,
		MeshIP:            req.MeshIP,
		Zone:              req.Zone,
		Status:            status,
		Healthy:           req.Healthy,
		DNSBundleVersion:  req.DNSBundleVersion,
		ServingGeneration: req.ServingGeneration,
		LKGGeneration:     req.LKGGeneration,
		RecordCount:       req.RecordCount,
		CacheStatus:       req.CacheStatus,
		CacheWriteErrors:  req.CacheWriteErrors,
		CacheLoadErrors:   req.CacheLoadErrors,
		BundleSyncErrors:  req.BundleSyncErrors,
		QueryCount:        req.QueryCount,
		QueryErrorCount:   req.QueryErrorCount,
		QueryRCodeCounts:  req.QueryRCodeCounts,
		QueryQTypeCounts:  req.QueryQTypeCounts,
		ListenAddr:        req.ListenAddr,
		UDPAddr:           req.UDPAddr,
		TCPAddr:           req.TCPAddr,
		UDPListen:         req.UDPListen,
		TCPListen:         req.TCPListen,
		LastError:         req.LastError,
	})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"node":     node,
		"accepted": true,
	})
}

func (s *Server) enforceScopedDNSNode(authContext edgeAuthContext, dnsNodeID, edgeGroupID, zone string) (bool, error) {
	if !authContext.IsScoped() || s.store == nil {
		return true, nil
	}
	dnsNodeID = strings.TrimSpace(dnsNodeID)
	if dnsNodeID == "" {
		return false, nil
	}
	node, err := s.store.GetDNSNode(dnsNodeID)
	if errors.Is(err, store.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !strings.EqualFold(strings.TrimSpace(node.EdgeGroupID), strings.TrimSpace(edgeGroupID)) {
		return false, nil
	}
	nodeZone := normalizeExternalAppDomain(node.Zone)
	requestZone := normalizeExternalAppDomain(zone)
	if nodeZone != "" && requestZone != "" && !strings.EqualFold(nodeZone, requestZone) {
		return false, nil
	}
	return true, nil
}

func (s *Server) enrichDNSHeartbeatFromClusterNode(ctx context.Context, req dnsHeartbeatRequest) dnsHeartbeatRequest {
	endpoint := s.discoverClusterNodeEndpoint(ctx, firstNonEmpty(req.PhysicalNodeID, req.DNSNodeID))
	if strings.TrimSpace(req.PublicIPv4) == "" {
		req.PublicIPv4 = endpoint.PublicIPv4
	}
	if strings.TrimSpace(req.PublicIPv6) == "" {
		req.PublicIPv6 = endpoint.PublicIPv6
	}
	if strings.TrimSpace(req.MeshIP) == "" {
		req.MeshIP = endpoint.MeshIP
	}
	return req
}

func (s *Server) handleDNSDelegationPreflight(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdminMessage(w, r, "only platform admin can run DNS delegation preflight")
	if !ok {
		return
	}
	response := s.buildDNSDelegationPreflight(r.Context(), principal, s.dnsDelegationPreflightOptionsFromRequest(r))
	httpx.WriteJSON(w, http.StatusOK, response)
}

type dnsDelegationPreflightOptions struct {
	Zone            string
	ProbeName       string
	EdgeGroupID     string
	MinHealthyNodes int
}

func (s *Server) dnsDelegationPreflightOptionsFromRequest(r *http.Request) dnsDelegationPreflightOptions {
	query := r.URL.Query()
	zone := normalizeExternalAppDomain(query.Get("zone"))
	if zone == "" {
		zone = normalizeExternalAppDomain(s.appBaseDomain)
	}
	probeName := normalizeExternalAppDomain(query.Get("probe_name"))
	if probeName == "" {
		probeName = normalizeExternalAppDomain(defaultEdgeDNSProbeLabel + "." + zone)
	}
	minHealthy := defaultDNSDelegationMinHealthyNodes
	if raw := strings.TrimSpace(query.Get("min_healthy_nodes")); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			minHealthy = parsed
		}
	}
	return dnsDelegationPreflightOptions{
		Zone:            zone,
		ProbeName:       probeName,
		EdgeGroupID:     strings.TrimSpace(query.Get("edge_group_id")),
		MinHealthyNodes: minHealthy,
	}
}

func (s *Server) buildDNSDelegationPreflight(ctx context.Context, principal model.Principal, opts dnsDelegationPreflightOptions) model.DNSDelegationPreflightResponse {
	response, _ := s.dnsPreflight(ctx, principal, opts, nil)
	return response
}

type trafficInspection struct {
	diagnostic trafficArtifactDiagnostic
	err        error
}

func (s *Server) dnsPreflight(ctx context.Context, principal model.Principal, opts dnsDelegationPreflightOptions, inventory *discoveryInventory) (response model.DNSDelegationPreflightResponse, traffic trafficInspection) {
	standalone := inventory == nil
	var reads map[string]dnsInventoryFactRead
	defer func() {
		if !response.GeneratedAt.IsZero() {
			s.retainDNSPreflightObservation(response, reads, traffic.diagnostic.failureSequence)
		}
	}()
	hint, configErr := s.verifiedDNSDelegationHints(opts.Zone)
	if configErr != nil {
		return model.DNSDelegationPreflightResponse{Zone: opts.Zone, ProbeName: opts.ProbeName, MinHealthyNodes: opts.MinHealthyNodes, GeneratedAt: time.Now().UTC(),
			Checks:         []model.DNSDelegationPreflightCheck{{Name: "dns_delegation_configuration", Pass: false, Message: configErr.Error()}},
			DelegationPlan: model.DNSDelegationPlan{CurrentParentNS: []string{}, PlannedARecords: []model.DNSDelegationRecord{}, PlannedNSRecords: []model.DNSDelegationRecord{}, RollbackDeleteRecords: []model.DNSDelegationRecord{}}}, trafficInspection{err: configErr}
	}
	var err error
	if inventory == nil {
		inventory = &discoveryInventory{}
		inventory.dns, err = s.loadDNSInventory(ctx, opts.EdgeGroupID)
		if err == nil {
			inventory.policies, inventory.policyErr = s.loadClusterNodePolicyStatuses(ctx, principal)
		}
	}
	checks := []model.DNSDelegationPreflightCheck{{Name: "dns_delegation_configuration", Pass: true, Message: "delegation declared by verified traffic intent and policy"}}
	if err != nil {
		return model.DNSDelegationPreflightResponse{
			Pass:            false,
			Zone:            opts.Zone,
			ProbeName:       opts.ProbeName,
			MinHealthyNodes: opts.MinHealthyNodes,
			GeneratedAt:     time.Now().UTC(),
			Checks: []model.DNSDelegationPreflightCheck{{
				Name:    "dns_inventory",
				Pass:    false,
				Message: fmt.Sprintf("cannot load DNS node inventory: %v", err),
			}},
		}, trafficInspection{err: err}
	}
	reads = inventory.dns.reads
	nodes := inventory.dns.project(opts.EdgeGroupID, time.Now().UTC())
	nodes = dnsNodesForVerifiedDelegation(freshDNSNodes(nodes, time.Now().UTC()), opts.Zone, hint.ConsumerGroups)

	nodePolicies, policyErr := inventory.policies, inventory.policyErr
	policyByNode := map[string]model.ClusterNodePolicyStatus{}
	if policyErr == nil {
		policyByNode = clusterNodePolicyStatusByName(nodePolicies)
		nodes = activeDNSNodesForPolicy(nodes, nodePolicies)
	}
	nodes = freshDNSNodes(nodes, time.Now().UTC())
	nodeChecks := make([]model.DNSDelegationNodeCheck, 0, len(nodes))
	for _, node := range nodes {
		nodeChecks = append(nodeChecks, s.buildDNSDelegationNodeCheck(ctx, node, opts, policyByNode, policyErr))
	}

	currentParentNS, lookupErr := s.lookupDNSParentNS(ctx, opts.Zone)
	if lookupErr != nil {
		checks = append(checks, model.DNSDelegationPreflightCheck{
			Name:    "current_parent_ns",
			Pass:    true,
			Message: fmt.Sprintf("current parent NS lookup is informational and failed for %s: %v", opts.Zone, lookupErr),
		})
	} else {
		checks = append(checks, model.DNSDelegationPreflightCheck{
			Name:    "current_parent_ns",
			Pass:    true,
			Message: strings.Join(currentParentNS, ", "),
		})
	}

	healthyNodeCount := countPassingDNSNodeChecks(nodeChecks)
	bundleVersion, bundleStable := stableDNSBundleVersion(nodeChecks)
	// Verify again after external probes. A changed delegation must not
	// combine the original node checks with another set of owners.
	current, err := s.verifiedDNSDelegationHints(opts.Zone)
	if err != nil {
		traffic.err = err
	} else if !reflect.DeepEqual(current, hint) {
		traffic.err = errors.New("verified DNS delegation changed during preflight")
	} else {
		traffic.diagnostic, traffic.err = s.inspectPublishedTrafficArtifacts(ctx, opts.Zone, hint.ConsumerGroups)
	}
	routeCheck := traffic.invariant()
	var tlsCheck model.DNSDelegationPreflightCheck
	if standalone {
		// Keep the standalone delegation gate's live read after external probes.
		tlsCheck = s.buildEdgeTLSReadinessPreflightCheck(ctx, principal)
	} else {
		tlsCheck = edgeTLSReadinessCheck(inventory.edges, inventory.policies)
	}
	checks = append(checks,
		model.DNSDelegationPreflightCheck{
			Name:    "dns_node_count",
			Pass:    len(nodes) >= opts.MinHealthyNodes,
			Message: fmt.Sprintf("%d DNS nodes registered for %s, need at least %d", len(nodes), opts.Zone, opts.MinHealthyNodes),
		},
		model.DNSDelegationPreflightCheck{
			Name:    "healthy_dns_nodes",
			Pass:    healthyNodeCount >= opts.MinHealthyNodes,
			Message: fmt.Sprintf("%d DNS nodes passed preflight, need at least %d", healthyNodeCount, opts.MinHealthyNodes),
		},
		model.DNSDelegationPreflightCheck{
			Name:    "dns_bundle_version_stable",
			Pass:    bundleStable,
			Message: dnsBundleStableMessage(bundleVersion, bundleStable),
		},
		routeCheck,
		tlsCheck,
		model.DNSDelegationPreflightCheck{
			Name:    "cache_errors_zero",
			Pass:    dnsNodeCacheHealthyAll(nodeChecks),
			Message: "enrolled consumers require current selected DNS serving/cache readiness; legacy nodes require zero cache write errors and recovered cache load errors",
		},
		model.DNSDelegationPreflightCheck{
			Name:    "kubernetes_health_gate",
			Pass:    dnsNodeKubernetesHealthOK(nodeChecks) && policyErr == nil,
			Message: dnsKubernetesHealthMessage(policyErr),
		},
		model.DNSDelegationPreflightCheck{
			Name:    "dns_reachability_and_probe",
			Pass:    dnsNodeReachabilityOK(nodeChecks),
			Message: fmt.Sprintf("each node must answer %s A on UDP/TCP 53 with its public IPv4", opts.ProbeName),
		},
	)

	pass := true
	for _, check := range checks {
		if !check.Pass {
			pass = false
			break
		}
	}
	return model.DNSDelegationPreflightResponse{
		Pass:             pass,
		Zone:             opts.Zone,
		ProbeName:        opts.ProbeName,
		MinHealthyNodes:  opts.MinHealthyNodes,
		HealthyNodeCount: healthyNodeCount,
		DNSBundleVersion: bundleVersion,
		GeneratedAt:      time.Now().UTC(),
		Checks:           checks,
		Nodes:            nodeChecks,
		DelegationPlan:   buildDNSDelegationPlan(opts.Zone, nodeChecks, currentParentNS, hint),
	}, traffic
}

func (traffic trafficInspection) invariant() model.DNSDelegationPreflightCheck {
	if traffic.err != nil {
		return model.DNSDelegationPreflightCheck{Name: "route_dns_invariant", Message: traffic.err.Error()}
	}
	d := traffic.diagnostic
	return model.DNSDelegationPreflightCheck{Name: "route_dns_invariant", Pass: true, Message: fmt.Sprintf("published traffic release=%s routes=%d DNS consumer records=%d required consumers=%d", strings.Join(d.Releases, ","), d.Routes, d.DNSRecords, d.RequiredConsumers)}
}

func (s *Server) buildEdgeTLSReadinessPreflightCheck(ctx context.Context, principal model.Principal) model.DNSDelegationPreflightCheck {
	nodes, _, err := s.store.ListActiveEdgeNodes("")
	if err != nil {
		return model.DNSDelegationPreflightCheck{
			Name:    "edge_tls_ready",
			Pass:    false,
			Message: fmt.Sprintf("cannot load edge node inventory: %v", err),
		}
	}
	policies, err := s.loadClusterNodePolicyStatuses(ctx, principal)
	if err != nil {
		if s.log != nil {
			s.log.Printf("edge TLS readiness preflight continuing without node policy filter: %v", err)
		}
		policies = nil
	}
	return edgeTLSReadinessCheck(nodes, policies)
}

func edgeTLSReadinessCheck(nodes []model.EdgeNode, policies []model.ClusterNodePolicyStatus) model.DNSDelegationPreflightCheck {
	nodes = activeEdgeNodesForPolicy(nodes, policies)
	nodes = freshEdgeNodes(nodes, time.Now().UTC())
	checked := 0
	for _, node := range nodes {
		if node.CaddyRouteCount <= 0 &&
			strings.TrimSpace(node.RouteBundleVersion) == "" &&
			strings.TrimSpace(node.ServingGeneration) == "" {
			continue
		}
		checked++
		if !edgeTLSReadyForPreflight(node) {
			message := fmt.Sprintf("edge node %s in %s reports tls_status=%s", node.ID, node.EdgeGroupID, firstNonEmpty(strings.TrimSpace(node.TLSStatus), "unknown"))
			if strings.TrimSpace(node.TLSLastMessage) != "" {
				message += ": " + strings.TrimSpace(node.TLSLastMessage)
			}
			return model.DNSDelegationPreflightCheck{
				Name:    "edge_tls_ready",
				Pass:    false,
				Message: message,
			}
		}
	}
	if checked == 0 {
		return model.DNSDelegationPreflightCheck{
			Name:    "edge_tls_ready",
			Pass:    true,
			Message: "skipped TLS readiness check because no route-publishable edge nodes are registered",
		}
	}
	return model.DNSDelegationPreflightCheck{
		Name:    "edge_tls_ready",
		Pass:    true,
		Message: fmt.Sprintf("validated TLS readiness for %d route-publishable edge nodes", checked),
	}
}

func edgeTLSReadyForPreflight(node model.EdgeNode) bool {
	switch model.NormalizeEdgeTLSStatus(node.TLSStatus) {
	case model.EdgeTLSStatusReady:
		return true
	case model.EdgeTLSStatusPending, model.EdgeTLSStatusError:
		return false
	default:
		if node.CaddyRouteCount <= 0 {
			return false
		}
		if strings.Contains(strings.ToLower(strings.TrimSpace(node.CaddyLastError)), "error") {
			return false
		}
		if strings.Contains(strings.ToLower(strings.TrimSpace(node.CacheStatus)), "error") {
			return false
		}
		return true
	}
}

func (s *Server) buildDNSDelegationNodeCheck(ctx context.Context, node model.DNSNode, opts dnsDelegationPreflightOptions, policyByNode map[string]model.ClusterNodePolicyStatus, policyErr error) model.DNSDelegationNodeCheck {
	publicIP := dnsNodePublicIPv4(node)
	probe := s.probeDNSDelegationNode(ctx, node, opts.Zone, opts.ProbeName)
	expectedAnswer := publicIP
	probePass := probe.UDP53Reachable && probe.TCP53Reachable && expectedAnswer != "" && stringSliceContains(probe.ProbeAnswers, expectedAnswer)
	policy, known := policyByNode[dnsNodePolicyLookupID(node)]
	nodeReady := known && policy.Ready
	nodeDiskPressure := known && policy.DiskPressure
	cacheOK := dnsNodeCacheHealthy(node.CacheStatus, node.DNSBundleVersion, node.CacheWriteErrors, node.CacheLoadErrors)
	if node.ServingObservation != nil {
		// Historical counters belong to the inventory writer, which may now
		// be an unselected Pod. Only the verified current observation gates.
		cacheOK = node.ServingObservation.State == "ready" && node.CacheStatus == "ready"
	}
	bundleOK := strings.TrimSpace(node.DNSBundleVersion) != ""
	healthOK := dnsNodeServingHealthOK(node)
	kubeOK := policyErr == nil && known && nodeReady && !nodeDiskPressure
	pass := healthOK && bundleOK && cacheOK && kubeOK && probePass

	messageParts := []string{}
	if !healthOK {
		if node.ServingObservation == nil {
			messageParts = append(messageParts, "DNS heartbeat is not healthy")
		} else {
			switch node.ServingObservation.State {
			case "ready", "not_ready":
				messageParts = append(messageParts, "selected DNS backend is not ready")
			default:
				messageParts = append(messageParts, "selected DNS backend observation is unavailable")
			}
		}
	} else if model.NormalizeEdgeHealthStatus(node.Status) == model.EdgeHealthDegraded {
		messageParts = append(messageParts, "DNS heartbeat is degraded but serving DNS probes pass")
	}
	if !bundleOK {
		if node.ServingObservation != nil {
			messageParts = append(messageParts, "selected DNS bundle version is unavailable")
		} else {
			messageParts = append(messageParts, "DNS bundle version is empty")
		}
	}
	if !cacheOK {
		if node.ServingObservation == nil {
			messageParts = append(messageParts, "cache has unrecovered write/load errors")
		} else if node.CacheStatus != "ready" {
			messageParts = append(messageParts, "selected DNS cache readiness has not passed")
		}
	}
	if policyErr != nil {
		messageParts = append(messageParts, "Kubernetes node health is unavailable")
	} else if !known {
		messageParts = append(messageParts, "Kubernetes node policy status is missing")
	} else if !nodeReady {
		messageParts = append(messageParts, "Kubernetes node Ready is not true")
	} else if nodeDiskPressure {
		messageParts = append(messageParts, "Kubernetes node has DiskPressure")
	}
	if !probePass {
		if probe.LastError != "" {
			messageParts = append(messageParts, probe.LastError)
		} else {
			messageParts = append(messageParts, "DNS probe did not return expected public IPv4 on UDP/TCP 53")
		}
	}

	return model.DNSDelegationNodeCheck{
		ServingObservation:  node.ServingObservation,
		DNSNodeID:           node.ID,
		PhysicalNodeID:      firstNonEmpty(node.PhysicalNodeID, node.ID),
		EdgeGroupID:         node.EdgeGroupID,
		PublicIP:            publicIP,
		Zone:                node.Zone,
		Status:              node.Status,
		Healthy:             node.Healthy,
		DNSBundleVersion:    node.DNSBundleVersion,
		RecordCount:         node.RecordCount,
		CacheStatus:         node.CacheStatus,
		CacheWriteErrors:    node.CacheWriteErrors,
		CacheLoadErrors:     node.CacheLoadErrors,
		BundleSyncErrors:    node.BundleSyncErrors,
		QueryCount:          node.QueryCount,
		QueryErrorCount:     node.QueryErrorCount,
		UDP53Reachable:      probe.UDP53Reachable,
		TCP53Reachable:      probe.TCP53Reachable,
		ProbePass:           probePass,
		ProbeAnswers:        probe.ProbeAnswers,
		KubernetesNodeKnown: known,
		NodeReady:           nodeReady,
		NodeDiskPressure:    nodeDiskPressure,
		LastSeenAt:          node.LastSeenAt,
		Pass:                pass,
		Message:             strings.Join(messageParts, "; "),
	}
}

func dnsNodeServingHealthOK(node model.DNSNode) bool {
	if !node.Healthy {
		return false
	}
	switch model.NormalizeEdgeHealthStatus(node.Status) {
	case model.EdgeHealthHealthy, model.EdgeHealthDegraded:
		return true
	default:
		return false
	}
}

func (s *Server) probeDNSDelegationNode(ctx context.Context, node model.DNSNode, zone, probeName string) dnsDelegationProbeResult {
	probe := s.dnsDelegationProbe
	if probe == nil {
		probe = defaultDNSDelegationProbe
	}
	return probe(ctx, node, zone, probeName)
}

func (s *Server) lookupDNSParentNS(ctx context.Context, zone string) ([]string, error) {
	lookup := s.dnsParentNSLookup
	if lookup == nil {
		lookup = defaultDNSParentNSLookup
	}
	return lookup(ctx, zone)
}

func defaultDNSDelegationProbe(ctx context.Context, node model.DNSNode, _ string, probeName string) dnsDelegationProbeResult {
	ip := dnsNodePublicIPv4(node)
	if ip == "" {
		return dnsDelegationProbeResult{LastError: "DNS node has no public IPv4 for A-record probe"}
	}
	address := net.JoinHostPort(ip, "53")
	udpAnswers, udpErr := dnsQueryA(ctx, "udp", address, probeName)
	tcpAnswers, tcpErr := dnsQueryA(ctx, "tcp", address, probeName)
	answers := uniqueSortedStrings(append(udpAnswers, tcpAnswers...))
	errs := []string{}
	if udpErr != nil {
		errs = append(errs, "udp: "+udpErr.Error())
	}
	if tcpErr != nil {
		errs = append(errs, "tcp: "+tcpErr.Error())
	}
	return dnsDelegationProbeResult{
		UDP53Reachable: udpErr == nil,
		TCP53Reachable: tcpErr == nil,
		ProbeAnswers:   answers,
		LastError:      strings.Join(errs, "; "),
	}
}

func dnsQueryA(ctx context.Context, network, address, name string) ([]string, error) {
	queryCtx, cancel := context.WithTimeout(ctx, defaultDNSPreflightTimeout)
	defer cancel()
	msg := new(miekgdns.Msg)
	msg.SetQuestion(miekgdns.Fqdn(normalizeExternalAppDomain(name)), miekgdns.TypeA)
	client := &miekgdns.Client{Net: network, Timeout: defaultDNSPreflightTimeout}
	resp, _, err := client.ExchangeContext(queryCtx, msg, address)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, fmt.Errorf("empty DNS response")
	}
	if resp.Rcode != miekgdns.RcodeSuccess {
		return nil, fmt.Errorf("rcode=%s", miekgdns.RcodeToString[resp.Rcode])
	}
	answers := []string{}
	for _, answer := range resp.Answer {
		if a, ok := answer.(*miekgdns.A); ok && a.A != nil {
			answers = append(answers, a.A.String())
		}
	}
	if len(answers) == 0 {
		return nil, fmt.Errorf("no A answers")
	}
	return uniqueSortedStrings(answers), nil
}

func defaultDNSParentNSLookup(ctx context.Context, zone string) ([]string, error) {
	lookupCtx, cancel := context.WithTimeout(ctx, defaultDNSPreflightTimeout)
	defer cancel()
	records, err := net.DefaultResolver.LookupNS(lookupCtx, normalizeExternalAppDomain(zone))
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(records))
	for _, record := range records {
		if record != nil {
			out = append(out, normalizeExternalAppDomain(record.Host))
		}
	}
	sort.Strings(out)
	return out, nil
}

func dnsNodePolicyLookupID(node model.DNSNode) string {
	return strings.TrimSpace(strings.ToLower(firstNonEmpty(node.PhysicalNodeID, node.ID)))
}

func countPassingDNSNodeChecks(checks []model.DNSDelegationNodeCheck) int {
	count := 0
	for _, check := range checks {
		if check.Pass {
			count++
		}
	}
	return count
}

func stableDNSBundleVersion(checks []model.DNSDelegationNodeCheck) (string, bool) {
	if len(checks) == 0 {
		return "", false
	}
	versionsByGroup := map[string]string{}
	groups := []string{}
	for _, check := range checks {
		next := strings.TrimSpace(check.DNSBundleVersion)
		if next == "" {
			return "", false
		}
		group := strings.TrimSpace(check.EdgeGroupID)
		if group == "" {
			group = "default"
		}
		version, ok := versionsByGroup[group]
		if !ok {
			versionsByGroup[group] = next
			groups = append(groups, group)
			continue
		}
		if version != next {
			return "", false
		}
	}
	sort.Strings(groups)
	if len(groups) == 1 {
		return versionsByGroup[groups[0]], true
	}
	parts := make([]string, 0, len(groups))
	for _, group := range groups {
		parts = append(parts, fmt.Sprintf("%s=%s", group, versionsByGroup[group]))
	}
	return strings.Join(parts, ", "), true
}

func dnsBundleStableMessage(version string, stable bool) string {
	if stable {
		return "DNS bundle version is consistent per edge group: " + version
	}
	return "each DNS node must report a non-empty DNS bundle version, and nodes in the same edge group must agree"
}

func dnsNodeCacheHealthyAll(checks []model.DNSDelegationNodeCheck) bool {
	if len(checks) == 0 {
		return false
	}
	for _, check := range checks {
		if check.ServingObservation != nil {
			if check.ServingObservation.State != "ready" || check.CacheStatus != "ready" {
				return false
			}
			continue
		}
		if !dnsNodeCacheHealthy(check.CacheStatus, check.DNSBundleVersion, check.CacheWriteErrors, check.CacheLoadErrors) {
			return false
		}
	}
	return true
}

func dnsNodeCacheHealthy(cacheStatus, bundleVersion string, cacheWriteErrors, cacheLoadErrors uint64) bool {
	if cacheWriteErrors != 0 {
		return false
	}
	if cacheLoadErrors == 0 {
		return true
	}
	if strings.TrimSpace(bundleVersion) == "" {
		return false
	}
	status := strings.ToLower(strings.TrimSpace(cacheStatus))
	return status != "" && !strings.Contains(status, "error")
}

func dnsNodeKubernetesHealthOK(checks []model.DNSDelegationNodeCheck) bool {
	if len(checks) == 0 {
		return false
	}
	for _, check := range checks {
		if !check.KubernetesNodeKnown || !check.NodeReady || check.NodeDiskPressure {
			return false
		}
	}
	return true
}

func dnsKubernetesHealthMessage(err error) string {
	if err != nil {
		return "cannot load Kubernetes node policy status: " + err.Error()
	}
	return "every DNS node must be Ready=True and DiskPressure=False"
}

func dnsNodeReachabilityOK(checks []model.DNSDelegationNodeCheck) bool {
	if len(checks) == 0 {
		return false
	}
	for _, check := range checks {
		if !check.UDP53Reachable || !check.TCP53Reachable || !check.ProbePass {
			return false
		}
	}
	return true
}

type dnsDelegationPlanHint struct {
	ConsumerGroups map[string]string
	Nameservers    []string
	ARecords       map[string][]string
}

func normalizeDNSNameservers(values []string) []string {
	out := make([]string, 0, len(values))
	seen := map[string]struct{}{}
	for _, value := range values {
		nsHost := normalizeExternalAppDomain(value)
		if nsHost == "" {
			continue
		}
		if _, ok := seen[nsHost]; ok {
			continue
		}
		seen[nsHost] = struct{}{}
		out = append(out, nsHost)
	}
	return out
}

func dnsDelegationPlanHints(zone string, staticRecords []model.EdgeDNSRecord, publicNameservers []string) dnsDelegationPlanHint {
	zone = normalizeExternalAppDomain(zone)
	hint := dnsDelegationPlanHint{ARecords: map[string][]string{}}
	publicNameservers = normalizeDNSNameservers(publicNameservers)
	publicNS := map[string]struct{}{}
	for _, nsHost := range publicNameservers {
		publicNS[nsHost] = struct{}{}
		hint.Nameservers = append(hint.Nameservers, nsHost)
	}
	staticNS := []string{}
	seenStaticNS := map[string]struct{}{}
	for _, record := range edgeDNSStaticRecordsForZone(staticRecords, zone) {
		recordName := normalizeExternalAppDomain(record.Name)
		recordType := strings.ToUpper(strings.TrimSpace(record.Type))
		switch recordType {
		case model.EdgeDNSRecordTypeNS:
			if recordName != zone {
				continue
			}
			for _, value := range record.Values {
				nsHost := normalizeExternalAppDomain(value)
				if nsHost == "" {
					continue
				}
				if _, ok := seenStaticNS[nsHost]; ok {
					continue
				}
				seenStaticNS[nsHost] = struct{}{}
				staticNS = append(staticNS, nsHost)
			}
		case model.EdgeDNSRecordTypeA:
			if recordName == "" {
				continue
			}
			for _, value := range record.Values {
				if ip := net.ParseIP(strings.TrimSpace(value)); ip != nil && ip.To4() != nil {
					hint.ARecords[recordName] = append(hint.ARecords[recordName], ip.String())
				}
			}
		}
	}
	for _, record := range staticRecords {
		recordName := normalizeExternalAppDomain(record.Name)
		if _, ok := publicNS[recordName]; !ok {
			continue
		}
		if strings.ToUpper(strings.TrimSpace(record.Type)) != model.EdgeDNSRecordTypeA {
			continue
		}
		for _, value := range record.Values {
			if ip := net.ParseIP(strings.TrimSpace(value)); ip != nil && ip.To4() != nil {
				hint.ARecords[recordName] = append(hint.ARecords[recordName], ip.String())
			}
		}
	}
	if len(staticNS) > 0 {
		sort.Strings(staticNS)
		hint.Nameservers = staticNS
	}
	return hint
}

func buildDNSDelegationPlan(zone string, nodes []model.DNSDelegationNodeCheck, currentParentNS []string, hint dnsDelegationPlanHint) model.DNSDelegationPlan {
	zone = normalizeExternalAppDomain(zone)
	eligible := make([]model.DNSDelegationNodeCheck, 0, len(nodes))
	for _, node := range nodes {
		if node.Pass && strings.TrimSpace(node.PublicIP) != "" {
			eligible = append(eligible, node)
		}
	}
	sort.Slice(eligible, func(i, j int) bool {
		return eligible[i].DNSNodeID < eligible[j].DNSNodeID
	})
	plannedA := []model.DNSDelegationRecord{}
	plannedNS := []model.DNSDelegationRecord{}
	rollback := []model.DNSDelegationRecord{}
	notes := []string{
		"Run preflight until pass=true before changing parent-zone records.",
		"Do not update registrar or parent-zone delegation until at least two DNS nodes are healthy.",
	}
	limit := len(eligible)
	if limit > 2 {
		limit = 2
	}
	orderedNodes := orderDNSDelegationNodesByNameserverHint(eligible, hint, limit)
	for index, node := range orderedNodes {
		nsHost := fmt.Sprintf("ns%d.%s", index+1, zone)
		if index < len(hint.Nameservers) {
			nsHost = hint.Nameservers[index]
		}
		ip := strings.TrimSpace(node.PublicIP)
		glue := []string{ip}
		if declared := hint.ARecords[nsHost]; len(declared) > 0 {
			glue = uniqueSortedStrings(declared)
		}
		needsGlue := dnsDelegationNSNeedsGlue(zone, nsHost)
		if needsGlue {
			plannedA = append(plannedA, model.DNSDelegationRecord{
				Name:    nsHost,
				Type:    "A",
				Values:  glue,
				TTL:     defaultDNSDelegationPlanTTL,
				Comment: "authoritative DNS node " + node.DNSNodeID,
			})
		}
		plannedNS = append(plannedNS, model.DNSDelegationRecord{
			Name:    zone,
			Type:    "NS",
			Values:  []string{nsHost},
			TTL:     defaultDNSDelegationPlanTTL,
			Comment: "delegate child zone to fugue-dns",
		})
		if needsGlue {
			rollback = append(rollback, model.DNSDelegationRecord{Name: nsHost, Type: "A", Values: glue, Comment: "delete if delegation is rolled back"})
		}
		rollback = append(rollback, model.DNSDelegationRecord{Name: zone, Type: "NS", Values: []string{nsHost}, Comment: "delete if delegation is rolled back"})
	}
	if len(eligible) < defaultDNSDelegationMinHealthyNodes {
		notes = append(notes, fmt.Sprintf("Only %d DNS nodes passed preflight with a public IPv4; resolve failing checks before production delegation.", len(eligible)))
	}
	return model.DNSDelegationPlan{
		CurrentParentNS:       currentParentNS,
		PlannedARecords:       plannedA,
		PlannedNSRecords:      plannedNS,
		RollbackDeleteRecords: rollback,
		Notes:                 notes,
	}
}

func dnsDelegationNSNeedsGlue(zone, nsHost string) bool {
	zone = normalizeExternalAppDomain(zone)
	nsHost = normalizeExternalAppDomain(nsHost)
	return zone != "" && (nsHost == zone || strings.HasSuffix(nsHost, "."+zone))
}

func orderDNSDelegationNodesByNameserverHint(nodes []model.DNSDelegationNodeCheck, hint dnsDelegationPlanHint, limit int) []model.DNSDelegationNodeCheck {
	if limit <= 0 {
		return nil
	}
	byIP := map[string]model.DNSDelegationNodeCheck{}
	for _, node := range nodes {
		ip := strings.TrimSpace(node.PublicIP)
		if ip == "" {
			continue
		}
		if _, ok := byIP[ip]; !ok {
			byIP[ip] = node
		}
	}
	used := map[string]struct{}{}
	ordered := make([]model.DNSDelegationNodeCheck, 0, limit)
	for _, nsHost := range hint.Nameservers {
		if len(ordered) >= limit {
			break
		}
		for _, ip := range hint.ARecords[nsHost] {
			node, ok := byIP[ip]
			if !ok {
				continue
			}
			if _, alreadyUsed := used[node.DNSNodeID]; alreadyUsed {
				continue
			}
			ordered = append(ordered, node)
			used[node.DNSNodeID] = struct{}{}
			break
		}
	}
	for _, node := range nodes {
		if len(ordered) >= limit {
			break
		}
		if _, alreadyUsed := used[node.DNSNodeID]; alreadyUsed {
			continue
		}
		ordered = append(ordered, node)
		used[node.DNSNodeID] = struct{}{}
	}
	return ordered
}

func dnsNodePublicIPv4(node model.DNSNode) string {
	if ip := net.ParseIP(strings.TrimSpace(node.PublicIPv4)); ip != nil && ip.To4() != nil {
		return ip.String()
	}
	return ""
}

func stringSliceContains(values []string, want string) bool {
	want = strings.TrimSpace(want)
	for _, value := range values {
		if strings.TrimSpace(value) == want {
			return true
		}
	}
	return false
}
