package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strings"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/model"
)

func (s *Server) handleDiscoveryBundle(w http.ResponseWriter, r *http.Request) {
	principal := discoveryBundlePrincipal()
	bundle, err := s.deriveDiscoveryBundle(r, principal)
	if err != nil {
		if errors.Is(err, errDiscoveryRoutesUnavailable) {
			w.Header().Set("Cache-Control", "no-store")
			httpx.WriteError(w, http.StatusServiceUnavailable, errDiscoveryRoutesUnavailable.Error())
		} else {
			s.writeStoreError(w, err)
		}
		return
	}
	etag := edgeRouteBundleETag(bundle.Generation)
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "private, no-cache")
	w.Header().Set("X-Fugue-Discovery-Bundle-Version", bundle.Generation)
	if edgeRouteBundleETagMatches(r.Header.Get("If-None-Match"), bundle.Generation) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, bundle)
}

func (s *Server) deriveDiscoveryBundle(r *http.Request, principal model.Principal) (model.DiscoveryBundle, error) {
	defer s.observeOperation("discovery-bundle")()
	inventory, err := s.loadDiscoveryInventory(r.Context(), principal)
	if err != nil {
		return model.DiscoveryBundle{}, err
	}
	return s.discoveryFromInventory(r, inventory)
}

// Keep the unfiltered inputs together for one request. Discovery, autonomy
// and node checks apply their own eligibility and freshness rules at use.
type discoveryInventory struct {
	dns       dnsInventorySnapshot
	edges     []model.EdgeNode
	groups    []model.EdgeGroup
	policies  []model.ClusterNodePolicyStatus
	policyErr error
}

func (s *Server) loadDiscoveryInventory(ctx context.Context, principal model.Principal) (discoveryInventory, error) {
	dns, err := s.loadDNSInventory(ctx, "")
	if err != nil {
		return discoveryInventory{}, err
	}
	edges, groups, err := s.store.ListActiveEdgeNodes("")
	if err != nil {
		return discoveryInventory{}, err
	}
	policies, err := s.loadClusterNodePolicyStatuses(ctx, principal)
	if err != nil {
		if s.log != nil {
			s.log.Printf("discovery bundle continuing without node policy inventory: %v", err)
		}
		policies = nil
	}
	sort.Slice(policies, func(i, j int) bool { return policies[i].NodeName < policies[j].NodeName })
	return discoveryInventory{dns: dns, edges: edges, groups: groups, policies: policies, policyErr: err}, nil
}

func (s *Server) discoveryFromInventory(r *http.Request, inventory discoveryInventory) (model.DiscoveryBundle, error) {
	now := time.Now().UTC()
	dnsNodes := inventory.dns.project("", now)
	nodePolicies := inventory.policies
	edgeNodes := activeEdgeNodesForPolicy(inventory.edges, nodePolicies)
	edgeNodes = eligibleDiscoveryEdgeNodes(edgeNodes, now, s.activeNodeQuarantineByName())
	dnsNodes = activeDNSNodesForPolicy(dnsNodes, nodePolicies)
	// Existing signed-bundle consumers canonicalize the original DNSNode
	// shape. Keep observation details on the admin API, not in this legacy
	// signed payload until its consumers negotiate the extended schema.
	for i := range dnsNodes {
		dnsNodes[i].ServingObservation = nil
	}
	edgeGroups := activeEdgeGroupsForInventory(inventory.groups, edgeNodes, dnsNodes)
	edgeGroups = dedupeEdgeGroups(edgeGroups)
	sort.Slice(edgeNodes, func(i, j int) bool { return edgeNodes[i].ID < edgeNodes[j].ID })
	sort.Slice(dnsNodes, func(i, j int) bool { return dnsNodes[i].ID < dnsNodes[j].ID })

	platformRoutes, err := s.publishedDiscoveryPlatformRoutes(r.Context())
	if err != nil {
		return model.DiscoveryBundle{}, err
	}
	apiURL := s.publicAPIURL(r)
	bundle := model.DiscoveryBundle{
		SchemaVersion:       model.BundleSchemaVersionV1,
		GeneratedAt:         now,
		ValidUntil:          now.Add(s.discoveryBundleTTL()),
		Issuer:              model.BundleIssuerFugue,
		APIEndpoints:        s.discoveryAPIEndpoints(apiURL),
		Kubernetes:          s.discoveryKubernetesEndpoints(),
		Registry:            s.discoveryRegistryEndpoints(),
		EdgeGroups:          edgeGroups,
		EdgeNodes:           edgeNodes,
		EdgeSelectionPolicy: model.DefaultEdgeSelectionPolicy(),
		DNSNodes:            dnsNodes,
		PlatformRoutes:      platformRoutes,
		PublicRuntimeEnv:    s.discoveryRuntimeEnv(apiURL),
	}
	bundle.Generation = discoveryBundleGeneration(bundle, nodePolicies, nil)
	bundle = signDiscoveryBundle(bundle, s.bundleKeyring(), s.discoveryBundleTTL())
	return bundle, nil
}

func (s *Server) discoveryBundleTTL() time.Duration {
	if s.bundleValidFor > 0 {
		return s.bundleValidFor
	}
	return 15 * time.Minute
}

func (s *Server) publicAPIURL(r *http.Request) string {
	if strings.TrimSpace(s.apiPublicDomain) != "" {
		return "https://" + strings.TrimSpace(s.apiPublicDomain)
	}
	if r == nil {
		return ""
	}
	host := firstForwardedValue(r.Header.Get("X-Forwarded-Host"))
	if host == "" {
		host = strings.TrimSpace(r.Host)
	}
	if host == "" {
		return ""
	}
	scheme := firstForwardedValue(r.Header.Get("X-Forwarded-Proto"))
	if scheme == "" {
		if r.TLS != nil {
			scheme = "https"
		} else {
			scheme = "http"
		}
	}
	return scheme + "://" + host
}

func (s *Server) discoveryAPIEndpoints(apiURL string) []model.DiscoveryEndpoint {
	out := []model.DiscoveryEndpoint{}
	if strings.TrimSpace(apiURL) != "" {
		out = append(out, model.DiscoveryEndpoint{Name: "public", URL: apiURL, EndpointMode: controlPlaneEndpointModeSingle})
	}
	if strings.TrimSpace(s.clusterJoinServer) != "" {
		out = append(out, model.DiscoveryEndpoint{Name: "cluster-join", URL: s.clusterJoinServer, EndpointMode: discoveryEndpointModeForFallbacks(s.clusterJoinServerFallbacks)})
	}
	return out
}

func discoveryEndpointModeForFallbacks(fallbacks []string) string {
	if len(nonEmptyDiscoveryStrings(fallbacks)) > 0 {
		return controlPlaneEndpointModeMultiAddress
	}
	return controlPlaneEndpointModeSingle
}

func nonEmptyDiscoveryStrings(values []string) []string {
	out := []string{}
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			out = append(out, value)
		}
	}
	return out
}

func discoveryBundlePrincipal() model.Principal {
	return model.Principal{
		ActorType: "system",
		ActorID:   "discovery-bundle",
		Scopes: map[string]struct{}{
			"platform.admin": {},
		},
	}
}

func firstForwardedValue(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	if idx := strings.IndexByte(value, ','); idx >= 0 {
		value = value[:idx]
	}
	return strings.TrimSpace(value)
}

func (s *Server) discoveryKubernetesEndpoints() []model.DiscoveryKubernetesEndpoint {
	endpoint := model.DiscoveryKubernetesEndpoint{
		Name:            "cluster-join",
		Server:          s.clusterJoinServer,
		FallbackServers: append([]string(nil), s.clusterJoinServerFallbacks...),
		EndpointMode:    discoveryEndpointModeForFallbacks(s.clusterJoinServerFallbacks),
		CAHash:          s.clusterJoinCAHash,
	}
	if strings.TrimSpace(s.clusterJoinRegistryEndpoint) != "" {
		endpoint.RegistryEndpoint = s.clusterJoinRegistryEndpoint
	}
	return []model.DiscoveryKubernetesEndpoint{endpoint}
}

func (s *Server) discoveryRegistryEndpoints() []model.DiscoveryRegistryEndpoint {
	return []model.DiscoveryRegistryEndpoint{
		{
			Name:     "registry",
			PushBase: s.registryPushBase,
			PullBase: s.registryPullBase,
			Mirror:   s.clusterJoinRegistryEndpoint,
		},
	}
}

func (s *Server) discoveryRuntimeEnv(apiURL string) map[string]string {
	env := map[string]string{
		"FUGUE_API_URL":                        apiURL,
		"FUGUE_API_PUBLIC_DOMAIN":              s.apiPublicDomain,
		"FUGUE_APP_BASE_DOMAIN":                s.appBaseDomain,
		"FUGUE_REGISTRY_PUSH_BASE":             s.registryPushBase,
		"FUGUE_REGISTRY_PULL_BASE":             s.registryPullBase,
		"FUGUE_CLUSTER_JOIN_SERVER":            s.clusterJoinServer,
		"FUGUE_CLUSTER_JOIN_SERVER_FALLBACKS":  strings.Join(s.clusterJoinServerFallbacks, ","),
		"FUGUE_CLUSTER_JOIN_REGISTRY_ENDPOINT": s.clusterJoinRegistryEndpoint,
	}
	if zone := strings.TrimSpace(s.customDomainBaseDomain); zone != "" {
		env["FUGUE_DNS_ZONE"] = zone
	}
	return env
}

func discoveryBundleGeneration(bundle model.DiscoveryBundle, nodePolicies []model.ClusterNodePolicyStatus, edgeRoutePolicies []model.EdgeRoutePolicy) string {
	payload := struct {
		model.DiscoveryBundle
		NodePolicies      []model.ClusterNodePolicyStatus `json:"node_policies"`
		EdgeRoutePolicies []model.EdgeRoutePolicy         `json:"edge_route_policies"`
	}{
		DiscoveryBundle:   bundle,
		NodePolicies:      nodePolicies,
		EdgeRoutePolicies: edgeRoutePolicies,
	}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return "discovery_" + hex.EncodeToString(sum[:])[:16]
}

func dedupeEdgeGroups(groups []model.EdgeGroup) []model.EdgeGroup {
	if len(groups) == 0 {
		return groups
	}
	seen := make(map[string]struct{}, len(groups))
	out := make([]model.EdgeGroup, 0, len(groups))
	for _, group := range groups {
		id := strings.TrimSpace(group.ID)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, group)
	}
	return out
}
