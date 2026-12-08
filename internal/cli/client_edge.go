package cli

import (
	"net/url"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
)

type edgeRoutePolicyDeleteResponse struct {
	Policy  model.EdgeRoutePolicy `json:"policy"`
	Deleted bool                  `json:"deleted"`
}

type platformDomainBindingDeleteResponse struct {
	Binding model.PlatformDomainBinding `json:"binding"`
	Deleted bool                        `json:"deleted"`
}

type edgeNodeListResponse struct {
	Nodes  []model.EdgeNode  `json:"nodes"`
	Groups []model.EdgeGroup `json:"groups"`
}

type edgeNodeResponse struct {
	Node  model.EdgeNode  `json:"node"`
	Group model.EdgeGroup `json:"group"`
}

type createEdgeNodeTokenRequest struct {
	EdgeGroupID    string `json:"edge_group_id"`
	WorkloadMode   string `json:"workload_mode,omitempty"`
	CanaryState    string `json:"canary_state,omitempty"`
	CanaryWeight   int    `json:"canary_weight,omitempty"`
	Region         string `json:"region,omitempty"`
	Country        string `json:"country,omitempty"`
	PublicHostname string `json:"public_hostname,omitempty"`
	PublicIPv4     string `json:"public_ipv4,omitempty"`
	PublicIPv6     string `json:"public_ipv6,omitempty"`
	MeshIP         string `json:"mesh_ip,omitempty"`
	Draining       bool   `json:"draining,omitempty"`
}

type createEdgeNodeTokenResponse struct {
	Node  model.EdgeNode `json:"node"`
	Token string         `json:"token"`
}

type edgeNodeDesiredState struct {
	Observation       *model.EdgeNodeInventoryObservation `json:"observation,omitempty"`
	Enrollment        *model.EdgeNodeEnrollment           `json:"enrollment,omitempty"`
	EdgeID            string                              `json:"edge_id"`
	EdgeGroupID       string                              `json:"edge_group_id"`
	WorkloadMode      string                              `json:"workload_mode"`
	CanaryState       string                              `json:"canary_state"`
	CanaryWeight      int                                 `json:"canary_weight"`
	PublicProbeStatus string                              `json:"public_probe_status"`
	DNSEligible       bool                                `json:"dns_eligible"`
	Draining          bool                                `json:"draining"`
	RouteReady        bool                                `json:"route_ready"`
	TLSReady          bool                                `json:"tls_ready"`
	TokenPrefix       string                              `json:"token_prefix,omitempty"`
	LastHeartbeatAt   *time.Time                          `json:"last_heartbeat_at,omitempty"`
}

type edgeNodeDesiredStateResponse struct {
	DesiredState edgeNodeDesiredState `json:"desired_state"`
}

type edgeNodeControlResponse struct {
	Node         model.EdgeNode       `json:"node"`
	Group        model.EdgeGroup      `json:"group"`
	DesiredState edgeNodeDesiredState `json:"desired_state"`
}

type platformReleaseEvidenceResponse struct {
	Schema          string           `json:"schema"`
	Status          string           `json:"status"`
	Reason          string           `json:"reason"`
	ReleaseEpoch    string           `json:"release_epoch"`
	BundleVersion   string           `json:"bundle_version"`
	ActivationPhase string           `json:"activation_phase"`
	EvidenceDigest  string           `json:"evidence_digest"`
	Groups          []map[string]any `json:"groups"`
	Metrics         map[string]any   `json:"metrics"`
}

type setEdgeNodeCanaryRequest struct {
	State  string `json:"state,omitempty"`
	Weight int    `json:"weight,omitempty"`
}

type putEdgeRoutePolicyRequest struct {
	EdgeGroupID                 string     `json:"edge_group_id,omitempty"`
	ExcludedEdgeIDs             []string   `json:"excluded_edge_ids,omitempty"`
	ExcludedEdgeGroupIDs        []string   `json:"excluded_edge_group_ids,omitempty"`
	ExclusionReason             string     `json:"exclusion_reason,omitempty"`
	ExclusionExpiresAt          *time.Time `json:"exclusion_expires_at,omitempty"`
	MinHealthyEdgeNodes         int        `json:"min_healthy_edge_nodes,omitempty"`
	RoutePolicy                 string     `json:"route_policy"`
	ExpectedExclusionGeneration uint64     `json:"expected_exclusion_generation,omitempty"`
	ExpectedExclusionFence      string     `json:"expected_exclusion_fence,omitempty"`
}

type edgeRoutePolicyUpdate struct {
	EdgeGroupID                 string
	ExcludedEdgeIDs             []string
	ExcludedEdgeGroupIDs        []string
	ExclusionReason             string
	ExclusionExpiresAt          *time.Time
	MinHealthyEdgeNodes         int
	RoutePolicy                 string
	ExpectedExclusionGeneration uint64
	ExpectedExclusionFence      string
}

type putPlatformDomainBindingRequest struct {
	AppID       string `json:"app_id"`
	RoutePolicy string `json:"route_policy,omitempty"`
	EdgeGroupID string `json:"edge_group_id,omitempty"`
}

func (c *Client) ListEdgeRoutePolicies() ([]model.EdgeRoutePolicy, error) {
	return doOpenAPI[[]model.EdgeRoutePolicy](c, opListEdgeRoutePolicies, nil)
}

func (c *Client) GetEdgeRoutePolicy(hostname string) (model.EdgeRoutePolicy, error) {
	return doOpenAPI[model.EdgeRoutePolicy](c, opGetEdgeRoutePolicy, nil, hostname)
}

func (c *Client) PutEdgeRoutePolicy(hostname, edgeGroupID, routePolicy string) (model.EdgeRoutePolicy, error) {
	return c.PutEdgeRoutePolicyUpdate(hostname, edgeRoutePolicyUpdate{
		EdgeGroupID: strings.TrimSpace(edgeGroupID),
		RoutePolicy: strings.TrimSpace(routePolicy),
	})
}

func (c *Client) PutEdgeRoutePolicyUpdate(hostname string, update edgeRoutePolicyUpdate) (model.EdgeRoutePolicy, error) {
	request := putEdgeRoutePolicyRequest{
		EdgeGroupID:                 strings.TrimSpace(update.EdgeGroupID),
		ExcludedEdgeIDs:             append([]string(nil), update.ExcludedEdgeIDs...),
		ExcludedEdgeGroupIDs:        append([]string(nil), update.ExcludedEdgeGroupIDs...),
		ExclusionReason:             strings.TrimSpace(update.ExclusionReason),
		ExclusionExpiresAt:          update.ExclusionExpiresAt,
		MinHealthyEdgeNodes:         update.MinHealthyEdgeNodes,
		RoutePolicy:                 strings.TrimSpace(update.RoutePolicy),
		ExpectedExclusionGeneration: update.ExpectedExclusionGeneration,
		ExpectedExclusionFence:      strings.TrimSpace(update.ExpectedExclusionFence),
	}
	return doOpenAPI[model.EdgeRoutePolicy](c, opPutEdgeRoutePolicy, request, hostname)
}

func (c *Client) DeleteEdgeRoutePolicy(hostname string) (edgeRoutePolicyDeleteResponse, error) {
	var values url.Values
	if policy, err := c.GetEdgeRoutePolicy(hostname); err == nil && model.EdgeRoutePolicyHasExclusions(policy) {
		values = url.Values{
			"expected_exclusion_generation": {strconv.FormatUint(policy.ExclusionGeneration, 10)},
			"expected_exclusion_fence":      {policy.ExclusionFence},
		}
	}
	return doOpenAPIQuery[edgeRoutePolicyDeleteResponse](c, opDeleteEdgeRoutePolicy, values, nil, hostname)
}

func (c *Client) ListPlatformDomainBindings(zone string) ([]model.PlatformDomainBinding, error) {
	return doOpenAPIQuery[[]model.PlatformDomainBinding](c, opListPlatformDomainBindings, queryValues("zone", zone), nil)
}

func (c *Client) GetPlatformDomainBinding(hostname string) (model.PlatformDomainBinding, error) {
	return doOpenAPI[model.PlatformDomainBinding](c, opGetPlatformDomainBinding, nil, hostname)
}

func (c *Client) PutPlatformDomainBinding(hostname string, request putPlatformDomainBindingRequest) (model.PlatformDomainBinding, error) {
	return doOpenAPI[model.PlatformDomainBinding](c, opPutPlatformDomainBinding, request, hostname)
}

func (c *Client) DeletePlatformDomainBinding(hostname string) (platformDomainBindingDeleteResponse, error) {
	return doOpenAPI[platformDomainBindingDeleteResponse](c, opDeletePlatformDomainBinding, nil, hostname)
}

func (c *Client) ListEdgeNodes(edgeGroupID string) (edgeNodeListResponse, error) {
	return doOpenAPIQuery[edgeNodeListResponse](c, opListEdgeNodes, queryValues("edge_group_id", edgeGroupID), nil)
}

func (c *Client) GetEdgeNode(edgeID string) (edgeNodeResponse, error) {
	return doOpenAPI[edgeNodeResponse](c, opGetEdgeNode, nil, edgeID)
}

func (c *Client) GetEdgeNodeQuality(edgeID, since string) (model.EdgeNodeQualityResponse, error) {
	return doOpenAPIQuery[model.EdgeNodeQualityResponse](c, opGetEdgeNodeQuality, queryValues("since", since), nil, edgeID)
}

func (c *Client) CreateEdgeNodeToken(edgeID string, request createEdgeNodeTokenRequest) (createEdgeNodeTokenResponse, error) {
	return doOpenAPI[createEdgeNodeTokenResponse](c, opCreateEdgeNodeToken, request, edgeID)
}

func (c *Client) GetAdminEdgeNodeDesiredState(edgeID string) (edgeNodeDesiredStateResponse, error) {
	return doOpenAPIEnvelope[edgeNodeDesiredStateResponse](c, opAdminGetEdgeNodeDesiredState, nil, edgeID)
}

func (c *Client) ProbeEdgeNode(edgeID string) (edgeNodeControlResponse, error) {
	return doOpenAPI[edgeNodeControlResponse](c, opAdminProbeEdgeNode, nil, edgeID)
}

func (c *Client) SetEdgeNodeCanary(edgeID string, request setEdgeNodeCanaryRequest) (edgeNodeControlResponse, error) {
	return doOpenAPI[edgeNodeControlResponse](c, opAdminSetEdgeNodeCanary, request, edgeID)
}

func (c *Client) DrainEdgeNode(edgeID string) (edgeNodeControlResponse, error) {
	return doOpenAPI[edgeNodeControlResponse](c, opAdminDrainEdgeNode, nil, edgeID)
}

func (c *Client) UndrainEdgeNode(edgeID string) (edgeNodeControlResponse, error) {
	return doOpenAPI[edgeNodeControlResponse](c, opAdminUndrainEdgeNode, nil, edgeID)
}

func (c *Client) GetPlatformReleaseEvidence(releaseEpoch, window string) (platformReleaseEvidenceResponse, error) {
	query := queryValues("window", window)
	query.Set("release_epoch", strings.TrimSpace(releaseEpoch))
	return doOpenAPIQuery[platformReleaseEvidenceResponse](c, opAdminGetPlatformReleaseEvidence, query, nil)
}
