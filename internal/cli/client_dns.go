package cli

import "fugue/internal/model"

type dnsNodeListResponse struct {
	Nodes []model.DNSNode `json:"nodes"`
}

type dnsNodeResponse struct {
	Node model.DNSNode `json:"node"`
}

type dnsACMEChallengeListResponse struct {
	Challenges []model.DNSACMEChallenge `json:"challenges"`
}

type dnsACMEChallengeResponse struct {
	Challenge model.DNSACMEChallenge `json:"challenge"`
}

type deleteDNSACMEChallengeResponse struct {
	Deleted   bool                   `json:"deleted"`
	Challenge model.DNSACMEChallenge `json:"challenge"`
}

type upsertDNSACMEChallengeClientRequest struct {
	Zone             string `json:"zone,omitempty"`
	Name             string `json:"name"`
	Value            string `json:"value"`
	TTL              int    `json:"ttl,omitempty"`
	ExpiresInSeconds int    `json:"expires_in_seconds,omitempty"`
}

type dnsDelegationPreflightOptions struct {
	Zone            string
	ProbeName       string
	EdgeGroupID     string
	MinHealthyNodes int
}

type hostedDNSZonePreflightResponse struct {
	Zone      model.HostedZone                     `json:"zone"`
	Preflight model.DNSDelegationPreflightResponse `json:"preflight"`
}

type deleteHostedDNSZoneResponse struct {
	Deleted bool             `json:"deleted"`
	Zone    model.HostedZone `json:"zone"`
}

type deleteHostedDNSRecordResponse struct {
	Deleted bool            `json:"deleted"`
	Record  model.DNSRecord `json:"record"`
}

type createHostedDNSZoneClientRequest struct {
	ZoneName  string `json:"zone_name"`
	TenantID  string `json:"tenant_id,omitempty"`
	ProjectID string `json:"project_id,omitempty"`
}

type createHostedDNSRecordClientRequest struct {
	Name                  string   `json:"name"`
	Type                  string   `json:"type"`
	Values                []string `json:"values"`
	TTL                   int      `json:"ttl,omitempty"`
	Flatten               bool     `json:"flatten,omitempty"`
	FlattenMode           string   `json:"flatten_mode,omitempty"`
	FlattenTarget         string   `json:"flatten_target,omitempty"`
	FlattenIPv4Policy     string   `json:"flatten_ipv4_policy,omitempty"`
	FlattenIPv6Policy     string   `json:"flatten_ipv6_policy,omitempty"`
	FlattenTTLPolicy      string   `json:"flatten_ttl_policy,omitempty"`
	FlattenFallbackPolicy string   `json:"flatten_fallback_policy,omitempty"`
	Overwrite             bool     `json:"overwrite,omitempty"`
}

type patchHostedDNSRecordClientRequest struct {
	Values                []string `json:"values,omitempty"`
	TTL                   int      `json:"ttl,omitempty"`
	Flatten               *bool    `json:"flatten,omitempty"`
	FlattenMode           string   `json:"flatten_mode,omitempty"`
	FlattenTarget         string   `json:"flatten_target,omitempty"`
	FlattenIPv4Policy     string   `json:"flatten_ipv4_policy,omitempty"`
	FlattenIPv6Policy     string   `json:"flatten_ipv6_policy,omitempty"`
	FlattenTTLPolicy      string   `json:"flatten_ttl_policy,omitempty"`
	FlattenFallbackPolicy string   `json:"flatten_fallback_policy,omitempty"`
	Status                string   `json:"status,omitempty"`
	Overwrite             bool     `json:"overwrite,omitempty"`
}

func (c *Client) ListDNSNodes(edgeGroupID string) (dnsNodeListResponse, error) {
	return doOpenAPIEnvelopeQuery[dnsNodeListResponse](c, opListDNSNodes, queryValues("edge_group_id", edgeGroupID), nil)
}

func (c *Client) GetDNSNode(dnsNodeID string) (dnsNodeResponse, error) {
	return doOpenAPIEnvelope[dnsNodeResponse](c, opGetDNSNode, nil, dnsNodeID)
}

func (c *Client) ListDNSACMEChallenges(zone string, includeExpired bool) (dnsACMEChallengeListResponse, error) {
	q := queryValues("zone", zone)
	setBoolTrueQuery(q, "include_expired", includeExpired)
	return doOpenAPIEnvelopeQuery[dnsACMEChallengeListResponse](c, opListDNSACMEChallenges, q, nil)
}

func (c *Client) UpsertDNSACMEChallenge(req upsertDNSACMEChallengeClientRequest) (dnsACMEChallengeResponse, error) {
	return doOpenAPIEnvelope[dnsACMEChallengeResponse](c, opUpsertDNSACMEChallenge, req)
}

func (c *Client) DeleteDNSACMEChallenge(challengeID string) (deleteDNSACMEChallengeResponse, error) {
	return doOpenAPI[deleteDNSACMEChallengeResponse](c, opDeleteDNSACMEChallenge, nil, challengeID)
}

func (c *Client) DNSDelegationPreflight(opts dnsDelegationPreflightOptions) (model.DNSDelegationPreflightResponse, error) {
	q := queryValues("zone", opts.Zone, "probe_name", opts.ProbeName, "edge_group_id", opts.EdgeGroupID)
	setPositiveIntQuery(q, "min_healthy_nodes", opts.MinHealthyNodes)
	return doOpenAPIQuery[model.DNSDelegationPreflightResponse](c, opDnsDelegationPreflight, q, nil)
}

func (c *Client) ListHostedDNSZones() ([]model.HostedZone, error) {
	return doOpenAPI[[]model.HostedZone](c, opListHostedDNSZones, nil)
}

func (c *Client) CreateHostedDNSZone(req createHostedDNSZoneClientRequest) (model.HostedZone, error) {
	return doOpenAPI[model.HostedZone](c, opCreateHostedDNSZone, req)
}

func (c *Client) GetHostedDNSZone(zone string) (model.HostedZone, error) {
	return doOpenAPI[model.HostedZone](c, opGetHostedDNSZone, nil, zone)
}

func (c *Client) DeleteHostedDNSZone(zone string) (deleteHostedDNSZoneResponse, error) {
	return doOpenAPI[deleteHostedDNSZoneResponse](c, opDeleteHostedDNSZone, nil, zone)
}

func (c *Client) HostedDNSZonePreflight(zone string, minHealthyNodes int) (hostedDNSZonePreflightResponse, error) {
	q := queryValues()
	setPositiveIntQuery(q, "min_healthy_nodes", minHealthyNodes)
	return doOpenAPIQuery[hostedDNSZonePreflightResponse](c, opHostedDNSZonePreflight, q, nil, zone)
}

func (c *Client) ListHostedDNSRecords(zone string) ([]model.DNSRecord, error) {
	return doOpenAPI[[]model.DNSRecord](c, opListHostedDNSRecords, nil, zone)
}

func (c *Client) CreateHostedDNSRecord(zone string, req createHostedDNSRecordClientRequest) (model.DNSRecord, error) {
	return doOpenAPI[model.DNSRecord](c, opCreateHostedDNSRecord, req, zone)
}

func (c *Client) PatchHostedDNSRecord(zone, recordID string, req patchHostedDNSRecordClientRequest) (model.DNSRecord, error) {
	return doOpenAPI[model.DNSRecord](c, opPatchHostedDNSRecord, req, zone, recordID)
}

func (c *Client) DeleteHostedDNSRecord(zone, recordID string) (deleteHostedDNSRecordResponse, error) {
	return doOpenAPI[deleteHostedDNSRecordResponse](c, opDeleteHostedDNSRecord, nil, zone, recordID)
}
