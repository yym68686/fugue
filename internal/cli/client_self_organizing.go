package cli

import (
	"net/url"
	"strconv"

	"fugue/internal/model"
)

type cliStorePromoteRequest struct {
	SourceKind        string `json:"source_kind,omitempty"`
	SourceFingerprint string `json:"source_fingerprint,omitempty"`
	TargetStore       string `json:"target_store,omitempty"`
	Generation        string `json:"generation,omitempty"`
	BackupRef         string `json:"backup_ref,omitempty"`
	RollbackRef       string `json:"rollback_ref,omitempty"`
	DryRun            bool   `json:"dry_run,omitempty"`
	Confirm           bool   `json:"confirm,omitempty"`
}

type storePromotionResponse struct {
	Promotion model.StorePromotion          `json:"promotion"`
	Status    model.ControlPlaneStoreStatus `json:"status"`
}

type robustnessIncidentEnvelope struct {
	Incident model.RobustnessIncident `json:"incident"`
	Status   model.RobustnessStatus   `json:"status"`
}

type platformArtifactListEnvelope struct {
	Artifacts []model.PlatformArtifact `json:"artifacts"`
}

type platformArtifactEnvelope struct {
	Artifact model.PlatformArtifact `json:"artifact"`
}

type platformArtifactValidationEnvelope struct {
	Artifact model.PlatformArtifact                   `json:"artifact"`
	Results  []model.PlatformArtifactValidationResult `json:"results"`
	Pass     bool                                     `json:"pass"`
	DryRun   bool                                     `json:"dry_run"`
}

type platformArtifactReleaseEnvelope struct {
	Artifact model.PlatformArtifact        `json:"artifact"`
	Release  model.PlatformArtifactRelease `json:"release"`
	Message  model.PlatformReleaseMessage  `json:"message"`
	LKG      *model.PlatformLKGSnapshot    `json:"lkg,omitempty"`
}

type platformArtifactLKGEnvelope struct {
	LKG *model.PlatformLKGSnapshot `json:"lkg,omitempty"`
}

type platformStateArtifactEnvelope struct {
	Artifact   *model.PlatformArtifact        `json:"artifact,omitempty"`
	Release    *model.PlatformArtifactRelease `json:"release,omitempty"`
	Messages   []model.PlatformReleaseMessage `json:"messages,omitempty"`
	LKG        *model.PlatformLKGSnapshot     `json:"lkg,omitempty"`
	Generation string                         `json:"generation,omitempty"`
	Waited     bool                           `json:"waited"`
}

func (c *Client) GetControlPlaneStoreStatus() (model.ControlPlaneStoreStatus, error) {
	return doOpenAPI[model.ControlPlaneStoreStatus](c, opGetControlPlaneStoreStatus, nil)
}

func (c *Client) PromoteControlPlaneStore(request cliStorePromoteRequest) (storePromotionResponse, error) {
	return doOpenAPI[storePromotionResponse](c, opPromoteControlPlaneStore, request)
}

func (c *Client) ExplainRoute(hostname string) (model.RouteExplainResponse, error) {
	return doOpenAPI[model.RouteExplainResponse](c, opExplainRoute, nil, hostname)
}

func (c *Client) ListRouteServingModes() ([]model.RouteServingMode, error) {
	return doOpenAPIQueryField[[]model.RouteServingMode](c, opListRouteServingModes, nil, nil, "routes")
}

func (c *Client) GetPlatformAutonomyStatus() (model.PlatformAutonomyStatus, error) {
	return doOpenAPI[model.PlatformAutonomyStatus](c, opGetPlatformAutonomyStatus, nil)
}

func (c *Client) RunPlatformFailureDrill(request model.PlatformFailureDrillRequest) (model.PlatformFailureDrillReport, error) {
	return doOpenAPI[model.PlatformFailureDrillReport](c, opRunPlatformFailureDrill, request)
}

func (c *Client) GetReleaseGuardStatus(subject string) (model.ReleaseGuardStatus, error) {
	return doOpenAPIQuery[model.ReleaseGuardStatus](c, opGetReleaseGuardStatus, queryValues("subject", subject), nil)
}

func (c *Client) ListGatePolicies() ([]model.GatePolicy, error) {
	return doOpenAPIQueryField[[]model.GatePolicy](c, opListGatePolicies, nil, nil, "policies")
}

func (c *Client) GetGatePolicy(gateID string) (model.GatePolicy, error) {
	return doOpenAPI[model.GatePolicy](c, opGetGatePolicy, nil, gateID)
}

func (c *Client) PromoteGatePolicy(gateID string, request model.GatePolicyPromoteRequest) (model.GatePolicyPromotionResponse, error) {
	return doOpenAPI[model.GatePolicyPromotionResponse](c, opPromoteGatePolicy, request, gateID)
}

func (c *Client) ListInvariantDefinitions() ([]model.InvariantDefinition, error) {
	return doOpenAPIQueryField[[]model.InvariantDefinition](c, opListInvariantDefinitions, nil, nil, "invariants")
}

func (c *Client) GetInvariantDefinition(invariantID string) (model.InvariantDefinition, error) {
	return doOpenAPI[model.InvariantDefinition](c, opGetInvariantDefinition, nil, invariantID)
}

func (c *Client) GetPlatformControlInventory() (model.PlatformControlInventory, error) {
	return doOpenAPI[model.PlatformControlInventory](c, opGetPlatformControlInventory, nil)
}

func (c *Client) ListAutomaticActionContracts() ([]model.AutomaticActionContract, error) {
	return doOpenAPIQueryField[[]model.AutomaticActionContract](c, opListAutomaticActionContracts, nil, nil, "contracts")
}

func (c *Client) GetAutomaticActionContract(contractID string) (model.AutomaticActionContract, error) {
	return doOpenAPI[model.AutomaticActionContract](c, opGetAutomaticActionContract, nil, contractID)
}

func (c *Client) EvaluateActionSafety(request model.ActionSafetyRequest) (model.ActionSafetyDecision, error) {
	return doOpenAPI[model.ActionSafetyDecision](c, opEvaluateActionSafety, request)
}

func (c *Client) ExplainTrafficSafety(hostname string, minHealthyEdges int) (model.ServiceTrafficSafetyState, error) {
	q := queryValues()
	setPositiveIntQuery(q, "min_healthy_edges", minHealthyEdges)
	return doOpenAPIQuery[model.ServiceTrafficSafetyState](c, opExplainTrafficSafety, q, nil, hostname)
}

func (c *Client) ExplainRequest(requestID, since string) (model.RequestExplainResponse, error) {
	return doOpenAPIQuery[model.RequestExplainResponse](c, opExplainRequest, queryValues("since", since), nil, requestID)
}

func (c *Client) PreflightKeyRotation(request model.KeyRotationPreflightRequest) (model.KeyRotationPreflight, error) {
	return doOpenAPI[model.KeyRotationPreflight](c, opPreflightKeyRotation, request)
}

func (c *Client) DNSFullZonePreflight(zone, dnssecStatus string, minHealthyNodes int) (model.DNSFullZonePreflightResponse, error) {
	q := queryValues("zone", zone, "dnssec_status", dnssecStatus)
	setPositiveIntQuery(q, "min_healthy_nodes", minHealthyNodes)
	return doOpenAPIQuery[model.DNSFullZonePreflightResponse](c, opDnsFullZonePreflight, q, nil)
}

func (c *Client) GetRobustnessStatus(subject string) (model.RobustnessStatus, error) {
	return doOpenAPIQuery[model.RobustnessStatus](c, opGetRobustnessStatus, queryValues("subject", subject), nil)
}

func (c *Client) CheckRobustnessSubject(subject string) (model.RobustnessStatus, error) {
	return doOpenAPI[model.RobustnessStatus](c, opCheckRobustnessSubject, nil, subject)
}

func (c *Client) ListRobustnessIncidents(subject string) ([]model.RobustnessIncident, error) {
	return doOpenAPIQueryField[[]model.RobustnessIncident](c, opListRobustnessIncidents, queryValues("subject", subject), nil, "incidents")
}

func (c *Client) GetRobustnessIncident(id, subject string) (model.RobustnessIncident, model.RobustnessStatus, error) {
	response, err := doOpenAPIQuery[robustnessIncidentEnvelope](c, opGetRobustnessIncident, queryValues("subject", subject), nil, id)
	if err != nil {
		return model.RobustnessIncident{}, model.RobustnessStatus{}, err
	}
	return response.Incident, response.Status, nil
}

func (c *Client) PlanRobustnessRepair(id, subject string) (model.RobustnessRepairPlan, error) {
	return doOpenAPIQuery[model.RobustnessRepairPlan](c, opPlanRobustnessRepair, queryValues("subject", subject), nil, id)
}

func (c *Client) RunRobustnessRepair(id, subject string, request model.RobustnessRepairRequest) (model.RobustnessRepairPlan, error) {
	return doOpenAPIQuery[model.RobustnessRepairPlan](c, opRunRobustnessRepair, queryValues("subject", subject), request, id)
}

func (c *Client) ListPlatformArtifacts(kind, scope, status string, limit int) ([]model.PlatformArtifact, error) {
	q := queryValues("kind", kind, "scope", scope, "status", status)
	setPositiveIntQuery(q, "limit", limit)
	return doOpenAPIQueryField[[]model.PlatformArtifact](c, opListPlatformArtifacts, q, nil, "artifacts")
}

func (c *Client) CreatePlatformArtifact(req model.PlatformArtifactCreateRequest) (model.PlatformArtifact, error) {
	return doOpenAPI[model.PlatformArtifact](c, opCreatePlatformArtifact, req)
}

func (c *Client) GetPlatformArtifact(id string) (model.PlatformArtifact, error) {
	return doOpenAPI[model.PlatformArtifact](c, opGetPlatformArtifact, nil, id)
}

func (c *Client) ValidatePlatformArtifact(id string, dryRun bool) (platformArtifactValidationEnvelope, error) {
	return doOpenAPI[platformArtifactValidationEnvelope](c, opValidatePlatformArtifact, model.PlatformArtifactValidateRequest{DryRun: dryRun}, id)
}

func (c *Client) ReleasePlatformArtifact(id string, req model.PlatformArtifactReleaseRequest) (platformArtifactReleaseEnvelope, error) {
	return doOpenAPI[platformArtifactReleaseEnvelope](c, opReleasePlatformArtifact, req, id)
}

func (c *Client) VerifyPlatformArtifactReleaseLKG(releaseID string, req platformArtifactVerifyLKGWireRequest) (platformArtifactReleaseEnvelope, error) {
	return doOpenAPI[platformArtifactReleaseEnvelope](c, opVerifyPlatformArtifactReleaseLKG, req, releaseID)
}

func (c *Client) RollbackPlatformArtifact(id string, req model.PlatformArtifactRollbackRequest) (platformArtifactReleaseEnvelope, error) {
	return doOpenAPI[platformArtifactReleaseEnvelope](c, opRollbackPlatformArtifact, req, id)
}

func (c *Client) ListPlatformArtifactConsumers(id string) ([]model.PlatformConsumerInstance, error) {
	return doOpenAPIQueryField[[]model.PlatformConsumerInstance](c, opListPlatformArtifactConsumers, nil, nil, "consumers", id)
}

func expectedConsumerSetFilterQuery(filter model.PlatformExpectedConsumerSetFilter) url.Values {
	q := queryValues(
		"release_set_id", filter.ReleaseSetID,
		"artifact_release_id", filter.ArtifactReleaseID,
		"artifact_kind", filter.ArtifactKind,
		"scope_key", filter.ScopeKey,
	)
	if filter.Limit > 0 {
		q.Set("limit", strconv.Itoa(filter.Limit))
	}
	return q
}

func (c *Client) ListPlatformExpectedConsumerSets(filter model.PlatformExpectedConsumerSetFilter) ([]model.PlatformExpectedConsumerSet, error) {
	return doOpenAPIQueryField[[]model.PlatformExpectedConsumerSet](c, opListPlatformExpectedConsumerSets, expectedConsumerSetFilterQuery(filter), nil, "expected_consumer_sets")
}

func (c *Client) ListPlatformConsumerConvergence(filter model.PlatformExpectedConsumerSetFilter) ([]model.PlatformConsumerConvergenceStatus, error) {
	return doOpenAPIQueryField[[]model.PlatformConsumerConvergenceStatus](c, opListPlatformConsumerConvergence, expectedConsumerSetFilterQuery(filter), nil, "convergence")
}

func (c *Client) GetPlatformArtifactLKG(id string) (*model.PlatformLKGSnapshot, error) {
	return doOpenAPI[*model.PlatformLKGSnapshot](c, opGetPlatformArtifactLKG, nil, id)
}

func (c *Client) GetPlatformStateArtifact(kind, scopeKey, channel string) (platformStateArtifactEnvelope, error) {
	return doOpenAPIQuery[platformStateArtifactEnvelope](c, opGetPlatformStateArtifact, queryValues("scope_key", scopeKey, "channel", channel), nil, kind)
}

func (c *Client) ListSubsystemFailureContracts() ([]model.SubsystemFailureContract, error) {
	return doOpenAPIQueryField[[]model.SubsystemFailureContract](c, opListSubsystemFailureContracts, nil, nil, "contracts")
}

func (c *Client) GetSubsystemFailureContract(subsystem string) (model.SubsystemFailureContract, error) {
	return doOpenAPI[model.SubsystemFailureContract](c, opGetSubsystemFailureContract, nil, subsystem)
}
