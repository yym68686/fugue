package platformconfig

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"sort"
	"strings"
	"time"

	"fugue/internal/edgetopology"
	"fugue/internal/model"
)

const (
	SchemaVersion   = "fugue.platform.config/v1"
	CompilerVersion = "platform-config-compiler/v36"
	GlobalScopeKey  = "global"
)

// PlatformIntent is the versioned description of what Fugue should serve.
// It intentionally contains no runtime health, ACK, or observed state.
type PlatformIntent struct {
	DNSRouteSources          []DNSRouteSourceAuthorization   `json:"dns_route_sources,omitempty"`
	RouteAuthorityTransition *RouteAuthorityTransition       `json:"route_authority_transition,omitempty"`
	CellRoutePublications    []CellRoutePublicationReference `json:"cell_route_publications,omitempty"`
	PublicationRole          string                          `json:"publication_role,omitempty"`
	AuthorityCellID          string                          `json:"authority_cell_id,omitempty"`
	ApplicationDomains       *ApplicationDomainsIntent       `json:"application_domains,omitempty"`
	EdgeTopology             *edgetopology.Intent            `json:"edge_topology,omitempty"`
	DNSConsumers             []DNSConsumerIntent             `json:"dns_consumers,omitempty"`
	ACMEChallenges           []ACMEChallengeIntent           `json:"acme_challenges,omitempty"`
	SchemaVersion            string                          `json:"schema_version"`
	Generation               string                          `json:"generation"`
	Scope                    string                          `json:"scope"`
	Routes                   []RouteIntent                   `json:"routes,omitempty"`
	DNS                      []DNSIntent                     `json:"dns,omitempty"`
	TLS                      []TLSIntent                     `json:"tls,omitempty"`
	CachePolicies            []model.CachePolicy             `json:"cache_policies,omitempty"`
	CreatedAt                time.Time                       `json:"created_at,omitempty"`
}

type RouteIntent struct {
	Hostname             string                        `json:"hostname"`
	Kind                 string                        `json:"kind,omitempty"`
	UpstreamKind         string                        `json:"upstream_kind,omitempty"`
	UpstreamScope        string                        `json:"upstream_scope,omitempty"`
	UpstreamURL          string                        `json:"upstream_url"`
	TLSPolicy            string                        `json:"tls_policy,omitempty"`
	RoutePolicy          string                        `json:"route_policy,omitempty"`
	EdgeGroupMode        string                        `json:"edge_group_mode,omitempty"`
	Enabled              bool                          `json:"enabled"`
	EdgeGroupID          string                        `json:"edge_group_id,omitempty"`
	TTL                  int                           `json:"ttl,omitempty"`
	Status               string                        `json:"status,omitempty"`
	StatusReason         string                        `json:"status_reason,omitempty"`
	PathPrefix           string                        `json:"path_prefix,omitempty"`
	ServicePort          int                           `json:"service_port,omitempty"`
	Streaming            *bool                         `json:"streaming,omitempty"`
	Upstreams            []UpstreamIntent              `json:"upstreams,omitempty"`
	CachePolicyID        string                        `json:"cache_policy_id,omitempty"`
	CacheNamespace       string                        `json:"cache_namespace,omitempty"`
	DeploymentGeneration string                        `json:"deployment_generation,omitempty"`
	RequestBodyPolicies  []model.EdgeRequestBodyPolicy `json:"request_body_policies,omitempty"`
	AppID                string                        `json:"app_id,omitempty"`
	TenantID             string                        `json:"tenant_id,omitempty"`
	RuntimeID            string                        `json:"runtime_id,omitempty"`
	OriginRef            string                        `json:"origin_ref,omitempty"`
}

type DNSIntent struct {
	Route               *DNSRouteIntent       `json:"route,omitempty"`
	Application         *DNSApplicationIntent `json:"application,omitempty"`
	ValueExpirations    map[string]time.Time  `json:"value_expirations,omitempty"`
	Flatten             *DNSFlattenIntent     `json:"flatten,omitempty"`
	Hostname            string                `json:"hostname"`
	Type                string                `json:"type"`
	Values              []string              `json:"values"`
	TTL                 int                   `json:"ttl"`
	RecordKind          string                `json:"record_kind,omitempty"`
	Status              string                `json:"status,omitempty"`
	StatusReason        string                `json:"status_reason,omitempty"`
	AppID               string                `json:"app_id,omitempty"`
	TenantID            string                `json:"tenant_id,omitempty"`
	EdgeGroupID         string                `json:"edge_group_id,omitempty"`
	FallbackEdgeGroupID string                `json:"fallback_edge_group_id,omitempty"`
}

// DNSApplicationIntent preserves desired policies for a symbolic app binding.
// Selected addresses and readiness must be captured separately as runtime facts.
type DNSApplicationIntent struct {
	IPv4Policy     string `json:"ipv4_policy"`
	IPv6Policy     string `json:"ipv6_policy"`
	TTLPolicy      string `json:"ttl_policy"`
	FallbackPolicy string `json:"fallback_policy"`
}

// DNSRouteIntent declares the routes required by an address RRset, including
// aliases whose DNS owner differs from the HTTP/TLS hostnames they represent.
type DNSRouteIntent struct {
	DNSApplicationIntent
	Hostnames   []string          `json:"hostnames"`
	Bindings    []DNSRouteBinding `json:"bindings,omitempty"`
	ManagedHost bool              `json:"managed_host,omitempty"`
}

// DNSRouteBinding is an explicit hostname/path/app dependency for a route
// target shared by applications in one tenant. It does not duplicate route
// configuration; the compiler checks it against PlatformIntent routes.
type DNSRouteBinding struct {
	Hostname   string `json:"hostname"`
	PathPrefix string `json:"path_prefix"`
	AppID      string `json:"app_id"`
}

type DNSFlattenIntent struct {
	Zone           string `json:"zone,omitempty"`
	Mode           string `json:"mode"`
	Target         string `json:"target"`
	IPv4Policy     string `json:"ipv4_policy"`
	IPv6Policy     string `json:"ipv6_policy"`
	TTLPolicy      string `json:"ttl_policy"`
	FallbackPolicy string `json:"fallback_policy"`
}

type TLSIntent struct {
	Hostname  string `json:"hostname"`
	Policy    string `json:"policy"`
	DomainRef string `json:"domain_ref,omitempty"`
	AppID     string `json:"app_id,omitempty"`
	TenantID  string `json:"tenant_id,omitempty"`
}

// PolicySnapshot contains changeable release constraints. It is deliberately
// typed and bounded; it is not an arbitrary executable policy language.
type PolicySnapshot struct {
	RuntimeInputMode         string                    `json:"runtime_input_mode,omitempty"`
	StaticEdgeRoutes         []StaticEdgeDNSRoute      `json:"static_edge_routes,omitempty"`
	PublicationRole          string                    `json:"publication_role,omitempty"`
	AuthorityCellID          string                    `json:"authority_cell_id,omitempty"`
	ConsumerTopologyDigest   string                    `json:"consumer_topology_digest,omitempty"`
	DNSPlacementMode         string                    `json:"dns_placement_mode,omitempty"`
	DNSQueryPolicy           *DNSQueryPolicy           `json:"dns_query_policy,omitempty"`
	DNSAuthorities           []DNSAuthorityPolicy      `json:"dns_authorities,omitempty"`
	TrafficRolloutCohorts    []TrafficRolloutCohort    `json:"traffic_rollout_cohorts,omitempty"`
	TLSReadiness             *ReadinessProbePolicy     `json:"tls_readiness,omitempty"`
	DNSClientPolicies        []DNSClientPolicy         `json:"dns_client_policies,omitempty"`
	DNSAnswerRules           []DNSAnswerRule           `json:"dns_answer_rules,omitempty"`
	DNSReadiness             *DNSReadinessPolicy       `json:"dns_readiness,omitempty"`
	DNSRouteStateConstraints []DNSRouteStateConstraint `json:"dns_route_state_constraints,omitempty"`
	SchemaVersion            string                    `json:"schema_version"`
	Generation               string                    `json:"generation"`
	Scope                    string                    `json:"scope"`
	RequireTLSReady          bool                      `json:"require_tls_ready"`
	RequireRouteReady        bool                      `json:"require_route_ready"`
	MinimumHealthyEdges      int                       `json:"minimum_healthy_edges"`
	MaxStaleSeconds          int                       `json:"max_stale_seconds"`
	CanaryWeights            []int                     `json:"canary_weights,omitempty"`
	DependencyOrder          []string                  `json:"dependency_order,omitempty"`
	ConstraintGraph          ConstraintGraph           `json:"constraint_graph,omitempty"`
	RouteConstraints         []RoutePolicyConstraint   `json:"route_constraints,omitempty"`
	EdgeSelectionConstraints []EdgeSelectionConstraint `json:"edge_selection_constraints,omitempty"`
	TrafficConstraints       []TrafficPolicyConstraint `json:"traffic_constraints,omitempty"`
	CreatedAt                time.Time                 `json:"created_at,omitempty"`
}

type ConstraintGraph struct {
	Nodes []string         `json:"nodes,omitempty"`
	Edges []ConstraintEdge `json:"edges,omitempty"`
}

type ConstraintEdge struct {
	From     string `json:"from"`
	To       string `json:"to"`
	Relation string `json:"relation"`
}

type Lineage struct {
	IntentGeneration    string `json:"intent_generation"`
	PolicyGeneration    string `json:"policy_generation"`
	IntentDigest        string `json:"intent_digest"`
	PolicyDigest        string `json:"policy_digest"`
	InputSnapshotDigest string `json:"input_snapshot_digest,omitempty"`
	RuntimeInputDigest  string `json:"runtime_input_digest,omitempty"`
	CompilerVersion     string `json:"compiler_version"`
}

type ReleaseSet struct {
	PublicationRole       string                   `json:"publication_role,omitempty"`
	ConsumerTopology      *TrafficConsumerTopology `json:"consumer_topology,omitempty"`
	TrafficRolloutCohorts []TrafficRolloutCohort   `json:"traffic_rollout_cohorts,omitempty"`
	SchemaVersion         string                   `json:"schema_version"`
	Generation            string                   `json:"generation"`
	Scope                 string                   `json:"scope"`
	ArtifactIDs           []string                 `json:"artifact_ids"`
	ArtifactKinds         []string                 `json:"artifact_kinds"`
	Dependencies          []ArtifactDependency     `json:"dependencies"`
	Lineage               Lineage                  `json:"lineage"`
}

type ArtifactDependency struct {
	From     string `json:"from"`
	To       string `json:"to"`
	Relation string `json:"relation"`
}

type CompileRequest struct {
	// Explicit platform persistence policy. Existing generations and replay
	// contracts are unchanged unless the writer selects the new version.
	OmitOriginalInput          bool
	PreviousTrafficPublication *PreviousTrafficPublicationInput
	CellRoutePublications      []CellRoutePublicationInput
	Intent                     PlatformIntent
	Policy                     PolicySnapshot
	RuntimeSnapshot            RuntimeSnapshot
	// InputSnapshot is retained as a wire compatibility fallback. New callers
	// should use RuntimeSnapshot so generation binding is explicit.
	InputSnapshot map[string]any
	CreatedAt     time.Time
}

// RuntimeSnapshot is the immutable runtime fact view used by one compiler
// invocation. It is input data, never serving configuration.
type RuntimeSnapshot struct {
	IsolateTrafficAvailability bool                       `json:"isolate_traffic_availability,omitempty"`
	RetainedTrafficPartitions  []RetainedTrafficPartition `json:"retained_traffic_partitions,omitempty"`
	HostedAddressReservations  []HostedAddressReservation `json:"hosted_address_reservations,omitempty"`
	DNSSelections              []DNSSelectionObservation  `json:"dns_selections,omitempty"`
	DNSEdgeEndpoints           []DNSEdgeEndpoint          `json:"dns_edge_endpoints,omitempty"`
	DNSConsumers               []DNSConsumerObservation   `json:"dns_consumers,omitempty"`
	TLSDomains                 []TLSDomainObservation     `json:"tls_domains,omitempty"`
	DNSPlacements              []DNSPlacementObservation  `json:"dns_placements,omitempty"`
	DNSFlatten                 []DNSFlattenObservation    `json:"dns_flatten,omitempty"`
	IntentGeneration           string                     `json:"intent_generation"`
	PolicyGeneration           string                     `json:"policy_generation"`
	Facts                      map[string]any             `json:"facts,omitempty"`
	CapturedAt                 *time.Time                 `json:"captured_at,omitempty"`
	Origins                    []OriginObservation        `json:"origins,omitempty"`
	Releases                   []ReleaseObservation       `json:"releases,omitempty"`
}

// ReleaseObservation is a fixed runtime fact used to resolve a desired
// traffic policy. Release identity and weights stay in PolicySnapshot;
// readiness and concrete upstream addresses stay here.
type ReleaseObservation struct {
	OriginBinding        *model.EdgeOriginServiceBinding `json:"origin_binding,omitempty"`
	ObservedAt           time.Time                       `json:"observed_at"`
	TenantID             string                          `json:"tenant_id"`
	StatusReason         string                          `json:"status_reason,omitempty"`
	ID                   string                          `json:"id"`
	AppID                string                          `json:"app_id"`
	Status               string                          `json:"status"`
	UpstreamURL          string                          `json:"upstream_url"`
	RuntimeID            string                          `json:"runtime_id,omitempty"`
	DeploymentGeneration string                          `json:"deployment_generation,omitempty"`
}

type CompileResult struct {
	InputSnapshot   RuntimeSnapshot
	RuntimeInput    *RuntimeSnapshot
	QualityInput    *RuntimeSnapshot
	IntentArtifact  model.PlatformArtifact
	PolicyArtifact  model.PlatformArtifact
	RouteArtifact   model.PlatformArtifact
	DNSArtifact     model.PlatformArtifact
	TLSArtifact     model.PlatformArtifact
	ReleaseSet      ReleaseSet
	ReleaseArtifact model.PlatformArtifact
	Lineage         Lineage
}

func BuildReleaseSetArtifact(set ReleaseSet, artifactIDs []string, now time.Time) model.PlatformArtifact {
	set.ArtifactIDs = append([]string(nil), artifactIDs...)
	if now.IsZero() {
		now = time.Now().UTC()
	}
	metadata := lineageMetadata(set.Lineage)
	if set.ConsumerTopology != nil {
		metadata["consumer_topology_digest"], _ = Digest(set.ConsumerTopology)
	}
	return buildArtifact(model.PlatformArtifactKindReleaseSet, set.Scope, set.Generation, set, metadata, now)
}

func Compile(req CompileRequest) (CompileResult, error) {
	return compileWithHostedAddressSource(req, nil)
}

// CompileWithHostedAddressSource has no public request field for authority.
// Publication admission must independently revalidate the current source
// before promoting its result. Existing input generations use Compile.
func CompileWithHostedAddressSource(req CompileRequest, source HostedAddressSource) (CompileResult, error) {
	return compileWithHostedAddressSource(req, &source)
}

func compileWithHostedAddressSource(req CompileRequest, hostedSource *HostedAddressSource) (CompileResult, error) {
	intent := normalizeIntent(req.Intent)
	policy := normalizePolicy(req.Policy)
	if err := validateIntent(intent); err != nil {
		return CompileResult{}, err
	}
	if err := validatePolicy(policy); err != nil {
		return CompileResult{}, err
	}
	if intent.PublicationRole != policy.PublicationRole {
		return CompileResult{}, fmt.Errorf("intent and policy publication roles differ")
	}
	consumerTopology, err := CompileTrafficConsumerTopology(intent, policy)
	if err != nil {
		return CompileResult{}, err
	}
	intentDigest, err := Digest(intent)
	if err != nil {
		return CompileResult{}, fmt.Errorf("digest platform intent: %w", err)
	}
	policyDigest, err := Digest(policy)
	if err != nil {
		return CompileResult{}, fmt.Errorf("digest policy snapshot: %w", err)
	}
	runtimeSnapshot := req.RuntimeSnapshot
	if len(runtimeSnapshot.HostedAddressReservations) != 0 && hostedSource == nil {
		return CompileResult{}, fmt.Errorf("hosted address reservation requires independently validated publication admission")
	}
	if hostedSource != nil && (intent.Scope != GlobalScopeKey || intent.PublicationRole != "" || policy.DNSPlacementMode != DNSPlacementConsumerReadiness) {
		return CompileResult{}, fmt.Errorf("hosted address source requires global dynamic DNS")
	}
	if err := ValidateTrafficPartitionInputs(intent, policy, runtimeSnapshot); err != nil {
		return CompileResult{}, err
	}
	if req.PreviousTrafficPublication != nil && intent.RouteAuthorityTransition == nil {
		return CompileResult{}, fmt.Errorf("previous publication requires explicit DNS transition")
	}
	if err := validateCellDNSInputs(intent, req.CellRoutePublications, runtimeSnapshot); err != nil {
		return CompileResult{}, err
	}
	if intent.PublicationRole == PublicationRoleCellRoutes && (len(runtimeSnapshot.DNSSelections) != 0 || len(runtimeSnapshot.DNSEdgeEndpoints) != 0 || len(runtimeSnapshot.DNSConsumers) != 0 || len(runtimeSnapshot.DNSPlacements) != 0 || len(runtimeSnapshot.DNSFlatten) != 0) {
		return CompileResult{}, fmt.Errorf("cell route publication cannot contain DNS runtime facts")
	}
	if runtimeSnapshot.IntentGeneration == "" && runtimeSnapshot.PolicyGeneration == "" && runtimeSnapshot.Facts == nil && runtimeSnapshot.CapturedAt == nil && len(runtimeSnapshot.Origins) == 0 && len(runtimeSnapshot.Releases) == 0 && len(runtimeSnapshot.DNSFlatten) == 0 && len(runtimeSnapshot.DNSPlacements) == 0 && len(runtimeSnapshot.TLSDomains) == 0 && len(runtimeSnapshot.DNSConsumers) == 0 && len(runtimeSnapshot.DNSEdgeEndpoints) == 0 && len(runtimeSnapshot.DNSSelections) == 0 && req.InputSnapshot != nil {
		runtimeSnapshot = RuntimeSnapshot{IntentGeneration: intent.Generation, PolicyGeneration: policy.Generation, Facts: req.InputSnapshot}
	}
	if runtimeSnapshot.IntentGeneration == "" {
		runtimeSnapshot.IntentGeneration = intent.Generation
	}
	if runtimeSnapshot.PolicyGeneration == "" {
		runtimeSnapshot.PolicyGeneration = policy.Generation
	}
	if runtimeSnapshot.IntentGeneration != intent.Generation || runtimeSnapshot.PolicyGeneration != policy.Generation {
		return CompileResult{}, fmt.Errorf("runtime snapshot generations must match intent and policy")
	}
	publications := append([]CellRoutePublicationInput(nil), req.CellRoutePublications...)
	sort.Slice(publications, func(i, j int) bool {
		return publications[i].Reference.AuthorityCellID < publications[j].Reference.AuthorityCellID
	})
	runtimeSnapshot.Origins = append([]OriginObservation(nil), runtimeSnapshot.Origins...)
	runtimeSnapshot.Releases = append([]ReleaseObservation(nil), runtimeSnapshot.Releases...)
	sort.Slice(runtimeSnapshot.Origins, func(i, j int) bool { return runtimeSnapshot.Origins[i].Ref < runtimeSnapshot.Origins[j].Ref })
	sort.Slice(runtimeSnapshot.Releases, func(i, j int) bool { return runtimeSnapshot.Releases[i].ID < runtimeSnapshot.Releases[j].ID })
	runtimeSnapshot.DNSFlatten = normalizeDNSFlattenObservations(runtimeSnapshot.DNSFlatten)
	runtimeSnapshot.DNSPlacements = normalizeDNSPlacementObservations(runtimeSnapshot.DNSPlacements)
	runtimeSnapshot.DNSConsumers = normalizeDNSConsumerObservations(runtimeSnapshot.DNSConsumers)
	runtimeSnapshot.DNSEdgeEndpoints = normalizeDNSEdgeEndpoints(runtimeSnapshot.DNSEdgeEndpoints)
	runtimeSnapshot.DNSSelections = normalizeDNSSelections(runtimeSnapshot.DNSSelections)
	runtimeSnapshot.TLSDomains = append([]TLSDomainObservation(nil), runtimeSnapshot.TLSDomains...)
	sort.Slice(runtimeSnapshot.TLSDomains, func(i, j int) bool { return runtimeSnapshot.TLSDomains[i].Ref < runtimeSnapshot.TLSDomains[j].Ref })
	if policy.TLSReadiness != nil && len(intent.TLS) > policy.TLSReadiness.MaxProbes {
		return CompileResult{}, fmt.Errorf("TLS readiness exceeds the policy probe limit")
	}
	tlsAllowlist, err := CompileTLSDomains(intent, runtimeSnapshot)
	if err != nil {
		return CompileResult{}, err
	}
	compiledRoutes, err := ResolveRouteOrigins(intent.Routes, runtimeSnapshot, policy)
	if err != nil {
		return CompileResult{}, err
	}
	compiledRoutes, err = ApplyRoutePolicyConstraints(compiledRoutes, policy, runtimeSnapshot.CapturedAt)
	if err != nil {
		return CompileResult{}, err
	}
	compiledRoutes, err = ApplyTrafficPolicyConstraints(compiledRoutes, policy, runtimeSnapshot)
	if err != nil {
		return CompileResult{}, err
	}
	var readiness *DNSReadinessPlan
	var compiledDNS []DNSIntent
	if intent.PublicationRole == PublicationRoleCellDNS {
		readiness, err = compileCellDNSReadiness(intent, publications, runtimeSnapshot, policy, req.PreviousTrafficPublication)
		if err != nil {
			return CompileResult{}, err
		}
		compiledDNS, err = planDNSPlacementsFromRequirements(intent, readiness)
	} else {
		compiledDNS, err = ResolveDNSPlacements(intent, compiledRoutes, runtimeSnapshot, policy)
	}
	if err != nil {
		return CompileResult{}, err
	}
	compiledDNS, err = ResolveDNSFlatten(compiledDNS, runtimeSnapshot, policy)
	if err != nil {
		return CompileResult{}, err
	}
	compiledDNS, err = CompileACMEChallenges(compiledDNS, intent.ACMEChallenges, runtimeSnapshot.CapturedAt)
	if err != nil {
		return CompileResult{}, err
	}
	if err := ValidateDNSClientPolicyOwnership(policy.DNSClientPolicies, intent.DNSConsumers); err != nil {
		return CompileResult{}, err
	}
	if err := ValidateDNSAuthorityOwnership(policy.DNSAuthorities, intent.DNSConsumers); err != nil {
		return CompileResult{}, err
	}
	dnsViews, err := CompileDNSConsumerViews(intent.DNSConsumers, runtimeSnapshot, compiledDNS)
	if err != nil {
		return CompileResult{}, err
	}
	if intent.PublicationRole != PublicationRoleCellDNS {
		readiness, err = CompileDNSReadiness(intent, compiledRoutes, runtimeSnapshot, policy)
	}
	if err != nil {
		return CompileResult{}, err
	}
	queryViews, err := CompileDNSQueryViews(compiledDNS, dnsViews, readiness, runtimeSnapshot, policy)
	if err != nil {
		return CompileResult{}, err
	}
	if intent.PublicationRole == PublicationRoleCellDNS && req.PreviousTrafficPublication != nil {
		compiledDNS, err = inheritHostedCellRecords(intent, req.PreviousTrafficPublication, compiledDNS, readiness, queryViews, policy)
		if err != nil {
			return CompileResult{}, err
		}
	}
	if err := ValidateDNSQueryViews(queryViews, compiledDNS, dnsViews, readiness, policy); err != nil {
		return CompileResult{}, err
	}
	if hostedSource != nil {
		records, reservations, e := ReserveHostedAddressProjection(DNSArtifactPayload{Records: compiledDNS, ConsumerViews: dnsViews, ReadinessPlan: readiness, QueryViews: queryViews, Policy: policy}, *hostedSource)
		if e != nil {
			return CompileResult{}, e
		}
		if len(runtimeSnapshot.HostedAddressReservations) != 0 && !reflect.DeepEqual(runtimeSnapshot.HostedAddressReservations, reservations) {
			return CompileResult{}, fmt.Errorf("hosted address compiler input differs from its verified source")
		}
		compiledDNS, runtimeSnapshot.HostedAddressReservations = records, reservations
	}
	snapshotDigest := ""
	if runtimeSnapshot.Facts != nil || runtimeSnapshot.IntentGeneration != "" || runtimeSnapshot.PolicyGeneration != "" {
		snapshotDigest, err = RuntimeSnapshotDigest(runtimeSnapshot)
		if err != nil {
			return CompileResult{}, fmt.Errorf("digest compiler input snapshot: %w", err)
		}
	}
	lineage := Lineage{
		IntentGeneration:    intent.Generation,
		PolicyGeneration:    policy.Generation,
		IntentDigest:        intentDigest,
		PolicyDigest:        policyDigest,
		InputSnapshotDigest: snapshotDigest,
		CompilerVersion:     CompilerVersion,
	}
	var runtimeInput, qualityInput *RuntimeSnapshot
	if policy.RuntimeInputMode == RuntimeInputConfigurationV1 || req.OmitOriginalInput {
		compact := ConfigurationRuntimeInput(runtimeSnapshot)
		lineage.RuntimeInputDigest, err = RuntimeSnapshotDigest(compact)
		if err != nil {
			return CompileResult{}, fmt.Errorf("digest configuration runtime input: %w", err)
		}
		lineage.CompilerVersion = ConfigurationInputCompilerVersion
		runtimeInput = &compact
		if req.OmitOriginalInput {
			lineage.CompilerVersion = CompactOnlyInputCompilerVersion
			quality := QualityEvidenceInput(runtimeSnapshot)
			qualityInput = &quality
		}
	}
	if intent.Scope != policy.Scope {
		return CompileResult{}, fmt.Errorf("intent and policy scopes must match")
	}
	configurationDigest, err := Digest(lineage)
	if err != nil {
		return CompileResult{}, fmt.Errorf("digest configuration lineage: %w", err)
	}
	configurationGeneration := strings.TrimPrefix(configurationDigest, "sha256:")
	now := req.CreatedAt.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}

	routePayload := map[string]any{
		"schema_version": SchemaVersion,
		"generation":     intent.Generation,
		"routes":         compiledRoutes,
		"policy":         policy,
		"lineage":        lineage,
	}
	if len(intent.CachePolicies) > 0 {
		routePayload["cache_policies"] = intent.CachePolicies
	}
	if len(tlsAllowlist) > 0 {
		routePayload["tls_allowlist"] = tlsAllowlist
	}
	if err := addManagedHostDNSBindings(routePayload, intent, tlsAllowlist); err != nil {
		return CompileResult{}, err
	}
	if len(policy.EdgeSelectionConstraints) > 0 && intent.PublicationRole != PublicationRoleCellDNS {
		projected, err := ProjectRouteArtifact(model.PlatformArtifact{Generation: intent.Generation, Content: routePayload})
		if err != nil {
			return CompileResult{}, err
		}
		grants, err := CompileEdgeSelectionGrants(intent, policy, compiledRoutes, projected)
		if err != nil {
			return CompileResult{}, err
		}
		routePayload["edge_selection_grants"] = grants
	}
	dnsPayload := map[string]any{
		"schema_version": SchemaVersion,
		"generation":     intent.Generation,
		"records":        compiledDNS,
		"policy":         policy,
		"lineage":        lineage,
	}
	if intent.PublicationRole == PublicationRoleCellDNS {
		dnsPayload["cell_route_publications"] = publications
		if req.PreviousTrafficPublication != nil {
			dnsPayload["previous_traffic_publication"] = req.PreviousTrafficPublication
		}
		dnsPayload["cell_dns_source"] = CellDNSPlanSource{Intent: intent, Endpoints: runtimeSnapshot.DNSEdgeEndpoints, CapturedAt: runtimeSnapshot.CapturedAt}
	}
	if len(queryViews) > 0 {
		dnsPayload["query_views"] = queryViews
	}
	if readiness != nil {
		dnsPayload["readiness_plan"] = readiness
	}
	if len(dnsViews) > 0 {
		dnsPayload["consumer_views"] = dnsViews
	}
	tlsPayload := map[string]any{
		"schema_version": SchemaVersion,
		"generation":     intent.Generation,
		"certificates":   intent.TLS,
		"policy":         policy,
		"lineage":        lineage,
	}
	if len(runtimeSnapshot.TLSDomains) > 0 {
		tlsPayload["domain_states"] = runtimeSnapshot.TLSDomains
		tlsPayload["tls_allowlist"] = tlsAllowlist
	}
	metadata := lineageMetadata(lineage)
	if consumerTopology != nil {
		metadata["consumer_topology_digest"], _ = Digest(consumerTopology)
	}
	releaseSetGeneration := "release-" + configurationGeneration
	metadata["release_set_generation"] = releaseSetGeneration
	intentArtifact := buildArtifact(model.PlatformArtifactKindPlatformIntent, intent.Scope, intent.Generation, intent, map[string]string{"intent_digest": intentDigest}, now)
	policyArtifact := buildArtifact(model.PlatformArtifactKindPolicySnapshot, policy.Scope, policy.Generation, policy, map[string]string{"policy_digest": policyDigest}, now)
	routeArtifact := buildArtifact(model.PlatformArtifactKindEdgeRouteBundle, intent.Scope, "route-"+configurationGeneration, routePayload, maps.Clone(metadata), now)
	if len(runtimeSnapshot.RetainedTrafficPartitions) > 0 {
		// Metadata is covered by the artifact signature. Keep the established
		// route/policy payload readable by existing strict consumer decoders.
		parts, err := json.Marshal(runtimeSnapshot.RetainedTrafficPartitions)
		if err != nil {
			return CompileResult{}, err
		}
		routeArtifact.Metadata[RetainedTrafficPartitionsMetadata] = string(parts)
	}
	dnsMetadata := metadata
	if len(runtimeSnapshot.HostedAddressReservations) > 0 {
		dnsMetadata = maps.Clone(metadata)
		digest, e := Digest(runtimeSnapshot.HostedAddressReservations)
		if e != nil {
			return CompileResult{}, e
		}
		dnsMetadata[HostedAddressReservationsDigestMetadata] = digest
		source, e := json.Marshal(runtimeSnapshot.HostedAddressReservations[0].Source)
		if e != nil {
			return CompileResult{}, e
		}
		dnsMetadata[HostedAddressSourceMetadata] = string(source)
	}
	dnsArtifact := buildArtifact(model.PlatformArtifactKindDNSAnswerBundle, intent.Scope, "dns-"+configurationGeneration, dnsPayload, dnsMetadata, now)
	tlsArtifact := buildArtifact(model.PlatformArtifactKindCaddyRouteConfig, intent.Scope, "tls-"+configurationGeneration, tlsPayload, metadata, now)

	releaseSet := ReleaseSet{
		PublicationRole:       intent.PublicationRole,
		ConsumerTopology:      consumerTopology,
		TrafficRolloutCohorts: NormalizeTrafficRolloutCohorts(policy.TrafficRolloutCohorts),
		SchemaVersion:         SchemaVersion,
		Generation:            releaseSetGeneration,
		Scope:                 firstNonEmpty(intent.Scope, GlobalScopeKey),
		ArtifactKinds: []string{
			model.PlatformArtifactKindEdgeRouteBundle,
			model.PlatformArtifactKindDNSAnswerBundle,
			model.PlatformArtifactKindCaddyRouteConfig,
		},
		Dependencies: []ArtifactDependency{
			{From: model.PlatformArtifactKindDNSAnswerBundle, To: model.PlatformArtifactKindEdgeRouteBundle, Relation: "requires"},
			{From: model.PlatformArtifactKindCaddyRouteConfig, To: model.PlatformArtifactKindEdgeRouteBundle, Relation: "requires"},
		},
		Lineage: lineage,
	}
	releaseSet.ArtifactIDs = []string{routeArtifact.ID, dnsArtifact.ID, tlsArtifact.ID}
	if intent.PublicationRole == PublicationRoleCellRoutes {
		dnsArtifact = model.PlatformArtifact{}
		releaseSet.ArtifactIDs = []string{routeArtifact.ID, tlsArtifact.ID}
		releaseSet.ArtifactKinds = PublicationArtifactKinds(intent.PublicationRole)
		releaseSet.Dependencies = []ArtifactDependency{{From: model.PlatformArtifactKindCaddyRouteConfig, To: model.PlatformArtifactKindEdgeRouteBundle, Relation: "requires"}}
	}
	if intent.PublicationRole == PublicationRoleCellDNS {
		routeArtifact, tlsArtifact = model.PlatformArtifact{}, model.PlatformArtifact{}
		releaseSet.ArtifactIDs = []string{dnsArtifact.ID}
		releaseSet.ArtifactKinds = PublicationArtifactKinds(intent.PublicationRole)
		releaseSet.Dependencies = []ArtifactDependency{}
	}

	releaseArtifact := buildArtifact(model.PlatformArtifactKindReleaseSet, intent.Scope, releaseSet.Generation, releaseSet, metadata, now)
	if len(runtimeSnapshot.HostedAddressReservations) > 0 {
		releaseArtifact.Metadata = maps.Clone(releaseArtifact.Metadata)
		for _, k := range []string{HostedAddressReservationsDigestMetadata, HostedAddressSourceMetadata} {
			releaseArtifact.Metadata[k] = dnsMetadata[k]
		}
	}
	if qualityInput != nil {
		qualityDigest, err := RuntimeSnapshotDigest(*qualityInput)
		if err != nil {
			return CompileResult{}, err
		}
		for _, artifact := range []*model.PlatformArtifact{&routeArtifact, &dnsArtifact, &tlsArtifact, &releaseArtifact} {
			if artifact.ArtifactKind != "" {
				artifact.Metadata[QualityEvidenceDigestMetadata] = qualityDigest
			}
		}
	}
	return CompileResult{
		InputSnapshot:   runtimeSnapshot,
		RuntimeInput:    runtimeInput,
		QualityInput:    qualityInput,
		IntentArtifact:  intentArtifact,
		PolicyArtifact:  policyArtifact,
		RouteArtifact:   routeArtifact,
		DNSArtifact:     dnsArtifact,
		TLSArtifact:     tlsArtifact,
		ReleaseSet:      releaseSet,
		ReleaseArtifact: releaseArtifact,
		Lineage:         lineage,
	}, nil
}

func normalizeIntent(in PlatformIntent) PlatformIntent {
	out := in
	out.DNSRouteSources = append([]DNSRouteSourceAuthorization(nil), in.DNSRouteSources...)
	sort.Slice(out.DNSRouteSources, func(i, j int) bool {
		a, b := out.DNSRouteSources[i], out.DNSRouteSources[j]
		return a.ScopeKey+"\x00"+a.PolicyArtifactID < b.ScopeKey+"\x00"+b.PolicyArtifactID
	})
	out.CellRoutePublications = append([]CellRoutePublicationReference(nil), in.CellRoutePublications...)
	sort.Slice(out.CellRoutePublications, func(i, j int) bool {
		return out.CellRoutePublications[i].AuthorityCellID < out.CellRoutePublications[j].AuthorityCellID
	})
	out.ApplicationDomains = CloneApplicationDomains(in.ApplicationDomains)
	if in.EdgeTopology != nil {
		clone := in.EdgeTopology.Clone()
		out.EdgeTopology = &clone
	}
	out.DNSConsumers = normalizeDNSConsumers(in.DNSConsumers)
	out.SchemaVersion = firstNonEmpty(strings.TrimSpace(in.SchemaVersion), SchemaVersion)
	out.Scope = firstNonEmpty(strings.TrimSpace(in.Scope), GlobalScopeKey)
	out.Routes = append([]RouteIntent(nil), in.Routes...)
	out.ACMEChallenges = append([]ACMEChallengeIntent(nil), in.ACMEChallenges...)
	sort.Slice(out.ACMEChallenges, func(i, j int) bool { return out.ACMEChallenges[i].ID < out.ACMEChallenges[j].ID })
	out.DNS = append([]DNSIntent(nil), in.DNS...)
	out.TLS = append([]TLSIntent(nil), in.TLS...)
	out.CachePolicies = CloneCachePolicies(in.CachePolicies)
	sort.Slice(out.CachePolicies, func(i, j int) bool { return out.CachePolicies[i].ID < out.CachePolicies[j].ID })
	for i := range out.Routes {
		if out.Routes[i].Streaming != nil {
			value := *out.Routes[i].Streaming
			out.Routes[i].Streaming = &value
		}
		out.Routes[i].Upstreams = append([]UpstreamIntent(nil), out.Routes[i].Upstreams...)
		out.Routes[i].RequestBodyPolicies = model.CloneEdgeRequestBodyPolicies(out.Routes[i].RequestBodyPolicies)
	}
	sort.Slice(out.Routes, func(i, j int) bool {
		if out.Routes[i].Hostname != out.Routes[j].Hostname {
			return out.Routes[i].Hostname < out.Routes[j].Hostname
		}
		return model.NormalizeAppRoutePathPrefix(out.Routes[i].PathPrefix) < model.NormalizeAppRoutePathPrefix(out.Routes[j].PathPrefix)
	})
	sort.Slice(out.TLS, func(i, j int) bool { return out.TLS[i].Hostname < out.TLS[j].Hostname })
	for i := range out.DNS {
		if out.DNS[i].Route != nil {
			value := *out.DNS[i].Route
			value.Hostnames = append([]string(nil), value.Hostnames...)
			for j := range value.Hostnames {
				value.Hostnames[j] = normalizedImportHostname(value.Hostnames[j])
			}
			sort.Strings(value.Hostnames)
			value.Bindings = append([]DNSRouteBinding(nil), value.Bindings...)
			for j := range value.Bindings {
				value.Bindings[j].Hostname = normalizedImportHostname(value.Bindings[j].Hostname)
				value.Bindings[j].PathPrefix = model.NormalizeAppRoutePathPrefix(value.Bindings[j].PathPrefix)
			}
			sort.Slice(value.Bindings, func(a, b int) bool {
				x, y := value.Bindings[a], value.Bindings[b]
				return x.Hostname+"\x00"+x.PathPrefix+"\x00"+x.AppID < y.Hostname+"\x00"+y.PathPrefix+"\x00"+y.AppID
			})
			out.DNS[i].Route = &value
		}
		if out.DNS[i].Application != nil {
			value := *out.DNS[i].Application
			out.DNS[i].Application = &value
		}
		if out.DNS[i].ValueExpirations != nil {
			out.DNS[i].ValueExpirations = cloneDNSExpirations(out.DNS[i].ValueExpirations)
		}
		if out.DNS[i].Flatten != nil {
			value := *out.DNS[i].Flatten
			out.DNS[i].Flatten = &value
		}
		out.DNS[i].Hostname = normalizedImportHostname(out.DNS[i].Hostname)
		out.DNS[i].Type = strings.ToUpper(strings.TrimSpace(out.DNS[i].Type))
		out.DNS[i].Values = normalizeDNSValues(out.DNS[i].Type, out.DNS[i].Values)
		if out.DNS[i].Type == "FUGUE_ROUTE" && out.DNS[i].Values == nil {
			out.DNS[i].Values = []string{}
		}
	}
	sort.Slice(out.DNS, func(i, j int) bool {
		return out.DNS[i].Hostname+"\x00"+out.DNS[i].Type < out.DNS[j].Hostname+"\x00"+out.DNS[j].Type
	})
	return out
}

func normalizePolicy(in PolicySnapshot) PolicySnapshot {
	out := in
	out.StaticEdgeRoutes = append([]StaticEdgeDNSRoute(nil), in.StaticEdgeRoutes...)
	for i := range out.StaticEdgeRoutes {
		out.StaticEdgeRoutes[i].Routing = *model.CloneAppStaticEdgeRouting(&in.StaticEdgeRoutes[i].Routing)
	}
	sort.Slice(out.StaticEdgeRoutes, func(i, j int) bool { return out.StaticEdgeRoutes[i].Hostname < out.StaticEdgeRoutes[j].Hostname })
	if in.DNSQueryPolicy != nil {
		p := *in.DNSQueryPolicy
		if p.DynamicQuality != nil {
			dynamic := *p.DynamicQuality
			dynamic.FleetDefaultHosts = append([]string(nil), dynamic.FleetDefaultHosts...)
			sort.Strings(dynamic.FleetDefaultHosts)
			p.DynamicQuality = &dynamic
		}
		p.OrderedProjection = CloneDNSOrderedProjection(in.DNSQueryPolicy.OrderedProjection)
		p.AvailabilityRoutes = append([]DNSAvailabilityRoute(nil), p.AvailabilityRoutes...)
		for i := range p.AvailabilityRoutes {
			p.AvailabilityRoutes[i].Policy = *model.CloneDNSAvailabilityPolicy(&p.AvailabilityRoutes[i].Policy)
		}
		sort.Slice(p.AvailabilityRoutes, func(i, j int) bool { return p.AvailabilityRoutes[i].Hostname < p.AvailabilityRoutes[j].Hostname })
		p.PhysicalRoutes = append([]PhysicalQualityRoute(nil), p.PhysicalRoutes...)
		for index := range p.PhysicalRoutes {
			if exploration := p.PhysicalRoutes[index].BusinessExploration; exploration != nil {
				cloned := model.CloneBusinessEdgeExplorationPolicy(*exploration)
				p.PhysicalRoutes[index].BusinessExploration = &cloned
			}
		}
		sort.Slice(p.PhysicalRoutes, func(left, right int) bool { return p.PhysicalRoutes[left].Hostname < p.PhysicalRoutes[right].Hostname })
		out.DNSQueryPolicy = &p
	}
	out.DNSAuthorities = normalizeDNSAuthorities(in.DNSAuthorities)
	out.TrafficRolloutCohorts = NormalizeTrafficRolloutCohorts(in.TrafficRolloutCohorts)
	out.DNSAnswerRules = normalizeDNSAnswerRules(in.DNSAnswerRules)
	out.DNSClientPolicies = normalizeDNSClientPolicies(in.DNSClientPolicies)

	if in.TLSReadiness != nil {
		p := *in.TLSReadiness
		out.TLSReadiness = &p
	}
	if in.DNSReadiness != nil {
		p := *in.DNSReadiness
		out.DNSReadiness = &p
	}

	out.DNSRouteStateConstraints = append([]DNSRouteStateConstraint(nil), in.DNSRouteStateConstraints...)
	sort.Slice(out.DNSRouteStateConstraints, func(i, j int) bool {
		return out.DNSRouteStateConstraints[i].RecordKind < out.DNSRouteStateConstraints[j].RecordKind
	})
	out.SchemaVersion = firstNonEmpty(strings.TrimSpace(in.SchemaVersion), SchemaVersion)
	out.Scope = firstNonEmpty(strings.TrimSpace(in.Scope), GlobalScopeKey)
	if out.MinimumHealthyEdges <= 0 {
		out.MinimumHealthyEdges = 1
	}
	if out.MaxStaleSeconds <= 0 {
		out.MaxStaleSeconds = 86400
	}
	out.CanaryWeights = append([]int(nil), in.CanaryWeights...)
	out.DependencyOrder = append([]string(nil), in.DependencyOrder...)
	out.ConstraintGraph = normalizeConstraintGraph(in.ConstraintGraph)
	out.RouteConstraints = append([]RoutePolicyConstraint(nil), in.RouteConstraints...)
	for i := range out.RouteConstraints {
		out.RouteConstraints[i].ExcludedEdgeIDs = uniqueSorted(in.RouteConstraints[i].ExcludedEdgeIDs)
		out.RouteConstraints[i].ExcludedEdgeGroupIDs = uniqueSorted(in.RouteConstraints[i].ExcludedEdgeGroupIDs)
		if in.RouteConstraints[i].ExclusionExpiresAt != nil {
			value := *in.RouteConstraints[i].ExclusionExpiresAt
			out.RouteConstraints[i].ExclusionExpiresAt = &value
		}
	}
	out.EdgeSelectionConstraints = append([]EdgeSelectionConstraint(nil), in.EdgeSelectionConstraints...)
	for i := range out.EdgeSelectionConstraints {
		out.EdgeSelectionConstraints[i].AllowedPoolIDs = append([]string(nil), in.EdgeSelectionConstraints[i].AllowedPoolIDs...)
		out.EdgeSelectionConstraints[i].RequiredCapabilities = append([]string(nil), in.EdgeSelectionConstraints[i].RequiredCapabilities...)
		out.EdgeSelectionConstraints[i].AllowedCountries = append([]string(nil), in.EdgeSelectionConstraints[i].AllowedCountries...)
		out.EdgeSelectionConstraints[i].MinDistinctDomains = cloneEdgeDomainMinimums(in.EdgeSelectionConstraints[i].MinDistinctDomains)
	}
	out.TrafficConstraints = append([]TrafficPolicyConstraint(nil), in.TrafficConstraints...)
	sort.Slice(out.RouteConstraints, func(i, j int) bool { return out.RouteConstraints[i].Hostname < out.RouteConstraints[j].Hostname })
	sort.Slice(out.EdgeSelectionConstraints, func(i, j int) bool {
		return out.EdgeSelectionConstraints[i].Hostname < out.EdgeSelectionConstraints[j].Hostname
	})
	sort.Slice(out.TrafficConstraints, func(i, j int) bool { return out.TrafficConstraints[i].AppID < out.TrafficConstraints[j].AppID })
	return out
}

func validateIntent(in PlatformIntent) error {
	if _, err := TrafficConsumerTopologyFromIntent(in); err != nil {
		return err
	}
	if in.EdgeTopology != nil {
		if err := in.EdgeTopology.Validate(); err != nil {
			return fmt.Errorf("edge topology: %w", err)
		}
	}
	if err := ValidateApplicationDomains(in.ApplicationDomains); err != nil {
		return err
	}
	if err := ValidateDNSConsumers(in.DNSConsumers); err != nil {
		return err
	}
	if in.SchemaVersion != SchemaVersion || strings.TrimSpace(in.Generation) == "" {
		return fmt.Errorf("platform intent requires schema_version %q and generation", SchemaVersion)
	}
	for _, route := range in.Routes {
		for _, upstream := range route.Upstreams {
			if upstream.OriginBinding != nil {
				return fmt.Errorf("route intent cannot supply an origin service binding")
			}
		}
	}
	if err := ValidateRouteIntents(in.Routes, in.CachePolicies); err != nil {
		return err
	}
	if err := validateDNSConfiguration(in.DNS); err != nil {
		return err
	}
	if err := validateDNSApplicationOwners(in.DNS, in.Routes); err != nil && in.PublicationRole != PublicationRoleCellDNS {
		return err
	}
	if err := ValidateACMEChallenges(in.ACMEChallenges); err != nil {
		return err
	}
	if err := ValidateTLSIntents(in.TLS, in.Routes); err != nil {
		return err
	}
	return nil
}

// ValidateRouteIntents checks compiled route content without pretending it is
// a complete publication intent. Scope and membership are verified separately
// against the signed parent, child policy and consumer assignment.
func ValidateRouteIntents(routes []RouteIntent, cachePolicies []model.CachePolicy) error {
	seen := map[string]struct{}{}
	for _, route := range routes {
		if strings.TrimSpace(route.Hostname) == "" || strings.TrimSpace(route.UpstreamURL) == "" {
			return fmt.Errorf("route intent requires hostname and upstream_url")
		}
		path := model.NormalizeAppRoutePathPrefix(route.PathPrefix)
		if route.PathPrefix != "" && route.PathPrefix != path {
			return fmt.Errorf("route intent requires a canonical path_prefix")
		}
		if route.ServicePort < 0 || route.ServicePort > 65535 {
			return fmt.Errorf("route intent service_port is outside 0..65535")
		}
		if route.OriginRef != "" && (route.OriginRef != strings.TrimSpace(route.OriginRef) || strings.TrimSpace(route.RuntimeID) == "") {
			return fmt.Errorf("route origin_ref requires a canonical reference and explicit runtime_id")
		}
		key := strings.Trim(strings.ToLower(strings.TrimSpace(route.Hostname)), ".") + "\x00" + path
		if _, ok := seen[key]; ok {
			return fmt.Errorf("duplicate route hostname/path %q %q", route.Hostname, path)
		}
		seen[key] = struct{}{}
		if err := ValidateUpstreamIntents(route.Upstreams); err != nil {
			return err
		}
	}
	return ValidateRouteBehavior(routes, cachePolicies)
}

// ValidatePlatformIntent validates a normalized, strongly typed platform
// intent for callers outside the compiler (for example artifact gates).
func ValidatePlatformIntent(in PlatformIntent) error {
	return validateIntent(normalizeIntent(in))
}

// NormalizePlatformIntent returns the canonical representation used for
// artifact digests and compiler replay.
func NormalizePlatformIntent(in PlatformIntent) PlatformIntent { return normalizeIntent(in) }

// PlatformIntentGeneration returns the deterministic generation for a
// canonical intent. Runtime observations are excluded from this digest.
func PlatformIntentGeneration(in PlatformIntent) (string, error) {
	canonical := NormalizePlatformIntent(in)
	canonical.Generation = ""
	canonical.CreatedAt = time.Time{}
	digest, err := Digest(canonical)
	if err != nil {
		return "", err
	}
	return "intent_" + strings.TrimPrefix(digest, "sha256:"), nil
}

// PolicySnapshotGeneration returns a stable identifier for policy content.
// Version metadata and creation time are excluded so runtime observation
// refreshes cannot create a new policy generation.
func PolicySnapshotGeneration(in PolicySnapshot) (string, error) {
	canonical := NormalizePolicySnapshot(in)
	canonical.Generation = ""
	canonical.CreatedAt = time.Time{}
	digest, err := Digest(canonical)
	if err != nil {
		return "", err
	}
	return "policy_" + strings.TrimPrefix(digest, "sha256:"), nil
}

func validatePolicy(in PolicySnapshot) error {
	if in.RuntimeInputMode != "" && in.RuntimeInputMode != RuntimeInputConfigurationV1 {
		return fmt.Errorf("unsupported runtime_input_mode")
	}
	if err := validateStaticEdgeDNSRoutes(in); err != nil {
		return err
	}
	if err := validateConsumerTopologyPolicy(in); err != nil {
		return err
	}
	if err := ValidateDNSPlacementMode(in); err != nil {
		return err
	}
	if err := ValidateDNSQueryPolicy(in.DNSQueryPolicy); err != nil {
		return err
	}
	if err := ValidateDNSAuthorities(in.DNSAuthorities); err != nil {
		return err
	}
	if err := ValidateTrafficRolloutCohorts(in.TrafficRolloutCohorts); err != nil {
		return err
	}
	if err := ValidateReadinessProbePolicy(in.TLSReadiness); err != nil {
		return fmt.Errorf("TLS %w", err)
	}
	if err := ValidateDNSClientPolicies(in.DNSClientPolicies); err != nil {
		return err
	}
	if err := ValidateDNSAnswerRules(in.DNSAnswerRules); err != nil {
		return err
	}
	if err := ValidateDNSReadinessPolicy(in.DNSReadiness); err != nil {
		return err
	}

	if err := validateDNSRouteStateConstraints(in.DNSRouteStateConstraints); err != nil {
		return err
	}
	if in.SchemaVersion != SchemaVersion || strings.TrimSpace(in.Generation) == "" {
		return fmt.Errorf("policy snapshot requires schema_version %q and generation", SchemaVersion)
	}
	if in.MinimumHealthyEdges < 1 || in.MaxStaleSeconds < 1 {
		return fmt.Errorf("policy snapshot bounds are invalid")
	}
	for _, weight := range in.CanaryWeights {
		if weight < 0 || weight > 100 {
			return fmt.Errorf("canary weight %d is outside 0..100", weight)
		}
	}
	if err := validateDependencyOrder(in.DependencyOrder); err != nil {
		return err
	}
	if err := validateConstraintGraph(in.ConstraintGraph); err != nil {
		return err
	}
	if err := validateEdgeSelectionConstraints(in.EdgeSelectionConstraints); err != nil {
		return err
	}
	return validatePolicyRules(in)
}

// ValidatePolicySnapshot validates a normalized, strongly typed policy
// snapshot for callers outside the compiler (for example artifact gates).
func ValidatePolicySnapshot(in PolicySnapshot) error {
	return validatePolicy(normalizePolicy(in))
}

// NormalizePolicySnapshot returns the canonical representation used for
// artifact digests and compiler replay.
func NormalizePolicySnapshot(in PolicySnapshot) PolicySnapshot { return normalizePolicy(in) }

func normalizeConstraintGraph(graph ConstraintGraph) ConstraintGraph {
	out := ConstraintGraph{Nodes: append([]string(nil), graph.Nodes...), Edges: append([]ConstraintEdge(nil), graph.Edges...)}
	for i := range out.Nodes {
		out.Nodes[i] = strings.TrimSpace(out.Nodes[i])
	}
	for i := range out.Edges {
		out.Edges[i].From = strings.TrimSpace(out.Edges[i].From)
		out.Edges[i].To = strings.TrimSpace(out.Edges[i].To)
		out.Edges[i].Relation = strings.TrimSpace(strings.ToLower(out.Edges[i].Relation))
	}
	sort.Strings(out.Nodes)
	sort.Slice(out.Edges, func(i, j int) bool {
		if out.Edges[i].From != out.Edges[j].From {
			return out.Edges[i].From < out.Edges[j].From
		}
		if out.Edges[i].To != out.Edges[j].To {
			return out.Edges[i].To < out.Edges[j].To
		}
		return out.Edges[i].Relation < out.Edges[j].Relation
	})
	return out
}

func validateConstraintGraph(graph ConstraintGraph) error {
	allowed := map[string]bool{"requires": true, "blocks": true, "before": true, "produces": true, "rollback_to": true}
	nodes := make(map[string]struct{}, len(graph.Nodes))
	for _, node := range graph.Nodes {
		if node == "" {
			return fmt.Errorf("constraint graph contains an empty node")
		}
		if _, exists := nodes[node]; exists {
			return fmt.Errorf("constraint graph contains duplicate node %q", node)
		}
		nodes[node] = struct{}{}
	}
	seenEdges := map[string]struct{}{}
	adjacency := make(map[string][]string, len(nodes))
	for _, edge := range graph.Edges {
		if _, ok := nodes[edge.From]; !ok {
			return fmt.Errorf("constraint graph edge references unknown node %q", edge.From)
		}
		if _, ok := nodes[edge.To]; !ok {
			return fmt.Errorf("constraint graph edge references unknown node %q", edge.To)
		}
		if !allowed[edge.Relation] {
			return fmt.Errorf("constraint graph relation %q is unsupported", edge.Relation)
		}
		key := edge.From + "\x00" + edge.To + "\x00" + edge.Relation
		if _, exists := seenEdges[key]; exists {
			return fmt.Errorf("constraint graph contains duplicate edge %q -> %q", edge.From, edge.To)
		}
		seenEdges[key] = struct{}{}
		if edge.Relation != "rollback_to" {
			adjacency[edge.From] = append(adjacency[edge.From], edge.To)
		}
	}
	state := make(map[string]uint8, len(nodes))
	var visit func(string) error
	visit = func(node string) error {
		switch state[node] {
		case 1:
			return fmt.Errorf("constraint graph contains a cycle at %q", node)
		case 2:
			return nil
		}
		state[node] = 1
		for _, next := range adjacency[node] {
			if err := visit(next); err != nil {
				return err
			}
		}
		state[node] = 2
		return nil
	}
	for node := range nodes {
		if err := visit(node); err != nil {
			return err
		}
	}
	return nil
}

func validateDependencyOrder(nodes []string) error {
	seen := map[string]struct{}{}
	for _, node := range nodes {
		node = strings.TrimSpace(node)
		if node == "" {
			return fmt.Errorf("dependency order contains an empty node")
		}
		if _, ok := seen[node]; ok {
			return fmt.Errorf("dependency order contains duplicate node %q", node)
		}
		seen[node] = struct{}{}
	}
	return nil
}

func Digest(value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

// RuntimeSnapshotDigest is the canonical digest used by compiler lineage and
// the digest-addressed content store. It hashes the typed snapshot directly.
func RuntimeSnapshotDigest(snapshot RuntimeSnapshot) (string, error) {
	hash := sha256.New()
	if err := WriteRuntimeSnapshot(hash, snapshot); err != nil {
		return "", err
	}
	return "sha256:" + hex.EncodeToString(hash.Sum(nil)), nil
}

func EncodeRuntimeSnapshot(snapshot RuntimeSnapshot) ([]byte, error) {
	snapshot.DNSSelections = append([]DNSSelectionObservation(nil), snapshot.DNSSelections...)
	for index := range snapshot.DNSSelections {
		if err := canonicalizeDNSSelectionEvidence(&snapshot.DNSSelections[index]); err != nil {
			return nil, err
		}
	}
	return json.Marshal(snapshot)
}

func LineageFromArtifact(artifact model.PlatformArtifact) Lineage {
	return Lineage{
		IntentGeneration:    artifact.Metadata["intent_generation"],
		PolicyGeneration:    artifact.Metadata["policy_generation"],
		IntentDigest:        artifact.Metadata["intent_digest"],
		PolicyDigest:        artifact.Metadata["policy_digest"],
		InputSnapshotDigest: artifact.Metadata["input_snapshot_digest"],
		RuntimeInputDigest:  artifact.Metadata["runtime_input_digest"],
		CompilerVersion:     artifact.Metadata["compiler_version"],
	}
}

func LineageMetadata(lineage Lineage) map[string]string {
	return lineageMetadata(lineage)
}

func buildArtifact(kind, scope, generation string, content any, metadata map[string]string, now time.Time) model.PlatformArtifact {
	var payload map[string]any
	raw, _ := json.Marshal(content)
	_ = json.Unmarshal(raw, &payload)
	return model.PlatformArtifact{
		ArtifactKind:  kind,
		Scope:         model.PlatformArtifactScope{ScopeType: "global", Key: scope},
		SchemaVersion: model.PlatformArtifactSchemaVersionV1,
		Generation:    generation,
		Content:       payload,
		Metadata:      metadata,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
}

func lineageMetadata(lineage Lineage) map[string]string {
	metadata := map[string]string{
		"intent_generation":     lineage.IntentGeneration,
		"policy_generation":     lineage.PolicyGeneration,
		"intent_digest":         lineage.IntentDigest,
		"policy_digest":         lineage.PolicyDigest,
		"input_snapshot_digest": lineage.InputSnapshotDigest,
		"compiler_version":      lineage.CompilerVersion,
	}
	if lineage.RuntimeInputDigest != "" {
		metadata["runtime_input_digest"] = lineage.RuntimeInputDigest
	}
	return metadata
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func uniqueSorted(values []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
