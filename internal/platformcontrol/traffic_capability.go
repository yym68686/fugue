package platformcontrol

const DNSStaticEdgeCapabilityV1 = "dns_static_edge_v1"

// StaticEdgePolicyCapabilityV1 can validate and project the shared signed policy
// containing independent static endpoints. It does not execute DNS probes.
const StaticEdgePolicyCapabilityV1 = "static_edge_policy_v1"

// TrafficReleaseCapabilityV1 describes executable support for this fact's
// artifact kind: signed parent authority, current assignment, explicit rollback
// and durable recovery. DNS also enforces per-value and runtime proof expiry;
// Edge verifies actual Caddy/route/TLS and reports failures. It never means that
// the reported artifact has been applied, probed or verified as an LKG.
const TrafficReleaseCapabilityV1 = "traffic_release_v1"

// AppVersionReleaseCapabilityV1 understands the signed, nonrenewable
// deadline on an application-version ReleaseSet and its route proof.
const AppVersionReleaseCapabilityV1 = "app_version_release_v1"

// OriginServiceBindingCapabilityV1 identifies a Worker that preserves the
// lease in signed route digests and understands its dispatch semantics. It
// does not imply that direct dispatch is enabled or has succeeded.
const OriginServiceBindingCapabilityV1 = "origin_service_binding_v1"

// CellRoutesCapabilityV1 adds the explicitly signed route/TLS-only publication
// boundary. It never authorizes removal of DNS from a complete traffic set.
const CellRoutesCapabilityV1 = "cell_routes_v1"

// SharedCustomHostTLSCapabilityV1 supports a verified hostname certificate
// owner independently of the application that serves each signed HTTP path.
const SharedCustomHostTLSCapabilityV1 = "shared_custom_host_tls_v1"

// CellDNSCapabilityV1 verifies independent DNS membership and exact embedded Cell route/TLS references.
const CellDNSCapabilityV1 = "cell_dns_v1"

// DNSAuthorityTransitionCapabilityV1 verifies signed previous global sources,
// explicit alias equivalence and coherent per-physical-target proof alternatives.
const DNSAuthorityTransitionCapabilityV1 = "dns_authority_transition_v1"

// DNSRouteSourcesCapabilityV1 verifies approved source configuration separately
// from exact observed serving publication bindings and DNS candidate policy.
const DNSRouteSourcesCapabilityV1 = "dns_route_sources_v1"

// DNSRetainedRoutesCapabilityV1 executes independent DNS policy against the
// retained global route/TLS authority, without enrolling its Edge workers.
const DNSRetainedRoutesCapabilityV1 = "dns_retained_routes_v1"

const PhysicalNetworkBoundedCapabilityV3 = "physical_network_bounded_v3"
const PhysicalNetworkDeliveryCapabilityV4 = "physical_network_delivery_v4"
const PhysicalNetworkFailureAwareCapabilityV5 = "physical_network_failure_aware_v5"
const PhysicalComparableDeliveryCapabilityV6 = "physical_network_comparable_delivery_v6"

// V7 readers understand paired continuity and historical ranking provenance.
// Advertising V6 alone is not sufficient to decode a V7 signed child.
const PhysicalPairedContinuityCapabilityV7 = "physical_network_paired_continuity_v7"

// V8 accepts the explicit last-valid policy without an order-expiry field.
// V7 readers reject that policy even though the serving selection wire is stable.
const PhysicalLastValidCapabilityV8 = "physical_network_last_valid_v8"
const PhysicalDynamicQualityCapabilityV1 = "physical_dynamic_quality_v1"
const PhysicalOrderCapabilityV1 = "physical_order_v1"
const PhysicalOrderProjectionCapabilityV1 = "physical_order_projection_v1"
const BusinessEdgeExplorationCapabilityV1 = "business_edge_exploration_v1"
const BusinessDNSBaselineCapabilityV1 = "business_dns_baseline_v1"
const BusinessUnifiedCapabilityV2 = "business_edge_unified_v2"

// DNSAvailabilityCapabilityV1 understands independently signed availability pools and bounded recovery evidence.
const DNSAvailabilityCapabilityV1 = "dns_availability_v1"

// DNSAvailabilityRedundantCapabilityV2 understands the explicitly versioned
// multi-address policy. It is not an assertion of endpoint readiness.
const DNSAvailabilityRedundantCapabilityV2 = "dns_availability_redundant_v2"
