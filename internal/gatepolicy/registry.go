// Package gatepolicy resolves compiled and verified platform gate policy inputs.
package gatepolicy

import (
	"encoding/json"
	"os"
	"sort"
	"strings"
	"time"

	"fugue/internal/model"
)

// Resolve merges verified registry overrides with the compiled defaults and
// applies the process's configured kill switches.
func Resolve(artifact model.PlatformArtifact) []model.GatePolicy {
	policies := ResolveRegistry(artifact)
	for index := range policies {
		policies[index].Mode = EffectiveMode(policies[index])
	}
	return policies
}

// ResolveRegistry returns the compiled floors and verified overrides before
// applying a process's local kill switches.
func ResolveRegistry(artifact model.PlatformArtifact) []model.GatePolicy {
	policies := defaults()
	if overrides, valid := FromArtifact(artifact); valid && len(overrides) > 0 {
		policies = merge(policies, overrides)
	}
	sort.SliceStable(policies, func(i, j int) bool { return policies[i].ID < policies[j].ID })
	return policies
}

func defaults() []model.GatePolicy {
	now := time.Date(2026, 7, 9, 0, 0, 0, 0, time.UTC)
	rollbackSignals := []string{"platform_evidence_503_no_healthy_edge_groups", "release_guard_block_rollout"}
	return []model.GatePolicy{
		{ID: "automation.app-restart", Description: "bounded application restart proposals after sustained request unavailability", Mode: model.GatePolicyModeShadow, DefaultMode: model.GatePolicyModeShadow, Scope: model.GatePolicyScopeApp, IntroducedAt: now, SoakMinDuration: "10m", MinimumSamples: 3, MinimumFailureDomains: 1, BlastRadius: model.GateBlastRadiusPolicy{MaxApps: 1}, RollbackOn: []string{"app_restart_readiness_regression", "app_restart_loop_detected"}, KillSwitchEnv: "FUGUE_GATE_AUTOMATION_APP_RESTART_MODE", RunbookRef: "docs/runbooks/app-automation-restart.md"},
		{ID: "node.kubernetes_service_dns", Description: "pod-network Kubernetes Service DNS deep health", Mode: model.GatePolicyModeShadow, DefaultMode: model.GatePolicyModeShadow, Scope: model.GatePolicyScopeNode, IntroducedAt: now, SoakMinDuration: "10m", MinimumSamples: 3, MinimumFailureDomains: 2, BlastRadius: model.GateBlastRadiusPolicy{MaxNodes: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_NODE_KUBERNETES_SERVICE_DNS_MODE", RunbookRef: "docs/runbooks/node-dns-failure.md"},
		{ID: "node.kube_proxy_rules", Description: "kube-proxy and managed iptables deep health", Mode: model.GatePolicyModeShadow, DefaultMode: model.GatePolicyModeShadow, Scope: model.GatePolicyScopeNode, IntroducedAt: now, SoakMinDuration: "10m", MinimumSamples: 3, MinimumFailureDomains: 2, BlastRadius: model.GateBlastRadiusPolicy{MaxNodes: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_NODE_KUBE_PROXY_RULES_MODE", RunbookRef: "docs/runbooks/stale-iptables-managed-rule.md"},
		{ID: "node.cni_bridge", Description: "node CNI bridge health", Mode: model.GatePolicyModeShadow, DefaultMode: model.GatePolicyModeShadow, Scope: model.GatePolicyScopeNode, IntroducedAt: now, SoakMinDuration: "10m", MinimumSamples: 3, MinimumFailureDomains: 2, BlastRadius: model.GateBlastRadiusPolicy{MaxNodes: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_NODE_CNI_BRIDGE_MODE", RunbookRef: "docs/runbooks/node-dns-failure.md"},
		{ID: "node.conntrack_saturation", Description: "node conntrack saturation health", Mode: model.GatePolicyModeShadow, DefaultMode: model.GatePolicyModeShadow, Scope: model.GatePolicyScopeNode, IntroducedAt: now, SoakMinDuration: "10m", MinimumSamples: 3, MinimumFailureDomains: 2, BlastRadius: model.GateBlastRadiusPolicy{MaxNodes: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_NODE_CONNTRACK_SATURATION_MODE", RunbookRef: "docs/runbooks/node-dns-failure.md"},
		{ID: "edge.route_inventory_quarantine", Description: "edge route inventory quarantine filtering", Mode: model.GatePolicyModeShadow, DefaultMode: model.GatePolicyModeShadow, Scope: model.GatePolicyScopeEdgeGroup, IntroducedAt: now, SoakMinDuration: "10m", MinimumSamples: 3, MinimumFailureDomains: 2, BlastRadius: model.GateBlastRadiusPolicy{MaxEdgesPerGroup: 1, PreserveMinHealthyEdgeGroups: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_EDGE_ROUTE_INVENTORY_QUARANTINE_MODE", RunbookRef: "docs/runbooks/edge-route-all-unhealthy.md"},
		{ID: "dns.answer_route_ready", Description: "DNS answer route-ready filtering", Mode: model.GatePolicyModeShadow, DefaultMode: model.GatePolicyModeShadow, Scope: model.GatePolicyScopeHostname, IntroducedAt: now, SoakMinDuration: "10m", MinimumSamples: 3, MinimumFailureDomains: 2, BlastRadius: model.GateBlastRadiusPolicy{PreserveMinEligibleEdgesPerHost: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_DNS_ANSWER_ROUTE_READY_MODE", RunbookRef: "docs/runbooks/edge-route-all-unhealthy.md"},
		{ID: "scheduler.node_quarantine", Description: "scheduler exclusion of quarantined runtime nodes", Mode: model.GatePolicyModeShadow, DefaultMode: model.GatePolicyModeShadow, Scope: model.GatePolicyScopeRuntime, IntroducedAt: now, SoakMinDuration: "10m", MinimumSamples: 3, MinimumFailureDomains: 2, BlastRadius: model.GateBlastRadiusPolicy{MaxNodes: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_SCHEDULER_NODE_QUARANTINE_MODE", RunbookRef: "docs/runbooks/release-guard-blocked.md"},
		{ID: "node.guardian_repair", Description: "node guardian low-risk repair and stateless restart actions", Mode: model.GatePolicyModeShadow, DefaultMode: model.GatePolicyModeShadow, Scope: model.GatePolicyScopeNode, IntroducedAt: now, SoakMinDuration: "10m", MinimumSamples: 3, MinimumFailureDomains: 1, BlastRadius: model.GateBlastRadiusPolicy{MaxNodes: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_NODE_GUARDIAN_REPAIR_MODE", RunbookRef: "docs/runbooks/automatic-repair-safety.md"},
		{ID: "node.managed_iptables_repair", Description: "provenance-scoped managed iptables repair", Mode: model.GatePolicyModeShadow, DefaultMode: model.GatePolicyModeShadow, Scope: model.GatePolicyScopeNode, IntroducedAt: now, SoakMinDuration: "10m", MinimumSamples: 3, MinimumFailureDomains: 1, BlastRadius: model.GateBlastRadiusPolicy{MaxNodes: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_NODE_MANAGED_IPTABLES_REPAIR_MODE", RunbookRef: "docs/runbooks/stale-iptables-managed-rule.md"},
		{ID: "platform.lkg_reload", Description: "consumer reload of a verified local LKG bundle", Mode: model.GatePolicyModeShadow, DefaultMode: model.GatePolicyModeShadow, Scope: model.GatePolicyScopeEdgeNode, IntroducedAt: now, SoakMinDuration: "10m", MinimumSamples: 1, MinimumFailureDomains: 1, BlastRadius: model.GateBlastRadiusPolicy{MaxEdgesPerGroup: 1, PreserveMinHealthyEdgeGroups: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_PLATFORM_LKG_RELOAD_MODE", RunbookRef: "docs/runbooks/data-plane-lkg-autonomy.md"},
		{ID: "edge.peer_fallback", Description: "request-level fallback to a verified alternate edge peer", Mode: model.GatePolicyModeShadow, DefaultMode: model.GatePolicyModeShadow, Scope: model.GatePolicyScopeHostname, IntroducedAt: now, SoakMinDuration: "10m", MinimumSamples: 3, MinimumFailureDomains: 2, BlastRadius: model.GateBlastRadiusPolicy{PreserveMinEligibleEdgesPerHost: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_EDGE_PEER_FALLBACK_MODE", RunbookRef: "docs/runbooks/data-plane-lkg-autonomy.md"},
		{ID: "release.automatic_rollback", Description: "automatic rollback after a hard public release regression", Mode: model.GatePolicyModeShadow, DefaultMode: model.GatePolicyModeShadow, Scope: model.GatePolicyScopeCluster, IntroducedAt: now, SoakMinDuration: "10m", MinimumSamples: 1, MinimumFailureDomains: 1, BlastRadius: model.GateBlastRadiusPolicy{PreserveMinHealthyEdgeGroups: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_RELEASE_AUTOMATIC_ROLLBACK_MODE", RunbookRef: "docs/runbooks/bad-control-plane-release-rollback.md"},
		{ID: "public.synthetic_503", Description: "public synthetic probes detecting Fugue 503 classes", Mode: model.GatePolicyModeEnforced, DefaultMode: model.GatePolicyModeEnforced, Scope: model.GatePolicyScopeCluster, IntroducedAt: now, SoakMinDuration: "0s", MinimumSamples: 1, BlastRadius: model.GateBlastRadiusPolicy{PreserveMinHealthyEdgeGroups: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_PLATFORM_EVIDENCE_503_MODE", RunbookRef: "docs/runbooks/bad-control-plane-release-rollback.md"},
		{ID: "release_guard.block_rollout", Description: "post-deploy release guard hard rollback gate", Mode: model.GatePolicyModeEnforced, DefaultMode: model.GatePolicyModeEnforced, Scope: model.GatePolicyScopeCluster, IntroducedAt: now, SoakMinDuration: "0s", MinimumSamples: 1, BlastRadius: model.GateBlastRadiusPolicy{PreserveMinHealthyEdgeGroups: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_RELEASE_GUARD_BLOCK_ROLLOUT_MODE", RunbookRef: "docs/runbooks/release-guard-blocked.md"},
		{ID: "node_updater.generation_rollout", Description: "node-updater desired generation rollout", Mode: model.GatePolicyModeCanary, DefaultMode: model.GatePolicyModeCanary, Scope: model.GatePolicyScopeNode, IntroducedAt: now, SoakMinDuration: "10m", MinimumSamples: 1, MinimumFailureDomains: 1, CanaryFailureDomains: []string{"single-node"}, BlastRadius: model.GateBlastRadiusPolicy{MaxNodes: 1}, RollbackOn: rollbackSignals, KillSwitchEnv: "FUGUE_GATE_NODE_UPDATER_GENERATION_ROLLOUT_MODE", RunbookRef: "docs/runbooks/node-updater-canary-restore.md"},
	}
}

func FromArtifact(artifact model.PlatformArtifact) ([]model.GatePolicy, bool) {
	raw, ok := artifact.Content["policies"]
	if !ok {
		return nil, false
	}
	data, err := json.Marshal(raw)
	if err != nil {
		return nil, false
	}
	var policies []model.GatePolicy
	if err := json.Unmarshal(data, &policies); err != nil {
		return nil, false
	}
	return policies, true
}

func merge(defaults, overrides []model.GatePolicy) []model.GatePolicy {
	out := append([]model.GatePolicy(nil), defaults...)
	for _, override := range overrides {
		override.ID = strings.TrimSpace(override.ID)
		if override.ID == "" {
			continue
		}
		if index := Index(out, override.ID); index >= 0 {
			out[index] = mergePolicy(out[index], override)
			continue
		}
		out = append(out, restrictNewGatePolicy(override))
	}
	return out
}

func mergePolicy(base, override model.GatePolicy) model.GatePolicy {
	if strings.TrimSpace(override.Mode) != "" {
		base.Mode = tighterGatePolicyMode(base.Mode, override.Mode)
	}
	if strings.TrimSpace(base.Scope) == "" && strings.TrimSpace(override.Scope) != "" {
		base.Scope = NormalizeScope(override.Scope)
	}
	if strings.TrimSpace(override.IntroducedByRelease) != "" {
		base.IntroducedByRelease = strings.TrimSpace(override.IntroducedByRelease)
	}
	if override.SoakStartedAt != nil {
		base.SoakStartedAt = override.SoakStartedAt
	}
	if strings.TrimSpace(override.SoakMinDuration) != "" {
		base.SoakMinDuration = boundedGatePolicyDuration(longerDuration(base.SoakMinDuration, override.SoakMinDuration))
	}
	base.SoakMinDuration = boundedGatePolicyDuration(base.SoakMinDuration)
	if override.MinimumSamples > 0 {
		base.MinimumSamples = gateMaxInt(base.MinimumSamples, override.MinimumSamples)
	}
	if override.MinimumFailureDomains > 0 {
		base.MinimumFailureDomains = gateMaxInt(base.MinimumFailureDomains, override.MinimumFailureDomains)
	}
	if len(override.CanaryFailureDomains) > 0 {
		base.CanaryFailureDomains = uniqueSortedStrings(override.CanaryFailureDomains)
	}
	if override.BlastRadius != (model.GateBlastRadiusPolicy{}) {
		base.BlastRadius = TighterBlastRadius(base.BlastRadius, override.BlastRadius)
	}
	base.BlastRadius = applyCompiledGateBlastRadiusFloor(base.Scope, base.BlastRadius)
	base.CanaryFailureDomains = boundCanaryFailureDomains(base.CanaryFailureDomains, base.BlastRadius)
	if len(override.RollbackOn) > 0 {
		base.RollbackOn = uniqueSortedStrings(append(append([]string(nil), base.RollbackOn...), override.RollbackOn...))
	}
	if strings.TrimSpace(base.KillSwitchEnv) == "" && strings.TrimSpace(override.KillSwitchEnv) != "" {
		base.KillSwitchEnv = strings.TrimSpace(override.KillSwitchEnv)
	}
	if strings.TrimSpace(base.RunbookRef) == "" && strings.TrimSpace(override.RunbookRef) != "" {
		base.RunbookRef = strings.TrimSpace(override.RunbookRef)
	}
	if !override.UpdatedAt.IsZero() {
		base.UpdatedAt = override.UpdatedAt
	}
	base.UpdatedBy = strings.TrimSpace(override.UpdatedBy)
	base.PromotionReason = strings.TrimSpace(override.PromotionReason)
	return base
}

func EffectiveMode(policy model.GatePolicy) string {
	mode := NormalizeMode(policy.Mode)
	if mode == "" {
		mode = NormalizeMode(policy.DefaultMode)
	}
	if mode == "" {
		mode = model.GatePolicyModeShadow
	}
	if strings.TrimSpace(policy.KillSwitchEnv) != "" {
		if override := NormalizeMode(os.Getenv(strings.TrimSpace(policy.KillSwitchEnv))); override != "" {
			return resolveMode(mode, override)
		}
	}
	return mode
}

func resolveMode(configuredMode, killSwitchMode string) string {
	configuredMode = NormalizeMode(configuredMode)
	if configuredMode == "" {
		configuredMode = model.GatePolicyModeShadow
	}
	killSwitchMode = NormalizeMode(killSwitchMode)
	if killSwitchMode == "" || modeRank(killSwitchMode) >= modeRank(configuredMode) {
		return configuredMode
	}
	return killSwitchMode
}

func tighterGatePolicyMode(baseMode, overrideMode string) string {
	baseMode = NormalizeMode(baseMode)
	if baseMode == "" {
		baseMode = model.GatePolicyModeShadow
	}
	overrideMode = NormalizeMode(overrideMode)
	if overrideMode == "" || modeRank(overrideMode) < modeRank(baseMode) {
		return baseMode
	}
	return overrideMode
}

func modeRank(mode string) int {
	switch NormalizeMode(mode) {
	case model.GatePolicyModeDisabled:
		return 0
	case model.GatePolicyModeShadow:
		return 1
	case model.GatePolicyModeCanary:
		return 2
	case model.GatePolicyModeEnforced:
		return 3
	default:
		return -1
	}
}

func restrictNewGatePolicy(policy model.GatePolicy) model.GatePolicy {
	policy.Mode = model.GatePolicyModeShadow
	policy.DefaultMode = model.GatePolicyModeShadow
	policy.Scope = NormalizeScope(policy.Scope)
	policy.SoakMinDuration = boundedGatePolicyDuration(policy.SoakMinDuration)
	policy.BlastRadius = applyCompiledGateBlastRadiusFloor(policy.Scope, policy.BlastRadius)
	policy.CanaryFailureDomains = nil
	return policy
}

func longerDuration(baseRaw, overrideRaw string) string {
	baseRaw = strings.TrimSpace(baseRaw)
	overrideRaw = strings.TrimSpace(overrideRaw)
	baseDuration, baseErr := time.ParseDuration(baseRaw)
	overrideDuration, overrideErr := time.ParseDuration(overrideRaw)
	switch {
	case baseErr != nil && overrideErr != nil:
		return baseRaw
	case baseErr != nil:
		return overrideRaw
	case overrideErr != nil:
		return baseRaw
	case overrideDuration > baseDuration:
		return overrideRaw
	default:
		return baseRaw
	}
}

const (
	maxProductionGateObservation     = 10 * time.Minute
	maxProductionGateObservationText = "10m"
)

func boundedGatePolicyDuration(raw string) string {
	raw = strings.TrimSpace(raw)
	duration, err := time.ParseDuration(raw)
	if err != nil || duration <= 0 || duration <= maxProductionGateObservation {
		return raw
	}
	// Keep the serialized policy stable so API and artifact responses compare exactly.
	return maxProductionGateObservationText
}

func TighterBlastRadius(base, override model.GateBlastRadiusPolicy) model.GateBlastRadiusPolicy {
	return model.GateBlastRadiusPolicy{
		MaxApps:                         smallerPositiveInt(base.MaxApps, override.MaxApps),
		MaxNodes:                        smallerPositiveInt(base.MaxNodes, override.MaxNodes),
		MaxEdgesPerGroup:                smallerPositiveInt(base.MaxEdgesPerGroup, override.MaxEdgesPerGroup),
		PreserveMinHealthyEdgeGroups:    gateMaxInt(base.PreserveMinHealthyEdgeGroups, override.PreserveMinHealthyEdgeGroups),
		PreserveMinEligibleEdgesPerHost: gateMaxInt(base.PreserveMinEligibleEdgesPerHost, override.PreserveMinEligibleEdgesPerHost),
	}
}

func applyCompiledGateBlastRadiusFloor(scope string, policy model.GateBlastRadiusPolicy) model.GateBlastRadiusPolicy {
	switch NormalizeScope(scope) {
	case model.GatePolicyScopeApp:
		policy.MaxApps = clampPositiveMaximum(policy.MaxApps, 1)
	case model.GatePolicyScopeNode, model.GatePolicyScopeRuntime:
		policy.MaxNodes = clampPositiveMaximum(policy.MaxNodes, 1)
	case model.GatePolicyScopeEdgeNode, model.GatePolicyScopeEdgeGroup:
		policy.MaxEdgesPerGroup = clampPositiveMaximum(policy.MaxEdgesPerGroup, 1)
		policy.PreserveMinHealthyEdgeGroups = gateMaxInt(policy.PreserveMinHealthyEdgeGroups, 1)
	case model.GatePolicyScopeHostname, model.GatePolicyScopeService:
		policy.PreserveMinEligibleEdgesPerHost = gateMaxInt(policy.PreserveMinEligibleEdgesPerHost, 1)
	case model.GatePolicyScopeCluster:
		policy.PreserveMinHealthyEdgeGroups = gateMaxInt(policy.PreserveMinHealthyEdgeGroups, 1)
	}
	return policy
}

func boundCanaryFailureDomains(values []string, policy model.GateBlastRadiusPolicy) []string {
	values = uniqueSortedStrings(values)
	limit := policy.MaxNodes
	if limit <= 0 {
		limit = policy.MaxEdgesPerGroup
	}
	if limit <= 0 {
		limit = policy.MaxApps
	}
	if limit > 0 && len(values) > limit {
		return append([]string(nil), values[:limit]...)
	}
	return values
}

func smallerPositiveInt(left, right int) int {
	switch {
	case left <= 0:
		return right
	case right <= 0:
		return left
	case left < right:
		return left
	default:
		return right
	}
}

func clampPositiveMaximum(value, maximum int) int {
	if maximum <= 0 {
		return value
	}
	if value <= 0 || value > maximum {
		return maximum
	}
	return value
}

func gateMaxInt(left, right int) int {
	if left > right {
		return left
	}
	return right
}

func ByID(policies []model.GatePolicy, id string) (model.GatePolicy, bool) {
	index := Index(policies, id)
	if index < 0 {
		return model.GatePolicy{}, false
	}
	return policies[index], true
}

func Index(policies []model.GatePolicy, id string) int {
	id = strings.TrimSpace(id)
	for index, policy := range policies {
		if strings.TrimSpace(policy.ID) == id {
			return index
		}
	}
	return -1
}

func NormalizeMode(raw string) string {
	switch strings.TrimSpace(strings.ToLower(raw)) {
	case model.GatePolicyModeShadow:
		return model.GatePolicyModeShadow
	case model.GatePolicyModeCanary:
		return model.GatePolicyModeCanary
	case model.GatePolicyModeEnforced:
		return model.GatePolicyModeEnforced
	case model.GatePolicyModeDisabled:
		return model.GatePolicyModeDisabled
	default:
		return ""
	}
}

func NormalizeScope(raw string) string {
	switch strings.TrimSpace(strings.ToLower(raw)) {
	case model.GatePolicyScopeCluster:
		return model.GatePolicyScopeCluster
	case model.GatePolicyScopeApp:
		return model.GatePolicyScopeApp
	case model.GatePolicyScopeNode:
		return model.GatePolicyScopeNode
	case model.GatePolicyScopeEdgeNode:
		return model.GatePolicyScopeEdgeNode
	case model.GatePolicyScopeEdgeGroup:
		return model.GatePolicyScopeEdgeGroup
	case model.GatePolicyScopeHostname:
		return model.GatePolicyScopeHostname
	case model.GatePolicyScopeService:
		return model.GatePolicyScopeService
	case model.GatePolicyScopeRuntime:
		return model.GatePolicyScopeRuntime
	default:
		return ""
	}
}

func uniqueSortedStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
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
