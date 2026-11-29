// Package nodeplacement defines the Fugue machine placement policy shared by
// node attachment, reconciliation, and existing machine records.
package nodeplacement

import (
	"strings"

	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
)

const kubernetesControlPlaneRoleLabelKey = "node-role.kubernetes.io/control-plane"

func defaultMachinePolicyForScope(scope string) model.MachinePolicy {
	policy := model.MachinePolicy{
		AllowBuilds:             false,
		AllowSharedPool:         false,
		DesiredControlPlaneRole: model.MachineControlPlaneRoleNone,
	}
	if model.NormalizeMachineScope(scope) == model.MachineScopeTenantRuntime {
		policy.AllowAppRuntime = true
	}
	return policy
}

func machinePolicyEquals(a, b model.MachinePolicy) bool {
	return a.AllowAppRuntime == b.AllowAppRuntime &&
		a.AllowBuilds == b.AllowBuilds &&
		a.AllowSharedPool == b.AllowSharedPool &&
		a.AllowEdge == b.AllowEdge &&
		a.AllowDNS == b.AllowDNS &&
		a.AllowInternalMaintenance == b.AllowInternalMaintenance &&
		a.DesiredControlPlaneRole == b.DesiredControlPlaneRole
}

func SeedPolicyFromLabels(scope string, labels map[string]string) model.MachinePolicy {
	policy := defaultMachinePolicyForScope(scope)
	if len(labels) == 0 {
		return policy
	}

	if strings.EqualFold(
		strings.TrimSpace(labels[runtimepkg.BuildNodeLabelKey]),
		runtimepkg.BuildNodeLabelValue,
	) || strings.EqualFold(
		strings.TrimSpace(labels[runtimepkg.BuilderRoleLabelKey]),
		runtimepkg.NodeRoleLabelValue,
	) {
		policy.AllowBuilds = true
	}
	if strings.EqualFold(
		strings.TrimSpace(labels[runtimepkg.SharedPoolLabelKey]),
		runtimepkg.SharedPoolLabelValue,
	) {
		policy.AllowSharedPool = true
		policy.AllowBuilds = true
		policy.AllowAppRuntime = true
	}
	if strings.EqualFold(strings.TrimSpace(labels[runtimepkg.AppRuntimeRoleLabelKey]), runtimepkg.NodeRoleLabelValue) {
		policy.AllowAppRuntime = true
	}
	if strings.EqualFold(strings.TrimSpace(labels[runtimepkg.EdgeRoleLabelKey]), runtimepkg.NodeRoleLabelValue) {
		policy.AllowEdge = true
	}
	if strings.EqualFold(strings.TrimSpace(labels[runtimepkg.DNSRoleLabelKey]), runtimepkg.NodeRoleLabelValue) {
		policy.AllowDNS = true
	}
	if strings.EqualFold(strings.TrimSpace(labels[runtimepkg.InternalMaintenanceLabelKey]), runtimepkg.NodeRoleLabelValue) {
		policy.AllowInternalMaintenance = true
	}
	if rawRole, ok := labels[runtimepkg.ControlPlaneDesiredRoleKey]; ok {
		if role := model.NormalizeMachineControlPlaneRole(strings.TrimSpace(rawRole)); role != "" {
			policy.DesiredControlPlaneRole = role
		}
	} else if model.NormalizeMachineScope(scope) == model.MachineScopePlatformNode {
		if _, ok := labels[kubernetesControlPlaneRoleLabelKey]; ok {
			policy.DesiredControlPlaneRole = model.MachineControlPlaneRoleMember
		}
	}
	return policy
}

func NormalizePolicy(scope string, policy model.MachinePolicy) model.MachinePolicy {
	normalized := defaultMachinePolicyForScope(scope)
	normalized.AllowAppRuntime = policy.AllowAppRuntime
	normalized.AllowBuilds = policy.AllowBuilds
	normalized.AllowSharedPool = policy.AllowSharedPool
	normalized.AllowEdge = policy.AllowEdge
	normalized.AllowDNS = policy.AllowDNS
	normalized.AllowInternalMaintenance = policy.AllowInternalMaintenance
	if normalized.AllowSharedPool {
		normalized.AllowAppRuntime = true
	}
	if role := model.NormalizeMachineControlPlaneRole(policy.DesiredControlPlaneRole); role != "" {
		normalized.DesiredControlPlaneRole = role
	}
	return normalized
}

func NormalizeMachine(machine *model.Machine) {
	if machine == nil {
		return
	}
	scope := model.NormalizeMachineScope(machine.Scope)
	if scope == "" {
		scope = model.MachineScopeTenantRuntime
	}
	machine.Scope = scope
	machine.Policy = NormalizePolicy(scope, machine.Policy)
}

// NeedsLegacyPlatformMachinePolicyBackfill reports whether an existing
// platform-node machine record still carries the old bootstrap seed defaults
// and can be safely refreshed from the current live node labels.
func NeedsLegacyPlatformMachinePolicyBackfill(machine model.Machine, labels map[string]string) bool {
	if model.NormalizeMachineScope(machine.Scope) != model.MachineScopePlatformNode {
		return false
	}
	if strings.TrimSpace(machine.TenantID) != "" || strings.TrimSpace(machine.RuntimeID) != "" {
		return false
	}
	if strings.TrimSpace(machine.NodeKeyID) != "" {
		return false
	}
	if machine.CreatedAt.IsZero() || machine.UpdatedAt.IsZero() || !machine.CreatedAt.Equal(machine.UpdatedAt) {
		return false
	}

	legacyPolicy := NormalizePolicy(model.MachineScopePlatformNode, machine.Policy)
	defaultPolicy := defaultMachinePolicyForScope(model.MachineScopePlatformNode)
	if !machinePolicyEquals(legacyPolicy, defaultPolicy) {
		return false
	}

	seededPolicy := SeedPolicyFromLabels(model.MachineScopePlatformNode, labels)
	return !machinePolicyEquals(seededPolicy, legacyPolicy)
}

func PolicyFromRuntime(runtime model.Runtime, existing *model.Machine) model.MachinePolicy {
	if existing != nil {
		policy := existing.Policy
		policy.AllowSharedPool = model.NormalizeRuntimePoolMode(runtime.Type, runtime.PoolMode) == model.RuntimePoolModeInternalShared
		if policy.AllowSharedPool {
			policy.AllowAppRuntime = true
		}
		// Sharing application capacity does not grant build permission. The
		// saved role must survive runtime heartbeats and pool-mode refreshes.
		return NormalizePolicy(model.MachineScopeTenantRuntime, policy)
	}

	policy := SeedPolicyFromLabels(model.MachineScopeTenantRuntime, runtime.Labels)
	if labelsRequestDedicatedTenantRuntimePolicy(runtime.Labels) {
		policy.AllowAppRuntime = false
	}
	policy.AllowSharedPool = model.NormalizeRuntimePoolMode(runtime.Type, runtime.PoolMode) == model.RuntimePoolModeInternalShared
	if policy.AllowSharedPool {
		policy.AllowAppRuntime = true
		policy.AllowBuilds = true
	}
	return NormalizePolicy(model.MachineScopeTenantRuntime, policy)
}

func labelsRequestDedicatedTenantRuntimePolicy(labels map[string]string) bool {
	if len(labels) == 0 {
		return false
	}
	hasDedicatedRole := strings.EqualFold(strings.TrimSpace(labels[runtimepkg.EdgeRoleLabelKey]), runtimepkg.NodeRoleLabelValue) ||
		strings.EqualFold(strings.TrimSpace(labels[runtimepkg.DNSRoleLabelKey]), runtimepkg.NodeRoleLabelValue) ||
		strings.EqualFold(strings.TrimSpace(labels[runtimepkg.InternalMaintenanceLabelKey]), runtimepkg.NodeRoleLabelValue)
	if !hasDedicatedRole {
		return false
	}
	hasAppRuntimeRole := strings.EqualFold(strings.TrimSpace(labels[runtimepkg.AppRuntimeRoleLabelKey]), runtimepkg.NodeRoleLabelValue)
	hasBuildRole := strings.EqualFold(strings.TrimSpace(labels[runtimepkg.BuildNodeLabelKey]), runtimepkg.BuildNodeLabelValue) ||
		strings.EqualFold(strings.TrimSpace(labels[runtimepkg.BuilderRoleLabelKey]), runtimepkg.NodeRoleLabelValue)
	hasSharedPoolRole := strings.EqualFold(strings.TrimSpace(labels[runtimepkg.SharedPoolLabelKey]), runtimepkg.SharedPoolLabelValue)
	return !hasAppRuntimeRole && !hasBuildRole && !hasSharedPoolRole
}
