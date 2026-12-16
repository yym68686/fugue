package nodeplacement

import (
	"sort"
	"strings"

	"fugue/internal/model"
	"fugue/internal/model/edgecohort"
	"fugue/internal/runtime"
)

func JoinTaints(machine model.Machine, runtimeObj *model.Runtime) []string {
	taints := []string{}
	if runtimeObj != nil {
		taints = append(taints, runtime.JoinNodeTaints(*runtimeObj)...)
	}
	taints = append(taints, MachineTaints(machine)...)
	if len(taints) == 0 {
		return nil
	}
	seen := map[string]struct{}{}
	out := make([]string, 0, len(taints))
	for _, taint := range taints {
		taint = strings.TrimSpace(taint)
		if taint == "" {
			continue
		}
		if _, ok := seen[taint]; ok {
			continue
		}
		seen[taint] = struct{}{}
		out = append(out, taint)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func joinLabelMap(machine model.Machine, runtimeObj *model.Runtime) map[string]string {
	labels := MachineLabels(machine)
	if runtimeObj == nil {
		return labels
	}
	for key, value := range runtime.JoinNodeLabelMap(*runtimeObj) {
		labels[key] = value
	}
	return labels
}

func MachineLabels(machine model.Machine) map[string]string {
	labels := map[string]string{
		runtime.NodeKeyIDLabelKey:    strings.TrimSpace(machine.NodeKeyID),
		runtime.MachineIDLabelKey:    strings.TrimSpace(machine.ID),
		runtime.MachineScopeLabelKey: model.NormalizeMachineScope(machine.Scope),
	}
	for key, value := range machineJoinMetadataLabels(machine.Labels) {
		if !machine.Policy.AllowEdge && !machine.Policy.AllowDNS && machineEdgeDNSMetadataLabel(key) {
			continue
		}
		labels[key] = value
	}
	if machine.Policy.AllowBuilds {
		labels[runtime.BuildNodeLabelKey] = runtime.BuildNodeLabelValue
		labels[runtime.BuilderRoleLabelKey] = runtime.NodeRoleLabelValue
	} else if machine.Policy.AllowSharedPool {
		// Explicit false distinguishes saved isolation from legacy shared nodes
		// that have never declared a builder role. Schedulers must honor it.
		labels[runtime.BuildNodeLabelKey] = "false"
		labels[runtime.BuilderRoleLabelKey] = "false"
	}
	if machine.Policy.AllowAppRuntime {
		labels[runtime.AppRuntimeRoleLabelKey] = runtime.NodeRoleLabelValue
	}
	if machine.Policy.AllowEdge {
		labels[runtime.EdgeRoleLabelKey] = runtime.NodeRoleLabelValue
		if machine.Policy.LightweightEdge {
			labels[runtime.LightweightEdgeLabelKey] = runtime.NodeRoleLabelValue
		}
	}
	if machine.Policy.AllowDNS {
		labels[runtime.DNSRoleLabelKey] = runtime.NodeRoleLabelValue
	}
	if machine.Policy.AllowInternalMaintenance {
		labels[runtime.InternalMaintenanceLabelKey] = runtime.NodeRoleLabelValue
	}
	if role := model.NormalizeMachineControlPlaneRole(machine.Policy.DesiredControlPlaneRole); role != "" && role != model.MachineControlPlaneRoleNone {
		labels[runtime.ControlPlaneDesiredRoleKey] = role
	}
	if machine.RuntimeID == "" && machine.Policy.AllowSharedPool {
		labels[runtime.SharedPoolLabelKey] = runtime.SharedPoolLabelValue
	}
	for key, value := range labels {
		if strings.TrimSpace(value) == "" {
			delete(labels, key)
		}
	}
	return labels
}

func machineEdgeDNSMetadataLabel(key string) bool {
	switch strings.TrimSpace(key) {
	case runtime.EdgeGroupIDLabelKey, runtime.EdgeWorkloadLabelKey, runtime.EdgeLocationStatusLabelKey:
		return true
	default:
		return false
	}
}

func machineJoinMetadataLabels(source map[string]string) map[string]string {
	if len(source) == 0 {
		return nil
	}
	out := map[string]string{}
	for _, key := range MetadataLabelKeys() {
		value := strings.TrimSpace(source[key])
		if value == "" {
			continue
		}
		switch key {
		case runtime.LocationCountryCodeLabelKey:
			value = strings.ToLower(value)
		case runtime.EdgeWorkloadLabelKey:
			value = normalizeEdgeWorkloadLabelValue(value)
			if value == "" {
				continue
			}
		case runtime.EdgeLocationStatusLabelKey:
			value = normalizeEdgeLocationStatusLabelValue(value)
			if value == "" {
				continue
			}
		}
		out[key] = value
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func MetadataLabelKeys() []string {
	return []string{
		edgecohort.PhaseLabel,
		runtime.RegionLabelKey,
		runtime.LegacyRegionLabelKey,
		runtime.ZoneLabelKey,
		runtime.LegacyZoneLabelKey,
		runtime.LocationCountryCodeLabelKey,
		runtime.PublicIPLabelKey,
		runtime.EdgeGroupIDLabelKey,
		runtime.EdgeWorkloadLabelKey,
		runtime.EdgeLocationStatusLabelKey,
	}
}

func normalizeEdgeWorkloadLabelValue(value string) string {
	switch strings.TrimSpace(strings.ToLower(value)) {
	case runtime.EdgeWorkloadStaticValue:
		return runtime.EdgeWorkloadStaticValue
	case runtime.EdgeWorkloadDynamicValue:
		return runtime.EdgeWorkloadDynamicValue
	default:
		return ""
	}
}

func normalizeEdgeLocationStatusLabelValue(value string) string {
	switch strings.TrimSpace(strings.ToLower(value)) {
	case runtime.EdgeLocationStatusReady:
		return runtime.EdgeLocationStatusReady
	case runtime.EdgeLocationStatusMissing:
		return runtime.EdgeLocationStatusMissing
	default:
		return ""
	}
}

func MachineTaints(machine model.Machine) []string {
	dedicatedValue, ok := DedicatedTaintValue(machine.Policy)
	if !ok {
		return nil
	}
	return []string{
		runtime.DedicatedTaintKey + "=" + dedicatedValue + ":NoSchedule",
	}
}

func JoinLabels(machine model.Machine, runtimeObj *model.Runtime) []string {
	labels := joinLabelMap(machine, runtimeObj)
	if len(labels) == 0 {
		return nil
	}
	keys := make([]string, 0, len(labels))
	for key, value := range labels {
		if strings.TrimSpace(key) == "" || strings.TrimSpace(value) == "" {
			continue
		}
		keys = append(keys, key)
	}
	if len(keys) == 0 {
		return nil
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, key := range keys {
		out = append(out, key+"="+labels[key])
	}
	return out
}

func DedicatedTaintValue(policy model.MachinePolicy) (string, bool) {
	switch model.MachinePolicyDedicatedMode(policy) {
	case model.MachineDedicatedModeEdge:
		return runtime.DedicatedEdgeValue, true
	case model.MachineDedicatedModeDNS:
		return runtime.DedicatedDNSValue, true
	case model.MachineDedicatedModeInternal:
		return runtime.DedicatedInternalValue, true
	default:
		return "", false
	}
}
