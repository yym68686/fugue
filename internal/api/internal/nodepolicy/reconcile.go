package nodepolicy

import (
	"maps"
	"strings"

	"fugue/internal/model"
	"fugue/internal/nodeplacement"
	runtimepkg "fugue/internal/runtime"
)

const (
	ConditionReady          = "Ready"
	ConditionDiskPressure   = "DiskPressure"
	LegacyBuildTierLabelKey = "fugue.io/build-tier"
)

// NodeState is the Kubernetes state required to reconcile placement.
type NodeState struct {
	Labels     map[string]string
	Conditions []Condition
	Taints     []Taint
}

type Drift struct {
	RuntimeLabels bool
	RuntimeTaints bool
	MachineLabels bool
	MachineTaints bool
}

// DetectDrift compares the reported placement with the saved policies.
func DetectDrift(node NodeState, schedulable bool, machine *model.Machine, runtimeObj *model.Runtime) Drift {
	var drift Drift
	if runtimeObj != nil {
		retain := retainDataPlanePlacementWhileNotReady(node) &&
			(!HasSavedMachinePolicy(machine) || machine.Policy.AllowEdge || machine.Policy.AllowDNS)
		_, drift.RuntimeLabels = runtimeNodeLabelsPatch(node.Labels, schedulable, retain, *runtimeObj, machine)
		_, drift.RuntimeTaints = buildRuntimeNodeTaintsForHealth(node.Taints, schedulable, *runtimeObj)
	}
	if HasSavedMachinePolicy(machine) {
		_, drift.MachineLabels = machineNodeLabelsPatch(node, *machine, runtimeObj)
		_, drift.MachineTaints = buildMachineNodeTaints(node.Taints, schedulable, *machine)
	}
	return drift
}

type Taint struct {
	Key    string `json:"key,omitempty"`
	Value  string `json:"value,omitempty"`
	Effect string `json:"effect,omitempty"`
}

type Condition struct {
	Type               string `json:"type"`
	Status             string `json:"status"`
	Reason             string `json:"reason,omitempty"`
	Message            string `json:"message,omitempty"`
	LastTransitionTime string `json:"lastTransitionTime,omitempty"`
}

func MachineNodePatch(node NodeState, machine model.Machine, runtimeObj *model.Runtime) (map[string]any, bool) {
	labelsPatch, labelsChanged := machineNodeLabelsPatch(node, machine, runtimeObj)
	healthy := nodeSchedulingHealthy(node)
	taints, taintsChanged := buildMachineNodeTaints(node.Taints, healthy, machine)
	// Tenant isolation and the roles that require it belong to the same
	// Kubernetes update. Never open an intermediate scheduling window.
	if runtimeObj != nil {
		retain := (machine.Policy.AllowEdge || machine.Policy.AllowDNS) && retainDataPlanePlacementWhileNotReady(node)
		labels, changed := runtimeNodeLabelsPatch(node.Labels, healthy, retain, *runtimeObj, &machine)
		if changed {
			maps.Copy(labelsPatch, labels)
			labelsChanged = true
		}
		taints, changed = buildRuntimeNodeTaintsForHealth(taints, healthy, *runtimeObj)
		taintsChanged = taintsChanged || changed
	}
	if !labelsChanged && !taintsChanged {
		return nil, false
	}
	patch := map[string]any{}
	if labelsChanged {
		patch["metadata"] = map[string]any{
			"labels": labelsPatch,
		}
	}
	if taintsChanged {
		patch["spec"] = map[string]any{"taints": taints}
	}
	return patch, true
}

func machineNodeLabelsPatch(node NodeState, machine model.Machine, runtimeObj *model.Runtime) (map[string]any, bool) {
	current := node.Labels
	desired := nodeplacement.MachineLabels(machine)
	if runtimeObj == nil && machine.Policy.AllowSharedPool {
		desired[runtimepkg.SharedPoolLabelKey] = runtimepkg.SharedPoolLabelValue
	}
	applyNodeHealthLabels(desired, nodeSchedulingHealthy(node))
	retainPlacement := (machine.Policy.AllowEdge || machine.Policy.AllowDNS) && retainDataPlanePlacementWhileNotReady(node)

	keys := []string{
		runtimepkg.NodeKeyIDLabelKey,
		runtimepkg.MachineIDLabelKey,
		runtimepkg.MachineScopeLabelKey,
		runtimepkg.AppRuntimeRoleLabelKey,
		runtimepkg.BuilderRoleLabelKey,
		runtimepkg.BuildNodeLabelKey,
		runtimepkg.EdgeRoleLabelKey,
		runtimepkg.LightweightEdgeLabelKey,
		runtimepkg.DNSRoleLabelKey,
		runtimepkg.InternalMaintenanceLabelKey,
		LegacyBuildTierLabelKey,
		runtimepkg.ControlPlaneDesiredRoleKey,
		runtimepkg.NodeSchedulableLabelKey,
		runtimepkg.NodeHealthLabelKey,
	}
	for _, key := range nodeplacement.MetadataLabelKeys() {
		if _, ok := desired[key]; ok {
			keys = append(keys, key)
		}
	}
	if !machine.Policy.AllowEdge && !machine.Policy.AllowDNS {
		// These labels describe the shared edge/DNS location. They must be
		// removed once both roles are disabled, even when retained as machine
		// metadata, so a retired location cannot match either data plane.
		keys = append(keys,
			runtimepkg.EdgeGroupIDLabelKey,
			runtimepkg.EdgeWorkloadLabelKey,
			runtimepkg.EdgeLocationStatusLabelKey,
		)
	}
	if runtimeObj == nil {
		keys = append(keys, runtimepkg.SharedPoolLabelKey)
	}

	patch := map[string]any{}
	changed := false
	for _, key := range keys {
		if retainPlacement && key == runtimepkg.NodeSchedulableLabelKey {
			continue
		}
		currentValue, hasCurrent := "", false
		if current != nil {
			currentValue, hasCurrent = current[key]
		}
		desiredValue, hasDesired := desired[key]
		switch {
		case hasDesired && strings.TrimSpace(desiredValue) != "":
			patch[key] = desiredValue
			if !hasCurrent || currentValue != desiredValue {
				changed = true
			}
		case hasCurrent:
			patch[key] = nil
			changed = true
		}
	}
	return patch, changed
}

func buildMachineNodeTaints(current []Taint, healthy bool, machine model.Machine) ([]Taint, bool) {
	normalizedCurrent := NormalizeTaints(current)
	desiredDedicatedTaint, hasDesiredDedicatedTaint := desiredMachineDedicatedTaint(machine.Policy)
	desiredHealthTaint, hasDesiredHealthTaint := desiredNodeHealthTaint(healthy)

	next := make([]Taint, 0, len(normalizedCurrent)+2)
	dedicatedPresent := false
	healthPresent := false
	for _, taint := range normalizedCurrent {
		switch taint.Key {
		case runtimepkg.DedicatedTaintKey:
			if hasDesiredDedicatedTaint && !dedicatedPresent && kubeNodeTaintEqual(taint, desiredDedicatedTaint) {
				next = append(next, desiredDedicatedTaint)
				dedicatedPresent = true
			}
		case runtimepkg.NodeUnhealthyTaintKey:
			if hasDesiredHealthTaint && !healthPresent && kubeNodeTaintEqual(taint, desiredHealthTaint) {
				next = append(next, desiredHealthTaint)
				healthPresent = true
			}
		default:
			next = append(next, taint)
		}
	}
	if hasDesiredDedicatedTaint && !dedicatedPresent {
		next = append(next, desiredDedicatedTaint)
	}
	if hasDesiredHealthTaint && !healthPresent {
		next = append(next, desiredHealthTaint)
	}

	return next, !kubeNodeTaintSlicesEqual(normalizedCurrent, next)
}

func desiredMachineDedicatedTaint(policy model.MachinePolicy) (Taint, bool) {
	value, ok := nodeplacement.DedicatedTaintValue(policy)
	if !ok {
		return Taint{}, false
	}
	return Taint{
		Key:    runtimepkg.DedicatedTaintKey,
		Value:  value,
		Effect: "NoSchedule",
	}, true
}

func desiredNodeHealthTaint(healthy bool) (Taint, bool) {
	if healthy {
		return Taint{}, false
	}
	return Taint{
		Key:    runtimepkg.NodeUnhealthyTaintKey,
		Value:  runtimepkg.NodeUnhealthyTaintValue,
		Effect: "NoSchedule",
	}, true
}

func applyNodeHealthLabels(labels map[string]string, healthy bool) {
	if labels == nil {
		return
	}
	if healthy {
		labels[runtimepkg.NodeSchedulableLabelKey] = "true"
		labels[runtimepkg.NodeHealthLabelKey] = runtimepkg.NodeHealthReadyValue
		return
	}
	labels[runtimepkg.NodeSchedulableLabelKey] = "false"
	labels[runtimepkg.NodeHealthLabelKey] = runtimepkg.NodeHealthBlockedValue
}

func nodeSchedulingHealthy(node NodeState) bool {
	return kubeNodeConditionStatus(node, ConditionReady) == "true" &&
		kubeNodeConditionStatus(node, ConditionDiskPressure) != "true"
}

// Legacy Edge/DNS DaemonSets use schedulable=true as a placement selector.
// Losing the kubelet heartbeat or container runtime can mark a node NotReady
// without stopping its running processes. Removing this selector match would
// make the DaemonSet controller delete both Workers, bypassing their drain.
// Retain only existing placement. Node health and the NoSchedule taint still
// block new scheduling. Disk pressure and explicit role removal remain distinct.
func retainDataPlanePlacementWhileNotReady(node NodeState) bool {
	labels := node.Labels
	if labels[runtimepkg.NodeSchedulableLabelKey] != "true" ||
		(labels[runtimepkg.EdgeRoleLabelKey] != runtimepkg.NodeRoleLabelValue && labels[runtimepkg.DNSRoleLabelKey] != runtimepkg.NodeRoleLabelValue) ||
		kubeNodeConditionStatus(node, ConditionDiskPressure) == "true" {
		return false
	}
	for _, condition := range node.Conditions {
		if strings.EqualFold(strings.TrimSpace(condition.Type), ConditionReady) {
			switch NormalizeConditionStatus(condition.Status) {
			case "unknown":
				return condition.Reason == "NodeStatusUnknown"
			case "false":
				return condition.Reason == "KubeletNotReady"
			}
			return false
		}
	}
	return false
}

func kubeNodeConditionStatus(node NodeState, conditionType string) string {
	for _, condition := range node.Conditions {
		if strings.EqualFold(strings.TrimSpace(condition.Type), conditionType) {
			return NormalizeConditionStatus(condition.Status)
		}
	}
	return "unknown"
}

func RuntimeNodePatch(node NodeState, runtimeObj model.Runtime, machine *model.Machine) (map[string]any, bool) {
	healthy := nodeSchedulingHealthy(node)
	retainPlacement := retainDataPlanePlacementWhileNotReady(node) &&
		(!HasSavedMachinePolicy(machine) || machine.Policy.AllowEdge || machine.Policy.AllowDNS)
	labelsPatch, labelsChanged := runtimeNodeLabelsPatch(node.Labels, healthy, retainPlacement, runtimeObj, machine)
	taints, taintsChanged := buildRuntimeNodeTaintsForHealth(node.Taints, healthy, runtimeObj)
	if !labelsChanged && !taintsChanged {
		return nil, false
	}

	patch := map[string]any{}
	if labelsChanged {
		patch["metadata"] = map[string]any{"labels": labelsPatch}
	}
	if taintsChanged {
		patch["spec"] = map[string]any{"taints": taints}
	}
	return patch, true
}

func runtimeNodeLabelsPatch(current map[string]string, healthy, retainPlacement bool, runtimeObj model.Runtime, machine *model.Machine) (map[string]any, bool) {
	desired := runtimepkg.JoinNodeLabelMap(runtimeObj)
	if desiredRuntimeNodeAppRole(runtimeObj, machine) {
		desired[runtimepkg.AppRuntimeRoleLabelKey] = runtimepkg.NodeRoleLabelValue
	}
	applyNodeHealthLabels(desired, healthy)
	patch := map[string]any{}
	changed := false
	for _, key := range managedRuntimeNodeLabelKeys() {
		if retainPlacement && key == runtimepkg.NodeSchedulableLabelKey {
			continue
		}
		currentValue, hasCurrent := "", false
		if current != nil {
			currentValue, hasCurrent = current[key]
		}
		desiredValue, hasDesired := desired[key]
		switch {
		case hasDesired:
			patch[key] = desiredValue
			if !hasCurrent || currentValue != desiredValue {
				changed = true
			}
		case hasCurrent:
			patch[key] = nil
			changed = true
		}
	}
	return patch, changed
}

func desiredRuntimeNodeAppRole(runtimeObj model.Runtime, machine *model.Machine) bool {
	if HasSavedMachinePolicy(machine) {
		return machine.Policy.AllowAppRuntime || machine.Policy.AllowSharedPool
	}
	return true
}

func buildRuntimeNodeTaintsForHealth(current []Taint, healthy bool, runtimeObj model.Runtime) ([]Taint, bool) {
	normalizedCurrent := NormalizeTaints(current)
	desiredTenantTaint, hasDesiredTenantTaint := desiredRuntimeNodeTenantTaint(runtimeObj)
	desiredHealthTaint, hasDesiredHealthTaint := desiredNodeHealthTaint(healthy)

	next := make([]Taint, 0, len(normalizedCurrent)+1)
	desiredPresent := false
	healthPresent := false
	for _, taint := range normalizedCurrent {
		switch taint.Key {
		case runtimepkg.TenantTaintKey:
			if hasDesiredTenantTaint && !desiredPresent && kubeNodeTaintEqual(taint, desiredTenantTaint) {
				next = append(next, desiredTenantTaint)
				desiredPresent = true
			}
		case runtimepkg.NodeUnhealthyTaintKey:
			if hasDesiredHealthTaint && !healthPresent && kubeNodeTaintEqual(taint, desiredHealthTaint) {
				next = append(next, desiredHealthTaint)
				healthPresent = true
			}
		default:
			next = append(next, taint)
		}
	}
	if hasDesiredTenantTaint && !desiredPresent {
		next = append(next, desiredTenantTaint)
	}
	if hasDesiredHealthTaint && !healthPresent {
		next = append(next, desiredHealthTaint)
	}

	return next, !kubeNodeTaintSlicesEqual(normalizedCurrent, next)
}

func desiredRuntimeNodeTenantTaint(runtimeObj model.Runtime) (Taint, bool) {
	if strings.TrimSpace(runtimeObj.TenantID) == "" || model.NormalizeRuntimePoolMode(runtimeObj.Type, runtimeObj.PoolMode) == model.RuntimePoolModeInternalShared {
		return Taint{}, false
	}
	return Taint{
		Key:    runtimepkg.TenantTaintKey,
		Value:  runtimeObj.TenantID,
		Effect: "NoSchedule",
	}, true
}

func NormalizeTaints(in []Taint) []Taint {
	if len(in) == 0 {
		return nil
	}
	out := make([]Taint, 0, len(in))
	for _, taint := range in {
		normalized := Taint{
			Key:    strings.TrimSpace(taint.Key),
			Value:  strings.TrimSpace(taint.Value),
			Effect: strings.TrimSpace(taint.Effect),
		}
		if normalized.Key == "" {
			continue
		}
		out = append(out, normalized)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func kubeNodeTaintEqual(left, right Taint) bool {
	return left.Key == right.Key && left.Value == right.Value && left.Effect == right.Effect
}

func kubeNodeTaintSlicesEqual(left, right []Taint) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if !kubeNodeTaintEqual(left[index], right[index]) {
			return false
		}
	}
	return true
}

func managedRuntimeNodeLabelKeys() []string {
	return []string{
		runtimepkg.RuntimeIDLabelKey,
		runtimepkg.TenantIDLabelKey,
		runtimepkg.NodeModeLabelKey,
		runtimepkg.SharedPoolLabelKey,
		runtimepkg.AppRuntimeRoleLabelKey,
		runtimepkg.NodeSchedulableLabelKey,
		runtimepkg.NodeHealthLabelKey,
	}
}

func HasSavedMachinePolicy(machine *model.Machine) bool {
	return machine != nil && strings.TrimSpace(machine.ID) != ""
}

func NormalizeConditionStatus(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "true":
		return "true"
	case "false":
		return "false"
	default:
		return "unknown"
	}
}
