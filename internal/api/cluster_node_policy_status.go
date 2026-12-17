package api

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"fugue/internal/api/internal/nodepolicy"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/store"
)

const clusterNodeFilesystemPressureHighWatermarkPercent = 85.0

func (s *Server) handleListClusterNodePolicies(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdminMessage(w, r, "only platform admin can inspect cluster node policy")
	if !ok {
		return
	}
	statuses, err := s.loadClusterNodePolicyStatuses(r.Context(), principal)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"node_policies": statuses})
}

func (s *Server) handleGetClusterNodePolicy(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdminMessage(w, r, "only platform admin can inspect cluster node policy")
	if !ok {
		return
	}
	nodeName := strings.TrimSpace(r.PathValue("name"))
	if nodeName == "" {
		httpx.WriteError(w, http.StatusBadRequest, "cluster node name is required")
		return
	}
	statuses, err := s.clusterNodePolicyStatuses(r.Context(), principal, nodeName)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if len(statuses) > 0 {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"node_policy": statuses[0]})
		return
	}
	s.writeStoreError(w, store.ErrNotFound)
}

func (s *Server) handleGetClusterNodePolicyStatus(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdminMessage(w, r, "only platform admin can inspect cluster node policy")
	if !ok {
		return
	}
	statuses, err := s.loadClusterNodePolicyStatuses(r.Context(), principal)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"summary":       summarizeClusterNodePolicyStatuses(statuses),
		"node_policies": statuses,
	})
}

func (s *Server) loadClusterNodePolicyStatuses(ctx context.Context, principal model.Principal) ([]model.ClusterNodePolicyStatus, error) {
	return s.clusterNodePolicyStatuses(ctx, principal, "")
}

func (s *Server) clusterNodePolicyStatuses(ctx context.Context, principal model.Principal, nodeName string) ([]model.ClusterNodePolicyStatus, error) {
	defer s.observeOperation("node-policy")()
	snapshots, err := s.loadClusterNodeInventory(ctx)
	if err != nil {
		return nil, err
	}
	runtimes, err := s.store.ListNodes(principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		return nil, err
	}
	machines, err := s.store.ListMachines(principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		return nil, err
	}
	if principal.IsPlatformAdmin() {
		machines, err = s.ensureBootstrapControlPlaneMachines(snapshots, runtimes, machines)
		if err != nil {
			return nil, err
		}
	}

	runtimeByClusterNode := buildRuntimeByClusterNodeIndex(runtimes)
	machineByRuntimeID, machineByClusterNode := buildMachineIndexes(machines)
	statuses := make([]model.ClusterNodePolicyStatus, 0, len(snapshots))
	for _, snapshot := range snapshots {
		if nodeName != "" && !strings.EqualFold(snapshot.node.Name, nodeName) {
			continue
		}
		runtimeObj, ok := runtimeByClusterNode[snapshot.node.Name]
		var runtimeForNode *model.Runtime
		if ok {
			runtimeForNode = &runtimeObj
		}
		machine, hasMachine := selectMachineForSnapshot(snapshot, runtimeForNode, machineByRuntimeID, machineByClusterNode)
		var machineForNode *model.Machine
		if hasMachine {
			machineForNode = &machine
		}
		policy := buildClusterNodePolicyView(snapshot, machineForNode, runtimeForNode)
		statuses = append(statuses, buildClusterNodePolicyStatus(snapshot, machineForNode, runtimeForNode, policy))
	}
	sort.Slice(statuses, func(i, j int) bool {
		return strings.Compare(statuses[i].NodeName, statuses[j].NodeName) < 0
	})
	return statuses, nil
}

func buildClusterNodePolicyStatus(snapshot clusterNodeSnapshot, machine *model.Machine, runtimeObj *model.Runtime, policy *model.ClusterNodePolicy) model.ClusterNodePolicyStatus {
	ready := clusterNodeConditionIsTrue(snapshot.node, clusterNodeConditionReady)
	diskPressure := clusterNodeConditionIsTrue(snapshot.node, clusterNodeConditionDisk)
	filesystemPressure, filesystemUsage, filesystemReason := clusterNodeFilesystemPressure(snapshot)
	reasons := clusterNodePolicyReconcileReasons(snapshot, machine, runtimeObj)
	out := model.ClusterNodePolicyStatus{
		NodeName:           snapshot.node.Name,
		Policy:             policy,
		Labels:             cloneStringMap(snapshot.labels),
		Taints:             clusterNodePolicyTaintViews(snapshot.taints),
		Conditions:         cloneClusterNodeConditions(snapshot.node.Conditions),
		Ready:              ready,
		DiskPressure:       diskPressure,
		FilesystemPressure: filesystemPressure,
		FilesystemUsage:    filesystemUsage,
		FilesystemReason:   filesystemReason,
		NodeSchedulable:    clusterNodeSnapshotSchedulable(snapshot),
		Reconciled:         len(reasons) == 0,
		ReconcileReasons:   reasons,
	}
	out.BlockRollout, out.GateReason = clusterNodePolicyRolloutGate(out)
	if out.BlockRollout {
		out.SuggestedFixCommand = "fugue admin cluster node-policy get " + out.NodeName
	}
	if runtimeObj != nil {
		out.RuntimeID = runtimeObj.ID
		out.TenantID = runtimeObj.TenantID
	} else if strings.TrimSpace(snapshot.runtimeID) != "" {
		out.RuntimeID = strings.TrimSpace(snapshot.runtimeID)
	}
	if nodepolicy.HasSavedMachinePolicy(machine) {
		out.MachineID = machine.ID
		if strings.TrimSpace(out.RuntimeID) == "" {
			out.RuntimeID = strings.TrimSpace(machine.RuntimeID)
		}
		if strings.TrimSpace(out.TenantID) == "" {
			out.TenantID = strings.TrimSpace(machine.TenantID)
		}
	}
	return out
}

func clusterNodePolicyRolloutGate(status model.ClusterNodePolicyStatus) (bool, string) {
	switch {
	case !status.Ready:
		ready, found := status.Conditions[clusterNodeConditionReady]
		if !found || strings.EqualFold(strings.TrimSpace(ready.Status), "Unknown") || strings.TrimSpace(ready.Status) == "" {
			return true, "node readiness unknown, workload execution unconfirmed"
		}
		return true, "node is not ready"
	case status.DiskPressure:
		return true, "node reports disk pressure"
	case !status.NodeSchedulable:
		return true, "node is not schedulable"
	case !status.Reconciled:
		return true, strings.Join(status.ReconcileReasons, "; ")
	default:
		return false, ""
	}
}

func clusterNodeFilesystemPressure(snapshot clusterNodeSnapshot) (bool, *float64, string) {
	imagePressure, imageUsage, imageReason := clusterNodeStoragePressure(
		snapshot.node.ImageFilesystem,
		"image filesystem",
	)
	if imagePressure {
		return true, imageUsage, imageReason
	}
	nodePressure, nodeUsage, nodeReason := clusterNodeStoragePressure(
		snapshot.node.EphemeralStorage,
		"node filesystem",
	)
	if nodePressure {
		return true, nodeUsage, nodeReason
	}
	if imageUsage != nil {
		return false, imageUsage, ""
	}
	return false, nodeUsage, ""
}

func clusterNodeStoragePressure(stats *model.ClusterNodeStorageStats, source string) (bool, *float64, string) {
	if stats == nil || stats.UsagePercent == nil {
		return false, nil, ""
	}
	usage := *stats.UsagePercent
	usagePtr := &usage
	if usage < clusterNodeFilesystemPressureHighWatermarkPercent {
		return false, usagePtr, ""
	}
	return true, usagePtr, fmt.Sprintf("%s usage %.1f%% is at or above %.0f%% kubelet image-gc high watermark", source, usage, clusterNodeFilesystemPressureHighWatermarkPercent)
}

func clusterNodePolicyReconcileReasons(snapshot clusterNodeSnapshot, machine *model.Machine, runtimeObj *model.Runtime) []string {
	state := nodepolicy.NodeState{
		Labels:     snapshot.labels,
		Conditions: kubeNodeConditionsFromClusterNodeConditions(snapshot.node.Conditions),
		Taints:     snapshot.taints,
	}
	drift := nodepolicy.DetectDrift(state, clusterNodeSnapshotSchedulable(snapshot), machine, runtimeObj)
	reasons := []string{}
	if drift.RuntimeLabels {
		reasons = append(reasons, "runtime labels drift from desired policy")
	}
	if drift.RuntimeTaints {
		reasons = append(reasons, "runtime taints drift from desired policy")
	}
	if drift.MachineLabels {
		reasons = append(reasons, "node policy labels drift from desired policy")
	}
	if drift.MachineTaints {
		reasons = append(reasons, "node policy taints drift from desired policy")
	}
	return reasons
}

func clusterNodePolicyTaintViews(taints []kubeNodeTaint) []model.ClusterNodeTaint {
	if len(taints) == 0 {
		return nil
	}
	out := make([]model.ClusterNodeTaint, 0, len(taints))
	for _, taint := range nodepolicy.NormalizeTaints(taints) {
		out = append(out, model.ClusterNodeTaint{
			Key:    strings.TrimSpace(taint.Key),
			Value:  strings.TrimSpace(taint.Value),
			Effect: strings.TrimSpace(taint.Effect),
		})
	}
	return out
}

func kubeNodeConditionsFromClusterNodeConditions(in map[string]model.ClusterNodeCondition) []kubeNodeCondition {
	if len(in) == 0 {
		return nil
	}
	out := make([]kubeNodeCondition, 0, len(in))
	for conditionType, condition := range in {
		conditionType = strings.TrimSpace(conditionType)
		if conditionType == "" {
			continue
		}
		out = append(out, kubeNodeCondition{
			Type:    conditionType,
			Status:  condition.Status,
			Reason:  condition.Reason,
			Message: condition.Message,
		})
	}
	return out
}

func cloneClusterNodeConditions(in map[string]model.ClusterNodeCondition) map[string]model.ClusterNodeCondition {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]model.ClusterNodeCondition, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func summarizeClusterNodePolicyStatuses(statuses []model.ClusterNodePolicyStatus) model.ClusterNodePolicyStatusSummary {
	summary := model.ClusterNodePolicyStatusSummary{Total: len(statuses)}
	for _, status := range statuses {
		if status.Reconciled {
			summary.Reconciled++
		} else {
			summary.Drifted++
		}
		if status.Ready {
			summary.Ready++
		}
		if status.DiskPressure {
			summary.DiskPressure++
		}
		if status.FilesystemPressure {
			summary.FilesystemPressure++
		}
		if !status.NodeSchedulable {
			summary.BlockedByHealth++
		}
	}
	return summary
}
