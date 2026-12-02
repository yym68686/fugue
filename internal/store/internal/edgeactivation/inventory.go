package edgeactivation

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"fugue/internal/model"
)

func NormalizeNodeForRead(node *model.EdgeNode) {
	if node == nil {
		return
	}
	node.ID = NormalizeID(node.ID)
	node.EdgeGroupID = NormalizeGroupID(node.EdgeGroupID)
	node.WorkloadMode = model.NormalizeEdgeWorkloadMode(node.WorkloadMode)
	if node.WorkloadMode == "" {
		node.WorkloadMode = model.EdgeWorkloadModeStatic
	}
	node.CanaryState = model.NormalizeEdgeCanaryState(node.CanaryState)
	if node.CanaryState == "" {
		if node.WorkloadMode == model.EdgeWorkloadModeDynamic {
			node.CanaryState = model.EdgeCanaryStateJoined
		} else {
			node.CanaryState = model.EdgeCanaryStateActive
		}
	}
	if node.CanaryWeight <= 0 {
		if node.WorkloadMode == model.EdgeWorkloadModeDynamic && node.CanaryState == model.EdgeCanaryStateCanary {
			node.CanaryWeight = 1
		} else if node.CanaryState == model.EdgeCanaryStateActive {
			node.CanaryWeight = 100
		}
	}
	node.PublicProbeStatus = model.NormalizeEdgePublicProbeStatus(node.PublicProbeStatus)
	if node.PublicProbeStatus == "" {
		node.PublicProbeStatus = model.EdgePublicProbeStatusUnknown
	}
	node.Region = normalizeEdgeMetadataValue(node.Region)
	node.Country = normalizeEdgeMetadataValue(node.Country)
	node.PublicHostname = NormalizeHostname(node.PublicHostname)
	node.Status = model.NormalizeEdgeHealthStatus(strings.TrimSpace(node.Status))
	if node.Status == "" {
		node.Status = model.EdgeHealthUnknown
	}
	if node.CaddyRouteCount < 0 {
		node.CaddyRouteCount = 0
	}
}

func GroupSummaries(groups []model.EdgeGroup, nodes []model.EdgeNode, edgeGroupID string) []model.EdgeGroup {
	groupIDs := make(map[string]struct{}, len(groups)+len(nodes))
	for _, group := range groups {
		id := NormalizeGroupID(group.ID)
		if id == "" || (edgeGroupID != "" && id != edgeGroupID) {
			continue
		}
		groupIDs[id] = struct{}{}
	}
	for _, node := range nodes {
		id := NormalizeGroupID(node.EdgeGroupID)
		if id == "" || (edgeGroupID != "" && id != edgeGroupID) {
			continue
		}
		groupIDs[id] = struct{}{}
	}
	out := make([]model.EdgeGroup, 0, len(groupIDs))
	for id := range groupIDs {
		out = append(out, edgeGroupSummary(id, groups, nodes))
	}
	sortEdgeGroups(out)
	return out
}

func edgeGroupSummary(edgeGroupID string, groups []model.EdgeGroup, nodes []model.EdgeNode) model.EdgeGroup {
	edgeGroupID = NormalizeGroupID(edgeGroupID)
	now := time.Now().UTC()
	group := model.EdgeGroup{
		ID:        edgeGroupID,
		CreatedAt: now,
		UpdatedAt: now,
	}
	for _, existing := range groups {
		if NormalizeGroupID(existing.ID) != edgeGroupID {
			continue
		}
		group = existing
		group.ID = edgeGroupID
		break
	}
	for _, node := range nodes {
		NormalizeNodeForRead(&node)
		if node.EdgeGroupID != edgeGroupID {
			continue
		}
		group.NodeCount++
		if node.Healthy && !node.Draining && node.Status == model.EdgeHealthHealthy {
			group.HealthyNodeCount++
		}
		if node.LastSeenAt != nil && (group.LastSeenAt == nil || node.LastSeenAt.After(*group.LastSeenAt)) {
			t := *node.LastSeenAt
			group.LastSeenAt = &t
		}
		if strings.TrimSpace(group.Region) == "" {
			group.Region = node.Region
		}
		if strings.TrimSpace(group.Country) == "" {
			group.Country = node.Country
		}
	}
	group.HasHealthyNodes = group.HealthyNodeCount > 0
	if group.Status == "" {
		switch {
		case group.HasHealthyNodes:
			group.Status = model.EdgeHealthHealthy
		case group.NodeCount > 0:
			group.Status = model.EdgeHealthUnhealthy
		default:
			group.Status = model.EdgeHealthUnknown
		}
	}
	return group
}

func RedactNode(node model.EdgeNode) model.EdgeNode {
	NormalizeNodeForRead(&node)
	node.TokenHash = ""
	return node
}

func sortEdgeNodes(nodes []model.EdgeNode) {
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].EdgeGroupID != nodes[j].EdgeGroupID {
			return nodes[i].EdgeGroupID < nodes[j].EdgeGroupID
		}
		return nodes[i].ID < nodes[j].ID
	})
}

func sortEdgeGroups(groups []model.EdgeGroup) {
	sort.Slice(groups, func(i, j int) bool {
		return groups[i].ID < groups[j].ID
	})
}

func AggregateActiveNodes(instances []model.EdgeNodeInstance, epochs []model.EdgeActiveEpoch, groups []model.EdgeGroup, edgeGroupID string) ([]model.EdgeNode, []model.EdgeGroup, error) {
	epochByGroup := make(map[string]model.EdgeActiveEpoch, len(epochs))
	for _, raw := range epochs {
		epoch, err := NormalizeEpoch(raw)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: invalid active epoch", ErrNotReady)
		}
		if _, exists := epochByGroup[epoch.EdgeGroupID]; exists {
			return nil, nil, fmt.Errorf("%w: ambiguous active epoch", ErrNotReady)
		}
		epochByGroup[epoch.EdgeGroupID] = epoch
	}
	byEdgeID := make(map[string][]model.EdgeNodeInstance)
	instanceGroups := make(map[string]struct{})
	for _, raw := range instances {
		instance, err := NormalizeStoredInstance(raw)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: invalid edge instance", ErrNotReady)
		}
		if edgeGroupID != "" && instance.EdgeGroupID != edgeGroupID {
			continue
		}
		if instance.Slot == LegacySlot {
			continue
		}
		instanceGroups[instance.EdgeGroupID] = struct{}{}
		epoch, ok := epochByGroup[instance.EdgeGroupID]
		if !ok || !MatchesEpoch(instance, epoch) {
			continue
		}
		byEdgeID[instance.EdgeID] = append(byEdgeID[instance.EdgeID], instance)
	}
	for instanceGroupID := range instanceGroups {
		if _, ok := epochByGroup[instanceGroupID]; !ok {
			return nil, nil, fmt.Errorf("%w: active epoch missing for %s", ErrNotReady, instanceGroupID)
		}
	}
	nodes := make([]model.EdgeNode, 0, len(byEdgeID))
	for _, candidates := range byEdgeID {
		sort.Slice(candidates, func(i, j int) bool {
			iMature := candidates[i].HealthStateSince.After(candidates[i].CreatedAt)
			jMature := candidates[j].HealthStateSince.After(candidates[j].CreatedAt)
			if iMature != jMature {
				return iMature
			}
			if iMature && !candidates[i].CreatedAt.Equal(candidates[j].CreatedAt) {
				// Once a replacement has completed the required health transition,
				// its physical UID fences older same-epoch processes. A late old
				// heartbeat can be audited but can never retake route authority.
				return candidates[i].CreatedAt.After(candidates[j].CreatedAt)
			}
			if candidates[i].LastHeartbeatAt.Equal(candidates[j].LastHeartbeatAt) {
				return InstanceKey(candidates[i]) > InstanceKey(candidates[j])
			}
			return candidates[i].LastHeartbeatAt.After(candidates[j].LastHeartbeatAt)
		})
		selected := candidates[0]
		node := selected.Node
		node.ID = selected.EdgeID
		node.EdgeGroupID = selected.EdgeGroupID
		node.Healthy = selected.EffectiveHealthy && !selected.Node.Draining
		if node.Healthy && model.NormalizeEdgeHealthStatus(node.Status) != model.EdgeHealthDegraded {
			node.Status = model.EdgeHealthHealthy
		} else if model.NormalizeEdgeHealthStatus(node.Status) == model.EdgeHealthHealthy {
			node.Status = model.EdgeHealthUnhealthy
		}
		nodes = append(nodes, RedactNode(node))
	}

	healthyByGroup := make(map[string]int)
	for _, node := range nodes {
		if node.Healthy && !node.Draining {
			healthyByGroup[node.EdgeGroupID]++
		}
	}
	for index := range nodes {
		epoch := epochByGroup[nodes[index].EdgeGroupID]
		if healthyByGroup[nodes[index].EdgeGroupID] >= epoch.MinHealthyInstances {
			continue
		}
		nodes[index].Healthy = false
		nodes[index].Status = model.EdgeHealthUnhealthy
		nodes[index].LastError = fmt.Sprintf("active epoch has %d/%d stable healthy instances", healthyByGroup[nodes[index].EdgeGroupID], epoch.MinHealthyInstances)
	}
	sortEdgeNodes(nodes)
	return nodes, GroupSummaries(groups, nodes, edgeGroupID), nil
}
