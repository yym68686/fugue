package edgeidentity

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"

	"fugue/internal/edgetopology"
	"fugue/internal/model"
	"fugue/internal/model/edgecohort"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store/contract"
	"fugue/internal/trafficepoch"
)

type NodeCredentialStore interface {
	GetMachineByClusterNodeName(string) (model.Machine, error)
	GetEdgeNode(string) (model.EdgeNode, model.EdgeGroup, error)
	IssueNodeUpdaterEdgeToken(context.Context, contract.NodeUpdaterEdgeToken) (prefix, token string, err error)
}

type CountryLookup func(ctx context.Context, publicIP string) (country, source string, err error)

func (o *Observations) NodeUpdaterCredential(ctx context.Context, apiBase string, updater model.NodeUpdater, nodePolicy *model.ClusterNodePolicyStatus, store NodeCredentialStore, countryLookup CountryLookup) (*model.NodeUpdaterEdgeCredential, []string, error) {
	labels := updater.Labels
	if nodePolicy != nil && len(nodePolicy.Labels) > 0 {
		labels = nodePolicy.Labels
	}
	// Initial scheduling is gated on credential installation, so observed
	// Kubernetes labels may intentionally lack Edge metadata at this point.
	// Use only this authenticated updater's saved administrator enrollment.
	if machine, err := store.GetMachineByClusterNodeName(updater.ClusterNodeName); err == nil && machine.ID == updater.MachineID && machine.Policy.AllowEdge && machine.Labels[model.MachineEdgeEnrollmentLabel] != "" {
		labels = maps.Clone(labels)
		if labels == nil {
			labels = map[string]string{}
		}
		labels[runtimepkg.EdgeGroupIDLabelKey] = machine.Labels[runtimepkg.EdgeGroupIDLabelKey]
		labels[runtimepkg.EdgeWorkloadLabelKey] = machine.Labels[runtimepkg.EdgeWorkloadLabelKey]
		labels[runtimepkg.EdgeRoleLabelKey] = runtimepkg.NodeRoleLabelValue
		if nodePolicy != nil {
			clone := *nodePolicy
			clone.Labels = maps.Clone(nodePolicy.Labels)
			if clone.Labels == nil {
				clone.Labels = map[string]string{}
			}
			clone.Labels[edgecohort.PhaseLabel] = machine.Labels[edgecohort.PhaseLabel]
			*nodePolicy = clone
		}
	}
	if !nodeUpdaterPolicyAllowsEdge(labels, nodePolicy) {
		return nil, nil, nil
	}
	edgeID := strings.TrimSpace(updater.ClusterNodeName)
	if edgeID == "" {
		return nil, []string{"edge credential not issued: cluster node name is empty"}, nil
	}
	warnings := []string{}
	publicIP := strings.TrimSpace(labels["fugue.io/public-ip"])
	country := strings.ToLower(strings.TrimSpace(labels["fugue.io/location-country-code"]))
	region := strings.TrimSpace(firstLabel(labels, "topology.kubernetes.io/region", "failure-domain.beta.kubernetes.io/region"))
	edgeGroupID := GroupIDForLabels(labels)
	if country == "" && publicIP != "" {
		geoCountry, source, err := countryLookup(ctx, publicIP)
		if err != nil {
			warnings = append(warnings, "edge credential location metadata inference failed: "+err.Error())
		} else {
			country = geoCountry
			warnings = append(warnings, "edge credential location metadata inferred from public IP via "+source)
		}
	}
	if edgeGroupID == "" || edgeGroupID == trafficepoch.DefaultEdgeGroupID {
		if node, _, err := store.GetEdgeNode(edgeID); err == nil {
			edgeGroupID = strings.TrimSpace(node.EdgeGroupID)
			o.RecordNodeLookup(LookupMatched)
			if edgeGroupID != "" {
				warnings = append(warnings, "edge credential reused explicit edge group from identity")
			}
		} else if errors.Is(err, contract.ErrNotFound) {
			o.RecordNodeLookup(LookupMissing)
			warnings = append(warnings, "edge credential identity not found")
		} else {
			o.RecordNodeLookup(LookupError)
			warnings = append(warnings, "edge credential inventory lookup failed")
		}
	}
	if edgeGroupID == "" || edgeGroupID == trafficepoch.DefaultEdgeGroupID {
		warnings = append(warnings, "edge credential not issued: missing explicit edge group identity")
		return nil, warnings, nil
	}
	workloadMode := nodeUpdaterEdgeWorkloadMode(labels, nodePolicy)
	credential := &model.NodeUpdaterEdgeCredential{
		EdgeID:          edgeID,
		EdgeGroupID:     edgeGroupID,
		WorkloadMode:    workloadMode,
		Country:         country,
		Region:          region,
		DesiredStateURL: strings.TrimRight(apiBase, "/") + "/v1/edge/nodes/" + edgeID + "/desired-state",
	}
	if strings.Contains(publicIP, ":") {
		credential.PublicIPv6 = publicIP
	} else {
		credential.PublicIPv4 = publicIP
	}
	reportedTokenPrefix := NodeUpdaterTokenPrefix(updater.EdgeEnvGeneration)
	needsToken := reportedTokenPrefix == ""
	var found bool
	if existing, _, err := store.GetEdgeNode(edgeID); err == nil {
		found = true
		credential.TokenPrefix = existing.TokenPrefix
		existingPrefix := strings.TrimSpace(existing.TokenPrefix)
		if workloadMode == runtimepkg.EdgeWorkloadStaticValue {
			if existingPrefix == "" {
				warnings = append(warnings, "edge credential token not issued: static edge token is managed outside node-updater")
			}
			return credential, warnings, nil
		}
		if existing.EdgeGroupID != edgeGroupID {
			return nil, nil, fmt.Errorf("%w: Edge credential authority differs from node enrollment", contract.ErrInvalidInput)
		}
		if existing.WorkloadMode != workloadMode {
			if existing.Healthy || existing.LastHeartbeatAt != nil || existing.RouteBundleVersion != "" {
				return nil, nil, fmt.Errorf("%w: established Edge credentials require an explicit migration", contract.ErrInvalidInput)
			}
			needsToken = true
		}
		if existingPrefix == "" || !strings.EqualFold(reportedTokenPrefix, existingPrefix) {
			needsToken = true
		}
	} else if errors.Is(err, contract.ErrNotFound) {
		if workloadMode == runtimepkg.EdgeWorkloadStaticValue {
			warnings = append(warnings, "edge credential token not issued: static edge token is managed outside node-updater")
			return credential, warnings, nil
		}
		needsToken = true
	} else {
		return nil, nil, err
	}
	if needsToken {
		prefix, token, err := store.IssueNodeUpdaterEdgeToken(ctx, contract.NodeUpdaterEdgeToken{
			EdgeID:              edgeID,
			GroupID:             edgeGroupID,
			Region:              region,
			Country:             country,
			PublicIPv4:          credential.PublicIPv4,
			PublicIPv6:          credential.PublicIPv6,
			Existing:            found,
			ObservedTokenPrefix: credential.TokenPrefix,
		})
		if err != nil {
			return nil, nil, err
		}
		credential.Token = token
		credential.TokenPrefix = prefix
	}
	return credential, warnings, nil
}

func nodeUpdaterEdgeWorkloadMode(labels map[string]string, nodePolicy *model.ClusterNodePolicyStatus) string {
	if mode := model.NormalizeEdgeWorkloadMode(labels[runtimepkg.EdgeWorkloadLabelKey]); mode != "" {
		return mode
	}
	if nodePolicy != nil && nodePolicy.Policy != nil {
		policy := nodePolicy.Policy
		if policy.LightweightEdge || policy.AllowDNS || policy.EffectiveDNS {
			return runtimepkg.EdgeWorkloadStaticValue
		}
		if model.NormalizeMachineDedicatedMode(firstNonempty(policy.DedicatedMode, policy.EffectiveDedicatedMode)) == model.MachineDedicatedModeEdge {
			return runtimepkg.EdgeWorkloadDynamicValue
		}
	}
	if strings.EqualFold(strings.TrimSpace(labels[runtimepkg.DNSRoleLabelKey]), runtimepkg.NodeRoleLabelValue) {
		return runtimepkg.EdgeWorkloadStaticValue
	}
	// Ambiguous legacy edge nodes predate dynamic DaemonSets. Keep them on the
	// static public edge unless a node key, policy, or explicit label opts in.
	return runtimepkg.EdgeWorkloadStaticValue
}

func NodeUpdaterTokenPrefix(generation string) string {
	generation = strings.TrimSpace(generation)
	if generation == "" {
		return ""
	}
	parts := strings.Split(generation, ":")
	if len(parts) >= 3 && parts[0] == "v2" {
		return strings.TrimSpace(parts[1])
	}
	return ""
}

func PolicyWithCredentialLabels(nodePolicy *model.ClusterNodePolicyStatus, credential *model.NodeUpdaterEdgeCredential) *model.ClusterNodePolicyStatus {
	if nodePolicy == nil || credential == nil {
		return nodePolicy
	}
	out := *nodePolicy
	out.Labels = maps.Clone(nodePolicy.Labels)
	if out.Labels == nil {
		out.Labels = map[string]string{}
	}
	setIfEmpty := func(key, value string) {
		value = strings.TrimSpace(value)
		if key == "" || value == "" || strings.TrimSpace(out.Labels[key]) != "" {
			return
		}
		out.Labels[key] = value
	}
	edgePublicIP := firstNonempty(credential.PublicIPv4, credential.PublicIPv6)
	setIfEmpty("fugue.io/public-ip", edgePublicIP)
	setIfEmpty("topology.kubernetes.io/region", credential.Region)
	setIfEmpty("fugue.io/location-country-code", strings.ToLower(strings.TrimSpace(credential.Country)))
	setIfEmpty("fugue.io/edge-group-id", credential.EdgeGroupID)
	workloadMode := strings.TrimSpace(strings.ToLower(credential.WorkloadMode))
	if workloadMode == "" {
		workloadMode = "dynamic"
	}
	switch workloadMode {
	case "static", "dynamic":
	default:
		workloadMode = "dynamic"
	}
	setIfEmpty("fugue.io/edge-workload", workloadMode)
	if nodePolicy.Policy != nil && (nodePolicy.Policy.AllowEdge || nodePolicy.Policy.EffectiveEdge) {
		setIfEmpty("fugue.io/role.edge", "true")
	}
	if strings.TrimSpace(out.Labels["fugue.io/edge-location-status"]) == "" {
		if strings.TrimSpace(out.Labels["fugue.io/edge-group-id"]) != "" || strings.TrimSpace(out.Labels["fugue.io/location-country-code"]) != "" || workloadMode == "static" {
			out.Labels["fugue.io/edge-location-status"] = "ready"
		} else {
			out.Labels["fugue.io/edge-location-status"] = "missing_location"
		}
	}
	return &out
}

func nodeUpdaterPolicyAllowsEdge(labels map[string]string, nodePolicy *model.ClusterNodePolicyStatus) bool {
	if nodePolicy != nil && nodePolicy.Policy != nil {
		if nodePolicy.Policy.EffectiveEdge || nodePolicy.Policy.AllowEdge {
			return true
		}
		return false
	}
	return strings.EqualFold(strings.TrimSpace(labels["fugue.io/role.edge"]), "true")
}

func GroupIDForLabels(labels map[string]string) string {
	id := firstLabel(labels, runtimepkg.EdgeGroupIDLabelKey, "edge_group_id", "edgeGroupID")
	if edgetopology.ValidAuthorityID(id) {
		return id
	}
	return trafficepoch.DefaultEdgeGroupID
}

func firstLabel(labels map[string]string, keys ...string) string {
	for _, key := range keys {
		if value := strings.TrimSpace(labels[key]); value != "" {
			return value
		}
	}
	return ""
}

func firstNonempty(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}
