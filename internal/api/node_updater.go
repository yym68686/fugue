package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"fugue/internal/api/internal/edgeidentity"
	"fugue/internal/api/internal/nodeinstaller"
	"fugue/internal/appimages"
	"fugue/internal/httpx"
	"fugue/internal/imagecachegraph"
	"fugue/internal/model"
	"fugue/internal/model/edgecohort"
	"fugue/internal/noderesourcepolicy"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store"
)

const (
	staleNodeUpdateTaskTimeout      = 2 * time.Hour
	imageCachePruneDeleteTaskMaxAge = 45 * time.Minute
	nodeRepairTaskMaxAge            = 45 * time.Minute
)

func (s *Server) handleNodeUpdaterInstallScript(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/x-shellscript; charset=utf-8")
	_, _ = fmt.Fprint(w, s.nodeUpdaterInstallScript(s.publicInstallAPIBaseURL(r)))
}

func (s *Server) handleNodeUpdaterEnroll(w http.ResponseWriter, r *http.Request) {
	req, wantsEnv, err := decodeNodeUpdaterEnrollRequest(r)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	updater, token, err := s.store.EnrollNodeUpdater(
		req.NodeKey,
		coalesceNodeName(req.NodeName, req.RuntimeName),
		req.Endpoint,
		req.Labels,
		req.MachineName,
		req.MachineFingerprint,
		req.UpdaterVersion,
		req.JoinScriptVersion,
		req.Capabilities,
	)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(model.Principal{
		ActorType: model.ActorTypeNodeKey,
		ActorID:   updater.NodeKeyID,
		TenantID:  updater.TenantID,
	}, "node_updater.enroll", "node_updater", updater.ID, updater.TenantID, map[string]string{
		"cluster_node_name": updater.ClusterNodeName,
		"runtime_id":        updater.RuntimeID,
	})
	if wantsEnv {
		writeNodeUpdaterEnrollEnv(w, updater, token)
		return
	}
	httpx.WriteJSON(w, http.StatusCreated, map[string]any{
		"node_updater": updater,
		"token":        token,
	})
}

func (s *Server) handleNodeUpdaterHeartbeat(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	req, wantsEnv, err := decodeNodeUpdaterHeartbeatRequest(r)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	updater, err := s.store.UpdateNodeUpdaterHeartbeat(principal.ActorID, model.NodeUpdater{
		Labels:              req.Labels,
		Capabilities:        req.Capabilities,
		UpdaterVersion:      req.UpdaterVersion,
		JoinScriptVersion:   req.JoinScriptVersion,
		K3SVersion:          req.K3SVersion,
		K3SServer:           req.K3SServer,
		K3SFallbackServers:  req.K3SFallbackServers,
		RegistryMirror:      req.RegistryMirror,
		LabelsHash:          req.LabelsHash,
		TaintsHash:          req.TaintsHash,
		EdgeEnvGeneration:   req.EdgeEnvGeneration,
		DNSEnvGeneration:    req.DNSEnvGeneration,
		ConfigHash:          req.ConfigHash,
		DiscoveryGeneration: req.DiscoveryGeneration,
		OS:                  req.OS,
		Arch:                req.Arch,
		LastError:           req.LastError,
	})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	var deepHealth *model.NodeDeepHealthResult
	if req.DeepHealth != nil {
		report := *req.DeepHealth
		report.NodeUpdaterID = updater.ID
		report.ClusterNodeName = updater.ClusterNodeName
		report.RuntimeID = updater.RuntimeID
		report.MachineID = updater.MachineID
		saved, err := s.store.RecordNodeDeepHealthResult(report)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		deepHealth = &saved
		if saved.QuarantineState != "" && saved.QuarantineState != model.NodeQuarantineStateClear {
			s.appendAudit(principal, "node.deep_health.quarantine_observed", "node_updater", updater.ID, updater.TenantID, map[string]string{
				"cluster_node":      saved.ClusterNodeName,
				"quarantine_state":  saved.QuarantineState,
				"quarantine_reason": saved.QuarantineReason,
				"overall_status":    saved.OverallStatus,
				"observed_only":     "true",
			})
		}
	}
	if wantsEnv {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintf(w, "FUGUE_NODE_UPDATER_ID=%s\n", shellQuote(updater.ID))
		fmt.Fprintf(w, "FUGUE_NODE_UPDATER_STATUS=%s\n", shellQuote(updater.Status))
		if deepHealth != nil {
			fmt.Fprintf(w, "FUGUE_NODE_DEEP_HEALTH_STATUS=%s\n", shellQuote(deepHealth.OverallStatus))
			fmt.Fprintf(w, "FUGUE_NODE_QUARANTINE_STATE=%s\n", shellQuote(deepHealth.QuarantineState))
			fmt.Fprintf(w, "FUGUE_NODE_QUARANTINE_REASON=%s\n", shellQuote(deepHealth.QuarantineReason))
		}
		return
	}
	response := map[string]any{"node_updater": updater}
	if deepHealth != nil {
		response["deep_health"] = deepHealth
	}
	httpx.WriteJSON(w, http.StatusOK, response)
}

func (s *Server) handleGetNodeUpdaterDesiredState(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if principal.ActorType != model.ActorTypeNodeUpdater {
		httpx.WriteError(w, http.StatusForbidden, "node updater credentials required")
		return
	}
	state, err := s.nodeUpdaterDesiredState(r.Context(), r, principal)
	if err != nil {
		if errors.Is(err, errDiscoveryRoutesUnavailable) {
			w.Header().Set("Cache-Control", "no-store")
			s.log.Printf("node updater desired state unavailable: %v", errDiscoveryRoutesUnavailable)
			httpx.WriteError(w, http.StatusServiceUnavailable, errDiscoveryRoutesUnavailable.Error())
		} else {
			s.writeStoreError(w, err)
		}
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"desired_state": state})
}

func (s *Server) nodeUpdaterDesiredState(ctx context.Context, r *http.Request, principal model.Principal) (model.NodeUpdaterDesiredState, error) {
	defer s.observeOperation("node-desired-state")()
	updater, err := s.nodeUpdaterByPrincipal(principal)
	if err != nil {
		return model.NodeUpdaterDesiredState{}, err
	}
	discovery, err := s.deriveDiscoveryBundle(r.WithContext(ctx), discoveryBundlePrincipal())
	if err != nil {
		return model.NodeUpdaterDesiredState{}, err
	}
	var nodePolicy *model.ClusterNodePolicyStatus
	warnings := []string{}
	statuses, err := s.loadClusterNodePolicyStatuses(ctx, principal)
	if err != nil {
		warnings = append(warnings, err.Error())
	} else {
		for i := range statuses {
			if strings.EqualFold(strings.TrimSpace(statuses[i].NodeName), strings.TrimSpace(updater.ClusterNodeName)) {
				status := statuses[i]
				nodePolicy = &status
				break
			}
		}
		if nodePolicy == nil {
			warnings = append(warnings, "node policy not found for current cluster node")
		}
	}
	edgeCredential, edgeWarnings, err := s.nodeUpdaterEdgeCredential(r, updater, nodePolicy)
	if err != nil {
		return model.NodeUpdaterDesiredState{}, err
	}
	nodePolicy = nodeUpdaterPolicyWithEdgeCredentialLabels(nodePolicy, edgeCredential)
	warnings = append(warnings, edgeWarnings...)
	clusterRejoin, rejoinWarnings := s.nodeUpdaterClusterRejoin(ctx, principal, updater)
	warnings = append(warnings, rejoinWarnings...)
	return model.NodeUpdaterDesiredState{
		GeneratedAt:           time.Now().UTC(),
		NodeUpdaterGeneration: model.NodeUpdaterCurrentVersion,
		NodeUpdater:           updater,
		DiscoveryBundle:       discovery,
		NodePolicy:            nodePolicy,
		EdgeCredential:        edgeCredential,
		ClusterRejoin:         clusterRejoin,
		Warnings:              warnings,
	}, nil
}

func (s *Server) nodeUpdaterEdgeCredential(r *http.Request, updater model.NodeUpdater, nodePolicy *model.ClusterNodePolicyStatus) (*model.NodeUpdaterEdgeCredential, []string, error) {
	labels := updater.Labels
	if nodePolicy != nil && len(nodePolicy.Labels) > 0 {
		labels = nodePolicy.Labels
	}
	// Initial scheduling is gated on credential installation, so observed
	// Kubernetes labels may intentionally lack Edge metadata at this point.
	// Use only this authenticated updater's saved administrator enrollment.
	if machine, err := s.store.GetMachineByClusterNodeName(updater.ClusterNodeName); err == nil && machine.ID == updater.MachineID && machine.Policy.AllowEdge && machine.Labels[model.MachineEdgeEnrollmentLabel] != "" {
		labels = cloneStringMap(labels)
		if labels == nil {
			labels = map[string]string{}
		}
		labels[runtimepkg.EdgeGroupIDLabelKey] = machine.Labels[runtimepkg.EdgeGroupIDLabelKey]
		labels[runtimepkg.EdgeWorkloadLabelKey] = machine.Labels[runtimepkg.EdgeWorkloadLabelKey]
		labels[runtimepkg.EdgeRoleLabelKey] = runtimepkg.NodeRoleLabelValue
		if nodePolicy != nil {
			clone := *nodePolicy
			clone.Labels = cloneStringMap(nodePolicy.Labels)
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
	region := strings.TrimSpace(firstNodeLabel(labels, "topology.kubernetes.io/region", "failure-domain.beta.kubernetes.io/region"))
	edgeGroupID := derivedEdgeGroupIDForLabels(labels)
	if country == "" && publicIP != "" {
		geoCountry, source, err := lookupCountryCodeForPublicIP(r.Context(), publicIP)
		if err != nil {
			warnings = append(warnings, "edge credential location metadata inference failed: "+err.Error())
		} else {
			country = geoCountry
			warnings = append(warnings, "edge credential location metadata inferred from public IP via "+source)
		}
	}
	if edgeGroupID == "" || edgeGroupID == defaultEdgeGroupID {
		if node, _, err := s.store.GetEdgeNode(edgeID); err == nil {
			edgeGroupID = strings.TrimSpace(node.EdgeGroupID)
			s.edgeIdentity.RecordNodeLookup(edgeidentity.LookupMatched)
			if edgeGroupID != "" {
				warnings = append(warnings, "edge credential reused explicit edge group from identity")
			}
		} else if errors.Is(err, store.ErrNotFound) {
			s.edgeIdentity.RecordNodeLookup(edgeidentity.LookupMissing)
			warnings = append(warnings, "edge credential identity not found")
		} else {
			s.edgeIdentity.RecordNodeLookup(edgeidentity.LookupError)
			warnings = append(warnings, "edge credential inventory lookup failed")
		}
	}
	if edgeGroupID == "" || edgeGroupID == defaultEdgeGroupID {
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
		DesiredStateURL: strings.TrimRight(s.publicInstallAPIBaseURL(r), "/") + "/v1/edge/nodes/" + edgeID + "/desired-state",
	}
	if strings.Contains(publicIP, ":") {
		credential.PublicIPv6 = publicIP
	} else {
		credential.PublicIPv4 = publicIP
	}
	reportedTokenPrefix := nodeUpdaterEdgeEnvGenerationTokenPrefix(updater.EdgeEnvGeneration)
	needsToken := reportedTokenPrefix == ""
	if existing, _, err := s.store.GetEdgeNode(edgeID); err == nil {
		credential.TokenPrefix = existing.TokenPrefix
		existingPrefix := strings.TrimSpace(existing.TokenPrefix)
		if workloadMode == runtimepkg.EdgeWorkloadStaticValue {
			if existingPrefix == "" {
				warnings = append(warnings, "edge credential token not issued: static edge token is managed outside node-updater")
			}
			return credential, warnings, nil
		}
		if existing.EdgeGroupID != edgeGroupID {
			return nil, nil, fmt.Errorf("%w: Edge credential authority differs from node enrollment", store.ErrInvalidInput)
		}
		if existing.WorkloadMode != workloadMode {
			if existing.Healthy || existing.LastHeartbeatAt != nil || existing.RouteBundleVersion != "" {
				return nil, nil, fmt.Errorf("%w: established Edge credentials require an explicit migration", store.ErrInvalidInput)
			}
			needsToken = true
		}
		if existingPrefix == "" || !strings.EqualFold(reportedTokenPrefix, existingPrefix) {
			needsToken = true
		}
	} else if errors.Is(err, store.ErrNotFound) {
		if workloadMode == runtimepkg.EdgeWorkloadStaticValue {
			warnings = append(warnings, "edge credential token not issued: static edge token is managed outside node-updater")
			return credential, warnings, nil
		}
		needsToken = true
	} else {
		return nil, nil, err
	}
	if needsToken {
		node, token, err := s.store.CreateEdgeNodeToken(model.EdgeNode{
			ID:           edgeID,
			EdgeGroupID:  edgeGroupID,
			WorkloadMode: workloadMode,
			CanaryState:  model.EdgeCanaryStateJoined,
			CanaryWeight: 1,
			Region:       region,
			Country:      country,
			PublicIPv4:   credential.PublicIPv4,
			PublicIPv6:   credential.PublicIPv6,
			Status:       model.EdgeHealthUnknown,
		})
		if err != nil {
			return nil, nil, err
		}
		credential.Token = token
		credential.TokenPrefix = node.TokenPrefix
	}
	return credential, warnings, nil
}

func nodeUpdaterEdgeWorkloadMode(labels map[string]string, nodePolicy *model.ClusterNodePolicyStatus) string {
	if mode := normalizeNodeUpdaterEdgeWorkloadMode(labels[runtimepkg.EdgeWorkloadLabelKey]); mode != "" {
		return mode
	}
	if nodePolicy != nil && nodePolicy.Policy != nil {
		policy := nodePolicy.Policy
		if policy.AllowDNS || policy.EffectiveDNS {
			return runtimepkg.EdgeWorkloadStaticValue
		}
		if model.NormalizeMachineDedicatedMode(firstNonEmptyString(policy.DedicatedMode, policy.EffectiveDedicatedMode)) == model.MachineDedicatedModeEdge {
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

func normalizeNodeUpdaterEdgeWorkloadMode(raw string) string {
	switch strings.TrimSpace(strings.ToLower(raw)) {
	case runtimepkg.EdgeWorkloadStaticValue:
		return runtimepkg.EdgeWorkloadStaticValue
	case runtimepkg.EdgeWorkloadDynamicValue:
		return runtimepkg.EdgeWorkloadDynamicValue
	default:
		return ""
	}
}

func nodeUpdaterEdgeEnvGenerationTokenPrefix(generation string) string {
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

func nodeUpdaterPolicyWithEdgeCredentialLabels(nodePolicy *model.ClusterNodePolicyStatus, credential *model.NodeUpdaterEdgeCredential) *model.ClusterNodePolicyStatus {
	if nodePolicy == nil || credential == nil {
		return nodePolicy
	}
	out := *nodePolicy
	out.Labels = cloneStringMap(nodePolicy.Labels)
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
	edgePublicIP := strings.TrimSpace(firstNonEmptyString(credential.PublicIPv4, credential.PublicIPv6))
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

func (s *Server) nodeUpdaterByPrincipal(principal model.Principal) (model.NodeUpdater, error) {
	updaters, err := s.store.ListNodeUpdaters(principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		return model.NodeUpdater{}, err
	}
	for _, updater := range updaters {
		if strings.EqualFold(strings.TrimSpace(updater.ID), strings.TrimSpace(principal.ActorID)) {
			return updater, nil
		}
	}
	return model.NodeUpdater{}, store.ErrNotFound
}

func (s *Server) handleListNodeUpdaters(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	updaters, err := s.store.ListNodeUpdaters(principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"node_updaters": updaters})
}

func (s *Server) handleCreateNodeUpdateTask(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	var req struct {
		NodeUpdaterID   string            `json:"node_updater_id"`
		ClusterNodeName string            `json:"cluster_node_name"`
		RuntimeID       string            `json:"runtime_id"`
		Type            string            `json:"type"`
		Payload         map[string]string `json:"payload"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	task, err := s.store.CreateNodeUpdateTask(principal, req.NodeUpdaterID, req.ClusterNodeName, req.RuntimeID, req.Type, req.Payload)
	if err != nil {
		s.writeNodeUpdateTaskAdmissionError(w, err)
		return
	}
	s.appendAudit(principal, "node_update_task.create", "node_update_task", task.ID, task.TenantID, map[string]string{
		"type":              task.Type,
		"node_updater_id":   task.NodeUpdaterID,
		"cluster_node_name": task.ClusterNodeName,
	})
	httpx.WriteJSON(w, http.StatusCreated, map[string]any{"task": task})
}

func (s *Server) handleListNodeUpdateTasks(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	options := store.NodeUpdateTaskListOptions{TaskID: r.URL.Query().Get("task_id"), Summary: r.URL.Query().Get("details") == "false"}
	if raw := r.URL.Query().Get("limit"); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil || limit < 1 || limit > 1000 {
			httpx.WriteError(w, http.StatusBadRequest, "limit must be between 1 and 1000")
			return
		}
		options.Limit = limit
	}
	tasks, err := s.store.ListNodeUpdateTasksWithOptions(
		principal.TenantID,
		principal.IsPlatformAdmin(),
		r.URL.Query().Get("node_updater_id"),
		r.URL.Query().Get("status"),
		options,
	)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"tasks": tasks})
}

func (s *Server) handleNodeUpdaterTasks(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	limit := parsePositiveInt(r.URL.Query().Get("limit"), 10)
	if _, err := s.store.FailStaleRunningNodeUpdateTasks(principal.ActorID, staleNodeUpdateTaskTimeout); err != nil {
		s.writeStoreError(w, err)
		return
	}
	tasks, err := s.store.ListPendingNodeUpdateTasks(principal.ActorID, limit)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("format")), "env") {
		writeNodeUpdateTaskEnv(w, s.nodeUpdateTaskForDelivery(firstNodeUpdateTask(tasks)))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"tasks": tasks})
}

func (s *Server) handleNodeUpdaterClaimTask(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	current, err := s.store.GetNodeUpdateTaskForUpdater(r.PathValue("id"), principal.ActorID)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if reason, err := s.refuseUnsafeNodeUpdateTaskClaim(r, current); err != nil {
		s.writeStoreError(w, err)
		return
	} else if reason != "" {

		// Changed eligibility is an expected replan outcome, not an I/O failure.
		if current.Type == model.NodeUpdateTaskTypePruneImageCache && (strings.Contains(reason, "latest prune plan") || strings.Contains(reason, "recompute a fresh plan") || strings.Contains(reason, "protected by")) {
			canceled, err := s.store.CancelNodeUpdateTask(current.ID, principal.ActorID, "deferred_plan_changed: "+reason)
			if err != nil {
				s.writeStoreError(w, err)
				return
			}
			s.appendNodeUpdateTaskMaintenanceAudit(principal, canceled)
			httpx.WriteError(w, http.StatusConflict, reason)
			return
		}
		failed, failErr := s.store.FailNodeUpdateTask(current.ID, principal.ActorID, "node update task refused before execution", reason)
		if failErr != nil {
			s.writeStoreError(w, failErr)
			return
		}
		s.appendNodeUpdateTaskMaintenanceAudit(principal, failed)
		httpx.WriteError(w, http.StatusConflict, reason)
		return
	}
	task, err := s.store.ClaimNodeUpdateTask(r.PathValue("id"), principal.ActorID)
	if err != nil {
		s.writeNodeUpdateTaskAdmissionError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"task": task})
}

// Dependency admission can join the missing dependency's ErrNotFound with
// ErrConflict. The task/target may still exist: preserve that distinction from
// a plain lookup failure without changing error precedence for other APIs.
func (s *Server) writeNodeUpdateTaskAdmissionError(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrConflict) {
		httpx.WriteError(w, http.StatusConflict, "resource conflict")
		return
	}
	s.writeStoreError(w, err)
}

func (s *Server) refuseUnsafeNodeUpdateTaskClaim(r *http.Request, task model.NodeUpdateTask) (string, error) {
	if task.Type == model.NodeUpdateTaskTypeRefreshJoinConfig && task.Payload["pod_capacity_mode"] != "" {
		if task.CreatedAt.IsZero() || time.Since(task.CreatedAt) > nodeRepairTaskMaxAge {
			return "pod capacity task expired; enqueue a fresh plan", nil
		}
		updater, err := s.nodeUpdaterByPrincipal(mustPrincipal(r))
		if err != nil {
			return "", err
		}
		version, err := strconv.Atoi(strings.TrimPrefix(updater.UpdaterVersion, "v"))
		if err != nil || version < 41 {
			return "pod capacity policy requires node updater v41 or newer", nil
		}
		if !nodeUpdatePayloadBool(task.Payload["dry_run"]) && !nodeUpdatePayloadBool(task.Payload["allow_restart"]) {
			return "pod capacity policy requires allow_restart=true outside dry-run", nil
		}
	}
	if task.Type == model.NodeUpdateTaskTypeReplicateAppImage {
		return s.refuseUnsafeReplicateAppImageTaskClaim(task)
	}
	if nodeUpdateTaskIsRepair(task.Type) {
		return refuseUnsafeNodeRepairTaskClaim(task), nil
	}
	if task.Type != model.NodeUpdateTaskTypePruneImageCache {
		return "", nil
	}
	if !nodeUpdatePayloadBool(task.Payload["allow_delete"]) || nodeUpdatePayloadBool(task.Payload["dry_run"]) {
		return "", nil
	}
	targets, err := imageCachePruneTaskValidationTargets(task.Payload)
	if err != nil {
		return "", err
	}
	if len(targets) == 0 {
		if strings.TrimSpace(task.Payload["prune_reason"]) == "image-cache-orphan" && nodeUpdatePayloadBool(task.Payload["include_unreferenced_blobs"]) {
			plan, err := s.computeImageCachePrunePlanWithOptions(r, model.ImageCachePrunePlanFilter{
				NodeID:          task.MachineID,
				ClusterNodeName: task.ClusterNodeName,
				RuntimeID:       task.RuntimeID,
				Mode:            model.ImageCachePruneModeDelete,
			}, imageCachePrunePlanOptions{skipNodeUpdateTaskID: task.ID})
			if err != nil {
				return "", err
			}
			if plan.CandidateBlobCount > 0 || plan.CandidateBlobBytes > 0 {
				if reason := imageCacheOrphanDigestRefusal(task.Payload, plan); reason != "" {
					return reason, nil
				}
				return "", nil
			}
			return "refuse prune-image-cache delete task before execution: latest plan has no unreferenced blob candidates", nil
		}
		if strings.TrimSpace(task.Payload["prune_reason"]) == "image-cache-orphan" {
			return "refuse prune-image-cache delete task before execution: orphan delete task has no explicit targets_json", nil
		}
		return "", nil
	}
	if !task.CreatedAt.IsZero() && time.Since(task.CreatedAt) > imageCachePruneDeleteTaskMaxAge {
		return fmt.Sprintf("refuse prune-image-cache delete task before execution: task age %s exceeds %s; recompute a fresh plan", time.Since(task.CreatedAt).Round(time.Second), imageCachePruneDeleteTaskMaxAge), nil
	}
	plan, err := s.computeImageCachePrunePlanWithOptions(r, model.ImageCachePrunePlanFilter{
		NodeID:          task.MachineID,
		ClusterNodeName: task.ClusterNodeName,
		RuntimeID:       task.RuntimeID,
		Mode:            model.ImageCachePruneModeDelete,
	}, imageCachePrunePlanOptions{skipNodeUpdateTaskID: task.ID})
	if err != nil {
		return "", err
	}
	if reason := imageCacheOrphanDigestRefusal(task.Payload, plan); reason != "" {
		return reason, nil
	}
	for _, target := range targets {
		candidate, ok := imageCachePrunePlanCandidateForTaskTarget(plan.Candidates, target)
		if !ok {
			return fmt.Sprintf("refuse prune-image-cache delete task before execution: target %s is not present in the latest prune plan for node %s; it is stale or protected by current control-plane state", target.String(), firstNonEmptyImageAPIString(task.ClusterNodeName, task.MachineID, task.RuntimeID)), nil
		}
		if unsafe := imageCacheAutomaticDeleteUnsafeCandidateReason(candidate.Reason); unsafe != "" {
			return fmt.Sprintf("refuse prune-image-cache delete task before execution: target %s now has unsafe candidate reason %q", target.String(), candidate.Reason), nil
		}
		if candidate.Protected {
			return fmt.Sprintf("refuse prune-image-cache delete task before execution: target %s is protected by %q", target.String(), candidate.SkipReason), nil
		}
	}
	return "", nil
}

func imageCacheOrphanDigestRefusal(payload map[string]string, plan model.ImageCachePrunePlan) string {
	raw := strings.TrimSpace(payload["unreferenced_blob_digests"])
	if raw == "" {
		return ""
	}
	var digests []string
	if json.Unmarshal([]byte(raw), &digests) != nil {
		return "refuse prune-image-cache: invalid orphan digest set"
	}
	admitted := make(map[string]struct{}, len(plan.UnreferencedBlobs))
	for _, blob := range plan.UnreferencedBlobs {
		admitted[blob.Digest] = struct{}{}
	}
	for _, digest := range digests {
		if _, ok := admitted[digest]; !ok {
			return "refuse prune-image-cache: orphan digest is stale or protected in latest plan"
		}
	}
	return ""
}

func nodeUpdateTaskIsRepair(taskType string) bool {
	switch taskType {
	case model.NodeUpdateTaskTypeRepairManagedIPTables,
		model.NodeUpdateTaskTypeRefreshDesiredState,
		model.NodeUpdateTaskTypeReloadLKGBundle,
		model.NodeUpdateTaskTypeRestartStatelessNodeService,
		model.NodeUpdateTaskTypeRunDeepHealth,
		model.NodeUpdateTaskTypeReconcileHostZRAM,
		model.NodeUpdateTaskTypeReconcileHostJournaldPolicy, noderesourcepolicy.TaskType:
		return true
	default:
		return false
	}
}

func refuseUnsafeNodeRepairTaskClaim(task model.NodeUpdateTask) string {
	if !task.CreatedAt.IsZero() && time.Since(task.CreatedAt) > nodeRepairTaskMaxAge {
		return fmt.Sprintf("refuse node repair task before execution: task age %s exceeds %s; recompute a fresh repair plan", time.Since(task.CreatedAt).Round(time.Second), nodeRepairTaskMaxAge)
	}
	if task.Type == model.NodeUpdateTaskTypeRepairManagedIPTables && !nodeUpdatePayloadBool(task.Payload["dry_run"]) && !nodeUpdatePayloadBool(task.Payload["allow_delete"]) {
		return "refuse managed iptables repair before execution: non-dry-run requires allow_delete=true"
	}
	if task.Type == model.NodeUpdateTaskTypeRestartStatelessNodeService {
		service := strings.TrimSpace(task.Payload["service"])
		switch service {
		case "fugue-edge.service", "fugue-dns.service", "fugue-node-dns-escape-hatch.service", "fugue-node-updater.timer":
			return ""
		default:
			return "refuse stateless node service restart before execution: service is not in the Fugue managed allowlist"
		}
	}
	if task.Type == model.NodeUpdateTaskTypeReconcileHostZRAM && !nodeUpdatePayloadBool(task.Payload["allow_restart"]) {
		return "refuse host zram reconciliation before execution: allow_restart=true is required"
	}
	if task.Type == model.NodeUpdateTaskTypeReconcileHostJournaldPolicy && !nodeUpdatePayloadBool(task.Payload["dry_run"]) {
		if !nodeUpdatePayloadBool(task.Payload["allow_delete"]) {
			return "refuse host journald policy reconciliation before execution: non-dry-run requires allow_delete=true"
		}
		if !nodeUpdatePayloadBool(task.Payload["allow_restart"]) {
			return "refuse host journald policy reconciliation before execution: non-dry-run requires allow_restart=true"
		}
	}
	return ""
}

func (s *Server) refuseUnsafeReplicateAppImageTaskClaim(task model.NodeUpdateTask) (string, error) {
	imageID := strings.TrimSpace(task.Payload["image_id"])
	if imageID == "" {
		return "", nil
	}
	image, err := s.store.GetImage(imageID, "", true)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return "refuse replicate-app-image task before execution: image no longer exists", nil
		}
		return "", err
	}
	priority := strings.TrimSpace(task.Payload["priority"])
	if priority != model.ImageReplicationPriorityDeployBlocking {
		switch strings.TrimSpace(image.LifecycleState) {
		case model.ImageLifecycleDeleting, model.ImageLifecycleDeleted, model.ImageLifecycleLost:
			return "refuse replicate-app-image task before execution: image generation is no longer eligible for replication", nil
		}
	}
	replicationTaskID := strings.TrimSpace(task.Payload["replication_task_id"])
	if replicationTaskID == "" {
		return "", nil
	}
	tasks, err := s.store.ListImageReplicationTasks(model.ImageReplicationTaskFilter{ImageID: imageID, PlatformAdmin: true})
	if err != nil {
		return "", err
	}
	for _, replicationTask := range tasks {
		if replicationTask.ID != replicationTaskID {
			continue
		}
		switch strings.TrimSpace(replicationTask.Status) {
		case model.ImageReplicationTaskStatusPending, model.ImageReplicationTaskStatusRunning:
			return "", nil
		default:
			return "refuse replicate-app-image task before execution: linked replication task is no longer pending", nil
		}
	}
	return "refuse replicate-app-image task before execution: linked replication task no longer exists", nil
}

type imageCachePruneTaskValidationTarget struct {
	Repo     string `json:"repo"`
	Target   string `json:"target"`
	Digest   string `json:"digest"`
	ImageRef string `json:"image_ref"`
}

func (target imageCachePruneTaskValidationTarget) String() string {
	if strings.TrimSpace(target.ImageRef) != "" {
		return strings.TrimSpace(target.ImageRef)
	}
	if strings.TrimSpace(target.Repo) != "" && strings.TrimSpace(target.Digest) != "" {
		return strings.Trim(strings.TrimSpace(target.Repo), "/") + "@" + strings.TrimSpace(target.Digest)
	}
	if strings.TrimSpace(target.Repo) != "" && strings.TrimSpace(target.Target) != "" {
		return strings.Trim(strings.TrimSpace(target.Repo), "/") + ":" + strings.TrimSpace(target.Target)
	}
	return strings.TrimSpace(target.Digest)
}

func imageCachePruneTaskValidationTargets(payload map[string]string) ([]imageCachePruneTaskValidationTarget, error) {
	out := []imageCachePruneTaskValidationTarget{}
	if raw := strings.TrimSpace(payload["targets_json"]); raw != "" {
		var targets []imageCachePruneTaskValidationTarget
		if err := json.Unmarshal([]byte(raw), &targets); err != nil {
			return nil, fmt.Errorf("decode image-cache prune targets_json: %w", err)
		}
		out = append(out, targets...)
	}
	if imageRef := strings.TrimSpace(payload["image_ref"]); imageRef != "" || strings.TrimSpace(payload["digest"]) != "" {
		out = append(out, imageCachePruneTaskValidationTarget{
			ImageRef: imageRef,
			Digest:   strings.TrimSpace(payload["digest"]),
		})
	}
	return out, nil
}

func imageCachePrunePlanCandidateForTaskTarget(candidates []model.ImageCachePruneCandidate, target imageCachePruneTaskValidationTarget) (model.ImageCachePruneCandidate, bool) {
	targetKeys := manifestReferenceKeys(target.Repo, target.Target, target.Digest, target.ImageRef)
	if len(targetKeys) == 0 {
		targetKeys = imageReferenceKeys(target.ImageRef, target.Digest)
	}
	for _, candidate := range candidates {
		if target.Digest != "" && candidate.Digest != target.Digest {
			continue
		}
		candidateKeys := manifestReferenceKeys(candidate.Repo, candidate.Target, candidate.Digest, candidate.ImageRef)
		if keySetContainsAny(keySetFromValues(candidateKeys), targetKeys...) {
			return candidate, true
		}
	}
	return model.ImageCachePruneCandidate{}, false
}

func keySetFromValues(values []string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		out[value] = struct{}{}
	}
	return out
}

func imageCacheAutomaticDeleteUnsafeCandidateReason(reason string) string {
	switch {
	case imagecachegraph.AutomaticDeleteReasonSafe(reason):
		return ""
	case strings.TrimSpace(reason) == "":
		return "missing candidate reason"
	default:
		return "unsafe candidate reason " + reason
	}
}

func nodeUpdatePayloadBool(value string) bool {
	switch strings.TrimSpace(strings.ToLower(value)) {
	case "1", "true", "yes", "y", "on":
		return true
	default:
		return false
	}
}

func (s *Server) handleNodeUpdaterLogTask(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	message, err := decodeNodeUpdaterMessage(r)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	task, err := s.store.AppendNodeUpdateTaskLog(r.PathValue("id"), principal.ActorID, message)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"task": task})
}

func (s *Server) handleNodeUpdaterCompleteTask(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	req, err := decodeNodeUpdaterCompleteRequest(r)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	current, err := s.store.GetNodeUpdateTaskForUpdater(r.PathValue("id"), principal.ActorID)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if reason, err := s.validateNodeImageTaskCompletion(current, req.Status, req.ErrorMessage); err != nil {
		s.writeStoreError(w, err)
		return
	} else if reason != "" {
		httpx.WriteError(w, http.StatusConflict, reason)
		return
	}
	task, err := s.store.CompleteNodeUpdateTask(r.PathValue("id"), principal.ActorID, req.Status, req.Message, req.ErrorMessage)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendNodeUpdateTaskMaintenanceAudit(principal, task)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"task": task})
}

// validateNodeImageTaskCompletion closes the acknowledgement loop for image
// replication. A node task may be marked completed only after the control
// plane has accepted a Present replica with the exact image digest. This keeps
// a successful shell command from masking a dropped/failed report.
func (s *Server) validateNodeImageTaskCompletion(task model.NodeUpdateTask, requestedStatus, errorMessage string) (string, error) {
	if task.Type != model.NodeUpdateTaskTypeReplicateAppImage {
		return "", nil
	}
	replicationTaskID := strings.TrimSpace(task.Payload["replication_task_id"])
	if replicationTaskID == "" {
		return "", nil
	}
	status := strings.TrimSpace(strings.ToLower(requestedStatus))
	if status != model.NodeUpdateTaskStatusCompleted && status != model.NodeUpdateTaskStatusFailed {
		return "", nil
	}
	replicationTasks, err := s.store.ListImageReplicationTasks(model.ImageReplicationTaskFilter{PlatformAdmin: true})
	if err != nil {
		return "", err
	}
	var linked *model.ImageReplicationTask
	for index := range replicationTasks {
		if replicationTasks[index].ID == replicationTaskID {
			linked = &replicationTasks[index]
			break
		}
	}
	if linked == nil {
		return "replication task acknowledgement is missing", nil
	}
	if status == model.NodeUpdateTaskStatusFailed {
		linked.Status = model.ImageReplicationTaskStatusFailed
		linked.LastError = strings.TrimSpace(errorMessage)
		now := time.Now().UTC()
		linked.CompletedAt = &now
		if _, err := s.store.UpsertImageReplicationTask(*linked); err != nil && !errors.Is(err, store.ErrConflict) {
			return "", err
		}
		return "", nil
	}
	image, err := s.store.GetImage(linked.ImageID, "", true)
	if err != nil {
		return "", err
	}
	wantDigest := store.CanonicalImageDigest(image.CanonicalDigest)
	if wantDigest == "" {
		return "completed replication has no canonical image digest", nil
	}
	switch strings.TrimSpace(linked.Status) {
	case "", model.ImageReplicationTaskStatusPending, model.ImageReplicationTaskStatusRunning, model.ImageReplicationTaskStatusCompleted:
	default:
		return "linked replication task is already terminal without a successful acknowledgement", nil
	}
	replicas, err := s.store.ListImageReplicas(model.ImageReplicaFilter{
		ImageID:       linked.ImageID,
		PlatformAdmin: true,
	})
	if err != nil {
		return "", err
	}
	for _, replica := range replicas {
		if replica.Status != model.ImageReplicaStatusPresent {
			continue
		}
		targetNodeID := strings.TrimSpace(linked.TargetNodeID)
		if targetNodeID == "" {
			targetNodeID = strings.TrimSpace(task.MachineID)
		}
		targetRuntimeID := strings.TrimSpace(linked.TargetRuntimeID)
		if targetRuntimeID == "" {
			targetRuntimeID = strings.TrimSpace(task.RuntimeID)
		}
		targetClusterNodeName := strings.TrimSpace(linked.TargetClusterNodeName)
		if targetClusterNodeName == "" {
			targetClusterNodeName = strings.TrimSpace(task.ClusterNodeName)
		}
		if targetNodeID != "" && strings.TrimSpace(replica.NodeID) != targetNodeID {
			continue
		}
		if targetRuntimeID != "" && strings.TrimSpace(replica.RuntimeID) != targetRuntimeID {
			continue
		}
		if targetClusterNodeName != "" && strings.TrimSpace(replica.ClusterNodeName) != targetClusterNodeName {
			continue
		}
		if store.CanonicalImageDigest(replica.Digest) != wantDigest {
			continue
		}
		if linked.Status != model.ImageReplicationTaskStatusCompleted {
			linked.Status = model.ImageReplicationTaskStatusCompleted
			linked.LastError = ""
			now := time.Now().UTC()
			linked.CompletedAt = &now
			if _, err := s.store.UpsertImageReplicationTask(*linked); err != nil && !errors.Is(err, store.ErrConflict) {
				return "", err
			}
		}
		return "", nil
	}
	return "replication task cannot complete before a control-plane-confirmed Present replica with the canonical digest is recorded", nil
}

func (s *Server) appendNodeUpdateTaskMaintenanceAudit(principal model.Principal, task model.NodeUpdateTask) {
	action := ""
	switch task.Type {
	case model.NodeUpdateTaskTypePruneImageCache:
		if task.Status == model.NodeUpdateTaskStatusCompleted && taskPayloadTruthy(task.Payload, "dry_run") {
			action = "image_cache_orphan_prune_dry_run_completed"
		} else if task.Status == model.NodeUpdateTaskStatusCompleted && taskPayloadTruthy(task.Payload, "allow_delete") {
			action = "image_cache_orphan_prune_delete_completed"
		} else if task.Status == model.NodeUpdateTaskStatusFailed {
			action = "image_cache_orphan_prune_failed"
		}
	case model.NodeUpdateTaskTypeDecommissionLocalPV:
		if task.Status == model.NodeUpdateTaskStatusCompleted && taskPayloadTruthy(task.Payload, "dry_run") {
			action = "localpv_decommission_dry_run_completed"
		} else if task.Status == model.NodeUpdateTaskStatusCompleted && taskPayloadTruthy(task.Payload, "allow_delete") {
			action = "localpv_decommission_completed"
		} else if task.Status == model.NodeUpdateTaskStatusFailed {
			action = "localpv_decommission_refused"
		}
	case noderesourcepolicy.TaskType:
		action = "host_inotify_policy_" + task.Status
	case model.NodeUpdateTaskTypeReconcileHostJournaldPolicy:
		if task.Status == model.NodeUpdateTaskStatusCompleted && taskPayloadTruthy(task.Payload, "dry_run") {
			action = "host_journald_policy_dry_run_completed"
		} else if task.Status == model.NodeUpdateTaskStatusCompleted {
			action = "host_journald_policy_reconciled"
		} else if task.Status == model.NodeUpdateTaskStatusFailed {
			action = "host_journald_policy_failed"
		}
	case model.NodeUpdateTaskTypeRepairManagedIPTables,
		model.NodeUpdateTaskTypeRefreshDesiredState,
		model.NodeUpdateTaskTypeReloadLKGBundle,
		model.NodeUpdateTaskTypeRestartStatelessNodeService,
		model.NodeUpdateTaskTypeRunDeepHealth,
		model.NodeUpdateTaskTypeReconcileHostZRAM:
		if task.Status == model.NodeUpdateTaskStatusCompleted {
			action = "node_repair_completed"
			if taskPayloadTruthy(task.Payload, "dry_run") {
				action = "node_repair_dry_run_completed"
			}
		} else if task.Status == model.NodeUpdateTaskStatusFailed {
			action = "node_repair_failed"
		}
	default:
		return
	}
	if action == "" {
		return
	}
	metadata := map[string]string{
		"task_id":           task.ID,
		"task_type":         task.Type,
		"status":            task.Status,
		"node_updater_id":   task.NodeUpdaterID,
		"node_id":           task.MachineID,
		"cluster_node_name": task.ClusterNodeName,
		"runtime_id":        task.RuntimeID,
		"dry_run":           task.Payload["dry_run"],
		"allow_delete":      task.Payload["allow_delete"],
	}
	for _, key := range []string{
		"prune_plan_id",
		"max_delete_bytes",
		"min_manifest_age",
		"include_unreferenced_blobs",
		"unreferenced_blob_digests",
		"candidate_blob_count",
		"candidate_blob_bytes",
		"expected_image_size_bytes",
		"expected_lv_count",
		"expected_bound_pv_count",
		"allow_localpv_decommission",
		"repair_id",
		"repair_action",
		"policy_hash",
		"max_retention_sec",
		"system_max_use",
		"safety_class",
		"dry_run",
		"allow_delete",
		"allow_restart",
		"pod_capacity_mode",
		"service",
		"mode",
		"size_percent",
		"min_node_bytes",
		"min_bytes",
		"max_bytes",
		"after_probe",
	} {
		if value := strings.TrimSpace(task.Payload[key]); value != "" {
			metadata[key] = value
		}
	}
	if task.ResultMessage != "" {
		metadata["result_message"] = truncateAuditValue(task.ResultMessage, 600)
	}
	if task.ErrorMessage != "" {
		metadata["error_message"] = truncateAuditValue(task.ErrorMessage, 600)
	}
	s.appendAudit(principal, action, "node_update_task", task.ID, task.TenantID, metadata)
}

func taskPayloadTruthy(payload map[string]string, key string) bool {
	switch strings.TrimSpace(strings.ToLower(payload[key])) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func truncateAuditValue(value string, limit int) string {
	value = strings.TrimSpace(value)
	if limit <= 0 || len(value) <= limit {
		return value
	}
	return value[:limit] + "...truncated"
}

type nodeUpdaterEnrollRequest struct {
	NodeKey            string            `json:"node_key"`
	NodeName           string            `json:"node_name"`
	RuntimeName        string            `json:"runtime_name"`
	MachineName        string            `json:"machine_name"`
	MachineFingerprint string            `json:"machine_fingerprint"`
	Endpoint           string            `json:"endpoint"`
	Labels             map[string]string `json:"labels"`
	UpdaterVersion     string            `json:"updater_version"`
	JoinScriptVersion  string            `json:"join_script_version"`
	Capabilities       []string          `json:"capabilities"`
}

type nodeUpdaterHeartbeatRequest struct {
	Labels              map[string]string           `json:"labels"`
	Capabilities        []string                    `json:"capabilities"`
	UpdaterVersion      string                      `json:"updater_version"`
	JoinScriptVersion   string                      `json:"join_script_version"`
	K3SVersion          string                      `json:"k3s_version"`
	K3SServer           string                      `json:"k3s_server"`
	K3SFallbackServers  string                      `json:"k3s_fallback_servers"`
	RegistryMirror      string                      `json:"registry_mirror"`
	LabelsHash          string                      `json:"labels_hash"`
	TaintsHash          string                      `json:"taints_hash"`
	EdgeEnvGeneration   string                      `json:"edge_env_generation"`
	DNSEnvGeneration    string                      `json:"dns_env_generation"`
	ConfigHash          string                      `json:"config_hash"`
	DiscoveryGeneration string                      `json:"discovery_generation"`
	OS                  string                      `json:"os"`
	Arch                string                      `json:"arch"`
	LastError           string                      `json:"last_error"`
	DeepHealth          *model.NodeDeepHealthResult `json:"deep_health,omitempty"`
}

func decodeNodeUpdaterEnrollRequest(r *http.Request) (nodeUpdaterEnrollRequest, bool, error) {
	if strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "application/x-www-form-urlencoded") {
		if err := r.ParseForm(); err != nil {
			return nodeUpdaterEnrollRequest{}, false, err
		}
		return nodeUpdaterEnrollRequest{
			NodeKey:            r.Form.Get("node_key"),
			NodeName:           r.Form.Get("node_name"),
			RuntimeName:        r.Form.Get("runtime_name"),
			MachineName:        r.Form.Get("machine_name"),
			MachineFingerprint: r.Form.Get("machine_fingerprint"),
			Endpoint:           r.Form.Get("endpoint"),
			Labels:             parseCSVLabels(r.Form.Get("labels")),
			UpdaterVersion:     r.Form.Get("updater_version"),
			JoinScriptVersion:  r.Form.Get("join_script_version"),
			Capabilities:       parseCSVList(r.Form.Get("capabilities")),
		}, true, nil
	}
	var req nodeUpdaterEnrollRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		return nodeUpdaterEnrollRequest{}, false, err
	}
	return req, false, nil
}

func decodeNodeUpdaterHeartbeatRequest(r *http.Request) (nodeUpdaterHeartbeatRequest, bool, error) {
	if strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "application/x-www-form-urlencoded") {
		if err := r.ParseForm(); err != nil {
			return nodeUpdaterHeartbeatRequest{}, false, err
		}
		return nodeUpdaterHeartbeatRequest{
			Labels:              parseCSVLabels(r.Form.Get("labels")),
			Capabilities:        parseCSVList(r.Form.Get("capabilities")),
			UpdaterVersion:      r.Form.Get("updater_version"),
			JoinScriptVersion:   r.Form.Get("join_script_version"),
			K3SVersion:          r.Form.Get("k3s_version"),
			K3SServer:           r.Form.Get("k3s_server"),
			K3SFallbackServers:  r.Form.Get("k3s_fallback_servers"),
			RegistryMirror:      r.Form.Get("registry_mirror"),
			LabelsHash:          r.Form.Get("labels_hash"),
			TaintsHash:          r.Form.Get("taints_hash"),
			EdgeEnvGeneration:   r.Form.Get("edge_env_generation"),
			DNSEnvGeneration:    r.Form.Get("dns_env_generation"),
			ConfigHash:          r.Form.Get("config_hash"),
			DiscoveryGeneration: r.Form.Get("discovery_generation"),
			OS:                  r.Form.Get("os"),
			Arch:                r.Form.Get("arch"),
			LastError:           r.Form.Get("last_error"),
		}, true, nil
	}
	var req nodeUpdaterHeartbeatRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		return nodeUpdaterHeartbeatRequest{}, false, err
	}
	return req, false, nil
}

func decodeNodeUpdaterMessage(r *http.Request) (string, error) {
	if strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "application/x-www-form-urlencoded") {
		if err := r.ParseForm(); err != nil {
			return "", err
		}
		return r.Form.Get("message"), nil
	}
	var req struct {
		Message string `json:"message"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		return "", err
	}
	return req.Message, nil
}

func decodeNodeUpdaterCompleteRequest(r *http.Request) (struct {
	Status       string `json:"status"`
	Message      string `json:"message"`
	ErrorMessage string `json:"error_message"`
}, error) {
	var req struct {
		Status       string `json:"status"`
		Message      string `json:"message"`
		ErrorMessage string `json:"error_message"`
	}
	if strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "application/x-www-form-urlencoded") {
		if err := r.ParseForm(); err != nil {
			return req, err
		}
		req.Status = r.Form.Get("status")
		req.Message = r.Form.Get("message")
		req.ErrorMessage = r.Form.Get("error_message")
		return req, nil
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		return req, err
	}
	return req, nil
}

func writeNodeUpdaterEnrollEnv(w http.ResponseWriter, updater model.NodeUpdater, token string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusCreated)
	fmt.Fprintf(w, "FUGUE_NODE_UPDATER_ID=%s\n", shellQuote(updater.ID))
	fmt.Fprintf(w, "FUGUE_NODE_UPDATER_TOKEN=%s\n", shellQuote(token))
	fmt.Fprintf(w, "FUGUE_NODE_UPDATER_STATUS=%s\n", shellQuote(updater.Status))
	fmt.Fprintf(w, "FUGUE_NODE_UPDATER_RUNTIME_ID=%s\n", shellQuote(updater.RuntimeID))
	fmt.Fprintf(w, "FUGUE_NODE_UPDATER_CLUSTER_NODE_NAME=%s\n", shellQuote(updater.ClusterNodeName))
}

func (s *Server) nodeUpdateTaskForDelivery(task *model.NodeUpdateTask) *model.NodeUpdateTask {
	if task == nil || len(task.Payload) == 0 {
		return task
	}
	switch task.Type {
	case model.NodeUpdateTaskTypePrepullAppImages, model.NodeUpdateTaskTypeReplicateAppImage, model.NodeUpdateTaskTypeVerifyImageCache:
	default:
		return task
	}
	normalized := *task
	normalized.Payload = cloneStringMap(task.Payload)
	for _, key := range []string{"images", "image_ref"} {
		value := strings.TrimSpace(normalized.Payload[key])
		if value == "" {
			continue
		}
		normalized.Payload[key] = s.nodeUpdaterPrepullImageRefsForDelivery(value)
	}
	return &normalized
}

func (s *Server) nodeUpdaterPrepullImageRefsForDelivery(raw string) string {
	parts := strings.Fields(strings.NewReplacer(",", " ").Replace(raw))
	if len(parts) == 0 {
		return strings.TrimSpace(raw)
	}
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		out = append(out, s.nodeUpdaterPrepullImageRefForDelivery(part))
	}
	return strings.Join(out, ",")
}

func (s *Server) nodeUpdaterPrepullImageRefForDelivery(imageRef string) string {
	imageRef = strings.TrimSpace(imageRef)
	if s == nil || imageRef == "" {
		return imageRef
	}
	managedRef := strings.TrimSpace(appimages.ManagedRegistryRefFromRuntimeImageRef(imageRef, s.registryPushBase, s.registryPullBase))
	if managedRef == "" {
		return imageRef
	}
	runtimeRef := strings.TrimSpace(appimages.RuntimeImageRefFromManagedRef(managedRef, s.registryPushBase, s.registryPullBase))
	if runtimeRef == "" {
		return imageRef
	}
	return runtimeRef
}

func writeNodeUpdateTaskEnv(w http.ResponseWriter, task *model.NodeUpdateTask) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if task == nil {
		fmt.Fprintf(w, "FUGUE_NODE_UPDATE_TASK_ID=''\n")
		return
	}
	fmt.Fprintf(w, "FUGUE_NODE_UPDATE_TASK_ID=%s\n", shellQuote(task.ID))
	fmt.Fprintf(w, "FUGUE_NODE_UPDATE_TASK_TYPE=%s\n", shellQuote(task.Type))
	keys := make([]string, 0, len(task.Payload))
	for key := range task.Payload {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		envKey := "FUGUE_NODE_UPDATE_TASK_" + envKeyName(key)
		fmt.Fprintf(w, "%s=%s\n", envKey, shellQuote(task.Payload[key]))
	}
}

func firstNodeUpdateTask(tasks []model.NodeUpdateTask) *model.NodeUpdateTask {
	if len(tasks) == 0 {
		return nil
	}
	return &tasks[0]
}

func parseCSVList(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	out := []string{}
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func parsePositiveInt(raw string, fallback int) int {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		return fallback
	}
	return value
}

func envKeyName(key string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(key) {
		switch {
		case r >= 'a' && r <= 'z':
			b.WriteRune(r - ('a' - 'A'))
		case r >= 'A' && r <= 'Z':
			b.WriteRune(r)
		case r >= '0' && r <= '9':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return strings.Trim(b.String(), "_")
}

func (s *Server) nodeUpdaterInstallScript(apiBase string) string {
	return nodeinstaller.Render(apiBase, discoveryEnvPythonPrelude, nodeResourcePolicyPython)
}
