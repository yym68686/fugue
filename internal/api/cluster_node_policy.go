package api

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"fugue/internal/api/internal/nodepolicy"
	"fugue/internal/edgetopology"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/nodeplacement"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store"
)

type setClusterNodePolicyRequest struct {
	ExpectedMachineID        *string `json:"expected_machine_id"`
	LightweightEdge          *bool   `json:"lightweight_edge"`
	AllowAppRuntime          *bool   `json:"allow_app_runtime"`
	AllowBuilds              *bool   `json:"allow_builds"`
	AllowSharedPool          *bool   `json:"allow_shared_pool"`
	AllowEdge                *bool   `json:"allow_edge"`
	EdgeGroupID              *string `json:"edge_group_id"`
	EdgeAdmissionID          *string `json:"edge_admission_id"`
	AllowDNS                 *bool   `json:"allow_dns"`
	AllowInternalMaintenance *bool   `json:"allow_internal_maintenance"`
	DesiredControlPlaneRole  *string `json:"desired_control_plane_role"`
}

func (s *Server) handleSetClusterNodePolicy(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdminMessage(w, r, "only platform admin can manage cluster node policy")
	if !ok {
		return
	}

	nodeName := strings.TrimSpace(r.PathValue("name"))
	if nodeName == "" {
		httpx.WriteError(w, http.StatusBadRequest, "cluster node name is required")
		return
	}

	var req setClusterNodePolicyRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !req.hasUpdates() {
		httpx.WriteError(w, http.StatusBadRequest, "at least one policy field must be provided")
		return
	}
	if req.EdgeGroupID != nil && (req.AllowEdge == nil || !*req.AllowEdge || !edgetopology.ValidAuthorityID(*req.EdgeGroupID)) {
		httpx.WriteError(w, http.StatusBadRequest, "edge_group_id requires allow_edge=true and an explicit canonical Edge authority")
		return
	}

	machine, err := s.store.GetMachineByClusterNodeName(nodeName)
	if err == store.ErrNotFound && req.ExpectedMachineID != nil {
		httpx.WriteError(w, http.StatusConflict, "node machine identity changed")
		return
	}
	if err == store.ErrNotFound {
		machine, err = s.ensurePlatformMachineByClusterNodeName(r.Context(), nodeName)
	}
	if err != nil {
		s.writeStoreError(w, err)
		return
	}

	if req.ExpectedMachineID != nil && (*req.ExpectedMachineID == "" || *req.ExpectedMachineID != machine.ID) {
		httpx.WriteError(w, http.StatusConflict, "node machine identity changed")
		return
	}
	if req.EdgeAdmissionID != nil {
		policy := req
		policy.EdgeAdmissionID = nil
		if req.ExpectedMachineID != nil || req.EdgeGroupID != nil || policy.hasUpdates() {
			httpx.WriteError(w, 400, "edge_admission_id must be sent alone")
			return
		}
		if err := s.admitManagedEdgeEnrollment(r.Context(), machine, *req.EdgeAdmissionID); err != nil {
			httpx.WriteError(w, 409, "Edge admission: "+err.Error())
			return
		}
		clusterNode, err := s.loadManagedClusterNodeView(r.Context(), principal, nodeName)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		s.appendAudit(principal, "cluster.node.edge.admit", "cluster_node", nodeName, machine.TenantID, map[string]string{
			"edge_enrollment_id": *req.EdgeAdmissionID,
			"edge_group_id":      machine.Labels[runtimepkg.EdgeGroupIDLabelKey],
		})
		httpx.WriteJSON(w, 200, map[string]any{"cluster_node": clusterNode, "node_reconciled": true})
		return
	}
	runtimeObj, err := s.loadClusterNodePolicyRuntime(machine)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	nextPolicy, err := req.mergeInto(machine.Policy, runtimeObj)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	var enrollment *model.EdgeNodeEnrollment
	if req.EdgeGroupID != nil {
		if err := s.validateManagedEdgeCohortCapability(r.Context()); err != nil {
			httpx.WriteError(w, 409, err.Error())
			return
		}
		if err := s.validateManagedEdgeEnrollment(machine, *req.EdgeGroupID); err != nil {
			s.writeStoreError(w, err)
			return
		}
		intent, err := s.prepareManagedEdgeEnrollment(r.Context(), machine, *req.EdgeGroupID)
		if err != nil {
			httpx.WriteError(w, http.StatusConflict, "Edge enrollment preflight: "+err.Error())
			return
		}
		enrollment = &intent
	}

	if req.AllowSharedPool != nil && runtimeObj != nil {
		if runtimeObj.Type != model.RuntimeTypeManagedOwned || strings.TrimSpace(runtimeObj.TenantID) == "" {
			httpx.WriteError(w, http.StatusBadRequest, "shared pool can only be managed on managed-owned cluster runtimes")
			return
		}
		desiredPoolMode := model.RuntimePoolModeDedicated
		if *req.AllowSharedPool {
			desiredPoolMode = model.RuntimePoolModeInternalShared
		}
		updatedRuntime, err := s.store.SetRuntimePoolMode(runtimeObj.ID, desiredPoolMode)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		runtimeObj = &updatedRuntime
		priorID := machine.ID
		machine, err = s.store.GetMachineByClusterNodeName(nodeName)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		if machine.ID != priorID {
			httpx.WriteError(w, http.StatusConflict, "node machine identity changed")
			return
		}
		nextPolicy, err = req.mergeInto(machine.Policy, runtimeObj)
		if err != nil {
			httpx.WriteError(w, http.StatusConflict, err.Error())
			return
		}
	}

	machine, err = s.store.CompareAndSetMachinePolicy(machine, nextPolicy, enrollment)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}

	nodeReconciled, reconcileErr := s.reconcileClusterNodePolicy(r.Context(), machine, runtimeObj)
	if req.AllowSharedPool != nil {
		s.trySyncManagedSharedLocationRuntimes(r.Context())
	}
	if nodeReconciled {
		s.clusterNodeInventoryCache.Invalidate()
		if _, err := s.refreshClusterNodeInventory(r.Context()); err != nil && s.log != nil {
			s.log.Printf("cluster node policy refresh %s: %v", nodeName, err)
		}
	}

	clusterNode, err := s.loadManagedClusterNodeView(r.Context(), principal, nodeName)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}

	metadata := map[string]string{
		"cluster_node_name":          nodeName,
		"allow_app_runtime":          boolString(machine.Policy.AllowAppRuntime),
		"allow_builds":               boolString(machine.Policy.AllowBuilds),
		"allow_shared_pool":          boolString(machine.Policy.AllowSharedPool),
		"allow_edge":                 boolString(machine.Policy.AllowEdge),
		"lightweight_edge":           boolString(machine.Policy.LightweightEdge),
		"allow_dns":                  boolString(machine.Policy.AllowDNS),
		"allow_internal_maintenance": boolString(machine.Policy.AllowInternalMaintenance),
		"dedicated_mode":             model.MachinePolicyDedicatedMode(machine.Policy),
		"desired_control_plane_role": machine.Policy.DesiredControlPlaneRole,
	}
	if clusterNode.Policy != nil {
		metadata["effective_lightweight_edge"] = boolString(clusterNode.Policy.EffectiveLightweightEdge)
		metadata["effective_control_plane_role"] = clusterNode.Policy.EffectiveControlPlaneRole
		metadata["effective_dedicated_mode"] = clusterNode.Policy.EffectiveDedicatedMode
	}
	if runtimeObj != nil {
		metadata["runtime_id"] = runtimeObj.ID
	}
	if reconcileErr != "" {
		metadata["reconcile_error"] = reconcileErr
	}
	s.appendAudit(principal, "cluster.node.policy", "cluster_node", nodeName, machine.TenantID, metadata)

	response := map[string]any{
		"cluster_node":    clusterNode,
		"node_reconciled": nodeReconciled,
	}
	if reconcileErr != "" {
		response["reconcile_error"] = reconcileErr
	}
	httpx.WriteJSON(w, http.StatusOK, response)
}

func (req setClusterNodePolicyRequest) hasUpdates() bool {
	return req.EdgeAdmissionID != nil || req.LightweightEdge != nil || req.AllowAppRuntime != nil ||
		req.AllowBuilds != nil ||
		req.AllowSharedPool != nil ||
		req.AllowEdge != nil ||
		req.AllowDNS != nil ||
		req.AllowInternalMaintenance != nil ||
		req.DesiredControlPlaneRole != nil
}

func (req setClusterNodePolicyRequest) mergeInto(current model.MachinePolicy, runtimeObj *model.Runtime) (model.MachinePolicy, error) {
	next := current
	if req.AllowEdge != nil {
		next.AllowEdge = *req.AllowEdge
	}
	if req.AllowSharedPool != nil {
		next.AllowSharedPool = *req.AllowSharedPool
	}
	grantApp := req.AllowAppRuntime != nil && *req.AllowAppRuntime
	grantBuild := req.AllowBuilds != nil && *req.AllowBuilds
	grantShared := req.AllowSharedPool != nil && *req.AllowSharedPool
	lightweight := current.LightweightEdge && next.AllowEdge
	if req.LightweightEdge != nil {
		lightweight = *req.LightweightEdge
	} else if !current.AllowEdge && next.AllowEdge {
		lightweight = !grantApp && !grantBuild && !grantShared
	}
	if current.LightweightEdge && grantShared {
		return current, errors.New("leave lightweight Edge placement before joining the shared pool")
	}
	if lightweight {
		if !next.AllowEdge {
			return current, errors.New("lightweight_edge requires an enabled Edge")
		}
		if current.AllowSharedPool || next.AllowSharedPool || (runtimeObj != nil && model.RuntimeIsInternal(*runtimeObj)) {
			return current, errors.New("leave the shared pool before enabling lightweight Edge placement")
		}
		if grantApp || grantBuild {
			return current, errors.New("disable lightweight_edge before granting application or build placement")
		}
	}
	nodeplacement.SetLightweightEdge(&next, lightweight)
	if req.AllowAppRuntime != nil {
		if lightweight {
			next.SuspendedAppRuntime = false
		} else {
			next.AllowAppRuntime = *req.AllowAppRuntime
		}
	}
	if req.AllowBuilds != nil {
		if lightweight {
			next.SuspendedBuilds = false
		} else {
			next.AllowBuilds = *req.AllowBuilds
		}
	}
	if req.AllowDNS != nil {
		next.AllowDNS = *req.AllowDNS
	}
	if req.AllowInternalMaintenance != nil {
		next.AllowInternalMaintenance = *req.AllowInternalMaintenance
	}
	if req.DesiredControlPlaneRole != nil {
		role := model.MachineControlPlaneRoleNone
		if trimmed := strings.TrimSpace(*req.DesiredControlPlaneRole); trimmed != "" {
			role = model.NormalizeMachineControlPlaneRole(trimmed)
			if role == "" {
				return model.MachinePolicy{}, store.ErrInvalidInput
			}
		}
		next.DesiredControlPlaneRole = role
	}
	return next, nil
}

func (s *Server) loadClusterNodePolicyRuntime(machine model.Machine) (*model.Runtime, error) {
	runtimeID := strings.TrimSpace(machine.RuntimeID)
	if runtimeID == "" {
		return nil, nil
	}
	runtimeObj, err := s.store.GetRuntime(runtimeID)
	if err != nil {
		if err == store.ErrNotFound {
			return nil, nil
		}
		return nil, err
	}
	return &runtimeObj, nil
}

func (s *Server) reconcileClusterNodePolicy(ctx context.Context, machine model.Machine, runtimeObj *model.Runtime) (bool, string) {
	reconciled, err := s.reconcileMachineClusterNode(ctx, machine, runtimeObj)
	if err != nil {
		return false, err.Error()
	}
	return reconciled, ""
}

func (s *Server) reconcileMachineClusterNode(ctx context.Context, machine model.Machine, runtimeObj *model.Runtime) (bool, error) {
	nodeName := strings.TrimSpace(machine.ClusterNodeName)
	if nodeName == "" {
		if runtimeObj != nil {
			nodeName = strings.TrimSpace(runtimeObj.ClusterNodeName)
		}
	}
	if nodeName == "" {
		return false, nil
	}

	clientFactory := s.newClusterNodeClient
	if clientFactory == nil {
		clientFactory = newClusterNodeClient
	}
	client, err := clientFactory()
	if err != nil {
		return false, err
	}
	defer client.closeIdleConnections()
	return s.applyMachinePlacement(ctx, client, nodeName, machine, runtimeObj)
}

func (s *Server) applyMachinePlacement(ctx context.Context, c *clusterNodeClient, nodeName string, machine model.Machine, runtimeObj *model.Runtime) (bool, error) {
	nodeName = strings.TrimSpace(nodeName)
	if nodeName == "" {
		return false, nil
	}

	node, err := c.getNode(ctx, nodeName)
	if err != nil {
		if isKubernetesNodeNotFound(err) {
			return false, nil
		}
		return false, err
	}

	if id := node.Metadata.Labels[runtimepkg.MachineIDLabelKey]; id != "" && id != machine.ID {
		return false, errors.New("placement does not match the current node machine")
	}
	// Do not schedule a new managed Edge before its updater has installed the
	// node-scoped credential. The updater writes the file before applying the
	// desired join labels and acknowledges its prefix on the next heartbeat.
	if machine.Policy.AllowEdge && machine.Labels[model.MachineEdgeEnrollmentLabel] != "" {
		ready, err := s.managedEdgeCredentialInstalled(machine)
		if err != nil {
			return false, err
		}
		if !ready {
			if node.Metadata.Labels[runtimepkg.EdgeRoleLabelKey] == runtimepkg.NodeRoleLabelValue {
				return false, errors.New("cannot change serving Edge placement without confirming its credential")
			}
			machine.Policy.AllowEdge = false
		}
	}
	patch, changed := nodepolicy.MachineNodePatch(node.placementState(), machine, runtimeObj)
	if !changed {
		return false, nil
	}
	if err := c.patchObservedNode(ctx, node, nodeName, patch); err != nil {
		if isKubernetesNodeNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (s *Server) loadManagedClusterNodeView(ctx context.Context, principal model.Principal, nodeName string) (model.ClusterNode, error) {
	snapshots, err := s.loadClusterNodeInventory(ctx)
	if err != nil {
		return model.ClusterNode{}, err
	}

	runtimes, err := s.store.ListNodes(principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		return model.ClusterNode{}, err
	}
	machines, err := s.store.ListMachines(principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		return model.ClusterNode{}, err
	}
	if principal.IsPlatformAdmin() {
		machines, err = s.ensureBootstrapControlPlaneMachines(snapshots, runtimes, machines)
		if err != nil {
			return model.ClusterNode{}, err
		}
	}
	apps, err := s.store.ListApps(principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		return model.ClusterNode{}, err
	}
	services, err := s.store.ListBackingServices(principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		return model.ClusterNode{}, err
	}
	managedSharedRuntime, err := s.store.GetRuntime(tenantSharedRuntimeID)
	if err != nil {
		return model.ClusterNode{}, err
	}
	_, defaultSharedDisplayRegion, _ := selectDefaultManagedSharedLocation(snapshots)

	workloadResolver := newClusterWorkloadResolver(apps, services)
	resolvedSnapshots := make([]resolvedClusterNodeSnapshot, 0, len(snapshots))
	for _, snapshot := range snapshots {
		resolvedSnapshots = append(resolvedSnapshots, resolvedClusterNodeSnapshot{
			snapshot:  snapshot,
			workloads: workloadResolver.resolve(snapshot),
		})
	}
	nodes := buildVisibleClusterNodesFromResolved(
		principal,
		resolvedSnapshots,
		runtimes,
		machines,
		managedSharedRuntime,
		defaultSharedDisplayRegion,
	)
	for _, node := range nodes {
		if strings.EqualFold(node.Name, nodeName) {
			return node, nil
		}
	}
	return model.ClusterNode{}, store.ErrNotFound
}

func (s *Server) ensurePlatformMachineByClusterNodeName(ctx context.Context, nodeName string) (model.Machine, error) {
	snapshots, err := s.loadClusterNodeInventory(ctx)
	if err != nil {
		return model.Machine{}, err
	}
	for _, snapshot := range snapshots {
		if !strings.EqualFold(strings.TrimSpace(snapshot.node.Name), strings.TrimSpace(nodeName)) {
			continue
		}
		return s.store.EnsurePlatformMachineForClusterNode(
			snapshot.node.Name,
			bootstrapControlPlaneMachineEndpoint(snapshot),
			snapshot.labels,
			bootstrapControlPlaneMachineName(snapshot),
			bootstrapControlPlaneMachineFingerprint(snapshot),
		)
	}
	return model.Machine{}, store.ErrNotFound
}
