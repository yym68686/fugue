package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"fugue/internal/api/internal/nodeattachment"
	"fugue/internal/api/internal/nodeinstaller"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/store"
)

const auditActionNodeJoinClusterRequested = "node.join_cluster_requested"

func (s *Server) handleJoinClusterNode(w http.ResponseWriter, r *http.Request) {
	if !s.clusterJoinConfigured() {
		httpx.WriteError(w, http.StatusServiceUnavailable, "cluster join is not configured")
		return
	}

	var req struct {
		NodeKey            string            `json:"node_key"`
		NodeName           string            `json:"node_name"`
		RuntimeName        string            `json:"runtime_name"`
		MachineName        string            `json:"machine_name"`
		MachineFingerprint string            `json:"machine_fingerprint"`
		Endpoint           string            `json:"endpoint"`
		Labels             map[string]string `json:"labels"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	key, machine, runtimeObj, join, err := s.bootstrapJoinClusterNode(
		r.Context(),
		req.NodeKey,
		coalesceNodeName(req.NodeName, req.RuntimeName),
		req.Endpoint,
		req.Labels,
		req.MachineName,
		req.MachineFingerprint,
	)
	if err != nil {
		s.writeJoinClusterError(w, err)
		return
	}
	targetType := "machine"
	targetID := machine.ID
	targetTenantID := machine.TenantID
	auditMetadata := map[string]string{
		"name":              join.NodeName,
		"cluster_node_name": join.NodeName,
		"node_key_id":       key.ID,
	}
	if runtimeObj != nil {
		targetType = "node"
		targetID = runtimeObj.ID
		targetTenantID = runtimeObj.TenantID
		auditMetadata["runtime_id"] = runtimeObj.ID
	}
	s.appendAudit(model.Principal{
		ActorType: model.ActorTypeNodeKey,
		ActorID:   key.ID,
		TenantID:  key.TenantID,
	}, auditActionNodeJoinClusterRequested, targetType, targetID, targetTenantID, auditMetadata)
	httpx.WriteJSON(w, http.StatusCreated, map[string]any{
		"join":    join,
		"machine": machine,
		"node":    joinNodeResponse(machine, runtimeObj),
		"runtime": runtimeObj,
	})
}

func (s *Server) handleJoinClusterNodeEnv(w http.ResponseWriter, r *http.Request) {
	if !s.clusterJoinConfigured() {
		httpx.WriteError(w, http.StatusServiceUnavailable, "cluster join is not configured")
		return
	}
	if err := r.ParseForm(); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid form body")
		return
	}

	labels := parseCSVLabels(r.Form.Get("labels"))
	key, machine, runtimeObj, join, err := s.bootstrapJoinClusterNode(
		r.Context(),
		r.Form.Get("node_key"),
		coalesceNodeName(r.Form.Get("node_name"), r.Form.Get("runtime_name")),
		r.Form.Get("endpoint"),
		labels,
		r.Form.Get("machine_name"),
		r.Form.Get("machine_fingerprint"),
	)
	if err != nil {
		s.writeJoinClusterError(w, err)
		return
	}

	targetType := "machine"
	targetID := machine.ID
	targetTenantID := machine.TenantID
	auditMetadata := map[string]string{
		"name":              join.NodeName,
		"cluster_node_name": join.NodeName,
		"node_key_id":       key.ID,
	}
	if runtimeObj != nil {
		targetType = "node"
		targetID = runtimeObj.ID
		targetTenantID = runtimeObj.TenantID
		auditMetadata["runtime_id"] = runtimeObj.ID
	}
	s.appendAudit(model.Principal{
		ActorType: model.ActorTypeNodeKey,
		ActorID:   key.ID,
		TenantID:  key.TenantID,
	}, auditActionNodeJoinClusterRequested, targetType, targetID, targetTenantID, auditMetadata)

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	fmt.Fprintf(w, "FUGUE_JOIN_SERVER=%s\n", shellQuote(join.ServerURL))
	fmt.Fprintf(w, "FUGUE_JOIN_SERVER_FALLBACKS=%s\n", shellQuote(strings.Join(join.ServerFallbacks, ",")))
	fmt.Fprintf(w, "FUGUE_JOIN_TOKEN=%s\n", shellQuote(join.Token))
	fmt.Fprintf(w, "FUGUE_JOIN_BOOTSTRAP_TOKEN_ID=%s\n", shellQuote(join.BootstrapTokenID))
	fmt.Fprintf(w, "FUGUE_JOIN_NODE_NAME=%s\n", shellQuote(join.NodeName))
	fmt.Fprintf(w, "FUGUE_JOIN_NODE_LABELS=%s\n", shellQuote(strings.Join(join.NodeLabels, ",")))
	fmt.Fprintf(w, "FUGUE_JOIN_NODE_TAINTS=%s\n", shellQuote(strings.Join(join.NodeTaints, ",")))
	fmt.Fprintf(w, "FUGUE_JOIN_RUNTIME_ID=%s\n", shellQuote(join.RuntimeID))
	fmt.Fprintf(w, "FUGUE_JOIN_REGISTRY_BASE=%s\n", shellQuote(join.RegistryBase))
	fmt.Fprintf(w, "FUGUE_JOIN_REGISTRY_ENDPOINT=%s\n", shellQuote(join.RegistryEndpoint))
	fmt.Fprintf(w, "FUGUE_JOIN_K3S_VERSION=%s\n", shellQuote(join.K3SVersion))
	fmt.Fprintf(w, "FUGUE_JOIN_MESH_PROVIDER=%s\n", shellQuote(join.MeshProvider))
	fmt.Fprintf(w, "FUGUE_JOIN_MESH_LOGIN_SERVER=%s\n", shellQuote(join.MeshLoginServer))
	fmt.Fprintf(w, "FUGUE_JOIN_MESH_AUTH_KEY=%s\n", shellQuote(join.MeshAuthKey))
}

func (s *Server) handleJoinClusterCleanup(w http.ResponseWriter, r *http.Request) {
	if !s.clusterJoinConfigured() {
		httpx.WriteError(w, http.StatusServiceUnavailable, "cluster join is not configured")
		return
	}
	if err := r.ParseForm(); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid form body")
		return
	}

	nodeKey := strings.TrimSpace(r.Form.Get("node_key"))
	machineFingerprint := strings.TrimSpace(r.Form.Get("machine_fingerprint"))
	currentNodeName := strings.TrimSpace(r.Form.Get("current_node_name"))
	bootstrapTokenID := strings.TrimSpace(r.Form.Get("bootstrap_token_id"))
	if nodeKey == "" || machineFingerprint == "" || currentNodeName == "" {
		httpx.WriteError(w, http.StatusBadRequest, "node_key, machine_fingerprint, and current_node_name are required")
		return
	}

	key, err := s.store.AuthenticateNodeKey(nodeKey)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}

	snapshots, err := s.loadClusterNodeInventory(r.Context())
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	clientFactory := s.newClusterNodeClient
	if clientFactory == nil {
		clientFactory = newClusterNodeClient
	}
	client, err := clientFactory()
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	defer client.closeIdleConnections()

	currentNodeSeen := false
	staleSnapshots := make([]clusterNodeSnapshot, 0)
	for _, snapshot := range snapshots {
		if !clusterNodeSnapshotManaged(snapshot) || !clusterNodeSnapshotMatchesFingerprint(snapshot, machineFingerprint) {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(snapshot.node.Name), currentNodeName) {
			currentNodeSeen = true
			continue
		}
		staleSnapshots = append(staleSnapshots, snapshot)
	}
	if !currentNodeSeen {
		httpx.WriteError(w, http.StatusConflict, "current node is not registered yet")
		return
	}

	principal := model.Principal{
		ActorType: model.ActorTypeNodeKey,
		ActorID:   key.ID,
		TenantID:  key.TenantID,
	}
	removedNodes := make([]string, 0, len(staleSnapshots))
	removedRuntimeIDs := make([]string, 0, len(staleSnapshots))
	for _, snapshot := range staleSnapshots {
		if _, err := s.deleteClusterNodeWithAudit(
			r.Context(),
			client,
			principal,
			snapshot.node.Name,
			key.TenantID,
			"join_cleanup_stale_machine_fingerprint",
			map[string]string{
				"node_key_id":       key.ID,
				"current_node_name": currentNodeName,
				"runtime_id":        snapshot.runtimeID,
			},
		); err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		removedNodes = append(removedNodes, snapshot.node.Name)

		runtimeID := strings.TrimSpace(snapshot.runtimeID)
		if runtimeID == "" {
			continue
		}
		detached, err := s.store.DetachRuntimeOwnership(runtimeID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				continue
			}
			s.writeStoreError(w, err)
			return
		}
		removedRuntimeIDs = append(removedRuntimeIDs, detached.ID)
		s.appendAudit(principal, "node.cleanup_stale_cluster_node", "node", detached.ID, detached.TenantID, map[string]string{
			"name":              detached.Name,
			"cluster_node_name": snapshot.node.Name,
			"node_key_id":       key.ID,
		})
	}
	bootstrapTokenRemoved := false
	if bootstrapTokenID != "" {
		bootstrapTokenRemoved, err = client.deleteBootstrapTokenIfOwned(r.Context(), bootstrapTokenID, key.ID)
		if err != nil && s.log != nil {
			s.log.Printf("delete bootstrap token %s for node key %s: %v", bootstrapTokenID, key.ID, err)
		}
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	fmt.Fprintf(w, "FUGUE_JOIN_CLEANUP_NODE_COUNT=%s\n", shellQuote(strconv.Itoa(len(removedNodes))))
	fmt.Fprintf(w, "FUGUE_JOIN_CLEANUP_NODES=%s\n", shellQuote(strings.Join(removedNodes, ",")))
	fmt.Fprintf(w, "FUGUE_JOIN_CLEANUP_RUNTIME_IDS=%s\n", shellQuote(strings.Join(removedRuntimeIDs, ",")))
	fmt.Fprintf(w, "FUGUE_JOIN_CLEANUP_BOOTSTRAP_TOKEN_ID=%s\n", shellQuote(bootstrapTokenID))
	fmt.Fprintf(w, "FUGUE_JOIN_CLEANUP_BOOTSTRAP_TOKEN_REMOVED=%s\n", shellQuote(strconv.FormatBool(bootstrapTokenRemoved)))
}

func (s *Server) handleJoinClusterInstallScript(w http.ResponseWriter, r *http.Request) {
	if !s.clusterJoinConfigured() {
		httpx.WriteError(w, http.StatusServiceUnavailable, "cluster join is not configured")
		return
	}
	w.Header().Set("Content-Type", "text/x-shellscript; charset=utf-8")
	_, _ = fmt.Fprint(w, s.joinClusterInstallScript(s.publicInstallAPIBaseURL(r)))
}

func (s *Server) bootstrapJoinClusterNode(ctx context.Context, nodeKey, nodeName, endpoint string, labels map[string]string, machineName, machineFingerprint string) (model.NodeKey, model.Machine, *model.Runtime, nodeattachment.Plan, error) {
	request := nodeattachment.Request{NodeKey: nodeKey, NodeName: nodeName, Endpoint: endpoint, Labels: labels, MachineName: machineName, MachineFingerprint: machineFingerprint}
	config := nodeattachment.Config{
		ServerURL: s.clusterJoinServer, ServerFallbacks: s.clusterJoinServerFallbacks,
		RegistryBase: s.registryPullBase, RegistryEndpoint: s.clusterJoinRegistryEndpoint,
		K3SVersion: s.clusterJoinK3SVersion, MeshProvider: s.clusterJoinMeshProvider,
		MeshLoginServer: s.clusterJoinMeshLoginServer, MeshAuthKey: s.clusterJoinMeshAuthKey,
		CAHash: s.clusterJoinCAHash, TokenTTL: s.clusterJoinBootstrapTokenTTL,
	}
	return nodeattachment.Bootstrap(ctx, request, config, s.store, s.issueClusterJoinToken)
}

func (s *Server) issueClusterJoinToken(ctx context.Context, nodeKeyID, runtimeID, caHash string, ttl time.Duration) (string, string, error) {
	clientFactory := s.newClusterNodeClient
	if clientFactory == nil {
		clientFactory = newClusterNodeClient
	}
	client, err := clientFactory()
	if err != nil {
		return "", "", err
	}
	defer client.closeIdleConnections()
	return client.createBootstrapToken(ctx, nodeKeyID, runtimeID, caHash, ttl)
}

func (s *Server) clusterJoinConfigured() bool {
	if strings.TrimSpace(s.clusterJoinServer) == "" || s.clusterJoinBootstrapTokenTTL <= 0 {
		return false
	}
	if strings.TrimSpace(s.registryPullBase) == "" || strings.TrimSpace(s.clusterJoinRegistryEndpoint) == "" {
		return false
	}
	if s.clusterJoinMeshProvider == "" {
		return true
	}
	return strings.TrimSpace(s.clusterJoinMeshLoginServer) != "" && strings.TrimSpace(s.clusterJoinMeshAuthKey) != ""
}

type revokeNodeKeyCleanupResult struct {
	DeletedClusterNodes      []string `json:"deleted_cluster_nodes,omitempty"`
	DeletedBootstrapTokenIDs []string `json:"deleted_bootstrap_token_ids,omitempty"`
	DetachedRuntimeIDs       []string `json:"detached_runtime_ids,omitempty"`
	Warnings                 []string `json:"warnings,omitempty"`
}

func (s *Server) cleanupRevokedNodeKey(ctx context.Context, principal model.Principal, key model.NodeKey) revokeNodeKeyCleanupResult {
	result := revokeNodeKeyCleanupResult{}
	runtimes, err := s.store.ListRuntimesByNodeKey(key.ID, key.TenantID, false)
	if err != nil {
		result.Warnings = append(result.Warnings, "list runtimes for node key cleanup: "+err.Error())
		return result
	}
	machines, err := s.store.ListMachinesByNodeKey(key.ID, key.TenantID, true)
	if err != nil {
		result.Warnings = append(result.Warnings, "list machines for node key cleanup: "+err.Error())
		return result
	}
	needsClusterClient := s.clusterJoinConfigured()
	if !needsClusterClient {
		for _, runtimeObj := range runtimes {
			if runtimeObj.Type == model.RuntimeTypeManagedOwned {
				needsClusterClient = true
				break
			}
		}
	}
	if !needsClusterClient {
		for _, machine := range machines {
			if strings.TrimSpace(machine.ClusterNodeName) != "" {
				needsClusterClient = true
				break
			}
		}
	}

	var client *clusterNodeClient
	var clientErr error
	if needsClusterClient {
		clientFactory := s.newClusterNodeClient
		if clientFactory == nil {
			clientFactory = newClusterNodeClient
		}
		client, clientErr = clientFactory()
		if clientErr != nil {
			result.Warnings = append(result.Warnings, "connect to kubernetes for node key cleanup: "+clientErr.Error())
		} else {
			defer client.closeIdleConnections()
			deletedTokenIDs, err := client.deleteBootstrapTokensByNodeKey(ctx, key.ID)
			if err != nil {
				result.Warnings = append(result.Warnings, "delete bootstrap tokens for node key cleanup: "+err.Error())
			} else {
				result.DeletedBootstrapTokenIDs = deletedTokenIDs
			}
		}
	}

	for _, runtimeObj := range runtimes {
		if runtimeObj.Type == model.RuntimeTypeManagedOwned {
			nodeName := strings.TrimSpace(runtimeObj.ClusterNodeName)
			switch {
			case nodeName == "":
			case clientErr != nil:
				result.Warnings = append(result.Warnings, "delete cluster node "+nodeName+": kubernetes client unavailable")
			default:
				if _, err := s.deleteClusterNodeWithAudit(
					ctx,
					client,
					principal,
					nodeName,
					key.TenantID,
					"node_key_revoked_managed_runtime",
					map[string]string{
						"node_key_id": key.ID,
						"runtime_id":  runtimeObj.ID,
					},
				); err != nil {
					result.Warnings = append(result.Warnings, "delete cluster node "+nodeName+": "+err.Error())
				} else {
					result.DeletedClusterNodes = append(result.DeletedClusterNodes, nodeName)
				}
			}
		}

		detached, err := s.store.DetachRuntimeOwnership(runtimeObj.ID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				continue
			}
			result.Warnings = append(result.Warnings, "detach runtime "+runtimeObj.ID+": "+err.Error())
			continue
		}
		result.DetachedRuntimeIDs = append(result.DetachedRuntimeIDs, detached.ID)
	}
	deletedNodes := make(map[string]struct{}, len(result.DeletedClusterNodes))
	for _, name := range result.DeletedClusterNodes {
		deletedNodes[name] = struct{}{}
	}
	for _, machine := range machines {
		if strings.TrimSpace(machine.RuntimeID) != "" {
			continue
		}
		nodeName := strings.TrimSpace(machine.ClusterNodeName)
		if nodeName == "" {
			continue
		}
		if _, exists := deletedNodes[nodeName]; exists {
			continue
		}
		switch {
		case clientErr != nil:
			result.Warnings = append(result.Warnings, "delete cluster node "+nodeName+": kubernetes client unavailable")
		default:
			if _, err := s.deleteClusterNodeWithAudit(
				ctx,
				client,
				principal,
				nodeName,
				key.TenantID,
				"node_key_revoked_platform_machine",
				map[string]string{
					"node_key_id": key.ID,
					"machine_id":  machine.ID,
				},
			); err != nil {
				result.Warnings = append(result.Warnings, "delete cluster node "+nodeName+": "+err.Error())
			} else {
				result.DeletedClusterNodes = append(result.DeletedClusterNodes, nodeName)
				deletedNodes[nodeName] = struct{}{}
			}
		}
	}
	return result
}

func joinNodeResponse(machine model.Machine, runtimeObj *model.Runtime) any {
	if runtimeObj != nil {
		return *runtimeObj
	}
	return machine
}

func coalesceNodeName(values ...string) string {
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			return value
		}
	}
	return ""
}

func parseCSVLabels(raw string) map[string]string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	labels := map[string]string{}
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		parts := strings.SplitN(item, "=", 2)
		key := strings.TrimSpace(parts[0])
		if key == "" {
			continue
		}
		value := ""
		if len(parts) == 2 {
			value = strings.TrimSpace(parts[1])
		}
		labels[key] = value
	}
	if len(labels) == 0 {
		return nil
	}
	return labels
}

func shellQuote(value string) string {
	if value == "" {
		return "''"
	}
	return "'" + strings.ReplaceAll(value, "'", `'"'"'`) + "'"
}

func (s *Server) writeJoinClusterError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrInvalidInput):
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, store.ErrNotFound), errors.Is(err, store.ErrConflict):
		s.writeStoreError(w, err)
	default:
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
	}
}

func publicBaseURL(r *http.Request) string {
	scheme := strings.TrimSpace(r.Header.Get("X-Forwarded-Proto"))
	if scheme == "" {
		if r.TLS != nil {
			scheme = "https"
		} else {
			scheme = "http"
		}
	}
	return scheme + "://" + r.Host
}

func (s *Server) publicInstallAPIBaseURL(r *http.Request) string {
	domain := strings.TrimRight(strings.TrimSpace(s.apiPublicDomain), "/")
	if domain == "" {
		return publicBaseURL(r)
	}
	if strings.Contains(domain, "://") {
		return domain
	}
	return "https://" + domain
}

func (s *Server) joinClusterInstallScript(apiBase string) string {
	return nodeinstaller.RenderJoin(apiBase, discoveryEnvPythonPrelude)
}
