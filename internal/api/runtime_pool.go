package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"fugue/internal/kubestatus"
	"io"
	"net/http"
	"net/url"
	"strings"

	"fugue/internal/api/internal/nodepolicy"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/store"
)

func (s *Server) handleSetRuntimePoolMode(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdminMessage(w, r, "only platform admin can manage runtime pool mode")
	if !ok {
		return
	}

	runtimeObj, err := s.store.GetRuntime(r.PathValue("id"))
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if runtimeObj.Type != model.RuntimeTypeManagedOwned || runtimeObj.TenantID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "only managed-owned runtimes can contribute to the shared pool")
		return
	}

	var req struct {
		PoolMode string `json:"pool_mode"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	switch strings.TrimSpace(req.PoolMode) {
	case model.RuntimePoolModeDedicated, model.RuntimePoolModeInternalShared:
	default:
		httpx.WriteError(w, http.StatusBadRequest, "invalid pool_mode")
		return
	}

	desiredRuntime := runtimeObj
	desiredRuntime.PoolMode = model.NormalizeRuntimePoolMode(runtimeObj.Type, req.PoolMode)

	var saved *model.Machine
	if runtimeObj.ClusterNodeName != "" {
		machine, err := s.store.GetMachineByClusterNodeName(runtimeObj.ClusterNodeName)
		if err != nil && err != store.ErrNotFound {
			s.writeStoreError(w, err)
			return
		}
		if err == nil {
			if machine.RuntimeID != runtimeObj.ID || (machine.Policy.LightweightEdge && model.RuntimeIsInternal(desiredRuntime)) {
				httpx.WriteError(w, http.StatusConflict, "runtime identity or lightweight Edge policy conflicts with requested pool")
				return
			}
			saved = &machine
		}
	}
	nodeReconciled, err := s.reconcileRuntimeClusterNodeWithMachinePolicy(r.Context(), desiredRuntime, saved)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	updatedRuntime, err := s.store.SetRuntimePoolMode(runtimeObj.ID, desiredRuntime.PoolMode)
	if err != nil {
		if nodeReconciled {
			if _, revertErr := s.reconcileRuntimeClusterNodeWithMachinePolicy(r.Context(), runtimeObj, saved); revertErr != nil && s.log != nil {
				s.log.Printf("revert runtime pool mode node reconciliation for %s: %v", runtimeObj.ID, revertErr)
			}
		}
		s.writeStoreError(w, err)
		return
	}

	s.appendAudit(principal, "runtime.pool.mode", "runtime", updatedRuntime.ID, updatedRuntime.TenantID, map[string]string{
		"pool_mode": updatedRuntime.PoolMode,
	})
	s.trySyncManagedSharedLocationRuntimes(r.Context())
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"runtime":         updatedRuntime,
		"node_reconciled": nodeReconciled,
	})
}

func (s *Server) handleSetRuntimeScope(w http.ResponseWriter, r *http.Request) {
	if _, ok := requirePlatformAdminMessage(w, r, "only platform admin can change runtime cluster scope"); !ok {
		return
	}
	var req struct {
		ClusterScope string `json:"cluster_scope"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	mode := ""
	switch strings.TrimSpace(req.ClusterScope) {
	case model.RuntimeClusterScopeInternal:
		mode = model.RuntimePoolModeInternalShared
	case model.RuntimeClusterScopeBYOVPS:
		mode = model.RuntimePoolModeDedicated
	default:
		httpx.WriteError(w, http.StatusBadRequest, "cluster_scope must be internal or byovps")
		return
	}
	// Both entry points use the same reconciliation and rollback behavior.
	raw, _ := json.Marshal(map[string]string{"pool_mode": mode})
	request := r.Clone(r.Context())
	request.Body = io.NopCloser(bytes.NewReader(raw))
	request.ContentLength = int64(len(raw))
	s.handleSetRuntimePoolMode(w, request)
}

func (s *Server) reconcileRuntimeClusterNodeWithMachinePolicy(ctx context.Context, runtimeObj model.Runtime, machine *model.Machine) (bool, error) {
	nodeName := strings.TrimSpace(runtimeObj.ClusterNodeName)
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
	return client.reconcileRuntimeNodeWithMachinePolicy(ctx, runtimeObj, machine)
}

func (c *clusterNodeClient) reconcileRuntimeNodeWithMachinePolicy(ctx context.Context, runtimeObj model.Runtime, machine *model.Machine) (bool, error) {
	nodeName := strings.TrimSpace(runtimeObj.ClusterNodeName)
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

	patch, changed := nodepolicy.RuntimeNodePatch(node.placementState(), runtimeObj, machine)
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

func (c *clusterNodeClient) getNode(ctx context.Context, nodeName string) (kubeNode, error) {
	var node kubeNode
	apiPath := "/api/v1/nodes/" + url.PathEscape(strings.TrimSpace(nodeName))
	if err := c.doJSON(ctx, http.MethodGet, apiPath, &node); err != nil {
		return kubeNode{}, err
	}
	return node, nil
}

// A merge patch replaces the whole taint list. Fence it to the incarnation
// and resource version on which that list and the role changes were based.
func (c *clusterNodeClient) patchObservedNode(ctx context.Context, node kubeNode, name string, patch map[string]any) error {
	if node.Metadata.ResourceVersion != "" {
		metadata, _ := patch["metadata"].(map[string]any)
		if metadata == nil {
			metadata = map[string]any{}
			patch["metadata"] = metadata
		}
		metadata["resourceVersion"] = node.Metadata.ResourceVersion
	}
	return c.patchNode(ctx, name, patch)
}

func (c *clusterNodeClient) patchNode(ctx context.Context, nodeName string, patch map[string]any) error {
	raw, err := json.Marshal(patch)
	if err != nil {
		return fmt.Errorf("encode kubernetes node patch: %w", err)
	}

	apiPath := "/api/v1/nodes/" + url.PathEscape(strings.TrimSpace(nodeName))
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, c.baseURL+apiPath, bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("create kubernetes request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/merge-patch+json")

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("kubernetes request %s %s: %w", http.MethodPatch, apiPath, err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return kubestatus.Request(http.MethodPatch, apiPath, resp.StatusCode, body)
	}
	return nil
}

func isKubernetesNodeNotFound(err error) bool {
	return isKubeNotFound(err)
}
