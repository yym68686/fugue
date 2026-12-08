package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"fugue/internal/model"
	"sort"
	"strings"
	"time"
)

func (s *Store) RecordNodeDeepHealthResult(result model.NodeDeepHealthResult) (model.NodeDeepHealthResult, error) {
	result.NodeUpdaterID = strings.TrimSpace(result.NodeUpdaterID)
	if result.NodeUpdaterID == "" {
		return model.NodeDeepHealthResult{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.NodeDeepHealthResult, error) {

		result = normalizeNodeDeepHealthResult(result, time.Now().UTC())
		checksJSON, err := json.Marshal(result.Checks)
		if err != nil {
			return model.NodeDeepHealthResult{}, err
		}
		recoveryJSON, err := json.Marshal(result.RecoveryConditions)
		if err != nil {
			return model.NodeDeepHealthResult{}, err
		}
		saved, err := scanNodeDeepHealthResult(s.db.QueryRowContext(ctx, `
INSERT INTO fugue_node_deep_health_results (
	node_updater_id, cluster_node_name, runtime_id, machine_id, observed_only, overall_status,
	quarantine_state, quarantine_reason, quarantine_expires_at, recovery_conditions_json,
	checks_json, reported_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13
)
ON CONFLICT (node_updater_id)
DO UPDATE SET
	cluster_node_name = EXCLUDED.cluster_node_name,
	runtime_id = EXCLUDED.runtime_id,
	machine_id = EXCLUDED.machine_id,
	observed_only = EXCLUDED.observed_only,
	overall_status = EXCLUDED.overall_status,
	quarantine_state = EXCLUDED.quarantine_state,
	quarantine_reason = EXCLUDED.quarantine_reason,
	quarantine_expires_at = EXCLUDED.quarantine_expires_at,
	recovery_conditions_json = EXCLUDED.recovery_conditions_json,
	checks_json = EXCLUDED.checks_json,
	reported_at = EXCLUDED.reported_at,
	updated_at = EXCLUDED.updated_at
RETURNING node_updater_id, cluster_node_name, runtime_id, machine_id, observed_only, overall_status,
	quarantine_state, quarantine_reason, quarantine_expires_at, recovery_conditions_json,
	checks_json, reported_at, updated_at
`, result.NodeUpdaterID, result.ClusterNodeName, result.RuntimeID, result.MachineID, result.ObservedOnly,
			result.OverallStatus, result.QuarantineState, result.QuarantineReason, result.QuarantineExpiresAt,
			recoveryJSON, checksJSON, result.ReportedAt, result.UpdatedAt))
		if err != nil {
			return model.NodeDeepHealthResult{}, mapDBErr(err)
		}
		return saved, nil
	})
}

func (s *Store) ListNodeDeepHealthResults() ([]model.NodeDeepHealthResult, error) {
	return s.listNodeDeepHealthResults(false)
}

// Only enforced reports can affect route eligibility. Read their complete
// current values on every call; freshness and expiry remain caller decisions.
func (s *Store) ListNodeDeepHealthEnforcementCandidates() ([]model.NodeDeepHealthResult, error) {
	return s.listNodeDeepHealthResults(true)
}

func (s *Store) listNodeDeepHealthResults(enforcedOnly bool) ([]model.NodeDeepHealthResult, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.NodeDeepHealthResult, error) {

		query := `
SELECT node_updater_id, cluster_node_name, runtime_id, machine_id, observed_only, overall_status,
	quarantine_state, quarantine_reason, quarantine_expires_at, recovery_conditions_json,
	checks_json, reported_at, updated_at
FROM fugue_node_deep_health_results`
		if enforcedOnly {
			query += ` WHERE observed_only = false`
		}
		query += ` ORDER BY updated_at DESC, node_updater_id ASC`
		return queryList(ctx, s.db, scanNodeDeepHealthResult, query)
	})
}

func (s *Store) GetNodeDeepHealthResult(nodeUpdaterID string) (model.NodeDeepHealthResult, error) {
	nodeUpdaterID = strings.TrimSpace(nodeUpdaterID)
	if nodeUpdaterID == "" {
		return model.NodeDeepHealthResult{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.NodeDeepHealthResult, error) {

		result, err := scanNodeDeepHealthResult(s.db.QueryRowContext(ctx, `
SELECT node_updater_id, cluster_node_name, runtime_id, machine_id, observed_only, overall_status,
	quarantine_state, quarantine_reason, quarantine_expires_at, recovery_conditions_json,
	checks_json, reported_at, updated_at
FROM fugue_node_deep_health_results
WHERE node_updater_id = $1`, nodeUpdaterID))
		if err != nil {
			return model.NodeDeepHealthResult{}, mapDBErr(err)
		}
		return result, nil
	})
}

func normalizeNodeDeepHealthResult(result model.NodeDeepHealthResult, now time.Time) model.NodeDeepHealthResult {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	result.NodeUpdaterID = strings.TrimSpace(result.NodeUpdaterID)
	result.ClusterNodeName = strings.TrimSpace(result.ClusterNodeName)
	result.RuntimeID = strings.TrimSpace(result.RuntimeID)
	result.MachineID = strings.TrimSpace(result.MachineID)
	result.ObservedOnly = true
	if result.ReportedAt.IsZero() {
		result.ReportedAt = now
	}
	result.UpdatedAt = now
	result.Checks = normalizeNodeDeepHealthChecks(result.Checks, result.ReportedAt)
	result.OverallStatus, result.QuarantineState, result.QuarantineReason = nodeDeepHealthDecision(result.Checks, result.ObservedOnly)
	if result.ObservedOnly {
		result.QuarantineExpiresAt = nil
	} else if result.QuarantineState == model.NodeQuarantineStateQuarantined && result.QuarantineExpiresAt == nil {
		expires := now.Add(15 * time.Minute)
		result.QuarantineExpiresAt = &expires
	}
	if result.QuarantineState == model.NodeQuarantineStateClear {
		result.QuarantineExpiresAt = nil
		result.RecoveryConditions = nil
	} else if len(result.RecoveryConditions) == 0 {
		result.RecoveryConditions = []string{"all hard-fail checks must pass on a subsequent deep health report"}
	}
	return result
}

func normalizeNodeDeepHealthChecks(checks []model.NodeDeepHealthCheck, fallback time.Time) []model.NodeDeepHealthCheck {
	out := make([]model.NodeDeepHealthCheck, 0, len(checks))
	for _, check := range checks {
		check.Name = strings.TrimSpace(check.Name)
		if check.Name == "" {
			continue
		}
		check.Category = strings.TrimSpace(check.Category)
		check.Status = normalizeNodeDeepHealthStatus(check.Status)
		check.GateID = normalizeNodeDeepHealthGateID(check)
		check.GateMode = normalizeNodeDeepHealthGateMode(check.GateMode)
		if check.GateMode == "" {
			check.GateMode = model.GatePolicyModeShadow
		}
		if check.GateMode == model.GatePolicyModeEnforced && !knownNodeDeepHealthGateID(check.GateID) {
			check.GateMode = model.GatePolicyModeShadow
			check.HardFail = false
			if check.Evidence == nil {
				check.Evidence = map[string]string{}
			}
			check.Evidence["gate_policy"] = "unknown_gate_downgraded_to_shadow"
		}
		if check.GateMode == model.GatePolicyModeShadow || check.GateMode == model.GatePolicyModeDisabled {
			check.HardFail = false
		}
		check.Expected = strings.TrimSpace(check.Expected)
		check.Observed = strings.TrimSpace(check.Observed)
		check.Message = strings.TrimSpace(check.Message)
		check.RepairAction = strings.TrimSpace(check.RepairAction)
		if check.CheckedAt.IsZero() {
			check.CheckedAt = fallback
		}
		out = append(out, check)
	}
	sort.SliceStable(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

func normalizeNodeDeepHealthGateMode(raw string) string {
	switch strings.TrimSpace(strings.ToLower(raw)) {
	case model.GatePolicyModeShadow:
		return model.GatePolicyModeShadow
	case model.GatePolicyModeCanary:
		return model.GatePolicyModeCanary
	case model.GatePolicyModeEnforced:
		return model.GatePolicyModeEnforced
	case model.GatePolicyModeDisabled:
		return model.GatePolicyModeDisabled
	default:
		return ""
	}
}

func normalizeNodeDeepHealthGateID(check model.NodeDeepHealthCheck) string {
	if gateID := strings.TrimSpace(check.GateID); gateID != "" {
		return gateID
	}
	switch check.Name {
	case model.NodeDeepHealthCheckPodDNSToKubeDNSService,
		model.NodeDeepHealthCheckPodDNSToCoreDNSPod,
		model.NodeDeepHealthCheckKubernetesDefaultDNS,
		model.NodeDeepHealthCheckNamespaceServiceDNS,
		model.NodeDeepHealthCheckNamespaceServiceTCP,
		model.NodeDeepHealthCheckExternalDNS:
		return "node.kubernetes_service_dns"
	case model.NodeDeepHealthCheckManagedIptablesStale,
		model.NodeDeepHealthCheckKubeProxyRules:
		return "node.kube_proxy_rules"
	case model.NodeDeepHealthCheckCNIBridge:
		return "node.cni_bridge"
	case model.NodeDeepHealthCheckConntrackSaturation:
		return "node.conntrack_saturation"
	case model.NodeDeepHealthCheckUpdaterGenerationDrift:
		return "node_updater.generation_rollout"
	default:
		name := strings.TrimSpace(check.Name)
		if name == "" {
			return ""
		}
		return "node." + name
	}
}

func knownNodeDeepHealthGateID(gateID string) bool {
	switch strings.TrimSpace(gateID) {
	case "node.kubernetes_service_dns",
		"node.kube_proxy_rules",
		"node.cni_bridge",
		"node.conntrack_saturation",
		"node_updater.generation_rollout":
		return true
	default:
		return false
	}
}

func normalizeNodeDeepHealthStatus(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case model.NodeDeepHealthStatusPass:
		return model.NodeDeepHealthStatusPass
	case model.NodeDeepHealthStatusWarning:
		return model.NodeDeepHealthStatusWarning
	case model.NodeDeepHealthStatusFail, "failed", "error":
		return model.NodeDeepHealthStatusFail
	default:
		return model.NodeDeepHealthStatusWarning
	}
}

func nodeDeepHealthDecision(checks []model.NodeDeepHealthCheck, observedOnly bool) (string, string, string) {
	overall := model.NodeDeepHealthStatusPass
	for _, check := range checks {
		if check.Status == model.NodeDeepHealthStatusWarning && overall == model.NodeDeepHealthStatusPass {
			overall = model.NodeDeepHealthStatusWarning
		}
		if check.Status != model.NodeDeepHealthStatusFail {
			continue
		}
		overall = model.NodeDeepHealthStatusFail
		if check.HardFail {
			if observedOnly {
				continue
			}
			return overall, model.NodeQuarantineStateQuarantined, nodeQuarantineReasonForCheck(check)
		}
	}
	if overall == model.NodeDeepHealthStatusPass {
		return overall, model.NodeQuarantineStateClear, ""
	}
	return overall, model.NodeQuarantineStateDegraded, "warning_or_soft_fail"
}

func nodeQuarantineReasonForCheck(check model.NodeDeepHealthCheck) string {
	switch check.Name {
	case model.NodeDeepHealthCheckPodDNSToKubeDNSService,
		model.NodeDeepHealthCheckPodDNSToCoreDNSPod,
		model.NodeDeepHealthCheckKubernetesDefaultDNS,
		model.NodeDeepHealthCheckNamespaceServiceDNS,
		model.NodeDeepHealthCheckExternalDNS:
		return model.NodeQuarantineReasonDNSHardFail
	case model.NodeDeepHealthCheckManagedIptablesStale:
		return model.NodeQuarantineReasonIptablesHardFail
	case model.NodeDeepHealthCheckPodCIDRDrift:
		return model.NodeQuarantineReasonPodCIDRDrift
	case model.NodeDeepHealthCheckK3SAgentProcess,
		model.NodeDeepHealthCheckKubeletProcess,
		model.NodeDeepHealthCheckLocalAPIServer,
		model.NodeDeepHealthCheckRemoteDialer,
		model.NodeDeepHealthCheckNodeLeaseFreshness,
		model.NodeDeepHealthCheckPodSandboxCreation:
		return model.NodeQuarantineReasonK3SAgentHardFail
	case model.NodeDeepHealthCheckCNIBridge,
		model.NodeDeepHealthCheckKubeProxyRules:
		return model.NodeQuarantineReasonCNIHardFail
	case model.NodeDeepHealthCheckDiskInodePressure,
		model.NodeDeepHealthCheckMemoryPressure,
		model.NodeDeepHealthCheckCPULoadPressure:
		return model.NodeQuarantineReasonResourcePressure
	case model.NodeDeepHealthCheckConntrackSaturation:
		return model.NodeQuarantineReasonConntrackSaturated
	default:
		return "hard_fail"
	}
}

func scanNodeDeepHealthResult(scanner sqlScanner) (model.NodeDeepHealthResult, error) {
	var result model.NodeDeepHealthResult
	var quarantineReason sql.NullString
	var quarantineExpiresAt sql.NullTime
	var recoveryJSON []byte
	var checksJSON []byte
	if err := scanner.Scan(
		&result.NodeUpdaterID,
		&result.ClusterNodeName,
		&result.RuntimeID,
		&result.MachineID,
		&result.ObservedOnly,
		&result.OverallStatus,
		&result.QuarantineState,
		&quarantineReason,
		&quarantineExpiresAt,
		&recoveryJSON,
		&checksJSON,
		&result.ReportedAt,
		&result.UpdatedAt,
	); err != nil {
		return model.NodeDeepHealthResult{}, err
	}
	if quarantineReason.Valid {
		result.QuarantineReason = quarantineReason.String
	}
	if quarantineExpiresAt.Valid {
		result.QuarantineExpiresAt = &quarantineExpiresAt.Time
	}
	if len(recoveryJSON) > 0 {
		if err := json.Unmarshal(recoveryJSON, &result.RecoveryConditions); err != nil {
			return model.NodeDeepHealthResult{}, fmt.Errorf("decode node deep health recovery conditions: %w", err)
		}
	}
	if len(checksJSON) > 0 {
		if err := json.Unmarshal(checksJSON, &result.Checks); err != nil {
			return model.NodeDeepHealthResult{}, fmt.Errorf("decode node deep health checks: %w", err)
		}
	}
	return result, nil
}
