package storagemaintenance

import (
	"context"
	"errors"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

type ExecutionStore interface {
	DataGCStore
	IdleTransferStore
	GetDataBackend(string, string, bool) (model.DataBackend, error)
	ListBackupPolicies(contract.BackupPolicyFilter) ([]model.BackupPolicy, error)
	PreviewBackupRetention(string) ([]string, error)
	ReconcileBackupRetention(string) error
	ReconcileEnabledBackupRetention() error
	ListBackupArtifactCleanupCandidates(contract.BackupArtifactCleanupFilter) ([]model.BackupArtifact, error)
}

// Executor dispatches one durable job. The runtime supplies its independently
// scoped storage and Longhorn capabilities. Embedded cleanup is only for
// legacy installations where the API also owns backup execution.
type Executor struct {
	Store                 ExecutionStore
	ReconcileLonghorn     func(context.Context, bool) (map[string]any, error)
	EmbeddedBackupCleanup func(context.Context)
	BackupArtifactGCGrace time.Duration
}

func (e Executor) Run(ctx context.Context, job model.StorageMaintenanceJob) (map[string]any, error) {
	switch job.Kind {
	case "retention":
		if !job.Execute {
			return e.previewBackupRetention(job.ScopeID)
		}
		if job.ScopeID != "" {
			return map[string]any{"policy_id": job.ScopeID}, e.Store.ReconcileBackupRetention(job.ScopeID)
		}
		return map[string]any{"enabled_policies_only": true}, e.Store.ReconcileEnabledBackupRetention()
	case "longhorn-reconcile":
		return e.ReconcileLonghorn(ctx, job.Execute)
	case "backup-cleanup":
		// The backup worker sweeps eligible artifacts, including during an API
		// rollout. Keep the existing job report and retry while it drains them.
		if job.Execute && e.EmbeddedBackupCleanup != nil {
			e.EmbeddedBackupCleanup(ctx)
		}
		candidates, err := e.Store.ListBackupArtifactCleanupCandidates(contract.BackupArtifactCleanupFilter{Before: time.Now().UTC().Add(-e.BackupArtifactGCGrace), Limit: 501})
		if err == nil && job.Execute && len(candidates) > 0 {
			err = ErrLonghornCleanupPending
		}
		return map[string]any{"remaining_candidates": len(candidates), "truncated": len(candidates) == 501, "physical_reclamation": "engine-owned; inspect artifact receipts and repository measurements"}, err
	case "data-gc":
		if strings.HasPrefix(job.ScopeID, RetiredBackendScopePrefix) {
			b, err := e.Store.GetDataBackend(strings.TrimPrefix(job.ScopeID, RetiredBackendScopePrefix), "", true)
			if errors.Is(err, contract.ErrNotFound) {
				return map[string]any{"backend_removed": true}, nil
			}
			if err != nil {
				return nil, err
			}
			gc, err := SweepDataNamespaceGC(ctx, e.Store, model.DataWorkspace{StorageBackendID: b.ID, TenantID: b.TenantID}, 7, !job.Execute)
			return map[string]any{"gc": gc, "retirement_namespace": true}, err
		}
		w, err := e.Store.GetDataWorkspace(job.ScopeID, "", true)
		if err != nil {
			return nil, err
		}
		gc, err := SweepDataNamespaceGC(ctx, e.Store, w, 7, !job.Execute)
		return map[string]any{"gc": gc}, err
	case "transfer-expiry":
		return RetireIdleDataTransfers(ctx, e.Store, job.Execute)
	}
	return nil, contract.ErrInvalidInput
}

func (e Executor) previewBackupRetention(scope string) (map[string]any, error) {
	policies, err := e.Store.ListBackupPolicies(contract.BackupPolicyFilter{PlatformAdmin: true, IncludeDisabled: scope != "", Limit: 10001})
	if err != nil {
		return nil, err
	}
	result := []map[string]any{}
	for _, p := range policies {
		if scope != "" && p.ID != scope {
			continue
		}
		candidates, e := e.Store.PreviewBackupRetention(p.ID)
		if e != nil {
			return nil, e
		}
		result = append(result, map[string]any{"policy_id": p.ID, "enabled": p.Enabled, "retention": p.Retention, "retain_count": p.RetainCount, "candidate_artifact_ids": candidates})
	}
	return map[string]any{"policies": result, "preview": true, "protected_and_restoring": "excluded", "manual_history": "kept until explicit retirement"}, nil
}
