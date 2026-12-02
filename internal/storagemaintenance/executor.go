package storagemaintenance

import (
	"context"
	"errors"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

type WorkspaceExecutionStore interface {
	DataGCStore
	IdleTransferStore
	GetDataBackend(string, string, bool) (model.DataBackend, error)
}

type BackupExecutionStore interface {
	ListBackupPolicies(contract.BackupPolicyFilter) ([]model.BackupPolicy, error)
	PreviewBackupRetention(string) ([]string, error)
	ReconcileBackupRetention(string) error
	ReconcileEnabledBackupRetention() error
}

type ExecutionStore interface {
	WorkspaceExecutionStore
	BackupExecutionStore
	ListBackupArtifactCleanupCandidates(contract.BackupArtifactCleanupFilter) ([]model.BackupArtifact, error)
}

// Executor preserves the mixed API dispatcher until the ownership transfer.
type Executor struct {
	Store                 ExecutionStore
	ReconcileLonghorn     func(context.Context, bool) (map[string]any, error)
	EmbeddedBackupCleanup func(context.Context)
	BackupArtifactGCGrace time.Duration
}

type WorkspaceExecutor struct {
	Store WorkspaceExecutionStore
}

// BackupExecutor cannot execute workspace maintenance. Embedded cleanup is
// only for legacy installations where the API also owns backup execution.
type BackupExecutor struct {
	Store                  BackupExecutionStore
	ReconcileLonghorn      func(context.Context, bool) (map[string]any, error)
	EmbeddedBackupCleanup  func(context.Context)
	CountCleanupCandidates func(time.Time) (int, error)
}

const backupCleanupReportLimit = 501

func (e Executor) Run(ctx context.Context, job model.StorageMaintenanceJob) (map[string]any, error) {
	if IsBackupJob(job.Kind) {
		return (BackupExecutor{
			Store: e.Store, ReconcileLonghorn: e.ReconcileLonghorn, EmbeddedBackupCleanup: e.EmbeddedBackupCleanup,
			CountCleanupCandidates: func(now time.Time) (int, error) {
				candidates, err := e.Store.ListBackupArtifactCleanupCandidates(contract.BackupArtifactCleanupFilter{
					Before: now.Add(-e.BackupArtifactGCGrace), Limit: backupCleanupReportLimit,
				})
				return len(candidates), err
			},
		}).Run(ctx, job)
	}
	return (WorkspaceExecutor{Store: e.Store}).Run(ctx, job)
}

func (e WorkspaceExecutor) Run(ctx context.Context, job model.StorageMaintenanceJob) (map[string]any, error) {
	switch job.Kind {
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

func (e BackupExecutor) Run(ctx context.Context, job model.StorageMaintenanceJob) (map[string]any, error) {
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
		count, err := e.CountCleanupCandidates(time.Now().UTC())
		if err == nil && job.Execute && count > 0 {
			err = ErrLonghornCleanupPending
		}
		return map[string]any{"remaining_candidates": count, "truncated": count == backupCleanupReportLimit, "physical_reclamation": "engine-owned; inspect artifact receipts and repository measurements"}, err
	}
	return nil, contract.ErrInvalidInput
}

func (e BackupExecutor) previewBackupRetention(scope string) (map[string]any, error) {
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
