package productioncontrol

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

const BackupMaintenanceQueueResource = "maintenance/backup-maintenance-queue"

// BackupMaintenanceObservation reports the queue state on the pinned primary.
type BackupMaintenanceObservation struct {
	Provider           BackupExecutionObserver                `json:"provider"`
	Resource           string                                 `json:"resource"`
	Owner              string                                 `json:"owner"`
	OwnerAt            *time.Time                             `json:"ownerAt,omitempty"`
	ExecutionOwner     string                                 `json:"executionOwner"`
	ObservedAt         time.Time                              `json:"observedAt"`
	Queued             int64                                  `json:"queued"`
	Running            int64                                  `json:"running"`
	Retrying           int64                                  `json:"retrying"`
	WorkerQueueCapable bool                                   `json:"workerQueueCapable"`
	Handoff            *BackupMaintenanceHandoffObservation   `json:"handoff,omitempty"`
	LastRetention      *BackupMaintenanceRetentionObservation `json:"lastRetention,omitempty"`
}

type BackupMaintenanceHandoffObservation struct {
	Status    string     `json:"status"`
	Attempts  int64      `json:"attempts"`
	UpdatedAt *time.Time `json:"updatedAt,omitempty"`
	Preview   bool       `json:"preview"`
}

type BackupMaintenanceRetentionObservation struct {
	CreatedAt  time.Time `json:"createdAt"`
	FinishedAt time.Time `json:"finishedAt"`
}

type BackupMaintenanceFreezeObservation struct {
	Provider       BackupExecutionObserver `json:"provider"`
	Resource       string                  `json:"resource"`
	ClusterID      string                  `json:"clusterId"`
	Owner          string                  `json:"owner"`
	OwnerAt        *time.Time              `json:"ownerAt,omitempty"`
	ShadowDigest   string                  `json:"shadowDigest"`
	FrozenAt       time.Time               `json:"frozenAt"`
	ObservedAt     time.Time               `json:"observedAt"`
	IntentDigest   string                  `json:"intentDigest,omitempty"`
	ApprovalDigest string                  `json:"approvalDigest,omitempty"`
}

// ObserveMaintenanceFreeze verifies the provider fence against its reviewed
// shadow. The observation establishes the fence, not credential revocation.
func (p BackupExecutionObserver) ObserveMaintenanceFreeze(ctx context.Context, db *sql.DB, cluster, shadow string) (BackupMaintenanceFreezeObservation, error) {
	var none BackupMaintenanceFreezeObservation
	if !tokenPattern.MatchString(cluster) || !digestPattern.MatchString(shadow) {
		return none, errors.New("invalid backup maintenance freeze cluster or shadow digest")
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	tx, err := p.beginObservation(ctx, db)
	if err != nil {
		return none, err
	}
	defer tx.Rollback()
	report, err := p.readMaintenanceFreeze(ctx, tx, cluster, shadow)
	if err != nil {
		return none, err
	}
	if err := tx.Commit(); err != nil {
		return none, errors.New("backup maintenance freeze observation did not finish")
	}
	return report, nil
}

func (p BackupExecutionObserver) readMaintenanceFreeze(ctx context.Context, tx *sql.Tx, cluster, shadow string) (BackupMaintenanceFreezeObservation, error) {
	report := BackupMaintenanceFreezeObservation{
		Provider: p, Resource: BackupMaintenanceQueueResource, ClusterID: cluster, ShadowDigest: shadow,
	}
	err := tx.QueryRowContext(ctx, `SELECT queue_owner,owner_at,frozen_at,observed_at,
		COALESCE(to_jsonb(f)->>'intent_digest',''),COALESCE(to_jsonb(f)->>'approval_digest','')
		FROM fugue_backup_execution.maintenance_freeze_observation_v1 f
		WHERE cluster_id=$1 AND system_id=$2 AND database_name=$3 AND shadow_digest=$4`,
		cluster, p.SystemID, p.Database, shadow).Scan(&report.Owner, &report.OwnerAt, &report.FrozenAt, &report.ObservedAt,
		&report.IntentDigest, &report.ApprovalDigest)
	if err != nil || report.FrozenAt.IsZero() || report.ObservedAt.Before(report.FrozenAt) ||
		(report.Owner != "api" && (report.Owner != "worker" || report.OwnerAt == nil)) ||
		(report.OwnerAt != nil && (report.OwnerAt.IsZero() || report.OwnerAt.After(report.FrozenAt))) {
		return BackupMaintenanceFreezeObservation{}, errors.New("backup maintenance fence is unavailable or does not match the reviewed shadow")
	}
	return report, nil
}

// RequireHandoffPreview checks the preview for an independently observed transfer epoch.
func (o BackupMaintenanceObservation) RequireHandoffPreview(transferredAt time.Time) error {
	if transferredAt.IsZero() || !o.consistent() || !o.WorkerQueueCapable ||
		o.Owner != "worker" || !o.OwnerAt.Equal(transferredAt) || o.Handoff == nil ||
		o.Handoff.Status != "succeeded" || !o.Handoff.Preview {
		return errors.New("no completed read-only backup maintenance preview for the expected ownership transfer")
	}
	return nil
}

// RequireRetentionAfter proves the same worker-owned queue completed an
// executing global retention job created after a pinned provider time.
func (o BackupMaintenanceObservation) RequireRetentionAfter(transferredAt, floor time.Time) error {
	if err := o.RequireHandoffPreview(transferredAt); err != nil {
		return err
	}
	if floor.Before(transferredAt) || o.LastRetention == nil || !o.LastRetention.CreatedAt.After(floor) {
		return errors.New("no completed backup retention job created after the expected observation")
	}
	return nil
}

func (p BackupExecutionObserver) ObserveMaintenance(ctx context.Context, db *sql.DB) (BackupMaintenanceObservation, error) {
	var none BackupMaintenanceObservation
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	tx, err := p.beginObservation(ctx, db)
	if err != nil {
		return none, err
	}
	defer tx.Rollback()
	report := BackupMaintenanceObservation{Provider: p, Resource: BackupMaintenanceQueueResource}
	var handoff, retention []byte
	// Keep observing queue counts when the installed view predates continuity evidence.
	err = tx.QueryRowContext(ctx, `SELECT owner,owner_at,execution_owner,observed_at,queued,running,retrying,worker_queue_capable,
		COALESCE(to_jsonb(observation)->'handoff','null'::jsonb),
		COALESCE(to_jsonb(observation)->'last_retention','null'::jsonb)
		FROM fugue_backup_execution.maintenance_observation_v1 observation`).Scan(&report.Owner, &report.OwnerAt,
		&report.ExecutionOwner, &report.ObservedAt, &report.Queued, &report.Running, &report.Retrying, &report.WorkerQueueCapable, &handoff, &retention)
	if err != nil || json.Unmarshal(handoff, &report.Handoff) != nil ||
		json.Unmarshal(retention, &report.LastRetention) != nil || !report.consistent() {
		return none, errors.New("backup maintenance ownership or queue projection is unavailable or inconsistent")
	}
	if err := tx.Commit(); err != nil {
		return none, errors.New("backup maintenance observation did not finish")
	}
	return report, nil
}

func (o BackupMaintenanceObservation) consistent() bool {
	return !o.ObservedAt.IsZero() && (o.ExecutionOwner == "api" || o.ExecutionOwner == "worker") &&
		(o.Owner == "api" || o.Owner == "worker" && o.ExecutionOwner == "worker" && o.OwnerAt != nil) &&
		(o.OwnerAt == nil || !o.OwnerAt.IsZero() && !o.OwnerAt.After(o.ObservedAt)) &&
		o.Queued >= 0 && o.Running >= 0 && o.Retrying >= 0 && o.handoffConsistent() &&
		(o.LastRetention == nil || o.Owner == "worker" && o.OwnerAt != nil &&
			!o.LastRetention.CreatedAt.Before(*o.OwnerAt) && !o.LastRetention.FinishedAt.Before(o.LastRetention.CreatedAt) &&
			!o.LastRetention.FinishedAt.After(o.ObservedAt))
}

func (o BackupMaintenanceObservation) handoffConsistent() bool {
	h := o.Handoff
	if h == nil {
		return true
	}
	if h.Status == "invalid" {
		return h.UpdatedAt == nil && h.Attempts == 0 && !h.Preview
	}
	if o.Owner != "worker" || o.OwnerAt == nil || h.UpdatedAt == nil ||
		h.UpdatedAt.Before(*o.OwnerAt) || h.UpdatedAt.After(o.ObservedAt) {
		return false
	}
	switch h.Status {
	case "queued":
		return h.Attempts == 0 && !h.Preview
	case "running", "retrying", "failed":
		return h.Attempts > 0 && !h.Preview
	case "succeeded":
		return h.Attempts > 0
	default:
		return false
	}
}
