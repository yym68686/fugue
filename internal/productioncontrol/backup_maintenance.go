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
	Provider           BackupExecutionObserver              `json:"provider"`
	Resource           string                               `json:"resource"`
	Owner              string                               `json:"owner"`
	OwnerAt            *time.Time                           `json:"ownerAt,omitempty"`
	ExecutionOwner     string                               `json:"executionOwner"`
	ObservedAt         time.Time                            `json:"observedAt"`
	Queued             int64                                `json:"queued"`
	Running            int64                                `json:"running"`
	Retrying           int64                                `json:"retrying"`
	WorkerQueueCapable bool                                 `json:"workerQueueCapable"`
	Handoff            *BackupMaintenanceHandoffObservation `json:"handoff,omitempty"`
}

type BackupMaintenanceHandoffObservation struct {
	Status    string     `json:"status"`
	Attempts  int64      `json:"attempts"`
	UpdatedAt *time.Time `json:"updatedAt,omitempty"`
	Preview   bool       `json:"preview"`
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
	var handoff []byte
	// Keep observing queue counts when the installed view predates handoff evidence.
	err = tx.QueryRowContext(ctx, `SELECT owner,owner_at,execution_owner,observed_at,queued,running,retrying,worker_queue_capable,
		COALESCE(to_jsonb(observation)->'handoff','null'::jsonb)
		FROM fugue_backup_execution.maintenance_observation_v1 observation`).Scan(&report.Owner, &report.OwnerAt,
		&report.ExecutionOwner, &report.ObservedAt, &report.Queued, &report.Running, &report.Retrying, &report.WorkerQueueCapable, &handoff)
	if err != nil || json.Unmarshal(handoff, &report.Handoff) != nil || !report.consistent() {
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
		o.Queued >= 0 && o.Running >= 0 && o.Retrying >= 0 && o.handoffConsistent()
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
