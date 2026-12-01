package productioncontrol

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const BackupMaintenanceQueueResource = "maintenance/backup-maintenance-queue"

// BackupMaintenanceObservation reports the queue state on the pinned primary.
type BackupMaintenanceObservation struct {
	Provider           BackupExecutionObserver `json:"provider"`
	Resource           string                  `json:"resource"`
	Owner              string                  `json:"owner"`
	OwnerAt            *time.Time              `json:"ownerAt,omitempty"`
	ExecutionOwner     string                  `json:"executionOwner"`
	ObservedAt         time.Time               `json:"observedAt"`
	Queued             int64                   `json:"queued"`
	Running            int64                   `json:"running"`
	Retrying           int64                   `json:"retrying"`
	WorkerQueueCapable bool                    `json:"workerQueueCapable"`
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
	err = tx.QueryRowContext(ctx, `SELECT owner,owner_at,execution_owner,observed_at,queued,running,retrying,worker_queue_capable
		FROM fugue_backup_execution.maintenance_observation_v1`).Scan(&report.Owner, &report.OwnerAt,
		&report.ExecutionOwner, &report.ObservedAt, &report.Queued, &report.Running, &report.Retrying, &report.WorkerQueueCapable)
	if err != nil || !report.consistent() {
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
		o.Queued >= 0 && o.Running >= 0 && o.Retrying >= 0
}
