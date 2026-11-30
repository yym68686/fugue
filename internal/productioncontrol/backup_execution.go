package productioncontrol

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"time"
)

const (
	BackupExecutionQueueResource    = "maintenance/backup-execution-queue"
	BackupExecutionReleaseComponent = "backup-execution-worker"
)

type BackupExecutionObserver struct {
	SystemID string `json:"systemId"`
	Database string `json:"database"`
	Role     string `json:"role"`
}

func (p BackupExecutionObserver) Validate() error {
	if !validPostgresObservationIdentity(p.SystemID, p.Database, p.Role) {
		return errors.New("invalid backup execution observer")
	}
	return nil
}

// BackupExecutionObservation is a provider snapshot, not write revocation,
// queue drainage, deployment readiness or permission to settle a rollout.
type BackupExecutionObservation struct {
	Provider          BackupExecutionObserver `json:"provider"`
	Resource          string                  `json:"resource"`
	Owner             string                  `json:"owner"`
	OwnerAt           *time.Time              `json:"ownerAt,omitempty"`
	ScanPodUID        *string                 `json:"scanPodUid,omitempty"`
	ScanAt            *time.Time              `json:"scanAt,omitempty"`
	ObservedAt        time.Time               `json:"observedAt"`
	WorkerScanCapable bool                    `json:"workerScanCapable"`
}

const backupExecutionObserverIdentity = `
SELECT NOT pg_catalog.pg_is_in_recovery()
  AND control.system_identifier::text = $1 AND pg_catalog.current_database() = $2
  AND current_user = $3 AND session_user = current_user
  AND r.rolcanlogin AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
  AND NOT EXISTS (SELECT FROM pg_catalog.pg_auth_members m WHERE r.oid IN (m.member, m.roleid))
  AND NOT pg_catalog.has_database_privilege(r.oid, pg_catalog.current_database(), 'CREATE')
  AND NOT pg_catalog.has_schema_privilege(r.oid, 'public', 'CREATE')
  AND NOT pg_catalog.has_schema_privilege(r.oid, 'fugue_backup_execution', 'CREATE')
  AND EXISTS (
    SELECT FROM pg_catalog.pg_class v JOIN pg_catalog.pg_namespace n ON n.oid=v.relnamespace
    JOIN pg_catalog.pg_roles o ON o.oid=n.nspowner AND o.oid=v.relowner
    JOIN pg_catalog.pg_class m ON m.oid=pg_catalog.to_regclass('public.fugue_meta') AND m.relowner=o.oid
    WHERE v.oid=pg_catalog.to_regclass('fugue_backup_execution.worker_observation_v1')
      AND v.relkind='v' AND o.rolsuper AND v.reloptions @> ARRAY['security_barrier=true']
      AND NOT v.reloptions @> ARRAY['security_invoker=true']
  )
  AND NOT EXISTS (
    SELECT FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
    WHERE n.nspname IN ('fugue_backup_execution','fugue_control')
      AND pg_catalog.has_function_privilege(r.oid,p.oid,'EXECUTE')
  )
  AND NOT EXISTS (
    SELECT FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
    WHERE c.relkind IN ('r','p','v','m','f')
      AND (n.nspname IN ('fugue_backup_execution','fugue_control') OR (n.nspname='public'
        AND (c.relname='fugue_meta' OR pg_catalog.starts_with(c.relname,'fugue_backup_'))))
      AND (c.relowner=r.oid OR pg_catalog.has_any_column_privilege(r.oid,c.oid,'INSERT,UPDATE,REFERENCES')
        OR pg_catalog.has_table_privilege(r.oid,c.oid,'DELETE,TRUNCATE,TRIGGER')
        OR (c.oid<>pg_catalog.to_regclass('fugue_backup_execution.worker_observation_v1')
          AND pg_catalog.has_any_column_privilege(r.oid,c.oid,'SELECT')))
  )
FROM pg_catalog.pg_roles r CROSS JOIN pg_catalog.pg_control_system() control WHERE r.rolname=current_user`

var backupScanPodUID = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

func (p BackupExecutionObserver) Observe(ctx context.Context, db *sql.DB) (BackupExecutionObservation, error) {
	var none BackupExecutionObservation
	if db == nil || p.Validate() != nil {
		return none, errors.New("invalid backup execution observer")
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return none, errors.New("backup execution observation could not open a read-only transaction")
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SET LOCAL search_path = pg_catalog, pg_temp; SET LOCAL row_security = off`); err != nil {
		return none, errors.New("backup execution observation could not pin database settings")
	}
	var matched bool
	if err := tx.QueryRowContext(ctx, backupExecutionObserverIdentity, p.SystemID, p.Database, p.Role).Scan(&matched); err != nil || !matched {
		return none, errors.New("backup execution observer identity, privileges or PostgreSQL primary did not match")
	}
	result := BackupExecutionObservation{Provider: p, Resource: BackupExecutionQueueResource}
	err = tx.QueryRowContext(ctx, `SELECT owner,owner_at,scan_pod_uid,scan_at,observed_at,worker_scan_capable
		FROM fugue_backup_execution.worker_observation_v1`).Scan(&result.Owner, &result.OwnerAt,
		&result.ScanPodUID, &result.ScanAt, &result.ObservedAt, &result.WorkerScanCapable)
	if err != nil || !result.consistent() {
		return none, errors.New("backup execution ownership or scan projection is unavailable or inconsistent")
	}
	if err := tx.Commit(); err != nil {
		return none, errors.New("backup execution observation did not finish")
	}
	return result, nil
}

func (o BackupExecutionObservation) consistent() bool {
	return !o.ObservedAt.IsZero() && (o.Owner == "api" || o.Owner == "worker" && o.OwnerAt != nil) &&
		(o.OwnerAt == nil || !o.OwnerAt.IsZero() && !o.OwnerAt.After(o.ObservedAt)) &&
		(o.ScanAt == nil && o.ScanPodUID == nil || o.ScanAt != nil && o.ScanPodUID != nil &&
			!o.ScanAt.IsZero() && !o.ScanAt.After(o.ObservedAt) && backupScanPodUID.MatchString(*o.ScanPodUID))
}

// RequireWorkerProgress matches only a fresh scan by the exact observed Pod.
// The caller must independently verify the Pod, release and predecessor.
func (o BackupExecutionObservation) RequireWorkerProgress(uid string, startedAt, after time.Time) error {
	const maxScanAge = 2 * time.Minute
	if !o.consistent() || o.Owner != "worker" || !o.WorkerScanCapable || startedAt.IsZero() ||
		o.ScanAt == nil || *o.ScanPodUID != uid || o.ScanAt.Before(*o.OwnerAt) ||
		!o.ScanAt.After(startedAt) || !o.ScanAt.After(after) || o.ObservedAt.Sub(*o.ScanAt) > maxScanAge {
		return errors.New("backup execution queue has no fresh scan for the expected Worker Pod")
	}
	return nil
}
