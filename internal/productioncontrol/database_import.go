package productioncontrol

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"time"
)

const DatabaseImportQueueResource = "maintenance/database-import-queue"
const DatabaseImportReleaseComponent = "database-import-worker"

func (j *Journal) RequireDatabaseImportReleaseReady(ctx context.Context, scope Scope) error {
	var ready bool
	err := j.db.QueryRowContext(ctx, `SELECT fugue_app_db_import_fence.native_import_release_ready_v1($1,$2)`,
		scope.ClusterID, scope.ResourceID).Scan(&ready)
	if err != nil {
		return fmt.Errorf("read native database import release authority: %w", err)
	}
	if !ready {
		return errors.New("database import release has no verified provider fence for this resource")
	}
	return nil
}

func (e *ExecutionJournal) RequireDatabaseImportReleaseReady(ctx context.Context, scope Scope) error {
	return e.journal.RequireDatabaseImportReleaseReady(ctx, scope)
}

func (j *Journal) DatabaseImportReleaseDrained(ctx context.Context, scope Scope, intent string) (bool, error) {
	var drained bool
	err := j.db.QueryRowContext(ctx, `SELECT fugue_app_db_import_fence.native_import_release_drained_v1($1,$2,$3)`,
		scope.ClusterID, scope.ResourceID, intent).Scan(&drained)
	if err != nil {
		return false, fmt.Errorf("read native database import drain: %w", err)
	}
	return drained, nil
}

func (j *Journal) WaitDatabaseImportReleaseDrained(ctx context.Context, claim Claim) error {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		drained, err := j.DatabaseImportReleaseDrained(ctx, claim.Scope, claim.IntentDigest)
		if err != nil {
			return err
		}
		if drained {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("database import release is awaiting queue drainage: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

var importDrainReleaseID = regexp.MustCompile(`^[1-9][0-9]{0,19}:[1-9][0-9]{0,5}$`)

type DatabaseImportObserver struct {
	SystemID string `json:"systemId"`
	Database string `json:"database"`
	Role     string `json:"role"`
}

func (p DatabaseImportObserver) Validate() error {
	if !validPostgresObservationIdentity(p.SystemID, p.Database, p.Role) {
		return errors.New("invalid database import observer")
	}
	return nil
}

type DatabaseImportPoll struct {
	IntentDigest string    `json:"intentDigest"`
	ClientIP     string    `json:"clientIp"`
	PolledAt     time.Time `json:"polledAt"`
}

type DatabaseImportObservation struct {
	Provider          DatabaseImportObserver `json:"provider"`
	Resource          string                 `json:"resource"`
	Owner             string                 `json:"owner"`
	TransferUnix      int64                  `json:"transferUnix"`
	WriterFenced      bool                   `json:"writerFenced"`
	DrainFenced       bool                   `json:"drainFenced"`
	ObservedAt        time.Time              `json:"observedAt"`
	DrainRelease      string                 `json:"drainRelease,omitempty"`
	DrainExpiresAt    *time.Time             `json:"drainExpiresAt,omitempty"`
	NativeGate        bool                   `json:"nativeGate"`
	PendingIntent     string                 `json:"pendingIntent,omitempty"`
	ClaimsPaused      bool                   `json:"claimsPaused"`
	HasRunning        bool                   `json:"hasRunning"`
	ExecutionEvidence bool                   `json:"executionEvidence"`
}

const importObserverIdentity = `
SELECT NOT pg_catalog.pg_is_in_recovery()
  AND control.system_identifier::text=$1 AND pg_catalog.current_database()=$2
  AND current_user=$3 AND session_user=current_user
  AND r.rolcanlogin AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
  AND NOT EXISTS (SELECT FROM pg_catalog.pg_auth_members m WHERE r.oid IN (m.member,m.roleid))
  AND NOT pg_catalog.has_database_privilege(r.oid,pg_catalog.current_database(),'CREATE')
  AND NOT pg_catalog.has_schema_privilege(r.oid,'public','CREATE')
  AND NOT pg_catalog.has_schema_privilege(r.oid,'fugue_app_db_import_fence','CREATE')
  AND NOT pg_catalog.has_schema_privilege(r.oid,'fugue_app_db_import_worker','CREATE')
  AND EXISTS (
     SELECT FROM pg_catalog.pg_class v JOIN pg_catalog.pg_namespace n ON n.oid=v.relnamespace
     JOIN pg_catalog.pg_roles o ON o.oid=n.nspowner AND o.oid=v.relowner
     JOIN pg_catalog.pg_class q ON q.oid=pg_catalog.to_regclass('public.fugue_app_database_import_jobs') AND q.relowner=o.oid
     WHERE v.oid=pg_catalog.to_regclass('fugue_app_db_import_fence.rollout_observation_v1')
       AND v.relkind='v' AND o.rolsuper AND v.reloptions @> ARRAY['security_barrier=true']
       AND NOT v.reloptions @> ARRAY['security_invoker=true']
  )
  AND NOT EXISTS (
    SELECT FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
    WHERE n.nspname IN ('fugue_app_db_import_fence','fugue_app_db_import_worker','fugue_control')
      AND pg_catalog.has_function_privilege(r.oid,p.oid,'EXECUTE')
      AND p.oid IS DISTINCT FROM pg_catalog.to_regprocedure('fugue_app_db_import_fence.native_import_release_observation_v1()')
      AND p.oid IS DISTINCT FROM pg_catalog.to_regprocedure('fugue_app_db_import_fence.native_import_poll_observation_v1()')
  )
  AND NOT EXISTS (
    SELECT FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
    WHERE c.relkind IN ('r','p','v','m','f') AND (n.nspname IN ('fugue_app_db_import_fence','fugue_app_db_import_worker','fugue_control')
        OR (n.nspname='public' AND c.relname IN ('fugue_meta','fugue_app_database_import_jobs',
            'fugue_source_uploads','fugue_tenants','fugue_apps','fugue_service_bindings',
            'fugue_backing_services','fugue_operations')))
      AND (c.relowner=r.oid OR pg_catalog.has_any_column_privilege(r.oid,c.oid,'INSERT,UPDATE,REFERENCES')
        OR pg_catalog.has_table_privilege(r.oid,c.oid,'DELETE,TRUNCATE,TRIGGER')
        OR (c.oid<>pg_catalog.to_regclass('fugue_app_db_import_fence.rollout_observation_v1')
          AND pg_catalog.has_any_column_privilege(r.oid,c.oid,'SELECT')))
  )
FROM pg_catalog.pg_roles r CROSS JOIN pg_catalog.pg_control_system() control WHERE r.rolname=current_user`

// Observe reads only provider state needed for a database import Worker
// replacement. A drained observation does not extend or acquire a drain.
func (p DatabaseImportObserver) Observe(ctx context.Context, db *sql.DB) (DatabaseImportObservation, error) {
	return p.observe(ctx, db, nil)
}

// ObservePoll reads the most recent poll for the pending native release from
// the same pinned database snapshot as the queue and its authority fences.
func (p DatabaseImportObserver) ObservePoll(ctx context.Context, db *sql.DB) (DatabaseImportObservation, DatabaseImportPoll, error) {
	var poll DatabaseImportPoll
	observation, err := p.observe(ctx, db, &poll)
	return observation, poll, err
}

func (p DatabaseImportObserver) observe(ctx context.Context, db *sql.DB, poll *DatabaseImportPoll) (DatabaseImportObservation, error) {
	if db == nil || p.Validate() != nil {
		return DatabaseImportObservation{}, errors.New("invalid database import observer")
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return DatabaseImportObservation{}, errors.New("database import observation could not open a read-only transaction")
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SET LOCAL search_path = pg_catalog, pg_temp; SET LOCAL row_security = off`); err != nil {
		return DatabaseImportObservation{}, errors.New("database import observation could not pin database settings")
	}
	var matched bool
	if err := tx.QueryRowContext(ctx, importObserverIdentity, p.SystemID, p.Database, p.Role).Scan(&matched); err != nil || !matched {
		return DatabaseImportObservation{}, errors.New("database import reader identity, privileges or PostgreSQL primary did not match")
	}
	report := DatabaseImportObservation{Provider: p, Resource: DatabaseImportQueueResource}
	var release sql.NullString
	var expires sql.NullTime
	err = tx.QueryRowContext(ctx, `SELECT writer,transfer_unix,writer_fenced,drain_fenced,release_id,expires_at,observed_at,has_running
		FROM fugue_app_db_import_fence.rollout_observation_v1`).Scan(&report.Owner, &report.TransferUnix,
		&report.WriterFenced, &report.DrainFenced, &release, &expires, &report.ObservedAt, &report.HasRunning)
	if err != nil {
		return DatabaseImportObservation{}, errors.New("database import rollout projection was not readable")
	}
	report.ObservedAt = report.ObservedAt.UTC()
	if report.Owner != "worker" || !report.WriterFenced || !report.DrainFenced ||
		report.TransferUnix < 1 || report.TransferUnix > report.ObservedAt.Unix()+1 ||
		release.Valid != expires.Valid || (release.Valid && !importDrainReleaseID.MatchString(release.String)) {
		return DatabaseImportObservation{}, errors.New("database import writer, transfer and queue drain fences are inconsistent")
	}
	if expires.Valid {
		until := expires.Time.UTC()
		report.DrainRelease, report.DrainExpiresAt = release.String, &until
		report.ClaimsPaused = until.After(report.ObservedAt)
	}
	var hasNativeObservation bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_catalog.to_regprocedure('fugue_app_db_import_fence.native_import_release_observation_v1()') IS NOT NULL`).Scan(&hasNativeObservation); err != nil {
		return DatabaseImportObservation{}, errors.New("database import native projection could not be checked")
	}
	if hasNativeObservation {
		var pending sql.NullString
		var healthy bool
		if err := tx.QueryRowContext(ctx, `SELECT enabled,pending_intent,healthy
			FROM fugue_app_db_import_fence.native_import_release_observation_v1()`).Scan(&report.NativeGate, &pending, &healthy); err != nil {
			return DatabaseImportObservation{}, errors.New("database import native release projection was not readable")
		}
		if report.NativeGate && (!healthy || report.ClaimsPaused) || pending.Valid && (!report.NativeGate || !digestPattern.MatchString(pending.String)) {
			return DatabaseImportObservation{}, errors.New("database import native release fence is inconsistent")
		}
		report.PendingIntent = pending.String
		report.ClaimsPaused = report.ClaimsPaused || pending.Valid
	}
	if poll != nil && report.NativeGate && report.PendingIntent != "" {
		err := tx.QueryRowContext(ctx, `SELECT intent_digest,client_address,polled_at
			FROM fugue_app_db_import_fence.native_import_poll_observation_v1()`).Scan(&poll.IntentDigest, &poll.ClientIP, &poll.PolledAt)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return DatabaseImportObservation{}, errors.New("database import poll projection was not readable")
		}
		if err == nil {
			addr, addrErr := netip.ParseAddr(poll.ClientIP)
			if addrErr != nil || addr.IsUnspecified() || addr.IsMulticast() || addr.Zone() != "" || poll.IntentDigest != report.PendingIntent ||
				poll.PolledAt.Before(time.Unix(report.TransferUnix, 0)) || poll.PolledAt.After(report.ObservedAt) {
				return DatabaseImportObservation{}, errors.New("database import poll projection differs from the active queue authority")
			}
			poll.ClientIP, poll.PolledAt = addr.Unmap().String(), poll.PolledAt.UTC()
		}
	}
	if err := tx.Commit(); err != nil {
		return DatabaseImportObservation{}, errors.New("database import observation did not finish")
	}
	return report, nil
}

func (o DatabaseImportObservation) RequireDrained(release string, minimum time.Duration) error {
	if !importDrainReleaseID.MatchString(release) || minimum < 0 || minimum > 20*time.Minute {
		return errors.New("invalid expected database import drain window")
	}
	if o.NativeGate || !o.WriterFenced || !o.DrainFenced || o.DrainRelease != release || !o.ClaimsPaused || o.DrainExpiresAt == nil ||
		!o.DrainExpiresAt.After(o.ObservedAt.Add(minimum)) || o.HasRunning {
		return errors.New("database import queue is not drained under the expected rollout")
	}
	return nil
}
