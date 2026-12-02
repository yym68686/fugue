package productioncontrol

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"fugue/internal/schemamigrate"

	"github.com/jackc/pgx/v5"
)

const backupObservationInstallSettings = `SET LOCAL statement_timeout = '10s';
SET LOCAL lock_timeout = '250ms'; SET LOCAL search_path = pg_catalog, pg_temp;`

const backupObservationInstallLock = `SELECT pg_advisory_xact_lock(hashtextextended('fugue.backup.queue-observation-schema',0));`

const backupObservationGrantError = "backup queue observer role is missing or has unrelated capabilities"

func backupObservationGrants(p BackupExecutionObserver) string {
	role := pgx.Identifier{p.Role}.Sanitize()
	return `GRANT USAGE ON SCHEMA fugue_backup_execution TO ` + role + `;
	GRANT SELECT ON fugue_backup_execution.worker_observation_v1,
		fugue_backup_execution.maintenance_observation_v1 TO ` + role + `;
	GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO ` + role + `;`
}

// RenderBackupObserverEnrollmentSQL provisions a fresh login through psql.
// The caller supplies a SCRAM verifier as the private psql variable
// backup_observer_scram. An existing login is never changed or adopted.
func RenderBackupObserverEnrollmentSQL(p BackupExecutionObserver) (string, error) {
	if p.Validate() != nil {
		return "", errors.New("backup observer enrollment needs a pinned PostgreSQL identity and new login")
	}
	role, database := pgx.Identifier{p.Role}.Sanitize(), pgx.Identifier{p.Database}.Sanitize()
	guard := fmt.Sprintf(`DO $enroll$
BEGIN
    IF pg_is_in_recovery() OR current_database() <> '%s'
       OR (SELECT system_identifier::text FROM pg_control_system()) <> '%s'
       OR current_user <> session_user
       OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname=session_user AND rolsuper) THEN
        RAISE EXCEPTION 'backup observer enrollment requires the pinned primary and administrator';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('fugue.backup.queue-observation-schema',0));
    IF EXISTS (SELECT FROM pg_roles WHERE rolname='%s') THEN
        RAISE EXCEPTION 'backup observer enrollment refuses an existing login';
    END IF;
END
$enroll$;`, p.Database, p.SystemID, p.Role)
	create := fmt.Sprintf(`CREATE ROLE %s LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS
    CONNECTION LIMIT 2;
ALTER ROLE %s IN DATABASE %s SET default_transaction_read_only = on;
GRANT CONNECT ON DATABASE %s TO %s;`, role, role, database, database, role)
	// Identifiers were validated as simple tokens. The verifier always goes
	// through psql's SQL-literal escaping and never through a shell argument.
	identity := strings.NewReplacer("$1", "'"+p.SystemID+"'", "$2", "'"+p.Database+"'", "$3", "'"+p.Role+"'", "$4", "false").Replace(backupExecutionObserverIdentity)
	check := fmt.Sprintf(`DO $isolate$
BEGIN
    IF NOT coalesce((%s),false) THEN
        RAISE EXCEPTION '%s';
    END IF;
END
$isolate$;`, identity, backupObservationGrantError)
	password := fmt.Sprintf(`SELECT :'backup_observer_scram' ~ '^SCRAM-SHA-256\$4096:[A-Za-z0-9+/]{22}={2}\$[A-Za-z0-9+/]{43}=:([A-Za-z0-9+/]{43})=$' AS backup_observer_scram_valid \gset
\if :backup_observer_scram_valid
ALTER ROLE %s PASSWORD :'backup_observer_scram';
\else
DO $invalid$ BEGIN RAISE EXCEPTION 'a standard SCRAM-SHA-256 verifier is required'; END $invalid$;
\endif`, role)
	return strings.Join([]string{"BEGIN;", backupObservationInstallSettings, guard, create, check,
		backupObservationGrants(p), password, "COMMIT;", ""}, "\n"), nil
}

// RenderBackupObservationStagingSQL prepares the private observations on
// providers that only admit their administrator over a local console.
// The transaction never grants access, provisions a login, or freezes a queue.
func RenderBackupObservationStagingSQL(systemID, database string) (string, error) {
	if !validPostgresObservationIdentity(systemID, database, "backup-observer") {
		return "", errors.New("backup observation staging requires a pinned PostgreSQL system and database")
	}
	// The identity validator permits only a canonical number and a simple token.
	// Refuse to replace existing observations: changing what preexisting
	// readers can see is not a private staging operation.
	guard := fmt.Sprintf(`DO $staging$
BEGIN
    IF pg_is_in_recovery() OR current_database() <> '%s'
       OR (SELECT system_identifier::text FROM pg_control_system()) <> '%s'
       OR current_user <> session_user
       OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname=session_user AND rolsuper) THEN
        RAISE EXCEPTION 'backup observation staging requires the pinned primary and its administrator session';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('fugue.backup.queue-observation-schema',0));
    IF to_regclass('fugue_backup_execution.worker_observation_v1') IS NOT NULL
       OR to_regclass('fugue_backup_execution.maintenance_observation_v1') IS NOT NULL THEN
        RAISE EXCEPTION 'backup observation staging requires both views to be absent';
    END IF;
END
$staging$;`, database, systemID)
	const private = `DO $acl$
BEGIN
    IF EXISTS (SELECT FROM pg_class v
        CROSS JOIN LATERAL aclexplode(coalesce(v.relacl,acldefault('r',v.relowner))) acl
        WHERE v.oid IN ('fugue_backup_execution.worker_observation_v1'::regclass,
                        'fugue_backup_execution.maintenance_observation_v1'::regclass)
          AND acl.grantee<>v.relowner) THEN
        RAISE EXCEPTION 'backup observation staging would expose a view through default privileges';
    END IF;
END
$acl$;`
	return strings.Join([]string{"BEGIN;", backupObservationInstallSettings, guard,
		schemamigrate.BackupExecutionObservationSQL, schemamigrate.BackupMaintenanceObservationSQL, private, "COMMIT;", ""}, "\n"), nil
}

// InstallBackupQueueObservations prepares shadow observation on the enrolled
// primary. Existing queue ownership and worker credentials are independent.
func InstallBackupQueueObservations(ctx context.Context, db *sql.DB, p BackupExecutionObserver) error {
	if db == nil || p.Validate() != nil {
		return errors.New("backup observations require an enrolled database and observer login")
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, backupObservationInstallSettings); err != nil {
		return err
	}
	var pinned bool
	err = tx.QueryRowContext(ctx, `SELECT NOT pg_is_in_recovery() AND current_database()=$1
		AND system.system_identifier::text=$2 AND current_user=session_user
		AND (SELECT rolsuper FROM pg_roles WHERE rolname=session_user)
		FROM pg_control_system() system`, p.Database, p.SystemID).Scan(&pinned)
	if err != nil || !pinned {
		return errors.New("backup observations require the pinned primary and its administrator session")
	}
	if _, err := tx.ExecContext(ctx, backupObservationInstallLock); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, schemamigrate.BackupExecutionObservationSQL); err != nil {
		return fmt.Errorf("install the backup execution observation: %w", err)
	}
	if _, err := tx.ExecContext(ctx, schemamigrate.BackupMaintenanceObservationSQL); err != nil {
		return fmt.Errorf("install the backup maintenance observation: %w", err)
	}
	var isolated bool
	err = tx.QueryRowContext(ctx, backupExecutionObserverIdentity, p.SystemID, p.Database, p.Role, false).Scan(&isolated)
	if err != nil || !isolated {
		return errors.New(backupObservationGrantError)
	}
	if _, err := tx.ExecContext(ctx, backupObservationGrants(p)); err != nil {
		return fmt.Errorf("grant scoped backup queue observations: %w", err)
	}
	return tx.Commit()
}
