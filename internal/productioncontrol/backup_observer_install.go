package productioncontrol

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"fugue/internal/schemamigrate"

	"github.com/jackc/pgx/v5"
)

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
	if _, err := tx.ExecContext(ctx, `SET LOCAL statement_timeout = '10s';
		SET LOCAL lock_timeout = '250ms'; SET LOCAL search_path = pg_catalog, pg_temp`); err != nil {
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
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('fugue.backup.queue-observation-schema',0))`); err != nil {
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
		return errors.New("backup queue observer role is missing or has unrelated capabilities")
	}
	role := pgx.Identifier{p.Role}.Sanitize()
	if _, err := tx.ExecContext(ctx, `GRANT USAGE ON SCHEMA fugue_backup_execution TO `+role+`;
		GRANT SELECT ON fugue_backup_execution.worker_observation_v1,
			fugue_backup_execution.maintenance_observation_v1 TO `+role+`;
		GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO `+role); err != nil {
		return fmt.Errorf("grant scoped backup queue observations: %w", err)
	}
	return tx.Commit()
}
