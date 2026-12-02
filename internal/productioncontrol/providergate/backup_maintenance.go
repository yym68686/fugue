package providergate

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

//go:embed backup_maintenance.sql
var backupMaintenanceSchema string

const backupMaintenanceStageSettings = `SET LOCAL statement_timeout = '10s';
SET LOCAL lock_timeout = '250ms'; SET LOCAL search_path = pg_catalog, pg_temp;`
const backupMaintenanceStageLock = `DO $stage$
BEGIN
    IF NOT pg_try_advisory_xact_lock(hashtextextended('fugue.backup.maintenance-provider-schema',0)) THEN
        RAISE EXCEPTION 'backup maintenance provider schema installation is busy' USING ERRCODE='55P03';
    END IF;
END
$stage$;`

var backupMaintenanceDatabase = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

// RenderBackupMaintenanceProviderStagingSQL installs only private objects on
// a pinned primary through its local console. It does not attach the guards
// on the shared metadata table, grant dispatch, or freeze the queue.
func RenderBackupMaintenanceProviderStagingSQL(systemID, database string) (string, error) {
	system, err := strconv.ParseUint(systemID, 10, 64)
	if err != nil || system == 0 || strconv.FormatUint(system, 10) != systemID || !backupMaintenanceDatabase.MatchString(database) {
		return "", errors.New("backup maintenance provider staging requires a pinned PostgreSQL system and database")
	}
	identity := fmt.Sprintf(`DO $primary$
BEGIN
    IF pg_is_in_recovery() OR current_database() <> '%s'
       OR (SELECT system_identifier::text FROM pg_control_system()) <> '%s'
       OR current_user <> session_user
       OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname=session_user AND rolsuper) THEN
        RAISE EXCEPTION 'backup maintenance provider staging requires the pinned primary and its administrator session';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_constraint
        WHERE conrelid=to_regclass('fugue_control.audit') AND conname='audit_event_kind_v4'
          AND contype='c' AND convalidated)
       OR to_regclass('fugue_backup_execution.maintenance_observation_v1') IS NULL THEN
        RAISE EXCEPTION 'backup maintenance provider staging requires journal audit v4 and the queue observation';
    END IF;
END
$primary$;`, database, systemID)
	const relations = `'native_maintenance_freeze_v1','native_maintenance_freeze_receipt_v1','maintenance_freeze_observation_v1'`
	const functions = `'reject_maintenance_freeze_rewrite_v1','guard_maintenance_handoff_v1','freeze_maintenance_handoff_v1','apply_approved_maintenance_freeze_v1'`
	const markers = `SELECT FROM pg_trigger
        WHERE tgrelid='public.fugue_meta'::regclass
          AND tgname IN ('native_maintenance_handoff_rows','native_maintenance_handoff_truncate')`
	const privateStage = `DO $private$
DECLARE
    scope oid := 'fugue_backup_execution'::regnamespace;
BEGIN
    IF EXISTS (SELECT FROM pg_class WHERE relnamespace=scope AND relname IN (` + relations + `))
       OR EXISTS (SELECT FROM pg_proc WHERE pronamespace=scope AND proname IN (` + functions + `))
       OR EXISTS (` + markers + `) THEN
        RAISE EXCEPTION 'backup maintenance provider staging refuses pre-existing freeze objects';
    END IF;
END
$private$;`
	const verifyStage = `DO $verify$
BEGIN
    IF EXISTS (SELECT FROM pg_class c
        CROSS JOIN LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) acl
        WHERE c.relnamespace='fugue_backup_execution'::regnamespace AND c.relname IN (` + relations + `) AND acl.grantee<>c.relowner)
       OR EXISTS (SELECT FROM pg_proc p
        CROSS JOIN LATERAL aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) acl
        WHERE p.pronamespace='fugue_backup_execution'::regnamespace AND p.proname IN (` + functions + `) AND acl.grantee<>p.proowner)
       OR EXISTS (` + markers + `)
       OR EXISTS (SELECT FROM fugue_backup_execution.native_maintenance_freeze_v1) THEN
        RAISE EXCEPTION 'backup maintenance provider staging exposed or activated the freeze';
    END IF;
END
$verify$;`
	return strings.Join([]string{"BEGIN ISOLATION LEVEL READ COMMITTED;", backupMaintenanceStageSettings,
		identity, backupMaintenanceStageLock, privateStage, backupMaintenanceSchema, verifyStage, "COMMIT;", ""}, "\n"), nil
}

// ApplyBackupMaintenanceSchema stages the provider objects. It does not
// attach the shared metadata guards or change the current owner.
func ApplyBackupMaintenanceSchema(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("backup maintenance provider database is required")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, backupMaintenanceStageSettings); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, backupMaintenanceStageLock); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, backupMaintenanceSchema); err != nil {
		return fmt.Errorf("install backup maintenance transfer freeze: %w", err)
	}
	return tx.Commit()
}
