package productioncontrol

import (
	"errors"
	"fmt"
	"strings"
)

// RenderBackupFreezeAuditStagingSQL advances only the backup-freeze audit
// constraint on a pinned primary. It does not install provider guards,
// change grants, submit a freeze, or authorize the dispatcher.
func RenderBackupFreezeAuditStagingSQL(systemID, database string) (string, error) {
	if !validPostgresObservationIdentity(systemID, database, "journal-owner") {
		return "", errors.New("backup freeze audit staging requires a pinned PostgreSQL system and database")
	}
	guard := fmt.Sprintf(`DO $primary$
BEGIN
    IF pg_is_in_recovery() OR current_database() <> '%s'
       OR (SELECT system_identifier::text FROM pg_control_system()) <> '%s'
       OR current_user <> session_user
       OR NOT EXISTS (
           SELECT FROM pg_roles r
           JOIN pg_namespace n ON n.nspowner=r.oid AND n.nspname='fugue_control'
           JOIN pg_class c ON c.relnamespace=n.oid AND c.relowner=r.oid AND c.relname='audit' AND c.relkind='r'
           WHERE r.rolname=session_user AND r.rolsuper
       ) THEN
        RAISE EXCEPTION 'backup freeze audit staging requires the pinned primary and audit owner';
    END IF;
    IF NOT pg_try_advisory_xact_lock(hashtextextended('fugue.production.schema',0)) THEN
        RAISE EXCEPTION 'a production journal migration is in progress' USING ERRCODE='55P03';
    END IF;
END
$primary$;`, database, systemID)
	// Fail closed for unexpected layout, including an identically named but
	// different constraint. pg_get_expr emits scalar-array equality for
	// these IN checks. Compare the parsed constants rather than row values.
	const verify = `DO $version$
DECLARE
    v3 constant text := '(kind = ANY (ARRAY[''intent.recorded''::text, ''approval.recorded''::text, ''execution.claimed''::text, ''execution.launched''::text, ''execution.completed''::text, ''topology.participation_activated''::text]))';
    v4 constant text := replace(v3, '::text]))', '::text, ''maintenance.backup_frozen''::text]))');
BEGIN
    IF (SELECT count(*) FROM pg_constraint c WHERE c.conrelid='fugue_control.audit'::regclass
          AND c.contype='c' AND (c.conname IN ('audit_kind_check','audit_event_kind_v2','audit_event_kind_v3','audit_event_kind_v4')
             OR (SELECT a.attnum FROM pg_attribute a WHERE a.attrelid=c.conrelid AND a.attname='kind')=ANY(c.conkey))) <> 1
       OR NOT EXISTS (SELECT FROM pg_constraint c WHERE c.conrelid='fugue_control.audit'::regclass
          AND c.contype='c' AND c.convalidated AND c.conislocal
          AND (c.conname,pg_get_expr(c.conbin,c.conrelid)) IN (
              ('audit_event_kind_v3',v3), ('audit_event_kind_v4',v4))) THEN
        RAISE EXCEPTION 'backup freeze audit staging requires the supported v3 or v4 audit constraint';
    END IF;
END
$version$;`
	return strings.Join([]string{
		"BEGIN ISOLATION LEVEL READ COMMITTED;", backupObservationInstallSettings, guard,
		"LOCK TABLE ONLY fugue_control.audit IN ACCESS EXCLUSIVE MODE NOWAIT;", verify,
		backupFreezeAuditSchema, verify, "COMMIT;", "",
	}, "\n"), nil
}
