package providergate

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

// RenderBackupMaintenanceJournalRolesSQL stages three dormant principals on
// the pinned primary. None can log in, be assumed through a role membership
// or execute the provider freeze. Signing keys never reach the database.
func RenderBackupMaintenanceJournalRolesSQL(systemID, database, intake, recorder, dispatch string) (string, error) {
	system, err := strconv.ParseUint(systemID, 10, 64)
	if err != nil || system == 0 || strconv.FormatUint(system, 10) != systemID || !backupMaintenanceDatabase.MatchString(database) {
		return "", errors.New("backup maintenance role staging requires a pinned PostgreSQL system and database")
	}
	names := []string{intake, recorder, dispatch}
	for _, name := range names {
		if !backupMaintenanceDatabase.MatchString(name) || strings.HasPrefix(name, "pg_") {
			return "", errors.New("backup maintenance role staging requires simple new role names")
		}
	}
	if intake == recorder || intake == dispatch || recorder == dispatch {
		return "", errors.New("backup maintenance intake, approval and dispatch roles must be distinct")
	}
	roleList := fmt.Sprintf("'%s','%s','%s'", intake, recorder, dispatch)
	require := fmt.Sprintf(`DO $require$
BEGIN
    IF pg_is_in_recovery() OR current_database() <> '%s'
       OR (SELECT system_identifier::text FROM pg_control_system()) <> '%s'
       OR session_user <> current_user
       OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname=session_user AND rolsuper) THEN
        RAISE EXCEPTION 'backup maintenance roles require the pinned primary and its administrator session';
    END IF;
    IF EXISTS (SELECT FROM pg_roles WHERE rolname IN (%s)) THEN
        RAISE EXCEPTION 'backup maintenance role staging refuses an existing role';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid=to_regclass('fugue_control.audit')
          AND conname='audit_event_kind_v4' AND contype='c' AND convalidated)
       OR to_regclass('fugue_backup_execution.maintenance_freeze_observation_v1') IS NULL THEN
        RAISE EXCEPTION 'backup maintenance role staging requires prepared journal and provider objects';
    END IF;
    IF EXISTS (SELECT FROM fugue_backup_execution.native_maintenance_freeze_v1)
       OR EXISTS (SELECT FROM fugue_backup_execution.native_maintenance_freeze_receipt_v1)
       OR EXISTS (SELECT FROM pg_trigger WHERE tgrelid='public.fugue_meta'::regclass
           AND tgname IN ('native_maintenance_handoff_rows','native_maintenance_handoff_truncate')) THEN
        RAISE EXCEPTION 'backup maintenance role staging refuses an active or incomplete provider fence';
    END IF;
END
$require$;`, database, systemID, roleList)
	id := func(s string) string { return pgx.Identifier{s}.Sanitize() }
	create := make([]string, 0, len(names))
	for _, name := range names {
		create = append(create, "CREATE ROLE "+id(name)+" NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD NULL;")
	}
	grants := fmt.Sprintf(`GRANT USAGE ON SCHEMA fugue_control TO %[1]s,%[2]s,%[3]s;
GRANT SELECT, INSERT ON fugue_control.intents TO %[1]s;
GRANT SELECT ON fugue_control.intents TO %[2]s,%[3]s;
GRANT SELECT, INSERT ON fugue_control.approvals TO %[2]s;
GRANT SELECT ON fugue_control.approvals TO %[3]s;
GRANT INSERT ON fugue_control.audit TO %[1]s,%[2]s;
GRANT USAGE ON SCHEMA fugue_backup_execution TO %[3]s;
GRANT SELECT ON fugue_backup_execution.maintenance_freeze_observation_v1 TO %[3]s;`, id(intake), id(recorder), id(dispatch))
	check := fmt.Sprintf(`DO $check$
BEGIN
    IF EXISTS (SELECT FROM pg_roles r
        WHERE r.rolname IN (%[1]s) AND (
          r.rolcanlogin OR r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls
          OR EXISTS (SELECT FROM pg_auth_members m WHERE r.oid IN (m.member,m.roleid))
          OR has_database_privilege(r.oid,current_database(),'CREATE')
          OR EXISTS (SELECT FROM pg_namespace n WHERE n.nspname NOT LIKE 'pg_%%'
               AND n.nspname<>'information_schema' AND has_schema_privilege(r.oid,n.oid,'CREATE'))
          OR has_function_privilege(r.oid,'fugue_backup_execution.apply_approved_maintenance_freeze_v1(text,text,text)','EXECUTE')
          OR has_function_privilege(r.oid,'fugue_backup_execution.freeze_maintenance_handoff_v1(text,text,name,text,timestamptz,text)','EXECUTE')
          OR EXISTS (
            SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            CROSS JOIN LATERAL (SELECT
               (n.nspname='fugue_control' AND (c.relname='intents' OR c.relname='approvals' AND r.rolname IN ('%[3]s','%[4]s')))
                 OR (n.nspname='fugue_backup_execution' AND c.relname='maintenance_freeze_observation_v1' AND r.rolname='%[4]s') AS can_read,
               (n.nspname='fugue_control' AND ((c.relname='intents' AND r.rolname='%[2]s')
                 OR (c.relname='approvals' AND r.rolname='%[3]s') OR (c.relname='audit' AND r.rolname IN ('%[2]s','%[3]s')))) AS can_append
            ) allowed
            WHERE c.relkind IN ('r','p','v','m','f') AND n.nspname NOT LIKE 'pg_%%' AND n.nspname<>'information_schema'
              AND (has_table_privilege(r.oid,c.oid,'SELECT') IS DISTINCT FROM allowed.can_read
                OR has_any_column_privilege(r.oid,c.oid,'SELECT') IS DISTINCT FROM allowed.can_read
                OR has_table_privilege(r.oid,c.oid,'INSERT') IS DISTINCT FROM allowed.can_append
                OR has_any_column_privilege(r.oid,c.oid,'INSERT') IS DISTINCT FROM allowed.can_append
                OR has_any_column_privilege(r.oid,c.oid,'UPDATE,REFERENCES')
                OR has_table_privilege(r.oid,c.oid,'DELETE,TRUNCATE,TRIGGER'))
          )
        )
    ) THEN
        RAISE EXCEPTION 'staged backup maintenance roles have unexpected effective privileges';
    END IF;
END
$check$;`, roleList, intake, recorder, dispatch)
	return strings.Join([]string{"BEGIN ISOLATION LEVEL READ COMMITTED;", backupMaintenanceStageSettings,
		backupMaintenanceStageLock, require, strings.Join(create, "\n"), grants, check, "COMMIT;", ""}, "\n"), nil
}
