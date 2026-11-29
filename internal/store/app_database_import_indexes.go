package store

const (
	appDatabaseImportAppCreatedIndexDDL       = `CREATE INDEX IF NOT EXISTS idx_fugue_app_database_import_jobs_app_created ON fugue_app_database_import_jobs (app_id, created_at DESC)`
	appDatabaseImportStatusCreatedIndexDDL    = `CREATE INDEX IF NOT EXISTS idx_fugue_app_database_import_jobs_status_created ON fugue_app_database_import_jobs (status, created_at ASC)`
	appDatabaseImportTenantAppCreatedIndexDDL = `CREATE INDEX IF NOT EXISTS idx_fugue_app_database_import_jobs_tenant_app_created ON fugue_app_database_import_jobs (tenant_id, app_id, created_at DESC)`
)

// Runtime bootstrap must not require DDL authority for an existing import
// queue. PostgreSQL checks table ownership for CREATE INDEX IF NOT EXISTS too.
// On a new database this still creates the indexes; on a released database it
// verifies the pinned definitions and refuses to adopt an invalid lookalike.
const appDatabaseImportIndexesSQL = `DO $db_import_indexes$
DECLARE
    queue_oid oid := 'fugue_app_database_import_jobs'::pg_catalog.regclass;
    queue_namespace oid;
    queue_schema name;
    queue_name name;
    wanted record;
    usable boolean;
BEGIN
    SELECT n.oid, n.nspname, c.relname INTO STRICT queue_namespace, queue_schema, queue_name
    FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = queue_oid;

    FOR wanted IN SELECT * FROM (VALUES
        ('idx_fugue_app_database_import_jobs_app_created', 'app_id, created_at DESC'),
        ('idx_fugue_app_database_import_jobs_status_created', 'status, created_at'),
        ('idx_fugue_app_database_import_jobs_tenant_app_created', 'tenant_id, app_id, created_at DESC')
    ) AS indexes(name, keys) LOOP
        SELECT COALESCE(i.indrelid = queue_oid AND i.indisvalid AND i.indisready AND i.indislive
            AND NOT i.indisunique AND NOT i.indisexclusion AND i.indpred IS NULL
            AND pg_catalog.split_part(pg_catalog.pg_get_indexdef(c.oid), ' USING ', 2) =
                pg_catalog.format('btree (%s)', wanted.keys), false)
        INTO usable
        FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_index i ON i.indexrelid = c.oid
        WHERE c.relnamespace = queue_namespace
          AND c.relname = wanted.name;

        IF NOT FOUND THEN
            EXECUTE pg_catalog.format('CREATE INDEX %I ON %I.%I USING btree (%s)',
                wanted.name, queue_schema, queue_name, wanted.keys);
        ELSIF NOT usable THEN
            RAISE EXCEPTION 'database import index % is not usable or has a different definition', wanted.name;
        END IF;
    END LOOP;
END
$db_import_indexes$`
