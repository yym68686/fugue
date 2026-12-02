-- Transitional read-only comparison. Run on the enrolled primary inside a
-- read-only transaction. Use a separately scoped login for native readback.
WITH native AS (
    SELECT owner, owner_at, execution_owner, observed_at, queued, running, retrying,
           worker_queue_capable, handoff, last_retention
    FROM fugue_backup_execution.maintenance_observation_v1
), legacy AS (
    SELECT fugue_backup_execution.maintenance_owner_v1() AS owner,
           fugue_backup_execution.owner_v1() AS execution_owner,
           owner.updated_at AS owner_at, job.status, job.updated_at AS job_updated_at,
           job.body->'attempts' AS attempts, job.body->'result'->'preview' AS preview,
           COALESCE(job.kind='retention' AND job.scope_id='' AND job.body->>'execute'='false'
             AND (job.body->>'created_at')::timestamptz=owner.updated_at
             AND probe.updated_at=owner.updated_at,false) AS bound_preview
    FROM (SELECT 1) source
    LEFT JOIN public.fugue_meta owner ON owner.key='backup-maintenance-writer/v1' AND owner.value='worker'
    LEFT JOIN public.fugue_meta probe ON probe.key='backup-maintenance-handoff/job/v1'
    LEFT JOIN public.fugue_storage_maintenance_jobs job ON job.id=probe.value
)
SELECT jsonb_build_object('schema','fugue.backup-maintenance-shadow/v1',
    'database',current_database(),'databaseSystem',system.system_identifier::text,
    'primary',NOT pg_is_in_recovery(),'observedAt',native.observed_at,
    'legacy',to_jsonb(legacy),'native',to_jsonb(native),
    'equal',COALESCE(legacy.owner=native.owner AND legacy.execution_owner=native.execution_owner
        AND legacy.owner_at=native.owner_at AND legacy.bound_preview
        AND legacy.status=native.handoff->>'status' AND legacy.attempts=native.handoff->'attempts'
        AND legacy.preview=native.handoff->'preview'
        AND legacy.job_updated_at=(native.handoff->>'updatedAt')::timestamptz,false),
    -- A private staged table is not a fence. A leftover shared trigger
    -- (even a disabled one) needs investigation before a new draft.
    'freezeInstalled',EXISTS (SELECT FROM pg_trigger
       WHERE tgrelid='public.fugue_meta'::regclass
         AND tgname IN ('native_maintenance_handoff_rows','native_maintenance_handoff_truncate')))
FROM native CROSS JOIN legacy CROSS JOIN pg_control_system() system;
