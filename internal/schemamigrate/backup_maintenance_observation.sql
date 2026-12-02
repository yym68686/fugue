-- Expose counts and ownership, without access to request or result payloads.
SET LOCAL search_path = pg_catalog;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '250ms';

DO $ownership$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_namespace n
        JOIN pg_class m ON m.oid = 'public.fugue_meta'::regclass AND m.relowner = n.nspowner
        -- The application can own the shared queue. The protected metadata
        -- and projection schema remain with the same trusted administrator.
        JOIN pg_class j ON j.oid = 'public.fugue_storage_maintenance_jobs'::regclass
            AND j.relkind IN ('r','p') AND NOT j.relrowsecurity
        JOIN pg_roles r ON r.oid = n.nspowner AND r.rolsuper AND r.rolname = session_user
        WHERE n.nspname = 'fugue_backup_execution' AND r.rolname = current_user
    ) THEN
        RAISE EXCEPTION 'backup maintenance observation requires the metadata and schema administrator and a plain queue table';
    END IF;
END
$ownership$;

CREATE OR REPLACE VIEW fugue_backup_execution.maintenance_observation_v1
WITH (security_barrier = true) AS
SELECT COALESCE(owner.value,'api') AS owner, owner.updated_at AS owner_at,
       COALESCE(executor.value,'api') AS execution_owner,
       statement_timestamp() AS observed_at,
       queue.queued, queue.running, queue.retrying,
       EXISTS (
           SELECT FROM pg_roles w
           WHERE w.rolname = 'fugue_backup_execution_worker' AND w.rolcanlogin
             AND has_schema_privilege(w.oid,'fugue_backup_execution','USAGE')
             AND has_function_privilege(w.oid,to_regprocedure('fugue_backup_execution.maintenance_owner_v1()'),'EXECUTE')
             AND has_function_privilege(w.oid,to_regprocedure('fugue_backup_execution.maintenance_queue_v1()'),'EXECUTE')
             AND has_function_privilege(w.oid,to_regprocedure('fugue_backup_execution.maintenance_schedule_v1(text,text)'),'EXECUTE')
             AND has_function_privilege(w.oid,to_regprocedure('fugue_backup_execution.maintenance_save_v1(text,timestamptz,text,integer,timestamptz,text,jsonb)'),'EXECUTE')
           ) AS worker_queue_capable,
       CASE WHEN marker.key IS NULL THEN NULL
            WHEN preview.id IS NULL THEN jsonb_build_object('status','invalid')
            ELSE jsonb_build_object('status',preview.status,
                'attempts',preview.body->'attempts','updatedAt',preview.updated_at,
                'preview',COALESCE(preview.body#>'{result,preview}'='true'::jsonb,false))
       END AS handoff,
       CASE WHEN retention.id IS NOT NULL THEN
           jsonb_build_object('createdAt',retention.body->'created_at','finishedAt',retention.updated_at)
       END AS last_retention
FROM (
    SELECT count(*) FILTER (WHERE status='queued') AS queued,
           count(*) FILTER (WHERE status='running') AS running,
           count(*) FILTER (WHERE status='retrying') AS retrying
    FROM public.fugue_storage_maintenance_jobs
    WHERE kind IN ('retention','longhorn-reconcile','backup-cleanup')
      AND status IN ('queued','running','retrying')
) queue
LEFT JOIN public.fugue_meta owner ON owner.key='backup-maintenance-writer/v1'
LEFT JOIN public.fugue_meta executor ON executor.key='backup-execution/owner/v1'
LEFT JOIN public.fugue_meta marker ON marker.key='backup-maintenance-handoff/job/v1'
LEFT JOIN public.fugue_storage_maintenance_jobs preview ON preview.id=marker.value
    AND owner.value='worker' AND executor.value='worker' AND marker.updated_at=owner.updated_at
    AND preview.kind='retention' AND preview.scope_id='' AND preview.updated_at>=owner.updated_at
    AND preview.body->>'id'=preview.id AND preview.body->>'kind'=preview.kind AND preview.body->>'status'=preview.status
    AND preview.body->'execute'='false'::jsonb AND jsonb_typeof(preview.body->'attempts')='number'
    AND CASE WHEN jsonb_typeof(preview.body->'created_at')='string'
             THEN (preview.body->>'created_at')::timestamptz=owner.updated_at ELSE false END
LEFT JOIN LATERAL (
    SELECT job.id,job.body,job.updated_at
    FROM public.fugue_storage_maintenance_jobs job
    WHERE owner.value='worker' AND executor.value='worker'
      AND job.kind='retention' AND job.scope_id='' AND job.status='succeeded'
      AND job.body->>'id'=job.id AND job.body->>'kind'=job.kind AND job.body->>'status'=job.status
      AND job.body->'execute'='true'::jsonb AND job.body#>'{result,preview}' IS DISTINCT FROM 'true'::jsonb
      AND CASE WHEN jsonb_typeof(job.body->'attempts')='number'
               THEN (job.body->>'attempts')::numeric>=1 ELSE false END
      AND CASE WHEN jsonb_typeof(job.body->'created_at')='string'
               THEN (job.body->>'created_at')::timestamptz BETWEEN owner.updated_at AND job.updated_at ELSE false END
    ORDER BY job.updated_at DESC,job.id DESC LIMIT 1
) retention ON true;

REVOKE ALL ON fugue_backup_execution.maintenance_observation_v1 FROM PUBLIC;
