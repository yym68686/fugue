-- The queue and release journal must be in the same PostgreSQL database.
-- Installing this schema leaves the legacy gate in control until freeze.
DO $owner$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_roles r
        JOIN pg_namespace n ON n.nspowner=r.oid AND n.nspname='fugue_app_db_import_fence'
        JOIN pg_class q ON q.relowner=r.oid AND q.oid='public.fugue_app_database_import_jobs'::regclass
        WHERE r.rolsuper AND r.rolname=current_user AND r.rolname=session_user
    ) THEN
        RAISE EXCEPTION 'native import queue gate requires the transferred queue owner';
    END IF;
END
$owner$;

CREATE TABLE IF NOT EXISTS fugue_app_db_import_fence.native_release_scope_v1 (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    cluster_id text NOT NULL CHECK (cluster_id ~ '^[a-z0-9][a-z0-9_-]{0,95}$'),
    resource_id text NOT NULL CHECK (resource_id ~ '^kubernetes/[a-z0-9]([a-z0-9-]*[a-z0-9])?/deployment/[a-z0-9]([a-z0-9.-]*[a-z0-9])?$'),
    revocation_digest text NOT NULL CHECK (revocation_digest ~ '^sha256:[a-f0-9]{64}$'),
    drainage_digest text NOT NULL CHECK (drainage_digest ~ '^sha256:[a-f0-9]{64}$' AND drainage_digest <> revocation_digest),
    dispatch_login name NOT NULL,
    dispatch_oid oid NOT NULL,
    launch_login name NOT NULL CHECK ((launch_login=dispatch_login) = (launch_oid=dispatch_oid)),
    launch_oid oid NOT NULL,
    settlement_login name NOT NULL CHECK (settlement_login NOT IN (dispatch_login,launch_login)),
    settlement_oid oid NOT NULL CHECK (settlement_oid NOT IN (dispatch_oid,launch_oid)),
    frozen_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON fugue_app_db_import_fence.native_release_scope_v1 FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_app_db_import_fence.guard_legacy_release_drain_v1()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $body$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed'
       OR NOT pg_try_advisory_xact_lock(hashtextextended('app-database-import/v1/writer',0)) THEN
        RAISE EXCEPTION 'database import drain is busy or stale' USING ERRCODE='55P03';
    END IF;
    IF EXISTS (SELECT FROM fugue_app_db_import_fence.native_release_scope_v1) THEN
        RAISE EXCEPTION 'legacy database import drain is retired' USING ERRCODE='42501';
    END IF;
    RETURN NULL;
END
$body$;
REVOKE ALL ON FUNCTION fugue_app_db_import_fence.guard_legacy_release_drain_v1() FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_app_db_import_fence.reject_native_release_scope_rewrite_v1()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $body$
BEGIN
    RAISE EXCEPTION 'database import release scope is immutable' USING ERRCODE='42501';
END
$body$;
REVOKE ALL ON FUNCTION fugue_app_db_import_fence.reject_native_release_scope_rewrite_v1() FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_app_db_import_fence.guard_native_import_claim_v1()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $body$
BEGIN
    IF EXISTS (
        SELECT FROM fugue_app_db_import_fence.native_release_scope_v1 scope
        JOIN fugue_control.execution_claims claim USING (cluster_id,resource_id)
        LEFT JOIN fugue_control.execution_results terminal USING (intent_digest)
        WHERE terminal.intent_digest IS NULL
    ) THEN
        RAISE EXCEPTION 'database import claims paused for a pending native release' USING ERRCODE='55P03';
    END IF;
    RETURN NEW;
END
$body$;
REVOKE ALL ON FUNCTION fugue_app_db_import_fence.guard_native_import_claim_v1() FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_app_db_import_fence.native_import_release_healthy_v1()
RETURNS boolean LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $body$
    SELECT NOT pg_is_in_recovery()
        AND EXISTS (SELECT FROM fugue_app_db_import_fence.rollout_observation_v1
                    WHERE writer='worker' AND writer_fenced AND drain_fenced)
        AND 6 = (
            SELECT count(*) FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid
            JOIN pg_namespace n ON n.oid=p.pronamespace
            JOIN pg_roles r ON r.oid=n.nspowner AND r.oid=p.proowner
            WHERE r.rolsuper AND n.nspname='fugue_app_db_import_fence'
                AND t.tgenabled='A' AND NOT t.tgisinternal AND t.tgnargs=0
                AND (t.tgrelid,t.tgname,p.proname,t.tgtype,p.prosecdef) IN (
                    ('public.fugue_app_database_import_jobs'::regclass,'fugue_native_import_claim','guard_native_import_claim_v1',19,true),
                    ('fugue_app_db_import_fence.rollout_drain_v1'::regclass,'fugue_legacy_import_drain_closed','guard_legacy_release_drain_v1',62,true),
                    ('fugue_app_db_import_fence.native_release_scope_v1'::regclass,'fugue_native_import_scope_immutable','reject_native_release_scope_rewrite_v1',58,false),
                    ('fugue_control.execution_claims'::regclass,'fugue_native_import_release_claim','guard_native_import_execution_v1',7,true),
                    ('fugue_control.execution_launches'::regclass,'fugue_native_import_release_launch','guard_native_import_execution_v1',7,true),
                    ('fugue_control.execution_results'::regclass,'fugue_native_import_release_result','guard_native_import_execution_v1',7,true)
                )
                AND (CASE WHEN t.tgname='fugue_native_import_claim' THEN
                    pg_get_triggerdef(t.oid)=
                    'CREATE TRIGGER fugue_native_import_claim BEFORE UPDATE OF status ON public.fugue_app_database_import_jobs FOR EACH ROW WHEN (((old.status = ''pending''::text) AND (new.status = ''running''::text))) EXECUTE FUNCTION fugue_app_db_import_fence.guard_native_import_claim_v1()'
                ELSE t.tgqual IS NULL AND t.tgattr::text='' END)
        )
$body$;
REVOKE ALL ON FUNCTION fugue_app_db_import_fence.native_import_release_healthy_v1() FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_app_db_import_fence.native_import_login_isolated_v1(
    login_name name, login_oid oid, may_claim boolean, may_launch boolean
)
RETURNS boolean LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $body$
    SELECT EXISTS (
        SELECT FROM pg_roles r WHERE r.oid=login_oid AND r.rolname=login_name
            AND r.rolcanlogin AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls)
            AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE r.oid IN (m.member,m.roleid))
            AND NOT has_database_privilege(r.oid,current_database(),'CREATE')
            AND NOT has_schema_privilege(r.oid,'fugue_control','CREATE')
            AND NOT has_schema_privilege(r.oid,'fugue_app_db_import_fence','CREATE')
            AND NOT has_any_column_privilege(r.oid,'public.fugue_app_database_import_jobs','INSERT,UPDATE')
            AND NOT has_table_privilege(r.oid,'public.fugue_app_database_import_jobs','DELETE,TRUNCATE,TRIGGER')
            AND NOT EXISTS (
                SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname IN ('fugue_control','fugue_app_db_import_fence')
                    AND c.relkind IN ('r','p','v') AND (
                        c.relowner=r.oid OR has_any_column_privilege(r.oid,c.oid,'UPDATE,REFERENCES')
                        OR has_table_privilege(r.oid,c.oid,'DELETE,TRUNCATE,TRIGGER')
                        OR (has_any_column_privilege(r.oid,c.oid,'INSERT') AND NOT (n.nspname='fugue_control' AND (
                            (may_claim AND c.relname IN ('execution_claims','registry_rehome_admissions'))
                            OR (may_launch AND c.relname='execution_launches')
                            OR (NOT may_claim AND NOT may_launch AND c.relname IN (
                                'execution_results','registry_rehome_applied','registry_rehome_no_write'))
                        )))
                    )
            )
            AND NOT has_function_privilege(r.oid,'fugue_app_db_import_fence.freeze_native_import_release_v1(text,text,text,text,name,name,name)','EXECUTE')
    )
$body$;
REVOKE ALL ON FUNCTION fugue_app_db_import_fence.native_import_login_isolated_v1(name,oid,boolean,boolean) FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_app_db_import_fence.native_import_release_ready_v1(cluster text, resource text)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $body$
    SELECT EXISTS (SELECT FROM fugue_app_db_import_fence.native_release_scope_v1 s
                   WHERE (s.cluster_id,s.resource_id)=(cluster,resource)
                       AND fugue_app_db_import_fence.native_import_login_isolated_v1(s.dispatch_login,s.dispatch_oid,true,s.dispatch_oid=s.launch_oid)
                       AND fugue_app_db_import_fence.native_import_login_isolated_v1(s.launch_login,s.launch_oid,s.dispatch_oid=s.launch_oid,true)
                       AND fugue_app_db_import_fence.native_import_login_isolated_v1(s.settlement_login,s.settlement_oid,false,false))
        AND fugue_app_db_import_fence.native_import_release_healthy_v1()
        AND NOT EXISTS (SELECT FROM fugue_app_db_import_fence.rollout_drain_v1 WHERE expires_at>statement_timestamp())
$body$;
REVOKE ALL ON FUNCTION fugue_app_db_import_fence.native_import_release_ready_v1(text,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_app_db_import_fence.native_import_release_drained_v1(cluster text, resource text, intent text)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $body$
    SELECT fugue_app_db_import_fence.native_import_release_ready_v1(cluster,resource)
        AND EXISTS (
            SELECT FROM fugue_control.execution_claims c LEFT JOIN fugue_control.execution_results r USING (intent_digest)
            WHERE (c.cluster_id,c.resource_id,c.intent_digest)=(cluster,resource,intent) AND r.intent_digest IS NULL
        )
        AND NOT EXISTS (SELECT FROM public.fugue_app_database_import_jobs WHERE status='running')
$body$;
REVOKE ALL ON FUNCTION fugue_app_db_import_fence.native_import_release_drained_v1(text,text,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_app_db_import_fence.native_import_release_observation_v1()
RETURNS TABLE(enabled boolean, pending_intent text, healthy boolean)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $body$
    SELECT s.singleton IS TRUE, (
        SELECT claim.intent_digest FROM fugue_control.execution_claims claim
        LEFT JOIN fugue_control.execution_results result USING (intent_digest)
        WHERE (claim.cluster_id,claim.resource_id)=(s.cluster_id,s.resource_id) AND result.intent_digest IS NULL
    ), COALESCE(
        fugue_app_db_import_fence.native_import_release_ready_v1(s.cluster_id,s.resource_id),false)
    FROM (VALUES (true)) AS only_row(singleton)
    LEFT JOIN fugue_app_db_import_fence.native_release_scope_v1 s USING (singleton)
$body$;
REVOKE ALL ON FUNCTION fugue_app_db_import_fence.native_import_release_observation_v1() FROM PUBLIC;

CREATE TABLE IF NOT EXISTS fugue_app_db_import_fence.native_release_poll_v1 (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    intent_digest text NOT NULL REFERENCES fugue_control.execution_claims(intent_digest),
    client_addr inet NOT NULL,
    polled_at timestamptz NOT NULL
);
REVOKE ALL ON fugue_app_db_import_fence.native_release_poll_v1 FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_app_db_import_fence.record_native_import_poll_v1()
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $body$
DECLARE
    pending text;
    source inet := inet_client_addr();
BEGIN
    IF session_user <> 'fugue_app_db_import_worker' OR source IS NULL OR pg_is_in_recovery() THEN
        RETURN;
    END IF;
    SELECT claim.intent_digest INTO pending
    FROM fugue_app_db_import_fence.native_release_scope_v1 scope
    JOIN fugue_control.execution_claims claim USING (cluster_id,resource_id)
    LEFT JOIN fugue_control.execution_results result USING (intent_digest)
    WHERE result.intent_digest IS NULL;
    IF pending IS NULL OR NOT pg_try_advisory_xact_lock(hashtextextended('app-database-import/v1/native-poll',0)) THEN
        RETURN;
    END IF;
    INSERT INTO fugue_app_db_import_fence.native_release_poll_v1(intent_digest,client_addr,polled_at)
    VALUES (pending,source,clock_timestamp())
    ON CONFLICT (singleton) DO UPDATE SET (intent_digest,client_addr,polled_at) =
        (EXCLUDED.intent_digest,EXCLUDED.client_addr,EXCLUDED.polled_at);
END
$body$;
REVOKE ALL ON FUNCTION fugue_app_db_import_fence.record_native_import_poll_v1() FROM PUBLIC;
GRANT USAGE ON SCHEMA fugue_app_db_import_fence TO fugue_app_db_import_definer;
GRANT EXECUTE ON FUNCTION fugue_app_db_import_fence.record_native_import_poll_v1() TO fugue_app_db_import_definer;

-- Keep the original function OID and calling convention for running workers.
DO $poll_owner$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_proc p JOIN pg_roles r ON r.oid=p.proowner
        WHERE p.oid=to_regprocedure('fugue_app_db_import_worker.pending_v1(integer)')
          AND r.rolname='fugue_app_db_import_definer' AND p.prosecdef
          AND NOT (r.rolcanlogin OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
    ) THEN
        RAISE EXCEPTION 'native import observation requires the isolated polling function';
    END IF;
END
$poll_owner$;

CREATE OR REPLACE FUNCTION fugue_app_db_import_worker.pending_v1(p_limit int)
RETURNS SETOF text LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $pending$
BEGIN
    IF p_limit IS NULL OR p_limit < 1 OR p_limit > 5 THEN
        RAISE EXCEPTION 'invalid database import batch' USING ERRCODE='22023';
    END IF;
    IF NOT fugue_app_db_import_worker.can_execute_v1() THEN RETURN; END IF;
    RETURN QUERY
        SELECT pending.id FROM public.fugue_app_database_import_jobs pending
        JOIN public.fugue_tenants t ON t.id = pending.tenant_id
        WHERE pending.status = 'pending' AND t.status <> 'access-held'
          AND NOT EXISTS (SELECT FROM public.fugue_app_database_import_jobs running
                          WHERE running.app_id = pending.app_id AND running.status = 'running')
        ORDER BY pending.created_at, pending.id LIMIT p_limit;
    PERFORM fugue_app_db_import_fence.record_native_import_poll_v1();
END
$pending$;

CREATE OR REPLACE FUNCTION fugue_app_db_import_fence.native_import_poll_observation_v1()
RETURNS TABLE(intent_digest text, client_address text, polled_at timestamptz)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $body$
    SELECT poll.intent_digest,host(poll.client_addr),poll.polled_at
    FROM fugue_app_db_import_fence.native_release_poll_v1 poll
    JOIN fugue_app_db_import_fence.native_import_release_observation_v1() state
      ON state.healthy AND state.pending_intent=poll.intent_digest
$body$;
REVOKE ALL ON FUNCTION fugue_app_db_import_fence.native_import_poll_observation_v1() FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_app_db_import_fence.guard_native_import_execution_v1()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $body$
DECLARE
    claim_cluster text;
    claim_resource text;
    operation text;
    authority fugue_app_db_import_fence.native_release_scope_v1%ROWTYPE;
BEGIN
    IF TG_RELID='fugue_control.execution_claims'::regclass THEN
        claim_cluster := NEW.cluster_id;
        claim_resource := NEW.resource_id;
    ELSE
        SELECT c.cluster_id,c.resource_id INTO claim_cluster,claim_resource
          FROM fugue_control.execution_claims c WHERE c.intent_digest=NEW.intent_digest;
    END IF;
    IF claim_resource IS NULL OR claim_resource NOT LIKE 'kubernetes/%/deployment/%' THEN
        RETURN NEW;
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'native import execution requires a current journal snapshot' USING ERRCODE='40001';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('fugue.production.execution' || chr(10) || claim_cluster || chr(10) || claim_resource,0));
    SELECT * INTO authority FROM fugue_app_db_import_fence.native_release_scope_v1 s
        WHERE (s.cluster_id,s.resource_id)=(claim_cluster,claim_resource);
    IF NOT FOUND THEN
        RETURN NEW;
    END IF;
    IF session_user <> (CASE TG_RELID
        WHEN 'fugue_control.execution_results'::regclass THEN authority.settlement_login
        WHEN 'fugue_control.execution_launches'::regclass THEN authority.launch_login
        ELSE authority.dispatch_login END) THEN
        RAISE EXCEPTION 'database import release uses a different writer login' USING ERRCODE='42501';
    END IF;
    IF NOT pg_try_advisory_xact_lock(hashtextextended('app-database-import/v1/writer',0)) THEN
        RAISE EXCEPTION 'database import queue writer boundary is busy' USING ERRCODE='55P03';
    END IF;
    IF NOT fugue_app_db_import_fence.native_import_release_ready_v1(claim_cluster,claim_resource) THEN
        RAISE EXCEPTION 'database import queue fences differ from the frozen boundary' USING ERRCODE='55000';
    END IF;
    SELECT convert_from(i.envelope,'UTF8')::jsonb->>'operation' INTO operation
        FROM fugue_control.intents i WHERE i.digest=NEW.intent_digest;
    IF operation IS NULL OR operation NOT IN ('component_release','component_registry_rehome') THEN
        RAISE EXCEPTION 'database import release scope accepts only component operations' USING ERRCODE='42501';
    END IF;
    IF TG_RELID='fugue_control.execution_claims'::regclass THEN
        IF EXISTS (SELECT FROM fugue_control.execution_claims c LEFT JOIN fugue_control.execution_results r USING (intent_digest)
            WHERE (c.cluster_id,c.resource_id)=(claim_cluster,claim_resource) AND r.intent_digest IS NULL) THEN
            RAISE EXCEPTION 'another database import release still holds the queue' USING ERRCODE='40001';
        END IF;
    ELSE
        IF TG_RELID='fugue_control.execution_results'::regclass THEN
            -- A verified no-write settlement is safe even if a long-running
            -- import is still draining. A successful rollout or rollback
            -- requires launch (except for the CAS-only registry rehome).
            IF NEW.outcome='not_applied' THEN
                RETURN NEW;
            END IF;
            IF operation='component_release' AND NOT EXISTS (
                SELECT FROM fugue_control.execution_launches l WHERE l.intent_digest=NEW.intent_digest
            ) THEN
                RAISE EXCEPTION 'database import release has no durable launch' USING ERRCODE='55000';
            END IF;
            IF NOT EXISTS (SELECT FROM fugue_app_db_import_fence.native_release_poll_v1 poll
                WHERE poll.intent_digest=NEW.intent_digest
                  AND poll.polled_at BETWEEN clock_timestamp()-interval '20 seconds' AND clock_timestamp()) THEN
                RAISE EXCEPTION 'database import release has no recent queue poll on this primary' USING ERRCODE='55000';
            END IF;
        END IF;
        IF NOT fugue_app_db_import_fence.native_import_release_drained_v1(claim_cluster,claim_resource,NEW.intent_digest) THEN
            RAISE EXCEPTION 'database import queue has not drained' USING ERRCODE='55P03';
        END IF;
    END IF;
    RETURN NEW;
END
$body$;
REVOKE ALL ON FUNCTION fugue_app_db_import_fence.guard_native_import_execution_v1() FROM PUBLIC;

CREATE OR REPLACE TRIGGER fugue_native_import_claim
BEFORE UPDATE OF status ON public.fugue_app_database_import_jobs FOR EACH ROW
WHEN (OLD.status='pending' AND NEW.status='running')
EXECUTE FUNCTION fugue_app_db_import_fence.guard_native_import_claim_v1();
ALTER TABLE public.fugue_app_database_import_jobs ENABLE ALWAYS TRIGGER fugue_native_import_claim;

CREATE OR REPLACE TRIGGER fugue_native_import_scope_immutable BEFORE UPDATE OR DELETE OR TRUNCATE
ON fugue_app_db_import_fence.native_release_scope_v1 FOR EACH STATEMENT
EXECUTE FUNCTION fugue_app_db_import_fence.reject_native_release_scope_rewrite_v1();
ALTER TABLE fugue_app_db_import_fence.native_release_scope_v1 ENABLE ALWAYS TRIGGER fugue_native_import_scope_immutable;

CREATE OR REPLACE TRIGGER fugue_legacy_import_drain_closed BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
ON fugue_app_db_import_fence.rollout_drain_v1 FOR EACH STATEMENT
EXECUTE FUNCTION fugue_app_db_import_fence.guard_legacy_release_drain_v1();
ALTER TABLE fugue_app_db_import_fence.rollout_drain_v1 ENABLE ALWAYS TRIGGER fugue_legacy_import_drain_closed;

CREATE OR REPLACE TRIGGER fugue_native_import_release_claim BEFORE INSERT ON fugue_control.execution_claims
FOR EACH ROW EXECUTE FUNCTION fugue_app_db_import_fence.guard_native_import_execution_v1();
ALTER TABLE fugue_control.execution_claims ENABLE ALWAYS TRIGGER fugue_native_import_release_claim;
CREATE OR REPLACE TRIGGER fugue_native_import_release_launch BEFORE INSERT ON fugue_control.execution_launches
FOR EACH ROW EXECUTE FUNCTION fugue_app_db_import_fence.guard_native_import_execution_v1();
ALTER TABLE fugue_control.execution_launches ENABLE ALWAYS TRIGGER fugue_native_import_release_launch;
CREATE OR REPLACE TRIGGER fugue_native_import_release_result BEFORE INSERT ON fugue_control.execution_results
FOR EACH ROW EXECUTE FUNCTION fugue_app_db_import_fence.guard_native_import_execution_v1();
ALTER TABLE fugue_control.execution_results ENABLE ALWAYS TRIGGER fugue_native_import_release_result;

CREATE OR REPLACE FUNCTION fugue_app_db_import_fence.freeze_native_import_release_v1(
    cluster text, resource text, revoked text, drained text, dispatcher name, launcher name, settler name
)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $body$
DECLARE
    dispatch_role oid;
    launch_role oid;
    settlement_role oid;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'native import freeze requires a current journal snapshot';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('fugue.production.execution' || chr(10) || cluster || chr(10) || resource,0));
    IF NOT pg_try_advisory_xact_lock(hashtextextended('app-database-import/v1/writer',0))
       OR NOT fugue_app_db_import_fence.native_import_release_healthy_v1() THEN
        RAISE EXCEPTION 'database import queue is busy or its fences differ' USING ERRCODE='55000';
    END IF;
    IF NOT EXISTS (SELECT FROM fugue_app_db_import_fence.native_release_scope_v1) AND (
        EXISTS (SELECT FROM fugue_app_db_import_fence.rollout_drain_v1 WHERE expires_at>clock_timestamp())
        OR EXISTS (SELECT FROM fugue_control.execution_claims c LEFT JOIN fugue_control.execution_results r USING (intent_digest)
                   WHERE (c.cluster_id,c.resource_id)=(cluster,resource) AND r.intent_digest IS NULL)
    ) THEN
        RAISE EXCEPTION 'database import has an unfinished release' USING ERRCODE='55000';
    END IF;
    SELECT oid INTO dispatch_role FROM pg_roles WHERE rolname=dispatcher;
    SELECT oid INTO launch_role FROM pg_roles WHERE rolname=launcher;
    SELECT oid INTO settlement_role FROM pg_roles WHERE rolname=settler;
    IF NOT (fugue_app_db_import_fence.native_import_login_isolated_v1(dispatcher,dispatch_role,true,dispatcher=launcher)
        AND fugue_app_db_import_fence.native_import_login_isolated_v1(launcher,launch_role,dispatcher=launcher,true)
        AND fugue_app_db_import_fence.native_import_login_isolated_v1(settler,settlement_role,false,false)) THEN
        RAISE EXCEPTION 'database import release journal logins are not isolated' USING ERRCODE='42501';
    END IF;
    INSERT INTO fugue_app_db_import_fence.native_release_scope_v1(
        cluster_id,resource_id,revocation_digest,drainage_digest,dispatch_login,dispatch_oid,launch_login,launch_oid,settlement_login,settlement_oid
    ) VALUES (cluster,resource,revoked,drained,dispatcher,dispatch_role,launcher,launch_role,settler,settlement_role) ON CONFLICT DO NOTHING;
    IF NOT EXISTS (SELECT FROM fugue_app_db_import_fence.native_release_scope_v1 s
        WHERE (s.cluster_id,s.resource_id,s.revocation_digest,s.drainage_digest,
            s.dispatch_login,s.dispatch_oid,s.launch_login,s.launch_oid,s.settlement_login,s.settlement_oid)
            =(cluster,resource,revoked,drained,dispatcher,dispatch_role,launcher,launch_role,settler,settlement_role)) THEN
        RAISE EXCEPTION 'database import release gate is frozen under another scope or evidence' USING ERRCODE='40001';
    END IF;
END
$body$;
REVOKE ALL ON FUNCTION fugue_app_db_import_fence.freeze_native_import_release_v1(text,text,text,text,name,name,name) FROM PUBLIC;
