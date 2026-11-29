-- Executed only by the declared release after proving live and rollback images.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL statement_timeout = '8s';
SET LOCAL lock_timeout = '250ms';
SET LOCAL search_path = pg_catalog;

DO $activation$
DECLARE
    writer_key CONSTANT text := 'tls-issuance/v1/writer';
    metadata_oid CONSTANT oid := 'public.fugue_meta'::regclass;
    admin_oid oid;
    runtime_oid oid;
BEGIN
    SELECT oid INTO STRICT admin_oid FROM pg_roles WHERE rolname = current_user AND rolsuper;
    SELECT datdba INTO STRICT runtime_oid FROM pg_database WHERE datname = current_database();
    IF NOT EXISTS (SELECT FROM pg_class WHERE oid = metadata_oid AND relowner = admin_oid)
       OR pg_has_role(runtime_oid, admin_oid, 'MEMBER')
       OR has_table_privilege(runtime_oid, metadata_oid, 'TRUNCATE,TRIGGER') THEN
        RAISE EXCEPTION 'TLS metadata is not protected from the API login';
    END IF;
    IF NOT pg_try_advisory_xact_lock(hashtextextended(writer_key, 0)) THEN
        RAISE EXCEPTION 'TLS issuance transaction has not drained' USING ERRCODE = '55P03';
    END IF;
    IF fugue_tls_issuer.writer_v1() = 'worker' THEN
        IF NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid = metadata_oid AND tgtype = 31 AND tgenabled = 'A'
                      AND tgname = 'fugue_tls_issuer_writer_v1'
                      AND tgfoid = to_regprocedure('fugue_tls_issuer.guard_legacy_state_v1()')) THEN
            RAISE EXCEPTION 'TLS issuer owner exists without its metadata fence';
        END IF;
        RETURN;
    END IF;
    IF fugue_tls_issuer.writer_v1() <> 'api' THEN
        RAISE EXCEPTION 'unexpected TLS issuance owner';
    END IF;
    IF EXISTS (SELECT FROM public.fugue_meta m WHERE starts_with(m.key, 'tls-issuance/v1/state/')
               AND (m.value::jsonb->>'lease_until')::timestamptz > clock_timestamp() - interval '1 minute') THEN
        RAISE EXCEPTION 'TLS issuance lease has not drained' USING ERRCODE = '55P03';
    END IF;

    CREATE FUNCTION fugue_tls_issuer.guard_legacy_state_v1()
    RETURNS trigger
    LANGUAGE plpgsql VOLATILE SECURITY INVOKER SET search_path = pg_catalog
    AS $fence$
    DECLARE
        old_key text;
        new_key text;
    BEGIN
        IF TG_WHEN <> 'BEFORE' OR TG_LEVEL <> 'ROW' OR TG_RELID <> 'public.fugue_meta'::regclass THEN
            RAISE EXCEPTION 'TLS issuer fence attached outside its metadata';
        END IF;
        IF TG_OP <> 'INSERT' THEN old_key := OLD.key; END IF;
        IF TG_OP <> 'DELETE' THEN new_key := NEW.key; END IF;
        IF old_key = 'tls-issuance/v1/writer' OR new_key = 'tls-issuance/v1/writer' THEN
            RAISE EXCEPTION 'TLS issuance owner cannot change after transfer' USING ERRCODE = '42501';
        END IF;
        IF starts_with(COALESCE(old_key, ''), 'tls-issuance/v1/state/')
           OR starts_with(COALESCE(new_key, ''), 'tls-issuance/v1/state/') THEN
            IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = current_user AND rolsuper)
               OR (TG_OP = 'UPDATE' AND old_key IS DISTINCT FROM new_key) THEN
                RAISE EXCEPTION 'TLS issuance state belongs to the worker' USING ERRCODE = '42501';
            END IF;
        END IF;
        IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
        RETURN NEW;
    END
    $fence$;
    REVOKE ALL ON FUNCTION fugue_tls_issuer.guard_legacy_state_v1() FROM PUBLIC;

    INSERT INTO public.fugue_meta (key, value, updated_at) VALUES (writer_key, 'worker', clock_timestamp())
    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at
    WHERE fugue_meta.value = 'api';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'TLS issuance owner changed concurrently';
    END IF;
    CREATE TRIGGER fugue_tls_issuer_writer_v1
    BEFORE INSERT OR UPDATE OR DELETE ON public.fugue_meta
    FOR EACH ROW EXECUTE FUNCTION fugue_tls_issuer.guard_legacy_state_v1();
    ALTER TABLE public.fugue_meta ENABLE ALWAYS TRIGGER fugue_tls_issuer_writer_v1;
END
$activation$;
COMMIT;
