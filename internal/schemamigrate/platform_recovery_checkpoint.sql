BEGIN;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '250ms';

CREATE TABLE fugue_platform_ownership.recovery_checkpoint (
    declaration text PRIMARY KEY CHECK (declaration ~ '^sha256:[a-f0-9]{64}$'),
    legacy_key text NOT NULL UNIQUE CHECK (legacy_key ~ '^observation/v1/[a-f0-9]{64}$'),
    payload text CHECK (octet_length(payload) BETWEEN 1 AND 4096),
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    CHECK ((revision = 0) = (payload IS NULL))
);
REVOKE ALL ON fugue_platform_ownership.recovery_checkpoint FROM PUBLIC;

-- Do not use caller-selected session variables as proof of admission. All
-- writes to the dedicated table pass through put_route_checkpoint_v1, and
-- nobody using the old table can modify a checkpoint after it is registered.
CREATE FUNCTION fugue_platform_ownership.guard_route_checkpoint_v1()
RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $guard$
DECLARE old_key text;
DECLARE next_key text;
BEGIN
    IF TG_WHEN <> 'BEFORE' OR TG_LEVEL <> 'ROW' OR TG_RELID <> 'public.fugue_meta'::regclass THEN
        RAISE EXCEPTION 'route checkpoint fence attached outside metadata';
    END IF;
    IF TG_OP <> 'INSERT' THEN old_key := OLD.key; END IF;
    IF TG_OP <> 'DELETE' THEN next_key := NEW.key; END IF;
    IF (starts_with(old_key, 'observation/v1/') OR starts_with(next_key, 'observation/v1/')) AND EXISTS (
        SELECT FROM fugue_platform_ownership.recovery_checkpoint WHERE legacy_key IN (old_key, next_key)
    ) THEN
        RAISE EXCEPTION 'route checkpoint has moved to its fenced store' USING ERRCODE = '42501';
    END IF;
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END
$guard$;

-- Installing the trigger does not register any checkpoints. Assignments are
-- made in a separate verified release, never as part of a binary rollout.
CREATE TRIGGER fugue_route_checkpoint_v1
BEFORE INSERT OR UPDATE OR DELETE ON public.fugue_meta
FOR EACH ROW EXECUTE FUNCTION fugue_platform_ownership.guard_route_checkpoint_v1();
ALTER TABLE public.fugue_meta ENABLE ALWAYS TRIGGER fugue_route_checkpoint_v1;

CREATE FUNCTION fugue_platform_ownership.arm_route_checkpoints_v1(declarations text[])
RETURNS integer LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $arm$
DECLARE bindings fugue_platform_ownership.writer%ROWTYPE;
DECLARE declaration_id text;
DECLARE storage_key text;
DECLARE prior text;
DECLARE armed integer := 0;
DECLARE barrier bigint := hashtextextended('fugue:platform-writer/v1:offline-recovery', 0);
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' OR declarations IS NULL OR
       cardinality(declarations) NOT BETWEEN 1 AND 128 OR EXISTS (
           SELECT FROM unnest(declarations) AS d(id) WHERE id IS NULL OR id !~ '^sha256:[a-f0-9]{64}$'
       ) THEN
        RAISE EXCEPTION 'invalid route checkpoint declaration set' USING ERRCODE = '22023';
    END IF;
    IF NOT pg_try_advisory_xact_lock(barrier) THEN
        RAISE EXCEPTION 'route checkpoint writes have not drained' USING ERRCODE = '55P03';
    END IF;
    SELECT * INTO STRICT bindings FROM fugue_platform_ownership.writer WHERE lane = 'offline-recovery';
    IF EXISTS (
        SELECT FROM pg_class c CROSS JOIN (VALUES (bindings.api_login), (bindings.guardian_login)) AS runtime(login)
        WHERE c.oid = 'public.fugue_meta'::regclass AND (
            pg_has_role(runtime.login, c.relowner, 'MEMBER') OR
            has_table_privilege(runtime.login, c.oid, 'TRUNCATE,TRIGGER')
        )
    ) OR NOT EXISTS (
        SELECT FROM pg_trigger WHERE tgrelid = 'public.fugue_meta'::regclass AND tgtype = 31 AND tgenabled = 'A'
        AND tgname = 'fugue_route_checkpoint_v1' AND tgfoid = 'fugue_platform_ownership.guard_route_checkpoint_v1()'::regprocedure
    ) THEN
        RAISE EXCEPTION 'legacy metadata is not protected against unfenced writes' USING ERRCODE = '55000';
    END IF;
    -- Drain non-cooperating legacy DML. NOWAIT does not queue API callers
    -- behind a release on this shared metadata table.
    LOCK TABLE public.fugue_meta IN SHARE ROW EXCLUSIVE MODE NOWAIT;
    FOR declaration_id IN SELECT DISTINCT unnest(declarations) ORDER BY 1 LOOP
        IF EXISTS (SELECT FROM fugue_platform_ownership.recovery_checkpoint r WHERE r.declaration = declaration_id) THEN
            CONTINUE;
        END IF;
        storage_key := 'observation/v1/' || encode(sha256(convert_to('edge-offline-recovery/' || declaration_id, 'UTF8')), 'hex');
        SELECT value INTO prior FROM public.fugue_meta WHERE key = storage_key;
        IF FOUND THEN
            IF octet_length(prior) NOT BETWEEN 1 AND 4096 OR jsonb_typeof(prior::jsonb) <> 'object'
               OR ((prior::jsonb)->'capacity' IS NOT NULL AND (prior::jsonb)->'capacity' <> 'null'::jsonb) THEN
                RAISE EXCEPTION 'legacy route checkpoint is invalid or contains capacity evidence' USING ERRCODE = '55000';
            END IF;
        END IF;
        -- Replace or reserve the old row before registration. Old readers
        -- cannot treat it as affirmative evidence. Even a pre-arming
        -- repeatable-read writer must conflict with this new row version.
        INSERT INTO public.fugue_meta (key, value) VALUES (storage_key, 'route checkpoint moved')
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = clock_timestamp();
        INSERT INTO fugue_platform_ownership.recovery_checkpoint (declaration, legacy_key, payload, revision)
        VALUES (declaration_id, storage_key, prior, CASE WHEN prior IS NULL THEN 0 ELSE 1 END);
        armed := armed + 1;
    END LOOP;
    RETURN armed;
END
$arm$;

CREATE FUNCTION fugue_platform_ownership.read_route_checkpoint_v1(declaration_id text)
RETURNS TABLE(payload text, revision bigint)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $read$
    SELECT c.payload, c.revision FROM fugue_platform_ownership.recovery_checkpoint c WHERE c.declaration = declaration_id
$read$;

-- Optimistic CAS preserves a durable claim across a worker restart. The
-- epoch check and write share one transaction and an advisory barrier with
-- ownership transfer. An absent declaration cannot be created by a runtime.
CREATE FUNCTION fugue_platform_ownership.put_route_checkpoint_v1(declaration_id text, expected_epoch bigint,
    expected_revision bigint, next_payload text)
RETURNS boolean LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $put$
BEGIN
    IF declaration_id IS NULL OR declaration_id !~ '^sha256:[a-f0-9]{64}$' OR expected_epoch IS NULL OR
       expected_epoch < 1 OR expected_revision IS NULL OR expected_revision < 0 OR
       next_payload IS NULL OR octet_length(next_payload) NOT BETWEEN 1 AND 4096 OR
       jsonb_typeof(next_payload::jsonb) <> 'object' OR
       ((next_payload::jsonb)->'capacity' IS NOT NULL AND (next_payload::jsonb)->'capacity' <> 'null'::jsonb) THEN
        RAISE EXCEPTION 'invalid route checkpoint mutation' USING ERRCODE = '22023';
    END IF;
    IF fugue_platform_ownership.admit_v1('offline-recovery', expected_epoch) IS NULL THEN
        RAISE EXCEPTION 'route checkpoint writer is not admitted' USING ERRCODE = '42501';
    END IF;
    UPDATE fugue_platform_ownership.recovery_checkpoint c
    SET payload = next_payload, revision = c.revision + 1
    WHERE c.declaration = declaration_id AND c.revision = expected_revision;
    RETURN FOUND;
END
$put$;

REVOKE ALL ON FUNCTION fugue_platform_ownership.guard_route_checkpoint_v1(),
    fugue_platform_ownership.arm_route_checkpoints_v1(text[]),
    fugue_platform_ownership.read_route_checkpoint_v1(text),
    fugue_platform_ownership.put_route_checkpoint_v1(text,bigint,bigint,text) FROM PUBLIC;
COMMIT;
