-- The login may read inventory inputs and write only its paged checkpoint
-- namespace. Installation and writer transfer are separate transactions.
BEGIN;
SET LOCAL search_path = pg_catalog;
SET LOCAL lock_timeout = '250ms';

CREATE SCHEMA IF NOT EXISTS fugue_backup_inventory;
REVOKE ALL ON SCHEMA fugue_backup_inventory FROM PUBLIC;

CREATE TABLE IF NOT EXISTS fugue_backup_inventory.progress (
    id boolean PRIMARY KEY CHECK (id),
    first_page_at timestamptz NOT NULL,
    last_page_at timestamptz NOT NULL,
    committed_pages bigint NOT NULL CHECK (committed_pages > 0)
);
REVOKE ALL ON TABLE fugue_backup_inventory.progress FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_backup_inventory.owner_v1()
RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT COALESCE((SELECT value FROM public.fugue_meta WHERE key = 'observation/v1/' ||
        encode(sha256(convert_to('backup-inventory-writer/v1', 'UTF8')), 'hex')), 'api')
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_inventory.key_v1(p_digest bytea)
RETURNS text
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog
AS $function$
    SELECT CASE WHEN octet_length(p_digest)=32 THEN 'observation/v1/' ||
        encode(sha256(convert_to('backup-inventory/v3/' || encode(p_digest,'hex'),'UTF8')),'hex') END
$function$;

-- Bind the backup-only envelope to the current legacy credential. An older
-- image can rotate the original format, but its stale envelope is unusable.
CREATE OR REPLACE FUNCTION fugue_backup_inventory.backends_v1(p_id text)
RETURNS TABLE(backend jsonb, secret_id text, credential_revision text, sealed_credential text)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT to_jsonb(b) - 'credentials_json' - 'credential_secret_id' - 'capabilities_json' ||
        jsonb_build_object('capabilities', b.capabilities_json, 'credentials',
            jsonb_strip_nulls(jsonb_build_object('access_key_id', b.credentials_json->>'access_key_id'))),
        COALESCE(NULLIF(b.credential_secret_id,''),c.id),
        encode(sha256(convert_to(c.ciphertext,'UTF8')),'hex'),
        CASE WHEN c.tenant_id IS NOT DISTINCT FROM b.tenant_id
                  AND (b.credential_secret_id='' OR c.id=b.credential_secret_id)
                  AND c.worker_source_sha256=encode(sha256(convert_to(c.ciphertext,'UTF8')),'hex')
             THEN NULLIF(c.worker_ciphertext,'') END
    FROM public.fugue_backup_backends b
    LEFT JOIN public.fugue_backup_backend_secrets c ON c.backend_id=b.id
    WHERE b.provider='cloudflare-r2' AND (p_id IS NULL OR b.id=p_id)
    ORDER BY b.name,b.id
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_inventory.artifacts_v1()
RETURNS TABLE(backend_id text, run_id text, kind text, object_key text, manifest_object_key text,
    backup_target_url text)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT a.backend_id, COALESCE(a.run_id,''), a.kind, a.object_key, a.manifest_object_key,
        COALESCE(a.manifest_json->'metadata'->>'backup_target_url','')
    FROM public.fugue_backup_artifacts a
    JOIN public.fugue_backup_backends b ON b.id=a.backend_id AND b.provider='cloudflare-r2'
    WHERE fugue_backup_inventory.owner_v1()='worker'
    ORDER BY a.created_at, a.id
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_inventory.checkpoint_v1(p_digest bytea, p_claim boolean)
RETURNS TABLE(admitted boolean, revision bigint, metadata bytea, legacy text)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    k text := fugue_backup_inventory.key_v1(p_digest);
BEGIN
    IF k IS NULL OR p_claim IS NULL OR (p_claim AND (
        NOT pg_try_advisory_xact_lock_shared(hashtextextended('backup-inventory-writer/v1',0)) OR
        fugue_backup_inventory.owner_v1()<>'worker' OR NOT pg_try_advisory_xact_lock(hashtextextended(k,0))
    )) THEN
        RETURN QUERY SELECT false,0::bigint,NULL::bytea,NULL::text;
        RETURN;
    END IF;
    RETURN QUERY SELECT true,COALESCE(h.revision,0),h.metadata,
        CASE WHEN h.revision IS NULL THEN (SELECT value FROM public.fugue_meta WHERE key=k) END
    FROM (SELECT k AS checkpoint_key) input
    LEFT JOIN public.fugue_observation_checkpoint_heads h USING(checkpoint_key);
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_inventory.pages_v1(p_digest bytea)
RETURNS TABLE(entry_key text,value bytea)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT p.entry_key,p.value FROM public.fugue_observation_checkpoint_entries p
    WHERE p.checkpoint_key=fugue_backup_inventory.key_v1(p_digest) AND p.bucket='pages'
    ORDER BY p.entry_key
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_inventory.save_v1(p_digest bytea,p_revision bigint,p_metadata bytea,
    p_upserts jsonb,p_removals text[])
RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    k text := fugue_backup_inventory.key_v1(p_digest);
    allowed boolean;
    previous bigint;
    checkpoint jsonb;
    observed_at timestamptz;
BEGIN
    IF p_metadata IS NULL OR octet_length(p_metadata)>262144 OR p_revision IS NULL
        OR p_upserts IS NULL OR jsonb_typeof(p_upserts)<>'object' OR octet_length(p_upserts::text)>35651584
        OR p_removals IS NULL OR cardinality(p_removals)>65536
        OR EXISTS (SELECT FROM jsonb_each(p_upserts) e WHERE octet_length(e.key)>4096
             OR jsonb_typeof(e.value)<>'string' OR octet_length(e.value #>> '{}')>131072)
        OR EXISTS (SELECT FROM unnest(p_removals) r WHERE r IS NULL OR octet_length(r)>4096 OR p_upserts ? r) THEN
        RAISE EXCEPTION 'invalid backup inventory checkpoint update';
    END IF;
    SELECT c.admitted,c.revision INTO allowed,previous FROM fugue_backup_inventory.checkpoint_v1(p_digest,true) c;
    IF NOT allowed OR previous<>p_revision THEN RETURN false; END IF;
    INSERT INTO public.fugue_observation_checkpoint_heads(checkpoint_key,revision,metadata,updated_at)
    VALUES(k,previous+1,p_metadata,clock_timestamp())
    ON CONFLICT(checkpoint_key) DO UPDATE SET revision=EXCLUDED.revision,metadata=EXCLUDED.metadata,updated_at=EXCLUDED.updated_at;
    DELETE FROM public.fugue_observation_checkpoint_entries WHERE checkpoint_key=k AND bucket='pages' AND entry_key=ANY(p_removals);
    INSERT INTO public.fugue_observation_checkpoint_entries(checkpoint_key,bucket,entry_key,value)
    SELECT k,'pages',e.key,decode(e.value,'hex') FROM jsonb_each_text(p_upserts) e
    ON CONFLICT(checkpoint_key,bucket,entry_key) DO UPDATE SET value=EXCLUDED.value;
    IF (SELECT octet_length(p_metadata)+COALESCE(sum(octet_length(e.value)),0)
        FROM public.fugue_observation_checkpoint_entries e WHERE e.checkpoint_key=k AND e.bucket='pages')>16777216 THEN
        RAISE EXCEPTION 'backup inventory checkpoint exceeds byte budget';
    END IF;
    checkpoint := convert_from(p_metadata,'UTF8')::jsonb->'Checkpoint';
    IF checkpoint->>'Error'='' AND
       COALESCE(checkpoint->'Current'->>'Pages',checkpoint->'Complete'->>'Pages','0')::integer>0 THEN
        observed_at := clock_timestamp();
        INSERT INTO fugue_backup_inventory.progress AS progress(id,first_page_at,last_page_at,committed_pages)
        VALUES(true,observed_at,observed_at,1)
        ON CONFLICT(id) DO UPDATE SET last_page_at=GREATEST(progress.last_page_at,EXCLUDED.last_page_at),
            committed_pages=progress.committed_pages+1;
    END IF;
    RETURN true;
END
$function$;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA fugue_backup_inventory FROM PUBLIC;
COMMIT;
