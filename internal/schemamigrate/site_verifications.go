package schemamigrate

// A withdrawn value must outlive its app, including cascaded deletes. The DNS
// observer removes the reservation only after authoritative withdrawal. All
// assignment writers (including transfers and project routes) meet at these
// tables. A lock per candidate suffix serializes claims with verification.
const SiteVerificationSQL = `
CREATE TABLE IF NOT EXISTS fugue_site_verifications (
 id text PRIMARY KEY, hostname text NOT NULL, tenant_id text NOT NULL,
 project_id text NOT NULL, app_id text NOT NULL, value text NOT NULL,
 withdrawn_at timestamptz, absent_since timestamptz, check_after timestamptz,
 UNIQUE(hostname,value)
);
CREATE INDEX IF NOT EXISTS fugue_site_verifications_due ON fugue_site_verifications(check_after)
 WHERE withdrawn_at IS NOT NULL;

CREATE OR REPLACE FUNCTION fugue_check_site_assignment(candidate text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE suffix text := lower(trim(trailing '.' from candidate));
BEGIN
 WHILE strpos(suffix, '.') > 0 LOOP
   PERFORM pg_advisory_xact_lock_shared(hashtextextended('site:' || suffix, 0));
   IF EXISTS (SELECT 1 FROM fugue_site_verifications WHERE hostname=suffix) THEN
     RAISE EXCEPTION 'website verification must be withdrawn before assigning this name' USING ERRCODE='23505';
   END IF;
   suffix := substr(suffix, strpos(suffix,'.')+1);
 END LOOP;
END $$;

CREATE OR REPLACE FUNCTION fugue_site_route_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE old_host text; new_host text; retiring boolean;
BEGIN
 IF TG_OP <> 'INSERT' THEN
   old_host := lower(OLD.route_json->>'hostname');
 END IF;
 IF TG_OP <> 'DELETE' THEN
   new_host := lower(NEW.route_json->>'hostname');
 END IF;
 retiring := TG_OP = 'DELETE' OR COALESCE(NEW.status_json->>'phase','') IN ('deleting','deleted');
 IF TG_OP = 'UPDATE' AND new_host IS NOT DISTINCT FROM old_host
    AND (NEW.tenant_id,NEW.project_id,coalesce(nullif(NEW.route_json->>'path_prefix',''),'/'))
        IS NOT DISTINCT FROM (OLD.tenant_id,OLD.project_id,coalesce(nullif(OLD.route_json->>'path_prefix',''),'/'))
    AND (NOT retiring OR OLD.status_json->>'phase' IN ('deleting','deleted')) THEN
   RETURN NEW;
 END IF;
 IF old_host IS NOT NULL THEN
   UPDATE fugue_site_verifications SET withdrawn_at=now(),check_after=now()
     WHERE hostname=old_host AND app_id=OLD.id AND withdrawn_at IS NULL;
 END IF;
 IF TG_OP='DELETE' THEN RETURN OLD; END IF;
 IF new_host IS NOT NULL AND NOT retiring THEN
   PERFORM fugue_check_site_assignment(new_host);
 END IF;
 RETURN NEW;
END $$;

-- An entrypoint can also directly name a host without a domains entry.
CREATE OR REPLACE FUNCTION fugue_site_project_hosts(domains jsonb, entries jsonb)
RETURNS TABLE(hostname text) LANGUAGE sql IMMUTABLE AS $$
 SELECT lower(rtrim(coalesce(d->>'hostname',d->>'host'),'.')) FROM jsonb_array_elements(NULLIF(domains,'null')) d
 UNION
 SELECT lower(rtrim(e->>'domain','.')) FROM jsonb_array_elements(NULLIF(entries,'null')) e
 WHERE NOT EXISTS (SELECT 1 FROM jsonb_array_elements(NULLIF(domains,'null')) d
                   WHERE lower(d->>'name')=lower(e->>'domain') AND coalesce(d->>'hostname',d->>'host','')<>'')
$$;

CREATE OR REPLACE FUNCTION fugue_site_domain_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE host text;
BEGIN
 IF TG_TABLE_NAME='fugue_app_domains' THEN
   PERFORM fugue_check_site_assignment(NEW.hostname);
 ELSE
   FOR host IN SELECT hostname FROM fugue_site_project_hosts(NEW.domains_json,NEW.entrypoints_json) ORDER BY 1 LOOP
     PERFORM fugue_check_site_assignment(host);
   END LOOP;
 END IF;
 RETURN NEW;
END $$;

DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='fugue_apps'::regclass AND tgname='fugue_site_route_guard') THEN
   CREATE TRIGGER fugue_site_route_guard BEFORE INSERT OR DELETE OR UPDATE OF route_json,tenant_id,project_id,status_json
     ON fugue_apps FOR EACH ROW EXECUTE FUNCTION fugue_site_route_guard();
   CREATE TRIGGER fugue_site_domain_guard BEFORE INSERT OR UPDATE OF hostname ON fugue_app_domains
     FOR EACH ROW EXECUTE FUNCTION fugue_site_domain_guard();
   CREATE TRIGGER fugue_site_project_guard BEFORE INSERT OR UPDATE OF domains_json,entrypoints_json ON fugue_project_route_tables
     FOR EACH ROW EXECUTE FUNCTION fugue_site_domain_guard();
 END IF;
END $$;`
