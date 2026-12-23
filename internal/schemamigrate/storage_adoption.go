package schemamigrate

// Legacy media remain outside the managed generation namespace. Neither
// deleting the application nor settling a quota volume releases a LocalPV.
const storageAdoptionSQL = `
CREATE TABLE IF NOT EXISTS fugue_storage_delegations (
 updater_id text PRIMARY KEY, machine_id text NOT NULL, tenant_id text NOT NULL,
 node_key_id text NOT NULL, owner_runtime_id text NOT NULL, device jsonb NOT NULL,
 owner_evidence text NOT NULL, state text NOT NULL CHECK(state IN ('approved','revoked')),
 revision bigint NOT NULL CHECK(revision>0), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS fugue_storage_adoptions (
 operation_id text PRIMARY KEY, tenant_id text NOT NULL REFERENCES fugue_tenants(id),
 app_id text NOT NULL, project_id text NOT NULL, volume_id text NOT NULL, generation bigint NOT NULL CHECK(generation=1),
 domain_id text NOT NULL REFERENCES fugue_storage_node_pools(domain_id),
 source_claim text NOT NULL, source_pvc_uid text NOT NULL, source_pv_uid text NOT NULL,
 source_bytes bigint NOT NULL CHECK(source_bytes>0), peak_bytes bigint NOT NULL CHECK(peak_bytes>0),
 review jsonb NOT NULL, device_digest text NOT NULL, pool_revision bigint NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(), retained_at timestamptz,
 copy_sha256 text, failed_at timestamptz, released_at timestamptz, release_evidence jsonb, settlement jsonb,
 FOREIGN KEY(volume_id,generation) REFERENCES fugue_storage_bindings(volume_id,generation),
 CHECK((retained_at IS NULL)=(copy_sha256 IS NULL)),
 CHECK(failed_at IS NULL OR retained_at IS NULL),
 CHECK(released_at IS NULL OR (retained_at IS NOT NULL AND release_evidence IS NOT NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_adoption_source ON fugue_storage_adoptions(source_pvc_uid)
 WHERE failed_at IS NULL AND released_at IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_adoption_volume ON fugue_storage_adoptions(source_pv_uid)
 WHERE failed_at IS NULL AND released_at IS NULL;
-- A retained source has no live copy pressure. Keep the two permanent
-- source locks above and serialize active copies separately.
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_adoption_copy ON fugue_storage_adoptions(domain_id)
 WHERE failed_at IS NULL AND retained_at IS NULL;
DROP INDEX IF EXISTS fugue_storage_adoption_domain;
CREATE INDEX IF NOT EXISTS fugue_storage_adoption_budget ON fugue_storage_adoptions(tenant_id,app_id)
 WHERE failed_at IS NULL AND released_at IS NULL;
`
