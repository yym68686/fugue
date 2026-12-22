package schemamigrate

// One approved volume group or explicitly delegated root directory per node.
// A single domain row is the physical lock and publication pointer. Neither
// devices nor reports reference a consuming tenant. Retired identities remain
// reserved to prevent discovery of a clone as newly available capacity.
const nodeStorageSQL = `
CREATE TABLE IF NOT EXISTS fugue_storage_policies (
 runtime_id text PRIMARY KEY REFERENCES fugue_runtimes(id),
 revision bigint NOT NULL CHECK(revision>0), policy jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS fugue_storage_node_pools (
 domain_id text PRIMARY KEY, pool_id text UNIQUE NOT NULL,
 runtime_id text NOT NULL REFERENCES fugue_runtimes(id),
 updater_id text UNIQUE NOT NULL, node_uid text UNIQUE NOT NULL,
 vg_uuid text UNIQUE, lv_uuid text UNIQUE, filesystem_uuid text UNIQUE NOT NULL,
 node_epoch text NOT NULL, device jsonb NOT NULL,
 state text NOT NULL DEFAULT 'discovered' CHECK(state IN ('discovered','verifying','ready','draining','quarantined','retired')),
 revision bigint NOT NULL DEFAULT 1, allocation_revision bigint NOT NULL DEFAULT 0,
 limits jsonb NOT NULL DEFAULT '{}', evidence_reference text, verified_after timestamptz,
 next_project bigint NOT NULL DEFAULT 10000 CHECK(next_project BETWEEN 1 AND 4294967296),
 published_seq bigint NOT NULL DEFAULT 0, published_revision bigint NOT NULL DEFAULT 0,
 snapshot jsonb, observed_at timestamptz, received_at timestamptz,
 pressure text NOT NULL DEFAULT 'unknown', recovering boolean NOT NULL DEFAULT false,
 cleared_projects bigint[] NOT NULL DEFAULT '{}',
 UNIQUE(domain_id,pool_id), UNIQUE(domain_id,node_epoch,runtime_id)
);
-- A directory has no VG/LV identities. NULL retains independent uniqueness
-- of real media across old and new installations. Never substitute a label.
DO $node_media$
BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='fugue_storage_node_pools'::regclass AND conname='fugue_storage_media_kind') THEN
   ALTER TABLE fugue_storage_node_pools
     ALTER COLUMN vg_uuid DROP NOT NULL, ALTER COLUMN lv_uuid DROP NOT NULL,
     ADD CONSTRAINT fugue_storage_media_kind CHECK (
      CASE WHEN device ? 'root_directory' THEN vg_uuid IS NULL AND lv_uuid IS NULL
      ELSE vg_uuid IS NOT NULL AND lv_uuid IS NOT NULL END);
 END IF;
END $node_media$;
CREATE INDEX IF NOT EXISTS fugue_storage_pools_runtime ON fugue_storage_node_pools(runtime_id,state,pool_id);
CREATE TABLE IF NOT EXISTS fugue_storage_devices (
 pv_uuid text PRIMARY KEY, domain_id text NOT NULL REFERENCES fugue_storage_node_pools(domain_id)
);
CREATE TABLE IF NOT EXISTS fugue_storage_inventory_parts (
 domain_id text NOT NULL REFERENCES fugue_storage_node_pools(domain_id), sequence bigint NOT NULL,
 part_index int NOT NULL, digest text NOT NULL, content jsonb, received_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(domain_id,sequence,part_index)
);
CREATE TABLE IF NOT EXISTS fugue_storage_volume_evidence (
 domain_id text NOT NULL REFERENCES fugue_storage_node_pools(domain_id), sequence bigint NOT NULL,
 pvc_uid text NOT NULL, grant_revision bigint NOT NULL, observation jsonb NOT NULL,
 PRIMARY KEY(domain_id,pvc_uid)
);
ALTER TABLE fugue_storage_bindings
 ADD COLUMN IF NOT EXISTS layout_version smallint NOT NULL DEFAULT 1,
 ADD COLUMN IF NOT EXISTS runtime_id text,
 ADD COLUMN IF NOT EXISTS domain_id text,
 ADD COLUMN IF NOT EXISTS pool_id text,
 ADD COLUMN IF NOT EXISTS node_epoch text,
 ADD COLUMN IF NOT EXISTS storage_class_name text,
 ADD COLUMN IF NOT EXISTS policy_source text,
 ADD COLUMN IF NOT EXISTS policy_snapshot jsonb,
 ADD COLUMN IF NOT EXISTS confirmed_bytes bigint,
 ADD COLUMN IF NOT EXISTS target_bytes bigint,
 ADD COLUMN IF NOT EXISTS grant_revision bigint NOT NULL DEFAULT 0,
 ADD COLUMN IF NOT EXISTS acknowledged_revision bigint NOT NULL DEFAULT 0,
 ADD COLUMN IF NOT EXISTS grant_task_id text,
 ADD COLUMN IF NOT EXISTS grant_claimed_at timestamptz,
 ADD COLUMN IF NOT EXISTS grant_completed_at timestamptz,
 ADD COLUMN IF NOT EXISTS grant_error text,
 ADD COLUMN IF NOT EXISTS intent_only boolean NOT NULL DEFAULT false,
 ADD COLUMN IF NOT EXISTS delivered_at timestamptz;
ALTER TABLE fugue_storage_holds
 ADD COLUMN IF NOT EXISTS domain_id text REFERENCES fugue_storage_node_pools(domain_id),
 ADD COLUMN IF NOT EXISTS allocation_revision bigint,
 ADD COLUMN IF NOT EXISTS inventory_epoch text,
 ADD COLUMN IF NOT EXISTS prepared_pv_uid text,
 ADD COLUMN IF NOT EXISTS reflected_seq bigint;
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_prepared_pv ON fugue_storage_holds(prepared_pv_uid) WHERE prepared_pv_uid IS NOT NULL;
CREATE INDEX IF NOT EXISTS fugue_storage_pending_holds ON fugue_storage_holds(domain_id) WHERE reflected_at IS NULL AND physical_bytes>0;
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_v1_project ON fugue_storage_bindings(tenant_id,project_id)
 WHERE layout_version=1 AND project_id IS NOT NULL AND state<>'released';
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_v1_backend ON fugue_storage_bindings(tenant_id,backend_id)
 WHERE layout_version=1 AND backend_id IS NOT NULL AND state<>'released';
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_node_project ON fugue_storage_bindings(pool_id,project_id)
 WHERE layout_version=2 AND project_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_node_backend ON fugue_storage_bindings(domain_id,backend_id)
 WHERE layout_version=2 AND backend_id IS NOT NULL AND state<>'released';
CREATE INDEX IF NOT EXISTS fugue_storage_node_domain ON fugue_storage_bindings(domain_id) WHERE layout_version=2 AND state<>'released';
CREATE INDEX IF NOT EXISTS fugue_storage_owner_app ON fugue_storage_bindings(tenant_id,app_id,generation) WHERE state<>'released';
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_grant_task ON fugue_storage_bindings(grant_task_id) WHERE grant_task_id IS NOT NULL;
DO $storage$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='fugue_storage_bindings'::regclass AND conname='fugue_storage_layout') THEN
 ALTER TABLE fugue_storage_bindings ADD COLUMN legacy_pool_tenant_id text GENERATED ALWAYS AS (CASE WHEN layout_version=1 THEN tenant_id END) STORED;
 ALTER TABLE fugue_storage_bindings
 ADD CONSTRAINT fugue_storage_owner FOREIGN KEY(tenant_id) REFERENCES fugue_tenants(id) NOT VALID,
 ADD CONSTRAINT fugue_storage_legacy_owner FOREIGN KEY(legacy_pool_tenant_id) REFERENCES fugue_storage_pools(tenant_id) NOT VALID,
 ADD CONSTRAINT fugue_storage_domain_identity FOREIGN KEY(domain_id,node_epoch,runtime_id) REFERENCES fugue_storage_node_pools(domain_id,node_epoch,runtime_id) NOT VALID,
 ADD CONSTRAINT fugue_storage_pool_identity FOREIGN KEY(domain_id,pool_id) REFERENCES fugue_storage_node_pools(domain_id,pool_id) NOT VALID,
 ADD CONSTRAINT fugue_storage_layout CHECK(
` + originalBindingLayout + ` ) NOT VALID;
 ALTER TABLE fugue_storage_bindings VALIDATE CONSTRAINT fugue_storage_owner;
 ALTER TABLE fugue_storage_bindings VALIDATE CONSTRAINT fugue_storage_legacy_owner;
 ALTER TABLE fugue_storage_bindings VALIDATE CONSTRAINT fugue_storage_domain_identity;
 ALTER TABLE fugue_storage_bindings VALIDATE CONSTRAINT fugue_storage_pool_identity;
 ALTER TABLE fugue_storage_bindings VALIDATE CONSTRAINT fugue_storage_layout;
 ALTER TABLE fugue_storage_bindings DROP CONSTRAINT IF EXISTS fugue_storage_bindings_tenant_id_fkey;
 DROP INDEX IF EXISTS fugue_storage_project_identity;
 DROP INDEX IF EXISTS fugue_storage_backend_identity;
 END IF;
END $storage$;
`

const originalBindingLayout = ` (layout_version=1 AND runtime_id IS NULL AND domain_id IS NULL AND pool_id IS NULL AND confirmed_bytes IS NULL AND target_bytes IS NULL)
 OR
 (layout_version=2 AND (NOT intent_only OR domain_id IS NULL) AND runtime_id IS NOT NULL AND storage_class_name IS NOT NULL AND policy_source IS NOT NULL AND policy_snapshot IS NOT NULL
 AND limit_bytes%4096=0 AND limit_bytes<=1152921504606846976
 AND ((domain_id IS NULL AND pool_id IS NULL AND node_epoch IS NULL AND pvc_uid IS NULL AND project_id IS NULL)
 OR (domain_id IS NOT NULL AND node_epoch IS NOT NULL))
 AND ((reservation_bytes>0 AND storage_class_name='fugue-reserved-lvm-v2' AND pool_id IS NULL AND project_id IS NULL
 AND confirmed_bytes IS NULL AND target_bytes IS NULL AND grant_revision=0 AND acknowledged_revision=0)
 OR (reservation_bytes=0 AND storage_class_name='fugue-elastic-ext4-v2'
 AND (domain_id IS NULL OR (pool_id IS NOT NULL AND project_id IS NOT NULL AND project_id BETWEEN 1 AND 4294967295))
 AND confirmed_bytes IS NOT NULL AND target_bytes IS NOT NULL AND confirmed_bytes BETWEEN 0 AND limit_bytes AND target_bytes BETWEEN 0 AND limit_bytes
 AND confirmed_bytes%4096=0 AND target_bytes%4096=0 AND acknowledged_revision BETWEEN 0 AND grant_revision
 AND (pvc_uid IS NULL OR target_bytes>0) AND (pv_uid IS NULL OR confirmed_bytes>0)
 AND (grant_revision<>acknowledged_revision OR confirmed_bytes=target_bytes))))
`
