package schemamigrate

// Quotas outlive their last application. Only the quota owns project_id and
// limits. A member points at its exact tenant, device incarnation and quota.
// Orders are tenant operations, independent of app deletion or recovery.
const accountStorageSQL = `
CREATE TABLE IF NOT EXISTS fugue_storage_account_quotas (
 quota_id text PRIMARY KEY, tenant_id text NOT NULL REFERENCES fugue_tenants(id),
 generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
 runtime_id text NOT NULL, domain_id text NOT NULL, pool_id text NOT NULL, node_epoch text NOT NULL,
 project_id bigint NOT NULL CHECK(project_id BETWEEN 1 AND 4294967295),
 inode_limit bigint NOT NULL CHECK(inode_limit BETWEEN 2 AND 4294967295),
 state text NOT NULL CHECK(state IN ('preparing','active','retained','releasing','released')),
 confirmed_bytes bigint NOT NULL DEFAULT 0, target_bytes bigint NOT NULL,
 revision bigint NOT NULL CHECK(revision>0), acknowledged_revision bigint NOT NULL DEFAULT 0,
 delivered_at timestamptz, created_at timestamptz NOT NULL DEFAULT now(),
 observation jsonb, observed_sequence bigint, release_evidence text,
 FOREIGN KEY(domain_id,node_epoch,runtime_id) REFERENCES fugue_storage_node_pools(domain_id,node_epoch,runtime_id),
 FOREIGN KEY(domain_id,pool_id) REFERENCES fugue_storage_node_pools(domain_id,pool_id),
 UNIQUE(domain_id,project_id),
 UNIQUE(tenant_id,quota_id,generation,domain_id,pool_id,node_epoch,runtime_id),
 UNIQUE(tenant_id,quota_id),
 CHECK(confirmed_bytes BETWEEN 0 AND target_bytes AND confirmed_bytes%1073741824=0
  AND target_bytes BETWEEN 1073741824 AND 1152921504606846976 AND target_bytes%1073741824=0),
 CHECK(acknowledged_revision BETWEEN 0 AND revision AND
  ((revision=acknowledged_revision AND confirmed_bytes=target_bytes) OR
   (revision=acknowledged_revision+1 AND confirmed_bytes<target_bytes))),
 CHECK((confirmed_bytes=0)=(delivered_at IS NULL)),
 CHECK(state<>'active' OR confirmed_bytes>0),
 CHECK(state<>'released' OR release_evidence IS NOT NULL)
);
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_account_owner ON fugue_storage_account_quotas(tenant_id)
 WHERE state IN ('active','preparing');
CREATE INDEX IF NOT EXISTS fugue_storage_account_domain ON fugue_storage_account_quotas(domain_id) WHERE state<>'released';
CREATE TABLE IF NOT EXISTS fugue_storage_account_changes (
 id text PRIMARY KEY, tenant_id text NOT NULL, quota_id text NOT NULL, revision bigint NOT NULL,
 request_key text NOT NULL, request_hash text NOT NULL, quote jsonb NOT NULL,
 envelope_hash text NOT NULL, old_budget_hold bigint NOT NULL CHECK(old_budget_hold>=0),
 created_at timestamptz NOT NULL DEFAULT now(), claimed_at timestamptz, reported_at timestamptz,
 execution_failed boolean NOT NULL DEFAULT false, completed_at timestamptz,
 FOREIGN KEY(tenant_id,quota_id) REFERENCES fugue_storage_account_quotas(tenant_id,quota_id),
 UNIQUE(tenant_id,request_key), UNIQUE(quota_id,revision)
);
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_account_unsettled ON fugue_storage_account_changes(tenant_id)
 WHERE completed_at IS NULL;
DO $account$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='fugue_storage_bindings'::regclass AND conname='fugue_storage_account_owner_fk') THEN
 ALTER TABLE fugue_storage_bindings
 ADD COLUMN account_quota_id text,
 ADD COLUMN account_generation bigint,
 ALTER COLUMN limit_bytes DROP NOT NULL,
 ALTER COLUMN reservation_bytes DROP NOT NULL,
 DROP CONSTRAINT fugue_storage_layout;
 ALTER TABLE fugue_storage_bindings
 ADD CONSTRAINT fugue_storage_account_owner_fk FOREIGN KEY(tenant_id,account_quota_id,account_generation,domain_id,pool_id,node_epoch,runtime_id)
 REFERENCES fugue_storage_account_quotas(tenant_id,quota_id,generation,domain_id,pool_id,node_epoch,runtime_id) NOT VALID,
 ADD CONSTRAINT fugue_storage_layout CHECK(
  (limit_bytes IS NOT NULL AND reservation_bytes IS NOT NULL AND account_quota_id IS NULL AND account_generation IS NULL AND (
` + originalBindingLayout + `
  )) OR (
   layout_version=3 AND account_quota_id IS NOT NULL AND account_generation IS NOT NULL
   AND domain_id IS NOT NULL AND pool_id IS NOT NULL AND node_epoch IS NOT NULL AND runtime_id IS NOT NULL
   AND storage_class_name IS NOT DISTINCT FROM 'fugue-account-ext4-v3' AND policy_source IS NOT DISTINCT FROM 'account'
   AND limit_bytes IS NULL AND reservation_bytes IS NULL AND project_id IS NULL
   AND target_bytes IS NULL AND confirmed_bytes IS NULL AND grant_revision=0 AND acknowledged_revision=0
   AND NOT intent_only AND (grant_task_id IS NULL OR pvc_uid IS NOT NULL)
  )
 ) NOT VALID;
 ALTER TABLE fugue_storage_bindings VALIDATE CONSTRAINT fugue_storage_account_owner_fk;
 ALTER TABLE fugue_storage_bindings VALIDATE CONSTRAINT fugue_storage_layout;
 END IF;
END $account$;
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_account_backend ON fugue_storage_bindings(domain_id,backend_id)
 WHERE layout_version=3 AND backend_id IS NOT NULL AND state<>'released';
CREATE INDEX IF NOT EXISTS fugue_storage_account_members ON fugue_storage_bindings(account_quota_id) WHERE layout_version=3 AND state<>'released';
`
