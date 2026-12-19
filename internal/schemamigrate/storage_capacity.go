package schemamigrate

import (
	"context"
	"fmt"
)

// Pools and retained data outlive workloads. In particular no foreign key can
// cascade from an app, an operation or a temporary pod into capacity ownership.
const StorageCapacitySQL = `
CREATE TABLE IF NOT EXISTS fugue_storage_pools (
 tenant_id text PRIMARY KEY REFERENCES fugue_tenants(id),
 updater_id text UNIQUE NOT NULL,
 node_uid text UNIQUE NOT NULL,
 filesystem_uuid text UNIQUE NOT NULL,
 vg_uuid text UNIQUE NOT NULL,
 elastic_bytes bigint NOT NULL CHECK(elastic_bytes>0),
 policy jsonb NOT NULL,
 observation jsonb,
 provisioning_claim text, observed_at timestamptz
);
CREATE TABLE IF NOT EXISTS fugue_storage_bindings (
 tenant_id text NOT NULL REFERENCES fugue_storage_pools(tenant_id),
 app_id text NOT NULL, volume_id text NOT NULL, generation bigint NOT NULL CHECK(generation>0),
 state text NOT NULL CHECK(state IN ('active','preparing','retained','releasing','released')),
 limit_bytes bigint NOT NULL CHECK(limit_bytes>0),
 reservation_bytes bigint NOT NULL CHECK(reservation_bytes IN (0,limit_bytes)),
 operation_id text NOT NULL DEFAULT '', claim_name text NOT NULL DEFAULT '',
 pvc_uid text, pv_uid text, backend_id text, project_id bigint,
 policy_revision bigint NOT NULL CHECK(policy_revision>0), retained_at timestamptz,
 released_at timestamptz, release_evidence text,
 created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(volume_id,generation),
 CHECK(pv_uid IS NULL OR pvc_uid IS NOT NULL),
 CHECK((pv_uid IS NULL)=(backend_id IS NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_single_active ON fugue_storage_bindings(app_id)
 WHERE state='active';
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_single_target ON fugue_storage_bindings(app_id)
 WHERE state='preparing';
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_pvc_identity ON fugue_storage_bindings(pvc_uid)
 WHERE pvc_uid IS NOT NULL AND state<>'released';
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_pv_identity ON fugue_storage_bindings(pv_uid)
 WHERE pv_uid IS NOT NULL AND state<>'released';
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_project_identity ON fugue_storage_bindings(tenant_id,project_id)
 WHERE project_id IS NOT NULL AND state<>'released';
CREATE UNIQUE INDEX IF NOT EXISTS fugue_storage_backend_identity ON fugue_storage_bindings(tenant_id,backend_id)
 WHERE backend_id IS NOT NULL AND state<>'released';
CREATE INDEX IF NOT EXISTS fugue_storage_budget_by_tenant ON fugue_storage_bindings(tenant_id)
 WHERE state<>'released';
CREATE TABLE IF NOT EXISTS fugue_storage_holds (
 volume_id text NOT NULL, generation bigint NOT NULL,
 operation_id text NOT NULL, physical_bytes bigint NOT NULL CHECK(physical_bytes>=0),
 reflected_at timestamptz, created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(volume_id,generation),
 FOREIGN KEY(volume_id,generation) REFERENCES fugue_storage_bindings(volume_id,generation)
);
`

func MigrateStorageCapacity(ctx context.Context, databaseURL string) error {
	dsn, err := normalizeDatabaseURL(databaseURL)
	if err != nil {
		return err
	}
	ctx, cancel := boundedContext(ctx)
	defer cancel()
	db, err := openDatabase(dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SET LOCAL lock_timeout = '2s'"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, StorageCapacitySQL); err != nil {
		return fmt.Errorf("migrate storage capacity: %w", err)
	}
	return tx.Commit()
}
