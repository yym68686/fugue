package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/schemamigrate"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/productioncontrol/providergate"
	"fugue/internal/store/internal/appmailpg"

	"github.com/jackc/pgx/v5/pgconn"
)

const (
	postgresBootstrapLockID  int64  = 315609238744281
	PostgresOperationChannel string = "fugue_operations"
	postgresPingTimeout             = 20 * time.Second
	// Bootstrap can serialize across concurrently starting replicas while it
	// waits on the advisory lock and runs startup repair queries. Keep this
	// below the API startup probe window so waiting replicas are not killed
	// during normal rolling schema changes.
	postgresBootstrapTimeout = 5 * time.Minute
	// When schema changes do need to run DDL, fail fast on blocked relation
	// locks so bootstrap can retry instead of hanging the whole API startup.
	postgresBootstrapLockTimeout = 5 * time.Second
)

const (
	postgresSchemaVersionMetaKey     = "schema_version"
	postgresSchemaVersionValue       = "relational-v1"
	postgresSchemaFingerprintMetaKey = "schema_fingerprint"
)

var postgresBootstrapRetryableCodes = map[string]struct{}{
	"40P01": {}, // deadlock_detected
	"40001": {}, // serialization_failure
	"55P03": {}, // lock_not_available
}

var postgresMetaSchemaStatement = `CREATE TABLE IF NOT EXISTS fugue_meta (
		key TEXT PRIMARY KEY,
		value TEXT NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`

var postgresSchemaStatements = []string{
	postgresMetaSchemaStatement,
	`CREATE TABLE IF NOT EXISTS fugue_tenants (
		id TEXT PRIMARY KEY,
		name TEXT NOT NULL,
		slug TEXT NOT NULL UNIQUE,
		status TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS fugue_projects (
		id TEXT PRIMARY KEY,
		tenant_id TEXT REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		name TEXT NOT NULL,
		slug TEXT NOT NULL,
		description TEXT NOT NULL DEFAULT '',
		default_runtime_id TEXT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_projects ADD COLUMN IF NOT EXISTS default_runtime_id TEXT NULL`,
	`ALTER TABLE fugue_projects ADD COLUMN IF NOT EXISTS delete_requested_at TIMESTAMPTZ NULL`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_projects_tenant_slug ON fugue_projects (tenant_id, slug)`,
	`CREATE TABLE IF NOT EXISTS fugue_project_route_tables (
		project_id TEXT PRIMARY KEY REFERENCES fugue_projects(id) ON DELETE CASCADE,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		domains_json JSONB NOT NULL,
		entrypoints_json JSONB NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_project_route_tables_tenant ON fugue_project_route_tables (tenant_id, updated_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_api_keys (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		label TEXT NOT NULL,
		prefix TEXT NOT NULL,
		hash TEXT NOT NULL UNIQUE,
		status TEXT NOT NULL DEFAULT 'active',
		scopes_json JSONB NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		last_used_at TIMESTAMPTZ NULL,
		disabled_at TIMESTAMPTZ NULL
	)`,
	`ALTER TABLE fugue_api_keys ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'active'`,
	`ALTER TABLE fugue_api_keys ADD COLUMN IF NOT EXISTS disabled_at TIMESTAMPTZ NULL`,
	`CREATE TABLE IF NOT EXISTS fugue_ssh_keys (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		label TEXT NOT NULL,
		public_key TEXT NOT NULL,
		fingerprint TEXT NOT NULL,
		status TEXT NOT NULL DEFAULT 'active',
		comment TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		last_used_at TIMESTAMPTZ NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_ssh_keys_tenant_created ON fugue_ssh_keys (tenant_id, created_at ASC)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_ssh_keys_tenant_fingerprint_active ON fugue_ssh_keys (tenant_id, fingerprint) WHERE status = 'active'`,
	`CREATE TABLE IF NOT EXISTS fugue_enrollment_tokens (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		label TEXT NOT NULL,
		prefix TEXT NOT NULL,
		hash TEXT NOT NULL UNIQUE,
		expires_at TIMESTAMPTZ NOT NULL,
		used_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		last_used_at TIMESTAMPTZ NULL
	)`,
	`CREATE TABLE IF NOT EXISTS fugue_node_keys (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		label TEXT NOT NULL,
		prefix TEXT NOT NULL,
		hash TEXT NOT NULL UNIQUE,
		scope TEXT NOT NULL DEFAULT 'tenant-runtime',
		status TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		last_used_at TIMESTAMPTZ NULL,
		revoked_at TIMESTAMPTZ NULL
	)`,
	`ALTER TABLE fugue_node_keys ADD COLUMN IF NOT EXISTS scope TEXT NOT NULL DEFAULT 'tenant-runtime'`,
	`CREATE TABLE IF NOT EXISTS fugue_machines (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		name TEXT NOT NULL,
		scope TEXT NOT NULL DEFAULT 'tenant-runtime',
		connection_mode TEXT NOT NULL,
		status TEXT NOT NULL,
		endpoint TEXT NOT NULL DEFAULT '',
		labels_json JSONB NULL,
		node_key_id TEXT NULL REFERENCES fugue_node_keys(id) ON DELETE SET NULL,
		runtime_id TEXT NOT NULL DEFAULT '',
		runtime_name TEXT NOT NULL DEFAULT '',
		cluster_node_name TEXT NOT NULL DEFAULT '',
		fingerprint_prefix TEXT NOT NULL DEFAULT '',
		fingerprint_hash TEXT NOT NULL DEFAULT '',
		policy_json JSONB NULL,
		last_seen_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_machines ADD COLUMN IF NOT EXISTS scope TEXT NOT NULL DEFAULT 'tenant-runtime'`,
	`ALTER TABLE fugue_machines ADD COLUMN IF NOT EXISTS policy_json JSONB NULL`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_machines_tenant_fingerprint_hash ON fugue_machines ((COALESCE(tenant_id, '')), fingerprint_hash) WHERE fingerprint_hash <> ''`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_machines_runtime_id ON fugue_machines (runtime_id) WHERE runtime_id <> ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_machines_node_key_id ON fugue_machines (node_key_id) WHERE node_key_id IS NOT NULL`,
	`CREATE TABLE IF NOT EXISTS fugue_node_updaters (
			id TEXT PRIMARY KEY,
			tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
			node_key_id TEXT NULL REFERENCES fugue_node_keys(id) ON DELETE SET NULL,
			machine_id TEXT NOT NULL DEFAULT '',
			runtime_id TEXT NOT NULL DEFAULT '',
			cluster_node_name TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL,
			token_prefix TEXT NOT NULL,
			token_hash TEXT NOT NULL UNIQUE,
			labels_json JSONB NULL,
			capabilities_json JSONB NULL,
			updater_version TEXT NOT NULL DEFAULT '',
			join_script_version TEXT NOT NULL DEFAULT '',
			k3s_version TEXT NOT NULL DEFAULT '',
			k3s_server TEXT NOT NULL DEFAULT '',
			k3s_fallback_servers TEXT NOT NULL DEFAULT '',
			registry_mirror TEXT NOT NULL DEFAULT '',
			labels_hash TEXT NOT NULL DEFAULT '',
			taints_hash TEXT NOT NULL DEFAULT '',
			edge_env_generation TEXT NOT NULL DEFAULT '',
			dns_env_generation TEXT NOT NULL DEFAULT '',
			config_hash TEXT NOT NULL DEFAULT '',
			discovery_generation TEXT NOT NULL DEFAULT '',
			os TEXT NOT NULL DEFAULT '',
			arch TEXT NOT NULL DEFAULT '',
			last_error TEXT NOT NULL DEFAULT '',
			last_seen_at TIMESTAMPTZ NULL,
			last_heartbeat_at TIMESTAMPTZ NULL,
			created_at TIMESTAMPTZ NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL
		)`,
	`ALTER TABLE fugue_node_updaters ADD COLUMN IF NOT EXISTS k3s_server TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_node_updaters ADD COLUMN IF NOT EXISTS k3s_fallback_servers TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_node_updaters ADD COLUMN IF NOT EXISTS registry_mirror TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_node_updaters ADD COLUMN IF NOT EXISTS labels_hash TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_node_updaters ADD COLUMN IF NOT EXISTS taints_hash TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_node_updaters ADD COLUMN IF NOT EXISTS edge_env_generation TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_node_updaters ADD COLUMN IF NOT EXISTS dns_env_generation TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_node_updaters ADD COLUMN IF NOT EXISTS config_hash TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_node_updaters ADD COLUMN IF NOT EXISTS discovery_generation TEXT NOT NULL DEFAULT ''`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_node_updaters_machine_id ON fugue_node_updaters (machine_id) WHERE machine_id <> ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_node_updaters_tenant_updated_at ON fugue_node_updaters (tenant_id, updated_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_node_updaters_node_key_node ON fugue_node_updaters (node_key_id, cluster_node_name) WHERE cluster_node_name <> ''`,
	`CREATE TABLE IF NOT EXISTS fugue_node_update_tasks (
			id TEXT PRIMARY KEY,
			tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
			node_updater_id TEXT NOT NULL REFERENCES fugue_node_updaters(id) ON DELETE CASCADE,
			machine_id TEXT NOT NULL DEFAULT '',
			runtime_id TEXT NOT NULL DEFAULT '',
			node_key_id TEXT NULL REFERENCES fugue_node_keys(id) ON DELETE SET NULL,
			cluster_node_name TEXT NOT NULL DEFAULT '',
			task_type TEXT NOT NULL,
			status TEXT NOT NULL,
			payload_json JSONB NULL,
			result_message TEXT NOT NULL DEFAULT '',
			error_message TEXT NOT NULL DEFAULT '',
			logs_json JSONB NULL,
			requested_by_type TEXT NOT NULL DEFAULT '',
			requested_by_id TEXT NOT NULL DEFAULT '',
			created_at TIMESTAMPTZ NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL,
			claimed_at TIMESTAMPTZ NULL,
			completed_at TIMESTAMPTZ NULL
		)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_node_update_tasks_updater_status_created ON fugue_node_update_tasks (node_updater_id, status, created_at ASC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_node_update_tasks_tenant_created ON fugue_node_update_tasks (tenant_id, created_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_node_update_tasks_type_updater_created ON fugue_node_update_tasks (task_type, node_updater_id, created_at DESC, id DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_runtimes (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		name TEXT NOT NULL,
		machine_name TEXT NOT NULL DEFAULT '',
		type TEXT NOT NULL,
		access_mode TEXT NOT NULL DEFAULT 'private',
		public_offer_json JSONB NULL,
		pool_mode TEXT NOT NULL DEFAULT 'dedicated',
		connection_mode TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL,
		endpoint TEXT NOT NULL DEFAULT '',
		labels_json JSONB NULL,
		node_key_id TEXT NULL REFERENCES fugue_node_keys(id) ON DELETE SET NULL,
		cluster_node_name TEXT NOT NULL DEFAULT '',
		fingerprint_prefix TEXT NOT NULL DEFAULT '',
		fingerprint_hash TEXT NOT NULL DEFAULT '',
		agent_key_prefix TEXT NOT NULL DEFAULT '',
		agent_key_hash TEXT NOT NULL DEFAULT '',
		last_seen_at TIMESTAMPTZ NULL,
		last_heartbeat_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_runtimes ADD COLUMN IF NOT EXISTS machine_name TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_runtimes ADD COLUMN IF NOT EXISTS access_mode TEXT NOT NULL DEFAULT 'private'`,
	`ALTER TABLE fugue_runtimes ADD COLUMN IF NOT EXISTS public_offer_json JSONB NULL`,
	`ALTER TABLE fugue_runtimes ADD COLUMN IF NOT EXISTS pool_mode TEXT NOT NULL DEFAULT 'dedicated'`,
	`ALTER TABLE fugue_runtimes ADD COLUMN IF NOT EXISTS connection_mode TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_runtimes ADD COLUMN IF NOT EXISTS cluster_node_name TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_runtimes ADD COLUMN IF NOT EXISTS fingerprint_prefix TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_runtimes ADD COLUMN IF NOT EXISTS fingerprint_hash TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_runtimes ADD COLUMN IF NOT EXISTS last_seen_at TIMESTAMPTZ NULL`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_runtimes_tenant_name_ci ON fugue_runtimes ((COALESCE(tenant_id, '')), lower(name))`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_runtimes_agent_key_hash ON fugue_runtimes (agent_key_hash) WHERE agent_key_hash <> ''`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_runtimes_tenant_fingerprint_hash ON fugue_runtimes ((COALESCE(tenant_id, '')), fingerprint_hash) WHERE fingerprint_hash <> ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_runtimes_fingerprint_hash ON fugue_runtimes (fingerprint_hash) WHERE fingerprint_hash <> ''`,
	`CREATE TABLE IF NOT EXISTS fugue_runtime_access_grants (
		runtime_id TEXT NOT NULL REFERENCES fugue_runtimes(id) ON DELETE CASCADE,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (runtime_id, tenant_id)
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_runtime_access_grants_tenant_id ON fugue_runtime_access_grants (tenant_id, created_at ASC)`,
	`CREATE TABLE IF NOT EXISTS fugue_project_runtime_reservations (
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NOT NULL REFERENCES fugue_projects(id) ON DELETE CASCADE,
		runtime_id TEXT NOT NULL REFERENCES fugue_runtimes(id) ON DELETE CASCADE,
		mode TEXT NOT NULL DEFAULT 'exclusive',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (project_id, runtime_id),
		UNIQUE (runtime_id)
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_project_runtime_reservations_project_id ON fugue_project_runtime_reservations (project_id, created_at ASC)`,
	`CREATE TABLE IF NOT EXISTS fugue_static_edge_registrations (
		id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NOT NULL REFERENCES fugue_projects(id) ON DELETE CASCADE,
		name TEXT NOT NULL CHECK (btrim(name) <> ''),
		edge_id TEXT NOT NULL CHECK (btrim(edge_id) <> ''),
		transport TEXT NOT NULL CHECK (transport IN ('mtls', 'ssh')),
		manager_url TEXT NOT NULL DEFAULT '',
		certificate_fingerprint TEXT NOT NULL DEFAULT '',
		signing_key_id TEXT NOT NULL DEFAULT '',
		possession_proof_digest TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL CHECK (status IN ('pending', 'ready', 'revoked')),
		last_proof_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		UNIQUE (tenant_id, project_id, name),
		UNIQUE (tenant_id, project_id, edge_id)
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_static_edge_registrations_tenant_project ON fugue_static_edge_registrations (tenant_id, project_id, updated_at DESC)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_static_edge_registrations_name_lower ON fugue_static_edge_registrations (tenant_id, project_id, lower(name))`,
	`CREATE TABLE IF NOT EXISTS fugue_apps (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NOT NULL REFERENCES fugue_projects(id) ON DELETE CASCADE,
		name TEXT NOT NULL,
		description TEXT NOT NULL DEFAULT '',
		source_json JSONB NULL,
		route_json JSONB NULL,
		spec_json JSONB NOT NULL,
		status_json JSONB NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	appmailpg.PlatformConfigTableSQL,
	appmailpg.BindingsTableSQL,
	appmailpg.ReconcileTableSQL,
	appmailpg.ReconcileIndexSQL,
	appmailpg.ReconcileEnqueueSQL,
	appmailpg.ReconcileTriggerSQL,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_apps_tenant_project_name_ci ON fugue_apps (tenant_id, project_id, lower(name))`,
	`CREATE TABLE IF NOT EXISTS fugue_app_recoveries (
		id TEXT PRIMARY KEY,
		app_id TEXT NOT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		active BOOLEAN NOT NULL,
		record_json JSONB NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_recoveries_app ON fugue_app_recoveries (app_id)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_app_recoveries_active ON fugue_app_recoveries (app_id) WHERE active`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_apps_created_id_desc ON fugue_apps (created_at DESC, id DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_apps_updated_id_desc ON fugue_apps (updated_at DESC, id DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_apps_name_id_ci ON fugue_apps (lower(name), id)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_apps_tenant_project_created_id_desc ON fugue_apps (tenant_id, project_id, created_at DESC, id DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_apps_phase_created_id_desc ON fugue_apps (lower(trim(COALESCE(status_json->>'phase', ''))), created_at DESC, id DESC)`,
	`DROP INDEX IF EXISTS idx_fugue_apps_route_hostname_ci`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_apps_route_hostname_lookup_ci ON fugue_apps (lower((route_json->>'hostname'))) WHERE route_json IS NOT NULL AND COALESCE(route_json->>'hostname', '') <> ''`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_apps_route_host_path_ci ON fugue_apps (lower((route_json->>'hostname')), lower(COALESCE(NULLIF(route_json->>'path_prefix', ''), '/'))) WHERE route_json IS NOT NULL AND COALESCE(route_json->>'hostname', '') <> ''`,
	`CREATE TABLE IF NOT EXISTS fugue_app_ssh_endpoints (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NOT NULL REFERENCES fugue_projects(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		runtime_id TEXT NOT NULL DEFAULT '',
		runtime_type TEXT NOT NULL DEFAULT '',
		edge_group_id TEXT NOT NULL DEFAULT '',
		hostname TEXT NOT NULL DEFAULT '',
		public_port INTEGER NOT NULL,
		target_namespace TEXT NOT NULL DEFAULT '',
		target_service TEXT NOT NULL DEFAULT '',
		target_host TEXT NOT NULL DEFAULT '',
		target_port INTEGER NOT NULL DEFAULT 22,
		ssh_user TEXT NOT NULL DEFAULT 'root',
		status TEXT NOT NULL DEFAULT 'pending',
		status_reason TEXT NOT NULL DEFAULT '',
		host_key_fingerprint TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		released_at TIMESTAMPTZ NULL
	)`,
	`ALTER TABLE fugue_app_ssh_endpoints ALTER COLUMN ssh_user SET DEFAULT 'root'`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_app_ssh_endpoints_app ON fugue_app_ssh_endpoints (app_id)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_ssh_endpoints_tenant ON fugue_app_ssh_endpoints (tenant_id, updated_at DESC)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_app_ssh_endpoints_public_port_active ON fugue_app_ssh_endpoints (public_port) WHERE status IN ('pending', 'ready', 'unsupported', 'unavailable')`,
	`CREATE TABLE IF NOT EXISTS fugue_app_image_trackings (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		image_ref TEXT NOT NULL,
		enabled BOOLEAN NOT NULL DEFAULT true,
		last_seen_digest TEXT NOT NULL DEFAULT '',
		last_queued_digest TEXT NOT NULL DEFAULT '',
		last_deployed_digest TEXT NOT NULL DEFAULT '',
		last_operation_id TEXT NOT NULL DEFAULT '',
		last_delivery_id TEXT NOT NULL DEFAULT '',
		last_event TEXT NOT NULL DEFAULT '',
		last_error TEXT NOT NULL DEFAULT '',
		last_checked_at TIMESTAMPTZ NULL,
		last_triggered_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_app_image_trackings_app ON fugue_app_image_trackings (app_id)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_image_trackings_enabled ON fugue_app_image_trackings (enabled, updated_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_image_trackings_tenant_app ON fugue_app_image_trackings (tenant_id, app_id)`,
	`CREATE TABLE IF NOT EXISTS fugue_app_image_tracking_checks (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		tracking_id TEXT NOT NULL REFERENCES fugue_app_image_trackings(id) ON DELETE CASCADE,
		image_ref TEXT NOT NULL,
		observed_digest TEXT NOT NULL DEFAULT '',
		current_app_digest TEXT NOT NULL DEFAULT '',
		last_queued_digest TEXT NOT NULL DEFAULT '',
		last_deployed_digest TEXT NOT NULL DEFAULT '',
		decision TEXT NOT NULL,
		skip_reason TEXT NOT NULL DEFAULT '',
		operation_id TEXT NOT NULL DEFAULT '',
		active_operation_id TEXT NOT NULL DEFAULT '',
		resolver_error TEXT NOT NULL DEFAULT '',
		delivery_id TEXT NOT NULL DEFAULT '',
		event TEXT NOT NULL DEFAULT '',
		duration_ms BIGINT NOT NULL DEFAULT 0,
		controller_pod TEXT NOT NULL DEFAULT '',
		controller_leader_identity TEXT NOT NULL DEFAULT '',
		checked_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_image_tracking_checks_app ON fugue_app_image_tracking_checks (app_id, checked_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_image_tracking_checks_tracking ON fugue_app_image_tracking_checks (tracking_id, checked_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_image_tracking_checks_tenant ON fugue_app_image_tracking_checks (tenant_id, checked_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_app_releases (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		role TEXT NOT NULL,
		source_ref TEXT NOT NULL DEFAULT '',
		resolved_image_ref TEXT NOT NULL DEFAULT '',
		upstream_url TEXT NOT NULL DEFAULT '',
		runtime_id TEXT NOT NULL DEFAULT '',
		deployment_name TEXT NOT NULL DEFAULT '',
		service_name TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL,
		status_reason TEXT NOT NULL DEFAULT '',
		rollback_target_release_id TEXT NOT NULL DEFAULT '',
		release_message TEXT NOT NULL DEFAULT '',
		spec_snapshot_json JSONB NULL,
		ready_at TIMESTAMPTZ NULL,
		promoted_at TIMESTAMPTZ NULL,
		retired_at TIMESTAMPTZ NULL,
		retention_until TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_app_releases ADD COLUMN IF NOT EXISTS rollback_target_release_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_app_releases ADD COLUMN IF NOT EXISTS release_message TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_app_releases ADD COLUMN IF NOT EXISTS retention_until TIMESTAMPTZ NULL`,
	`ALTER TABLE fugue_app_releases ADD COLUMN IF NOT EXISTS revision_workload_json JSONB NULL`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_releases_tenant_app_role ON fugue_app_releases (tenant_id, app_id, role, updated_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_releases_app_status ON fugue_app_releases (app_id, status, updated_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_releases_active ON fugue_app_releases (tenant_id, app_id, role, status, updated_at DESC) WHERE role IN ('stable', 'candidate', 'previous') AND status IN ('ready', 'serving', 'draining')`,
	`CREATE TABLE IF NOT EXISTS fugue_app_traffic_policies (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		mode TEXT NOT NULL,
		stable_release_id TEXT NOT NULL DEFAULT '',
		candidate_release_id TEXT NOT NULL DEFAULT '',
		stable_weight INTEGER NOT NULL,
		candidate_weight INTEGER NOT NULL,
		sticky_header TEXT NOT NULL DEFAULT '',
		sticky_cookie TEXT NOT NULL DEFAULT '',
		updated_by_type TEXT NOT NULL DEFAULT '',
		updated_by_id TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_app_traffic_policies_app ON fugue_app_traffic_policies (app_id)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_traffic_policies_tenant_app ON fugue_app_traffic_policies (tenant_id, app_id)`,
	`CREATE TABLE IF NOT EXISTS fugue_image_locations (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL DEFAULT '',
		image_ref TEXT NOT NULL DEFAULT '',
		digest TEXT NOT NULL DEFAULT '',
		source_operation_id TEXT NOT NULL DEFAULT '',
		node_id TEXT NOT NULL DEFAULT '',
		runtime_id TEXT NOT NULL DEFAULT '',
		cluster_node_name TEXT NOT NULL DEFAULT '',
		cache_endpoint TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL,
		last_seen_at TIMESTAMPTZ NULL,
		size_bytes BIGINT NOT NULL DEFAULT 0,
		last_error TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_image_locations ADD COLUMN IF NOT EXISTS cache_endpoint TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_image_locations ADD COLUMN IF NOT EXISTS last_error TEXT NOT NULL DEFAULT ''`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_image_locations_identity ON fugue_image_locations (COALESCE(tenant_id, ''), image_ref, digest, node_id, runtime_id, cluster_node_name)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_locations_lookup ON fugue_image_locations (tenant_id, image_ref, digest, status, last_seen_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_locations_app ON fugue_image_locations (tenant_id, app_id, updated_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_images (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL DEFAULT '',
		image_ref TEXT NOT NULL DEFAULT '',
		canonical_digest TEXT NOT NULL DEFAULT '',
		media_type TEXT NOT NULL DEFAULT '',
		manifest_json TEXT NOT NULL DEFAULT '',
		manifest_size_bytes BIGINT NOT NULL DEFAULT 0,
		blob_bytes BIGINT NOT NULL DEFAULT 0,
		source_operation_id TEXT NOT NULL DEFAULT '',
		lifecycle_state TEXT NOT NULL,
		required_replica_count INTEGER NOT NULL DEFAULT 0,
		min_available_replica_count INTEGER NOT NULL DEFAULT 0,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_images_identity ON fugue_images (COALESCE(tenant_id, ''), image_ref, canonical_digest)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_images_tenant_app ON fugue_images (tenant_id, app_id, updated_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_images_digest ON fugue_images (canonical_digest)`,
	`CREATE TABLE IF NOT EXISTS fugue_image_aliases (
		id TEXT PRIMARY KEY,
		image_id TEXT NOT NULL REFERENCES fugue_images(id) ON DELETE CASCADE,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		alias_ref TEXT NOT NULL,
		digest TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_image_aliases_identity ON fugue_image_aliases (image_id, alias_ref)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_aliases_lookup ON fugue_image_aliases (tenant_id, alias_ref, digest)`,
	`CREATE TABLE IF NOT EXISTS fugue_image_replicas (
		id TEXT PRIMARY KEY,
		image_id TEXT NOT NULL REFERENCES fugue_images(id) ON DELETE CASCADE,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL DEFAULT '',
		digest TEXT NOT NULL DEFAULT '',
		node_id TEXT NOT NULL DEFAULT '',
		runtime_id TEXT NOT NULL DEFAULT '',
		cluster_node_name TEXT NOT NULL DEFAULT '',
		cache_endpoint TEXT NOT NULL DEFAULT '',
		failure_domain TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL,
		source_replica_id TEXT NOT NULL DEFAULT '',
		last_verified_at TIMESTAMPTZ NULL,
		lease_expires_at TIMESTAMPTZ NULL,
		size_bytes BIGINT NOT NULL DEFAULT 0,
		last_error TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_image_replicas_identity ON fugue_image_replicas (image_id, node_id, runtime_id, cluster_node_name)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_replicas_lookup ON fugue_image_replicas (tenant_id, image_id, status, last_verified_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_replicas_digest ON fugue_image_replicas (digest, status)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_replicas_target ON fugue_image_replicas (node_id, runtime_id, cluster_node_name, status)`,
	`CREATE TABLE IF NOT EXISTS fugue_image_pins (
		id TEXT PRIMARY KEY,
		image_id TEXT NOT NULL REFERENCES fugue_images(id) ON DELETE CASCADE,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL DEFAULT '',
		operation_id TEXT NOT NULL DEFAULT '',
		reason TEXT NOT NULL,
		min_replicas INTEGER NOT NULL DEFAULT 0,
		expires_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_image_pins_identity ON fugue_image_pins (image_id, app_id, operation_id, reason)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_pins_lookup ON fugue_image_pins (tenant_id, app_id, reason, expires_at)`,
	`CREATE TABLE IF NOT EXISTS fugue_image_replication_tasks (
		id TEXT PRIMARY KEY,
		image_id TEXT NOT NULL REFERENCES fugue_images(id) ON DELETE CASCADE,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL DEFAULT '',
		source_replica_id TEXT NOT NULL DEFAULT '',
		source_cache_endpoint TEXT NOT NULL DEFAULT '',
		target_node_id TEXT NOT NULL DEFAULT '',
		target_runtime_id TEXT NOT NULL DEFAULT '',
		target_cluster_node_name TEXT NOT NULL DEFAULT '',
		priority TEXT NOT NULL,
		status TEXT NOT NULL,
		attempts INTEGER NOT NULL DEFAULT 0,
		last_error TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		started_at TIMESTAMPTZ NULL,
		completed_at TIMESTAMPTZ NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_replication_tasks_status ON fugue_image_replication_tasks (status, priority, updated_at)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_replication_tasks_image ON fugue_image_replication_tasks (tenant_id, image_id, status)`,
	schemamigrate.ImageRetirementSQL,
	`CREATE TABLE IF NOT EXISTS fugue_image_cache_nodes (
		id TEXT PRIMARY KEY,
		node_id TEXT NOT NULL DEFAULT '',
		cluster_node_name TEXT NOT NULL DEFAULT '',
		runtime_id TEXT NOT NULL DEFAULT '',
		cache_endpoint TEXT NOT NULL DEFAULT '',
		store_path TEXT NOT NULL DEFAULT '',
		filesystem_total_bytes BIGINT NOT NULL DEFAULT 0,
		filesystem_free_bytes BIGINT NOT NULL DEFAULT 0,
		filesystem_used_percent DOUBLE PRECISION NOT NULL DEFAULT 0,
		cache_bytes BIGINT NOT NULL DEFAULT 0,
		manifest_count INTEGER NOT NULL DEFAULT 0,
		blob_count INTEGER NOT NULL DEFAULT 0,
		unreferenced_blob_count INTEGER NOT NULL DEFAULT 0,
		unreferenced_blob_bytes BIGINT NOT NULL DEFAULT 0,
		unreferenced_blobs_json JSONB NULL,
		pin_count INTEGER NOT NULL DEFAULT 0,
		observed_at TIMESTAMPTZ NOT NULL,
		reported_by_node_updater_id TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT '',
		last_error TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_image_cache_nodes ADD COLUMN IF NOT EXISTS unreferenced_blob_count INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_image_cache_nodes ADD COLUMN IF NOT EXISTS unreferenced_blob_bytes BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_image_cache_nodes ADD COLUMN IF NOT EXISTS unreferenced_blobs_json JSONB NULL`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_image_cache_nodes_node ON fugue_image_cache_nodes (node_id) WHERE node_id <> ''`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_image_cache_nodes_cluster ON fugue_image_cache_nodes (cluster_node_name) WHERE node_id = '' AND cluster_node_name <> ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_cache_nodes_observed ON fugue_image_cache_nodes (observed_at DESC)`,
	schemamigrate.ImageOrphanSQL,
	`CREATE TABLE IF NOT EXISTS fugue_image_cache_manifests (
		id TEXT PRIMARY KEY,
		node_id TEXT NOT NULL DEFAULT '',
		cluster_node_name TEXT NOT NULL DEFAULT '',
		runtime_id TEXT NOT NULL DEFAULT '',
		image_ref TEXT NOT NULL DEFAULT '',
		repo TEXT NOT NULL,
		target TEXT NOT NULL,
		digest TEXT NOT NULL DEFAULT '',
		media_type TEXT NOT NULL DEFAULT '',
		manifest_size_bytes BIGINT NOT NULL DEFAULT 0,
		total_blob_bytes BIGINT NOT NULL DEFAULT 0,
		referenced_blobs_json JSONB NULL,
		referenced_manifests_json JSONB NULL,
		graph_status TEXT NOT NULL DEFAULT 'complete',
		graph_failure_reason TEXT NOT NULL DEFAULT '',
		created_at_observed TIMESTAMPTZ NULL,
		last_seen_at TIMESTAMPTZ NOT NULL,
		pinned_locally BOOLEAN NOT NULL DEFAULT FALSE,
		present BOOLEAN NOT NULL DEFAULT TRUE,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_image_cache_manifests ADD COLUMN IF NOT EXISTS graph_status TEXT NOT NULL DEFAULT 'complete'`,
	`ALTER TABLE fugue_image_cache_manifests ADD COLUMN IF NOT EXISTS graph_failure_reason TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_image_cache_manifests ADD COLUMN IF NOT EXISTS referenced_manifests_json JSONB NULL`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_image_cache_manifests_identity ON fugue_image_cache_manifests (node_id, cluster_node_name, repo, target, digest)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_cache_manifests_node_seen ON fugue_image_cache_manifests (node_id, cluster_node_name, last_seen_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_cache_manifests_ref ON fugue_image_cache_manifests (image_ref, digest)`,
	`CREATE TABLE IF NOT EXISTS fugue_image_cache_prune_plans (
		id TEXT PRIMARY KEY,
		node_id TEXT NOT NULL DEFAULT '',
		cluster_node_name TEXT NOT NULL DEFAULT '',
		runtime_id TEXT NOT NULL DEFAULT '',
		mode TEXT NOT NULL,
		policy_version TEXT NOT NULL DEFAULT '',
		plan_hash TEXT NOT NULL DEFAULT '',
		candidate_manifest_count INTEGER NOT NULL DEFAULT 0,
		protected_manifest_count INTEGER NOT NULL DEFAULT 0,
		candidate_blob_count INTEGER NOT NULL DEFAULT 0,
		candidate_blob_bytes BIGINT NOT NULL DEFAULT 0,
		protected_blob_count INTEGER NOT NULL DEFAULT 0,
		planned_delete_bytes BIGINT NOT NULL DEFAULT 0,
		max_delete_bytes BIGINT NOT NULL DEFAULT 0,
		min_manifest_age TEXT NOT NULL DEFAULT '',
		protection_summary_json JSONB NULL,
		candidate_summary_json JSONB NULL,
		candidates_json JSONB NULL,
		protected_manifests_json JSONB NULL,
		skipped_manifests_json JSONB NULL,
		unreferenced_blobs_json JSONB NULL,
		node_pressure BOOLEAN NOT NULL DEFAULT FALSE,
		budget_exhausted BOOLEAN NOT NULL DEFAULT FALSE,
		created_at TIMESTAMPTZ NOT NULL,
		executed_at TIMESTAMPTZ NULL,
		status TEXT NOT NULL,
		error TEXT NOT NULL DEFAULT ''
	)`,
	`ALTER TABLE fugue_image_cache_prune_plans ADD COLUMN IF NOT EXISTS policy_version TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_image_cache_prune_plans ADD COLUMN IF NOT EXISTS plan_hash TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_image_cache_prune_plans ADD COLUMN IF NOT EXISTS candidate_blob_count INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_image_cache_prune_plans ADD COLUMN IF NOT EXISTS candidate_blob_bytes BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_image_cache_prune_plans ADD COLUMN IF NOT EXISTS protected_blob_count INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_image_cache_prune_plans ADD COLUMN IF NOT EXISTS protected_manifests_json JSONB NULL`,
	`ALTER TABLE fugue_image_cache_prune_plans ADD COLUMN IF NOT EXISTS skipped_manifests_json JSONB NULL`,
	`ALTER TABLE fugue_image_cache_prune_plans ADD COLUMN IF NOT EXISTS unreferenced_blobs_json JSONB NULL`,
	`ALTER TABLE fugue_image_cache_prune_plans ADD COLUMN IF NOT EXISTS node_pressure BOOLEAN NOT NULL DEFAULT FALSE`,
	`ALTER TABLE fugue_image_cache_prune_plans ADD COLUMN IF NOT EXISTS budget_exhausted BOOLEAN NOT NULL DEFAULT FALSE`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_cache_prune_plans_node_created ON fugue_image_cache_prune_plans (node_id, cluster_node_name, created_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_cache_prune_plans_status ON fugue_image_cache_prune_plans (mode, status, created_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_localpv_inventories (
		id TEXT PRIMARY KEY,
		node_id TEXT NOT NULL DEFAULT '',
		cluster_node_name TEXT NOT NULL DEFAULT '',
		runtime_id TEXT NOT NULL DEFAULT '',
		node_roles_json JSONB NULL,
		vg_name TEXT NOT NULL DEFAULT '',
		image_path TEXT NOT NULL DEFAULT '',
		image_size_bytes BIGINT NOT NULL DEFAULT 0,
		loop_device TEXT NOT NULL DEFAULT '',
		loop_backing_file TEXT NOT NULL DEFAULT '',
		pv_size_bytes BIGINT NOT NULL DEFAULT 0,
		pv_free_bytes BIGINT NOT NULL DEFAULT 0,
		lv_count INTEGER NOT NULL DEFAULT 0,
		lv_names_json JSONB NULL,
		active_lv_count INTEGER NOT NULL DEFAULT 0,
		bound_pv_count INTEGER NOT NULL DEFAULT 0,
		bound_pv_count_known BOOLEAN NOT NULL DEFAULT TRUE,
		bound_pvc_refs_json JSONB NULL,
		safe_to_decommission BOOLEAN NOT NULL DEFAULT FALSE,
		unsafe_reasons_json JSONB NULL,
		observed_at TIMESTAMPTZ NOT NULL,
		reported_by_node_updater_id TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_localpv_inventories ADD COLUMN IF NOT EXISTS bound_pv_count_known BOOLEAN NOT NULL DEFAULT TRUE`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_localpv_inventories_node ON fugue_localpv_inventories (node_id) WHERE node_id <> ''`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_localpv_inventories_cluster ON fugue_localpv_inventories (cluster_node_name) WHERE node_id = '' AND cluster_node_name <> ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_localpv_inventories_observed ON fugue_localpv_inventories (observed_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_dns_zones (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NOT NULL DEFAULT '',
		zone_name TEXT NOT NULL,
		status TEXT NOT NULL,
		delegation_status TEXT NOT NULL DEFAULT '',
		parent_nameservers_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		expected_nameservers_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		created_by TEXT NOT NULL DEFAULT '',
		last_checked_at TIMESTAMPTZ NULL,
		last_message TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_dns_zones_zone_name_ci ON fugue_dns_zones (lower(zone_name)) WHERE status <> 'deleted'`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_dns_zones_tenant_updated ON fugue_dns_zones (tenant_id, updated_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_dns_records (
		id TEXT PRIMARY KEY,
		zone_id TEXT NOT NULL REFERENCES fugue_dns_zones(id) ON DELETE CASCADE,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		name TEXT NOT NULL,
		fqdn TEXT NOT NULL,
		type TEXT NOT NULL,
		values_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		ttl INTEGER NOT NULL DEFAULT 300,
		flatten_mode TEXT NOT NULL DEFAULT '',
		flatten_target TEXT NOT NULL DEFAULT '',
		flatten_ipv4_policy TEXT NOT NULL DEFAULT '',
		flatten_ipv6_policy TEXT NOT NULL DEFAULT '',
		flatten_ttl_policy TEXT NOT NULL DEFAULT '',
		flatten_fallback_policy TEXT NOT NULL DEFAULT '',
		flatten_status TEXT NOT NULL DEFAULT '',
		flattened_a_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		flattened_aaaa_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		last_resolved_at TIMESTAMPTZ NULL,
		resolve_error TEXT NOT NULL DEFAULT '',
		source TEXT NOT NULL,
		source_ref_type TEXT NOT NULL DEFAULT '',
		source_ref_id TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL,
		created_by TEXT NOT NULL DEFAULT '',
		last_published_at TIMESTAMPTZ NULL,
		last_message TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_dns_records_identity ON fugue_dns_records (zone_id, lower(fqdn), type, source, source_ref_type, source_ref_id)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_dns_records_zone_fqdn ON fugue_dns_records (zone_id, lower(fqdn), type)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_dns_records_source_ref ON fugue_dns_records (zone_id, source, source_ref_type, source_ref_id)`,
	`CREATE TABLE IF NOT EXISTS fugue_app_domains (
		hostname TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		status TEXT NOT NULL,
		tls_status TEXT NOT NULL DEFAULT '',
		verification_txt_name TEXT NOT NULL DEFAULT '',
		verification_txt_value TEXT NOT NULL DEFAULT '',
		route_target TEXT NOT NULL DEFAULT '',
		last_message TEXT NOT NULL DEFAULT '',
		tls_last_message TEXT NOT NULL DEFAULT '',
		last_checked_at TIMESTAMPTZ NULL,
		verified_at TIMESTAMPTZ NULL,
		tls_last_checked_at TIMESTAMPTZ NULL,
		tls_ready_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_app_domains ADD COLUMN IF NOT EXISTS dns_mode TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_app_domains ADD COLUMN IF NOT EXISTS dns_zone_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_app_domains ADD COLUMN IF NOT EXISTS dns_record_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_app_domains ADD COLUMN IF NOT EXISTS dns_record_source TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_app_domains ADD COLUMN IF NOT EXISTS dns_status TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_app_domains ADD COLUMN IF NOT EXISTS dns_record_kind TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_app_domains ADD COLUMN IF NOT EXISTS tls_status TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_app_domains ADD COLUMN IF NOT EXISTS dns_last_message TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_app_domains ADD COLUMN IF NOT EXISTS tls_last_message TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_app_domains ADD COLUMN IF NOT EXISTS dns_last_checked_at TIMESTAMPTZ NULL`,
	`ALTER TABLE fugue_app_domains ADD COLUMN IF NOT EXISTS tls_last_checked_at TIMESTAMPTZ NULL`,
	`ALTER TABLE fugue_app_domains ADD COLUMN IF NOT EXISTS tls_ready_at TIMESTAMPTZ NULL`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_app_domains_hostname_ci ON fugue_app_domains (lower(hostname))`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_domains_app_id ON fugue_app_domains (app_id, created_at ASC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_domains_verified_app_hostname_ci ON fugue_app_domains (app_id, lower(hostname)) WHERE status = 'verified'`,
	`CREATE TABLE IF NOT EXISTS fugue_edge_tls_certificates (
		hostname TEXT PRIMARY KEY REFERENCES fugue_app_domains(hostname) ON DELETE CASCADE,
		tenant_id TEXT NOT NULL DEFAULT '',
		app_id TEXT NOT NULL DEFAULT '',
		certificate_pem TEXT NOT NULL,
		private_key_pem TEXT NOT NULL,
		metadata_json TEXT NOT NULL DEFAULT '',
		issuer_storage TEXT NOT NULL DEFAULT '',
		certificate_sha256 TEXT NOT NULL DEFAULT '',
		not_after TIMESTAMPTZ NULL,
		uploaded_by_edge_id TEXT NOT NULL DEFAULT '',
		uploaded_by_edge_group_id TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_tls_certificates_app_id ON fugue_edge_tls_certificates (app_id, updated_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_tls_certificates_tenant_id ON fugue_edge_tls_certificates (tenant_id, updated_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_edge_route_policies (
		id TEXT PRIMARY KEY,
		hostname TEXT NOT NULL UNIQUE,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		edge_group_id TEXT NOT NULL DEFAULT '',
		excluded_edge_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
		excluded_edge_group_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
		exclusion_reason TEXT NOT NULL DEFAULT '',
		exclusion_expires_at TIMESTAMPTZ NULL,
		exclusion_scope TEXT NOT NULL DEFAULT '',
		exclusion_owner_digest TEXT NOT NULL DEFAULT '',
		exclusion_created_at TIMESTAMPTZ NULL,
		exclusion_generation BIGINT NOT NULL DEFAULT 0,
		exclusion_fence TEXT NOT NULL DEFAULT '',
		min_healthy_edge_nodes INTEGER NOT NULL DEFAULT 0,
		route_policy TEXT NOT NULL,
		enabled BOOLEAN NOT NULL DEFAULT false,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_edge_route_policies ADD COLUMN IF NOT EXISTS excluded_edge_ids JSONB NOT NULL DEFAULT '[]'::jsonb`,
	`ALTER TABLE fugue_edge_route_policies ADD COLUMN IF NOT EXISTS excluded_edge_group_ids JSONB NOT NULL DEFAULT '[]'::jsonb`,
	`ALTER TABLE fugue_edge_route_policies ADD COLUMN IF NOT EXISTS exclusion_reason TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_route_policies ADD COLUMN IF NOT EXISTS exclusion_expires_at TIMESTAMPTZ NULL`,
	`ALTER TABLE fugue_edge_route_policies ADD COLUMN IF NOT EXISTS exclusion_scope TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_route_policies ADD COLUMN IF NOT EXISTS exclusion_owner_digest TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_route_policies ADD COLUMN IF NOT EXISTS exclusion_created_at TIMESTAMPTZ NULL`,
	`ALTER TABLE fugue_edge_route_policies ADD COLUMN IF NOT EXISTS exclusion_generation BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_route_policies ADD COLUMN IF NOT EXISTS exclusion_fence TEXT NOT NULL DEFAULT ''`,
	`UPDATE fugue_edge_route_policies
	 SET exclusion_scope = CASE
	   WHEN jsonb_array_length(CASE WHEN jsonb_typeof(excluded_edge_ids) = 'array' THEN excluded_edge_ids ELSE '[]'::jsonb END) > 0 AND jsonb_array_length(CASE WHEN jsonb_typeof(excluded_edge_group_ids) = 'array' THEN excluded_edge_group_ids ELSE '[]'::jsonb END) > 0 THEN 'mixed'
	   WHEN jsonb_array_length(CASE WHEN jsonb_typeof(excluded_edge_ids) = 'array' THEN excluded_edge_ids ELSE '[]'::jsonb END) > 0 THEN 'edge'
	   WHEN jsonb_array_length(CASE WHEN jsonb_typeof(excluded_edge_group_ids) = 'array' THEN excluded_edge_group_ids ELSE '[]'::jsonb END) > 0 THEN 'edge_group'
	   ELSE '' END,
	   exclusion_created_at = COALESCE(exclusion_created_at, updated_at, created_at),
	   exclusion_generation = CASE WHEN exclusion_generation = 0 THEN 1 ELSE exclusion_generation END,
	   exclusion_fence = CASE WHEN exclusion_fence = '' THEN 'legacy-md5:' || md5(id || ':' || hostname || ':' || created_at::text) ELSE exclusion_fence END
	 WHERE jsonb_array_length(CASE WHEN jsonb_typeof(excluded_edge_ids) = 'array' THEN excluded_edge_ids ELSE '[]'::jsonb END) > 0 OR jsonb_array_length(CASE WHEN jsonb_typeof(excluded_edge_group_ids) = 'array' THEN excluded_edge_group_ids ELSE '[]'::jsonb END) > 0`,
	`CREATE OR REPLACE FUNCTION fugue_edge_route_policy_exclusion_cas_guard() RETURNS trigger AS $$
	 BEGIN
	   IF TG_OP = 'INSERT' THEN
	     IF (jsonb_array_length(CASE WHEN jsonb_typeof(NEW.excluded_edge_ids) = 'array' THEN NEW.excluded_edge_ids ELSE '[]'::jsonb END) > 0 OR jsonb_array_length(CASE WHEN jsonb_typeof(NEW.excluded_edge_group_ids) = 'array' THEN NEW.excluded_edge_group_ids ELSE '[]'::jsonb END) > 0)
	        AND (NEW.exclusion_generation <= 0 OR NEW.exclusion_fence = '' OR NEW.exclusion_owner_digest !~ '^sha256:[0-9a-f]{64}$'
	             OR NEW.exclusion_reason = '' OR NEW.exclusion_created_at IS NULL
	             OR NEW.exclusion_scope <> CASE
	                  WHEN jsonb_array_length(CASE WHEN jsonb_typeof(NEW.excluded_edge_ids) = 'array' THEN NEW.excluded_edge_ids ELSE '[]'::jsonb END) > 0
	                   AND jsonb_array_length(CASE WHEN jsonb_typeof(NEW.excluded_edge_group_ids) = 'array' THEN NEW.excluded_edge_group_ids ELSE '[]'::jsonb END) > 0 THEN 'mixed'
	                  WHEN jsonb_array_length(CASE WHEN jsonb_typeof(NEW.excluded_edge_ids) = 'array' THEN NEW.excluded_edge_ids ELSE '[]'::jsonb END) > 0 THEN 'edge'
	                  ELSE 'edge_group' END) THEN
	       RAISE EXCEPTION 'edge exclusion insert requires authenticated fenced CAS' USING ERRCODE = '40001';
	     END IF;
	     RETURN NEW;
	   END IF;
	   IF NEW.excluded_edge_ids IS DISTINCT FROM OLD.excluded_edge_ids
	      OR NEW.excluded_edge_group_ids IS DISTINCT FROM OLD.excluded_edge_group_ids
	      OR NEW.exclusion_reason IS DISTINCT FROM OLD.exclusion_reason
	      OR NEW.exclusion_expires_at IS DISTINCT FROM OLD.exclusion_expires_at
	      OR NEW.exclusion_scope IS DISTINCT FROM OLD.exclusion_scope
	      OR NEW.exclusion_owner_digest IS DISTINCT FROM OLD.exclusion_owner_digest
	      OR NEW.exclusion_created_at IS DISTINCT FROM OLD.exclusion_created_at THEN
	     IF NEW.exclusion_generation <> OLD.exclusion_generation + 1
	        OR NEW.exclusion_fence = '' OR NEW.exclusion_fence = OLD.exclusion_fence
	        OR ((jsonb_array_length(CASE WHEN jsonb_typeof(NEW.excluded_edge_ids) = 'array' THEN NEW.excluded_edge_ids ELSE '[]'::jsonb END) > 0 OR jsonb_array_length(CASE WHEN jsonb_typeof(NEW.excluded_edge_group_ids) = 'array' THEN NEW.excluded_edge_group_ids ELSE '[]'::jsonb END) > 0)
	            AND (NEW.exclusion_owner_digest !~ '^sha256:[0-9a-f]{64}$' OR NEW.exclusion_reason = '' OR NEW.exclusion_created_at IS NULL
	                 OR NEW.exclusion_scope <> CASE
	                      WHEN jsonb_array_length(CASE WHEN jsonb_typeof(NEW.excluded_edge_ids) = 'array' THEN NEW.excluded_edge_ids ELSE '[]'::jsonb END) > 0
	                       AND jsonb_array_length(CASE WHEN jsonb_typeof(NEW.excluded_edge_group_ids) = 'array' THEN NEW.excluded_edge_group_ids ELSE '[]'::jsonb END) > 0 THEN 'mixed'
	                      WHEN jsonb_array_length(CASE WHEN jsonb_typeof(NEW.excluded_edge_ids) = 'array' THEN NEW.excluded_edge_ids ELSE '[]'::jsonb END) > 0 THEN 'edge'
	                      ELSE 'edge_group' END)) THEN
	       RAISE EXCEPTION 'edge exclusion mutation requires authenticated fenced CAS' USING ERRCODE = '40001';
	     END IF;
	   ELSIF NEW.exclusion_generation IS DISTINCT FROM OLD.exclusion_generation
	      OR NEW.exclusion_fence IS DISTINCT FROM OLD.exclusion_fence THEN
	     RAISE EXCEPTION 'edge exclusion generation/fence mutation requires material CAS' USING ERRCODE = '40001';
	   END IF;
	   RETURN NEW;
	 END;
	 $$ LANGUAGE plpgsql`,
	`DROP TRIGGER IF EXISTS fugue_edge_route_policy_exclusion_cas_guard ON fugue_edge_route_policies`,
	`CREATE TRIGGER fugue_edge_route_policy_exclusion_cas_guard BEFORE INSERT OR UPDATE ON fugue_edge_route_policies FOR EACH ROW EXECUTE FUNCTION fugue_edge_route_policy_exclusion_cas_guard()`,
	`ALTER TABLE fugue_edge_route_policies ADD COLUMN IF NOT EXISTS min_healthy_edge_nodes INTEGER NOT NULL DEFAULT 0`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_edge_route_policies_hostname_ci ON fugue_edge_route_policies (lower(hostname))`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_route_policies_app_id ON fugue_edge_route_policies (app_id, updated_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_route_policies_edge_group ON fugue_edge_route_policies (edge_group_id) WHERE enabled`,
	`CREATE TABLE IF NOT EXISTS fugue_edge_groups (
		id TEXT PRIMARY KEY,
		region TEXT NOT NULL DEFAULT '',
		country TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS fugue_edge_nodes (
		id TEXT PRIMARY KEY,
		edge_group_id TEXT NOT NULL REFERENCES fugue_edge_groups(id) ON DELETE CASCADE,
		workload_mode TEXT NOT NULL DEFAULT '',
		canary_state TEXT NOT NULL DEFAULT '',
		canary_weight INTEGER NOT NULL DEFAULT 0,
		public_probe_status TEXT NOT NULL DEFAULT '',
		public_probe_last_error TEXT NOT NULL DEFAULT '',
		public_probe_last_at TIMESTAMPTZ NULL,
		region TEXT NOT NULL DEFAULT '',
		country TEXT NOT NULL DEFAULT '',
		public_hostname TEXT NOT NULL DEFAULT '',
		public_ipv4 TEXT NOT NULL DEFAULT '',
		public_ipv6 TEXT NOT NULL DEFAULT '',
		mesh_ip TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT 'unknown',
		healthy BOOLEAN NOT NULL DEFAULT false,
		draining BOOLEAN NOT NULL DEFAULT false,
		route_bundle_version TEXT NOT NULL DEFAULT '',
		dns_bundle_version TEXT NOT NULL DEFAULT '',
		serving_generation TEXT NOT NULL DEFAULT '',
		lkg_generation TEXT NOT NULL DEFAULT '',
		caddy_route_count INTEGER NOT NULL DEFAULT 0,
		caddy_applied_version TEXT NOT NULL DEFAULT '',
		caddy_last_error TEXT NOT NULL DEFAULT '',
		cache_status TEXT NOT NULL DEFAULT '',
		tls_status TEXT NOT NULL DEFAULT '',
		tls_last_message TEXT NOT NULL DEFAULT '',
		tls_ready_at TIMESTAMPTZ NULL,
		last_error TEXT NOT NULL DEFAULT '',
		token_prefix TEXT NOT NULL DEFAULT '',
		token_hash TEXT NOT NULL DEFAULT '',
		last_seen_at TIMESTAMPTZ NULL,
		last_heartbeat_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_edge_nodes ADD COLUMN IF NOT EXISTS serving_generation TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_nodes ADD COLUMN IF NOT EXISTS lkg_generation TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_nodes ADD COLUMN IF NOT EXISTS tls_status TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_nodes ADD COLUMN IF NOT EXISTS tls_last_message TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_nodes ADD COLUMN IF NOT EXISTS tls_ready_at TIMESTAMPTZ NULL`,
	`ALTER TABLE fugue_edge_nodes ADD COLUMN IF NOT EXISTS workload_mode TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_nodes ADD COLUMN IF NOT EXISTS canary_state TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_nodes ADD COLUMN IF NOT EXISTS canary_weight INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_nodes ADD COLUMN IF NOT EXISTS public_probe_status TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_nodes ADD COLUMN IF NOT EXISTS public_probe_last_error TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_nodes ADD COLUMN IF NOT EXISTS public_probe_last_at TIMESTAMPTZ NULL`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_nodes_edge_group ON fugue_edge_nodes (edge_group_id, updated_at DESC)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_edge_nodes_token_hash ON fugue_edge_nodes (token_hash) WHERE token_hash <> ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_nodes_last_seen ON fugue_edge_nodes (last_seen_at DESC)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_edge_nodes_id_group ON fugue_edge_nodes (id, edge_group_id)`,
	`CREATE OR REPLACE FUNCTION fugue_reject_legacy_edge_heartbeat_write()
	RETURNS trigger
	LANGUAGE plpgsql
	AS $$
	BEGIN
		IF EXISTS (
			SELECT 1 FROM fugue_meta
			WHERE key = 'edge_instance_flat_write_fence' AND value = 'active-epoch-enforced'
		) AND (
			NEW.last_heartbeat_at IS DISTINCT FROM OLD.last_heartbeat_at OR
			NEW.healthy IS DISTINCT FROM OLD.healthy OR
			NEW.status IS DISTINCT FROM OLD.status OR
			NEW.route_bundle_version IS DISTINCT FROM OLD.route_bundle_version OR
			NEW.dns_bundle_version IS DISTINCT FROM OLD.dns_bundle_version OR
			NEW.serving_generation IS DISTINCT FROM OLD.serving_generation OR
			NEW.lkg_generation IS DISTINCT FROM OLD.lkg_generation OR
			NEW.caddy_route_count IS DISTINCT FROM OLD.caddy_route_count OR
			NEW.caddy_applied_version IS DISTINCT FROM OLD.caddy_applied_version OR
			NEW.caddy_last_error IS DISTINCT FROM OLD.caddy_last_error OR
			NEW.cache_status IS DISTINCT FROM OLD.cache_status OR
			NEW.tls_status IS DISTINCT FROM OLD.tls_status OR
			NEW.tls_last_message IS DISTINCT FROM OLD.tls_last_message OR
			NEW.last_error IS DISTINCT FROM OLD.last_error
		) THEN
			RAISE EXCEPTION 'legacy flat edge heartbeat writes are fenced by edge-instance-fencing/v1'
				USING ERRCODE = '55000';
		END IF;
		RETURN NEW;
	END;
	$$`,
	`DROP TRIGGER IF EXISTS trg_fugue_reject_legacy_edge_heartbeat_write ON fugue_edge_nodes`,
	`CREATE TRIGGER trg_fugue_reject_legacy_edge_heartbeat_write
	BEFORE UPDATE ON fugue_edge_nodes
	FOR EACH ROW EXECUTE FUNCTION fugue_reject_legacy_edge_heartbeat_write()`,
	`CREATE TABLE IF NOT EXISTS fugue_edge_active_epochs (
		edge_group_id TEXT PRIMARY KEY REFERENCES fugue_edge_groups(id) ON DELETE CASCADE,
		slot TEXT NOT NULL CHECK (slot IN ('a', 'b', 'direct')),
		release_epoch TEXT NOT NULL CHECK (btrim(release_epoch) <> ''),
		fence_sequence BIGINT NOT NULL CHECK (fence_sequence > 0),
		min_healthy_instances INTEGER NOT NULL CHECK (min_healthy_instances BETWEEN 1 AND 64),
		activated_at TIMESTAMPTZ NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS fugue_edge_node_instances (
		edge_id TEXT NOT NULL,
		edge_group_id TEXT NOT NULL REFERENCES fugue_edge_groups(id) ON DELETE CASCADE,
		slot TEXT NOT NULL CHECK (slot IN ('a', 'b', 'direct', 'legacy')),
		instance_uid TEXT NOT NULL CHECK (btrim(instance_uid) <> ''),
		release_epoch TEXT NOT NULL CHECK (btrim(release_epoch) <> ''),
		node_json JSONB NOT NULL CHECK (jsonb_typeof(node_json) = 'object'),
		failure_class TEXT NOT NULL DEFAULT '',
		effective_healthy BOOLEAN NOT NULL DEFAULT false,
		consecutive_healthy INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_healthy >= 0),
		consecutive_unhealthy INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_unhealthy >= 0),
		health_state_since TIMESTAMPTZ NULL,
		last_heartbeat_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (edge_id, edge_group_id, slot, instance_uid, release_epoch),
		FOREIGN KEY (edge_id, edge_group_id) REFERENCES fugue_edge_nodes(id, edge_group_id) ON DELETE CASCADE
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_instances_active ON fugue_edge_node_instances (edge_group_id, slot, release_epoch, updated_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_instances_edge_id ON fugue_edge_node_instances (edge_id, updated_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_edge_activation (
		singleton BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
		phase TEXT NOT NULL,
		generation BIGINT NOT NULL CHECK (generation > 0),
		state_json JSONB NOT NULL CHECK (jsonb_typeof(state_json) = 'object'),
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS fugue_edge_network_samples (
		edge_id TEXT NOT NULL,
		id TEXT NOT NULL,
		hostname TEXT NOT NULL,
		observed_at TIMESTAMPTZ NOT NULL,
		sample_json JSONB NOT NULL CHECK (jsonb_typeof(sample_json) = 'object'),
		PRIMARY KEY (edge_id, id)
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_network_samples_hostname_time ON fugue_edge_network_samples (hostname, observed_at)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_network_samples_time ON fugue_edge_network_samples (observed_at)`,
	`CREATE TABLE IF NOT EXISTS fugue_edge_performance_samples (
		id TEXT PRIMARY KEY,
		edge_id TEXT NOT NULL DEFAULT '',
		edge_group_id TEXT NOT NULL DEFAULT '',
		hostname TEXT NOT NULL DEFAULT '',
		path_prefix TEXT NOT NULL DEFAULT '/',
		method TEXT NOT NULL DEFAULT '',
		traffic_class TEXT NOT NULL DEFAULT '',
		client_country TEXT NOT NULL DEFAULT '',
		client_region TEXT NOT NULL DEFAULT '',
		client_asn TEXT NOT NULL DEFAULT '',
		runtime_region TEXT NOT NULL DEFAULT '',
		route_generation TEXT NOT NULL DEFAULT '',
		cache_status TEXT NOT NULL DEFAULT '',
		dns_policy TEXT NOT NULL DEFAULT '',
		tls_handshake_ms BIGINT NOT NULL DEFAULT 0,
		ttfb_ms BIGINT NOT NULL DEFAULT 0,
		upstream_ms BIGINT NOT NULL DEFAULT 0,
		total_ms BIGINT NOT NULL DEFAULT 0,
		status_code INTEGER NOT NULL DEFAULT 0,
		sample_count INTEGER NOT NULL DEFAULT 1,
		cache_hit_count INTEGER NOT NULL DEFAULT 0,
		cache_observation_count INTEGER NOT NULL DEFAULT 0,
		error_count INTEGER NOT NULL DEFAULT 0,
		upload_request_count INTEGER NOT NULL DEFAULT 0,
		body_buffer_count INTEGER NOT NULL DEFAULT 0,
		body_read_block_ms BIGINT NOT NULL DEFAULT 0,
		file_write_ms BIGINT NOT NULL DEFAULT 0,
		upload_effective_bps BIGINT NOT NULL DEFAULT 0,
		min_window_bps BIGINT NOT NULL DEFAULT 0,
		max_read_gap_ms BIGINT NOT NULL DEFAULT 0,
		request_body_bytes BIGINT NOT NULL DEFAULT 0,
		request_body_read_bytes BIGINT NOT NULL DEFAULT 0,
		body_incomplete_count INTEGER NOT NULL DEFAULT 0,
		body_read_error_count INTEGER NOT NULL DEFAULT 0,
		response_write_ms BIGINT NOT NULL DEFAULT 0,
		response_bytes BIGINT NOT NULL DEFAULT 0,
		response_egress_bps BIGINT NOT NULL DEFAULT 0,
		origin_dns_ms BIGINT NOT NULL DEFAULT 0,
		origin_connect_ms BIGINT NOT NULL DEFAULT 0,
		origin_endpoint_connect_ms BIGINT NOT NULL DEFAULT 0,
		origin_request_write_ms BIGINT NOT NULL DEFAULT 0,
		origin_response_wait_ms BIGINT NOT NULL DEFAULT 0,
		origin_ttfb_ms BIGINT NOT NULL DEFAULT 0,
		origin_total_ms BIGINT NOT NULL DEFAULT 0,
		origin_failure_class TEXT NOT NULL DEFAULT '',
		streaming_request_count INTEGER NOT NULL DEFAULT 0,
		websocket_request_count INTEGER NOT NULL DEFAULT 0,
		sse_request_count INTEGER NOT NULL DEFAULT 0,
		client_cancel_count INTEGER NOT NULL DEFAULT 0,
		active_requests INTEGER NOT NULL DEFAULT 0,
		active_body_buffers INTEGER NOT NULL DEFAULT 0,
		goroutine_count INTEGER NOT NULL DEFAULT 0,
		memory_alloc_bytes BIGINT NOT NULL DEFAULT 0,
		client_tcp_rtt_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		client_tcp_min_rtt_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		client_tcp_rttvar_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		client_tcp_total_retrans BIGINT NOT NULL DEFAULT 0,
		client_tcp_retrans_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
		client_tcp_bytes_retrans BIGINT NOT NULL DEFAULT 0,
		client_tcp_bytes_retrans_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
		client_tcp_total_rto BIGINT NOT NULL DEFAULT 0,
		client_tcp_rto_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
		client_tcp_delivery_rate_bps BIGINT NOT NULL DEFAULT 0,
		sampled_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS path_prefix TEXT NOT NULL DEFAULT '/'`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS method TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS traffic_class TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS client_country TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS upload_request_count INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS body_buffer_count INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS body_read_block_ms BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS file_write_ms BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS upload_effective_bps BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS min_window_bps BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS max_read_gap_ms BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS request_body_bytes BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS request_body_read_bytes BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS body_incomplete_count INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS body_read_error_count INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS response_write_ms BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS response_bytes BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS response_egress_bps BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS origin_dns_ms BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS origin_connect_ms BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS origin_endpoint_connect_ms BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS origin_request_write_ms BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS origin_response_wait_ms BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS origin_ttfb_ms BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS origin_total_ms BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS origin_failure_class TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS streaming_request_count INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS websocket_request_count INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS sse_request_count INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS client_cancel_count INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS active_requests INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS active_body_buffers INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS goroutine_count INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS memory_alloc_bytes BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS client_tcp_rtt_ms DOUBLE PRECISION NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS client_tcp_min_rtt_ms DOUBLE PRECISION NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS client_tcp_rttvar_ms DOUBLE PRECISION NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS client_tcp_total_retrans BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS client_tcp_retrans_rate DOUBLE PRECISION NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS client_tcp_bytes_retrans BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS client_tcp_bytes_retrans_rate DOUBLE PRECISION NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS client_tcp_total_rto BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS client_tcp_rto_rate DOUBLE PRECISION NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_edge_performance_samples ADD COLUMN IF NOT EXISTS client_tcp_delivery_rate_bps BIGINT NOT NULL DEFAULT 0`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_performance_hostname_sampled ON fugue_edge_performance_samples (hostname, sampled_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_performance_route_sampled ON fugue_edge_performance_samples (hostname, path_prefix, sampled_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_performance_class_sampled ON fugue_edge_performance_samples (hostname, traffic_class, sampled_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_performance_edge_group_sampled ON fugue_edge_performance_samples (edge_group_id, sampled_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_performance_client_scope ON fugue_edge_performance_samples (client_country, client_region, client_asn, sampled_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_edge_quality_rollups (
		window_name TEXT NOT NULL DEFAULT '',
		window_started_at TIMESTAMPTZ NOT NULL,
		window_ended_at TIMESTAMPTZ NOT NULL,
		hostname TEXT NOT NULL DEFAULT '',
		traffic_class TEXT NOT NULL DEFAULT '',
		method TEXT NOT NULL DEFAULT '',
		path_prefix_bucket TEXT NOT NULL DEFAULT '',
		client_scope_kind TEXT NOT NULL DEFAULT 'global',
		client_scope_value TEXT NOT NULL DEFAULT 'global',
		edge_group_id TEXT NOT NULL DEFAULT '',
		edge_id TEXT NOT NULL DEFAULT '',
		sample_count INTEGER NOT NULL DEFAULT 0,
		request_count INTEGER NOT NULL DEFAULT 0,
		error_count INTEGER NOT NULL DEFAULT 0,
		error_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
		cache_hit_count INTEGER NOT NULL DEFAULT 0,
		cache_observation_count INTEGER NOT NULL DEFAULT 0,
		cache_hit_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
		p50_ttfb_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		p95_ttfb_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		p99_ttfb_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_upstream_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_total_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_origin_dns_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_origin_connect_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_origin_request_write_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_origin_response_wait_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_origin_ttfb_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_origin_total_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_upload_effective_bps DOUBLE PRECISION NOT NULL DEFAULT 0,
		p10_upload_effective_bps DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_min_window_bps DOUBLE PRECISION NOT NULL DEFAULT 0,
		p10_min_window_bps DOUBLE PRECISION NOT NULL DEFAULT 0,
		p95_max_read_gap_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_body_read_block_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		body_incomplete_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
		body_read_error_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_response_egress_bps DOUBLE PRECISION NOT NULL DEFAULT 0,
		p10_response_egress_bps DOUBLE PRECISION NOT NULL DEFAULT 0,
		p95_response_write_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		client_cancel_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_client_tcp_rtt_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_client_tcp_min_rtt_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_client_tcp_rttvar_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
		client_tcp_retrans_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
		client_tcp_bytes_retrans_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
		client_tcp_rto_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_client_tcp_delivery_rate_bps DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_active_requests DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_active_body_buffers DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_goroutine_count DOUBLE PRECISION NOT NULL DEFAULT 0,
		avg_memory_alloc_bytes DOUBLE PRECISION NOT NULL DEFAULT 0,
		confidence DOUBLE PRECISION NOT NULL DEFAULT 0,
		score DOUBLE PRECISION NOT NULL DEFAULT 0,
		score_breakdown_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (window_name, window_started_at, hostname, traffic_class, method, path_prefix_bucket, client_scope_kind, client_scope_value, edge_group_id, edge_id)
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_quality_rollups_lookup ON fugue_edge_quality_rollups (hostname, traffic_class, client_scope_kind, client_scope_value, window_ended_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_quality_rollups_edge ON fugue_edge_quality_rollups (edge_group_id, edge_id, window_ended_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_edge_quality_rollup_watermarks (
		window_name TEXT PRIMARY KEY,
		window_ended_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`INSERT INTO fugue_edge_quality_rollup_watermarks (window_name, window_ended_at, updated_at)
	 SELECT window_name, MAX(window_ended_at), NOW()
	 FROM fugue_edge_quality_rollups
	 WHERE NOT EXISTS (SELECT 1 FROM fugue_edge_quality_rollup_watermarks)
	 GROUP BY window_name
	 ON CONFLICT (window_name) DO NOTHING`,
	`CREATE TABLE IF NOT EXISTS fugue_node_deep_health_results (
		node_updater_id TEXT PRIMARY KEY,
		cluster_node_name TEXT NOT NULL DEFAULT '',
		runtime_id TEXT NOT NULL DEFAULT '',
		machine_id TEXT NOT NULL DEFAULT '',
		observed_only BOOLEAN NOT NULL DEFAULT TRUE,
		overall_status TEXT NOT NULL DEFAULT '',
		quarantine_state TEXT NOT NULL DEFAULT '',
		quarantine_reason TEXT NOT NULL DEFAULT '',
		quarantine_expires_at TIMESTAMPTZ,
		recovery_conditions_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		checks_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		reported_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_node_deep_health_cluster_node ON fugue_node_deep_health_results (cluster_node_name)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_node_deep_health_quarantine ON fugue_node_deep_health_results (quarantine_state, updated_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_edge_dns_routing_decisions (
		hostname TEXT NOT NULL,
		scope_key TEXT NOT NULL,
		country TEXT NOT NULL DEFAULT '',
		region TEXT NOT NULL DEFAULT '',
		asn TEXT NOT NULL DEFAULT '',
		selected_edge_group_id TEXT NOT NULL DEFAULT '',
		previous_edge_group_id TEXT NOT NULL DEFAULT '',
		reason TEXT NOT NULL DEFAULT '',
		score DOUBLE PRECISION NOT NULL DEFAULT 0,
		sample_count INTEGER NOT NULL DEFAULT 0,
		switched_at TIMESTAMPTZ NULL,
		cooldown_until TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (hostname, scope_key)
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_dns_routing_decisions_updated ON fugue_edge_dns_routing_decisions (updated_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_edge_dns_routing_decisions_scope ON fugue_edge_dns_routing_decisions (scope_key, updated_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_traffic_override_signing_keys (
		singleton BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
		schema TEXT NOT NULL,
		generation BIGINT NOT NULL,
		current_key_id TEXT NOT NULL,
		current_private_key TEXT NOT NULL,
		current_public_key TEXT NOT NULL,
		previous_key_id TEXT NOT NULL DEFAULT '',
		previous_private_key TEXT NOT NULL DEFAULT '',
		previous_public_key TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		rotated_at TIMESTAMPTZ NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS fugue_traffic_overrides (
		hostname TEXT PRIMARY KEY,
		generation BIGINT NOT NULL,
		state TEXT NOT NULL,
		artifact_json JSONB NOT NULL,
		expires_at TIMESTAMPTZ NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_traffic_overrides_state_expiry ON fugue_traffic_overrides (state, expires_at, updated_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_dns_nodes (
		id TEXT PRIMARY KEY,
		physical_node_id TEXT NOT NULL DEFAULT '',
		edge_group_id TEXT NOT NULL DEFAULT '',
		public_hostname TEXT NOT NULL DEFAULT '',
		public_ipv4 TEXT NOT NULL DEFAULT '',
		public_ipv6 TEXT NOT NULL DEFAULT '',
		mesh_ip TEXT NOT NULL DEFAULT '',
		zone TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT 'unknown',
		healthy BOOLEAN NOT NULL DEFAULT false,
		dns_bundle_version TEXT NOT NULL DEFAULT '',
		serving_generation TEXT NOT NULL DEFAULT '',
		lkg_generation TEXT NOT NULL DEFAULT '',
		record_count INTEGER NOT NULL DEFAULT 0,
		cache_status TEXT NOT NULL DEFAULT '',
		cache_write_errors BIGINT NOT NULL DEFAULT 0,
		cache_load_errors BIGINT NOT NULL DEFAULT 0,
		bundle_sync_errors BIGINT NOT NULL DEFAULT 0,
		query_count BIGINT NOT NULL DEFAULT 0,
		query_error_count BIGINT NOT NULL DEFAULT 0,
		query_rcode_counts_json JSONB NULL,
		query_qtype_counts_json JSONB NULL,
		listen_addr TEXT NOT NULL DEFAULT '',
		udp_addr TEXT NOT NULL DEFAULT '',
		tcp_addr TEXT NOT NULL DEFAULT '',
		udp_listen BOOLEAN NOT NULL DEFAULT false,
		tcp_listen BOOLEAN NOT NULL DEFAULT false,
		last_error TEXT NOT NULL DEFAULT '',
		last_seen_at TIMESTAMPTZ NULL,
		last_heartbeat_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_dns_nodes ADD COLUMN IF NOT EXISTS physical_node_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_dns_nodes ADD COLUMN IF NOT EXISTS serving_generation TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_dns_nodes ADD COLUMN IF NOT EXISTS lkg_generation TEXT NOT NULL DEFAULT ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_dns_nodes_edge_group ON fugue_dns_nodes (edge_group_id, updated_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_dns_nodes_last_seen ON fugue_dns_nodes (last_seen_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_dns_acme_challenges (
		id TEXT PRIMARY KEY,
		zone TEXT NOT NULL,
		name TEXT NOT NULL,
		value TEXT NOT NULL,
		ttl INTEGER NOT NULL DEFAULT 60,
		owner TEXT NOT NULL DEFAULT '',
		created_by TEXT NOT NULL DEFAULT '',
		expires_at TIMESTAMPTZ NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_dns_acme_challenges ADD COLUMN IF NOT EXISTS owner TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_dns_acme_challenges ADD COLUMN IF NOT EXISTS created_by TEXT NOT NULL DEFAULT ''`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_dns_acme_challenges_name_value_ci ON fugue_dns_acme_challenges (zone, lower(name), value)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_dns_acme_challenges_zone_expires ON fugue_dns_acme_challenges (zone, expires_at ASC)`,
	`CREATE TABLE IF NOT EXISTS fugue_backing_services (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NOT NULL REFERENCES fugue_projects(id) ON DELETE CASCADE,
		owner_app_id TEXT NULL REFERENCES fugue_apps(id) ON DELETE SET NULL,
		name TEXT NOT NULL,
		description TEXT NOT NULL DEFAULT '',
		type TEXT NOT NULL,
		provisioner TEXT NOT NULL,
		status TEXT NOT NULL,
		spec_json JSONB NOT NULL,
		current_runtime_started_at TIMESTAMPTZ NULL,
		current_runtime_ready_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_backing_services ADD COLUMN IF NOT EXISTS current_runtime_started_at TIMESTAMPTZ NULL`,
	`ALTER TABLE fugue_backing_services ADD COLUMN IF NOT EXISTS current_runtime_ready_at TIMESTAMPTZ NULL`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_backing_services_tenant_project_name_ci ON fugue_backing_services (tenant_id, project_id, lower(name))`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backing_services_owner_app_id ON fugue_backing_services (owner_app_id) WHERE owner_app_id IS NOT NULL`,
	`CREATE TABLE IF NOT EXISTS fugue_service_bindings (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		service_id TEXT NOT NULL REFERENCES fugue_backing_services(id) ON DELETE CASCADE,
		alias TEXT NOT NULL DEFAULT '',
		env_json JSONB NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_service_bindings_app_service ON fugue_service_bindings (app_id, service_id)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_service_bindings_service_id ON fugue_service_bindings (service_id)`,
	`CREATE TABLE IF NOT EXISTS fugue_tenant_billing (
		tenant_id TEXT PRIMARY KEY REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		managed_cap_json JSONB NOT NULL,
		managed_image_storage_gibibytes BIGINT NOT NULL DEFAULT 0,
		balance_microcents BIGINT NOT NULL DEFAULT 0,
		price_book_json JSONB NOT NULL,
		last_accrued_at TIMESTAMPTZ NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_tenant_billing ADD COLUMN IF NOT EXISTS managed_image_storage_gibibytes BIGINT NOT NULL DEFAULT 0`,
	`CREATE TABLE IF NOT EXISTS fugue_billing_workload_pauses (
		workload_id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		kind TEXT NOT NULL CHECK (kind IN ('app', 'postgres')),
		name TEXT NOT NULL,
		paused_at TIMESTAMPTZ NOT NULL,
		stopped_at TIMESTAMPTZ,
		nodes TEXT[] NOT NULL DEFAULT '{}'
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_billing_workload_pauses_tenant ON fugue_billing_workload_pauses (tenant_id, kind, workload_id)`,
	`CREATE TABLE IF NOT EXISTS fugue_billing_events (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		type TEXT NOT NULL,
		amount_microcents BIGINT NOT NULL DEFAULT 0,
		balance_after_microcents BIGINT NOT NULL DEFAULT 0,
		metadata_json JSONB NULL,
		created_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_billing_events_tenant_created_at ON fugue_billing_events (tenant_id, created_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_idempotency_keys (
		scope TEXT NOT NULL,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		key TEXT NOT NULL,
		request_hash TEXT NOT NULL,
		status TEXT NOT NULL,
		app_id TEXT NOT NULL DEFAULT '',
		operation_id TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (scope, tenant_id, key)
	)`,
	`CREATE TABLE IF NOT EXISTS fugue_source_uploads (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		filename TEXT NOT NULL DEFAULT '',
		content_type TEXT NOT NULL DEFAULT '',
		sha256 TEXT NOT NULL,
		size_bytes BIGINT NOT NULL,
		download_token TEXT NOT NULL,
		archive_bytes BYTEA NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_source_uploads_tenant_created_at ON fugue_source_uploads (tenant_id, created_at DESC)`,
	schemamigrate.SourceUploadSessionsSQL,
	schemamigrate.ObjectStorageSQL,
	schemamigrate.StorageMaintenanceSQL,
	`CREATE TABLE IF NOT EXISTS fugue_data_backends (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		name TEXT NOT NULL,
		slug TEXT NOT NULL,
		provider TEXT NOT NULL,
		bucket TEXT NOT NULL DEFAULT '',
		region TEXT NOT NULL DEFAULT '',
		endpoint TEXT NOT NULL DEFAULT '',
		base_url TEXT NOT NULL DEFAULT '',
		prefix TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT 'active',
		capabilities_json JSONB NOT NULL,
		credentials_json JSONB NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_data_backends_tenant_slug ON fugue_data_backends ((COALESCE(tenant_id, '')), slug)`,
	`CREATE TABLE IF NOT EXISTS fugue_data_backend_secrets (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		backend_id TEXT NOT NULL REFERENCES fugue_data_backends(id) ON DELETE CASCADE,
		ciphertext TEXT NOT NULL,
		key_id TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		last_rotated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_data_backend_secrets_backend ON fugue_data_backend_secrets (backend_id)`,
	`INSERT INTO fugue_data_backends (id, tenant_id, name, slug, provider, status, capabilities_json, credentials_json, created_at, updated_at)
	 VALUES ('data_backend_fugue_default_r2', NULL, 'fugue-managed', 'fugue-managed', 'fugue-managed', 'active',
	 '{"multipart_upload":true,"multipart_download":true,"range_download":true,"presigned_upload":true,"presigned_download":true,"strong_resume":true,"fugue_managed_blob_api":true}'::jsonb,
	 '{}'::jsonb, NOW(), NOW())
	 ON CONFLICT (id) DO NOTHING`,
	`CREATE TABLE IF NOT EXISTS fugue_backup_backends (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		name TEXT NOT NULL,
		slug TEXT NOT NULL,
		provider TEXT NOT NULL,
		bucket TEXT NOT NULL DEFAULT '',
		region TEXT NOT NULL DEFAULT '',
		endpoint TEXT NOT NULL DEFAULT '',
		base_url TEXT NOT NULL DEFAULT '',
		prefix TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT 'active',
		capabilities_json JSONB NOT NULL,
		credentials_json JSONB NOT NULL,
		credential_secret_id TEXT NOT NULL DEFAULT '',
		fugue_managed BOOLEAN NOT NULL DEFAULT false,
		billable BOOLEAN NOT NULL DEFAULT false,
		last_tested_at TIMESTAMPTZ NULL,
		last_test_result TEXT NOT NULL DEFAULT '',
		error_message TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_backup_backends_tenant_slug ON fugue_backup_backends ((COALESCE(tenant_id, '')), slug)`,
	`CREATE TABLE IF NOT EXISTS fugue_backup_backend_secrets (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		backend_id TEXT NOT NULL REFERENCES fugue_backup_backends(id) ON DELETE CASCADE,
		ciphertext TEXT NOT NULL,
		key_id TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		last_rotated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_backup_backend_secrets_backend ON fugue_backup_backend_secrets (backend_id)`,
	`ALTER TABLE fugue_backup_backend_secrets ADD COLUMN IF NOT EXISTS worker_ciphertext TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_backup_backend_secrets ADD COLUMN IF NOT EXISTS worker_source_sha256 TEXT NOT NULL DEFAULT ''`,
	`CREATE TABLE IF NOT EXISTS fugue_backup_policies (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NULL REFERENCES fugue_projects(id) ON DELETE CASCADE,
		app_id TEXT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		name TEXT NOT NULL,
		slug TEXT NOT NULL,
		scope TEXT NOT NULL,
		target_type TEXT NOT NULL,
		target_tenant_id TEXT NULL,
		target_project_id TEXT NULL,
		target_app_id TEXT NULL,
		target_json JSONB NOT NULL,
		backend_id TEXT NULL REFERENCES fugue_backup_backends(id) ON DELETE SET NULL,
		enabled BOOLEAN NOT NULL DEFAULT true,
		status TEXT NOT NULL DEFAULT 'active',
		disabled_reason TEXT NOT NULL DEFAULT '',
		schedule TEXT NOT NULL DEFAULT '',
		retain_count INTEGER NOT NULL DEFAULT 0,
		retention_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		version TEXT NOT NULL DEFAULT '',
		last_run_id TEXT NOT NULL DEFAULT '',
		last_successful_run_id TEXT NOT NULL DEFAULT '',
		last_run_at TIMESTAMPTZ NULL,
		last_successful_at TIMESTAMPTZ NULL,
		next_run_at TIMESTAMPTZ NULL,
		created_by TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_backup_policies_scope_slug ON fugue_backup_policies ((COALESCE(tenant_id, '')), (COALESCE(project_id, '')), (COALESCE(app_id, '')), slug)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backup_policies_due ON fugue_backup_policies (enabled, status, next_run_at ASC) WHERE enabled = true AND status = 'active'`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backup_policies_target ON fugue_backup_policies (target_type, target_tenant_id, target_project_id, target_app_id)`,
	`CREATE TABLE IF NOT EXISTS fugue_backup_runs (
		id TEXT PRIMARY KEY,
		policy_id TEXT NULL REFERENCES fugue_backup_policies(id) ON DELETE SET NULL,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NULL REFERENCES fugue_projects(id) ON DELETE CASCADE,
		app_id TEXT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		target_type TEXT NOT NULL,
		target_tenant_id TEXT NULL,
		target_project_id TEXT NULL,
		target_app_id TEXT NULL,
		target_json JSONB NOT NULL,
		backend_id TEXT NULL REFERENCES fugue_backup_backends(id) ON DELETE SET NULL,
		trigger TEXT NOT NULL,
		version TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL,
		attempt INTEGER NOT NULL DEFAULT 1,
		retry_count INTEGER NOT NULL DEFAULT 0,
		requested_by_type TEXT NOT NULL DEFAULT '',
		requested_by_id TEXT NOT NULL DEFAULT '',
		lease_owner TEXT NOT NULL DEFAULT '',
		locked_until TIMESTAMPTZ NULL,
		heartbeat_at TIMESTAMPTZ NULL,
		bytes_written BIGINT NOT NULL DEFAULT 0,
		logical_bytes BIGINT NOT NULL DEFAULT 0,
		artifact_count INTEGER NOT NULL DEFAULT 0,
		error_code TEXT NOT NULL DEFAULT '',
		error_message TEXT NOT NULL DEFAULT '',
		next_retry_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		started_at TIMESTAMPTZ NULL,
		finished_at TIMESTAMPTZ NULL,
		orphan_cleanup_at TIMESTAMPTZ NULL,
		orphan_cleanup_attempted_at TIMESTAMPTZ NULL,
		orphan_cleanup_error TEXT NOT NULL DEFAULT ''
	)`,
	`ALTER TABLE fugue_backup_runs ADD COLUMN IF NOT EXISTS orphan_cleanup_at TIMESTAMPTZ NULL`,
	`ALTER TABLE fugue_backup_runs ADD COLUMN IF NOT EXISTS orphan_cleanup_attempted_at TIMESTAMPTZ NULL`,
	`ALTER TABLE fugue_backup_runs ADD COLUMN IF NOT EXISTS orphan_cleanup_error TEXT NOT NULL DEFAULT ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backup_runs_policy_created ON fugue_backup_runs (policy_id, created_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backup_runs_target_history ON fugue_backup_runs (target_type, target_tenant_id, target_project_id, target_app_id, created_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backup_runs_orphan_gc ON fugue_backup_runs (orphan_cleanup_attempted_at, finished_at, updated_at) WHERE orphan_cleanup_at IS NULL AND status IN ('failed', 'canceled')`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_backup_runs_active_target ON fugue_backup_runs (target_type, COALESCE(target_tenant_id, ''), COALESCE(target_project_id, ''), COALESCE(target_app_id, '')) WHERE status IN ('pending', 'running')`,
	`CREATE TABLE IF NOT EXISTS fugue_backup_artifacts (
		id TEXT PRIMARY KEY,
		run_id TEXT NULL REFERENCES fugue_backup_runs(id) ON DELETE SET NULL,
		policy_id TEXT NULL REFERENCES fugue_backup_policies(id) ON DELETE SET NULL,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NULL REFERENCES fugue_projects(id) ON DELETE CASCADE,
		app_id TEXT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		target_type TEXT NOT NULL,
		target_tenant_id TEXT NULL,
		target_project_id TEXT NULL,
		target_app_id TEXT NULL,
		target_json JSONB NOT NULL,
		backend_id TEXT NULL REFERENCES fugue_backup_backends(id) ON DELETE SET NULL,
		kind TEXT NOT NULL,
		version TEXT NOT NULL DEFAULT '',
		object_key TEXT NOT NULL DEFAULT '',
		manifest_object_key TEXT NOT NULL DEFAULT '',
		sha256 TEXT NOT NULL DEFAULT '',
		size_bytes BIGINT NOT NULL DEFAULT 0,
		logical_bytes BIGINT NOT NULL DEFAULT 0,
		status TEXT NOT NULL DEFAULT 'active',
		protected BOOLEAN NOT NULL DEFAULT false,
		billable BOOLEAN NOT NULL DEFAULT false,
		billing_class TEXT NOT NULL DEFAULT '',
		manifest_digest TEXT NOT NULL DEFAULT '',
		manifest_json JSONB NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		deleted_at TIMESTAMPTZ NULL,
		physical_deleted_at TIMESTAMPTZ NULL,
		physical_delete_attempted_at TIMESTAMPTZ NULL,
		physical_delete_error TEXT NOT NULL DEFAULT ''
	)`,
	`ALTER TABLE fugue_backup_artifacts ADD COLUMN IF NOT EXISTS physical_deleted_at TIMESTAMPTZ NULL`,
	`ALTER TABLE fugue_backup_artifacts ADD COLUMN IF NOT EXISTS physical_delete_attempted_at TIMESTAMPTZ NULL`,
	`ALTER TABLE fugue_backup_artifacts ADD COLUMN IF NOT EXISTS physical_delete_error TEXT NOT NULL DEFAULT ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backup_artifacts_policy_created ON fugue_backup_artifacts (policy_id, created_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backup_artifacts_run ON fugue_backup_artifacts (run_id)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backup_artifacts_physical_gc ON fugue_backup_artifacts (status, physical_delete_attempted_at, deleted_at) WHERE physical_deleted_at IS NULL AND status IN ('deleted', 'expired')`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backup_artifacts_target_history ON fugue_backup_artifacts (target_type, target_tenant_id, target_project_id, target_app_id, created_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backup_artifacts_billable ON fugue_backup_artifacts (tenant_id, billable, status) WHERE billable = true AND status = 'active'`,
	`CREATE TABLE IF NOT EXISTS fugue_backup_restore_plans (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NULL REFERENCES fugue_projects(id) ON DELETE CASCADE,
		app_id TEXT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		artifact_id TEXT NOT NULL REFERENCES fugue_backup_artifacts(id) ON DELETE CASCADE,
		target_type TEXT NOT NULL,
		target_json JSONB NOT NULL,
		mode TEXT NOT NULL,
		status TEXT NOT NULL,
		warnings_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		phases_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		created_by_type TEXT NOT NULL DEFAULT '',
		created_by_id TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backup_restore_plans_tenant_created ON fugue_backup_restore_plans (tenant_id, created_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backup_restore_plans_artifact ON fugue_backup_restore_plans (artifact_id, created_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_backup_restore_runs (
		id TEXT PRIMARY KEY,
		plan_id TEXT NOT NULL REFERENCES fugue_backup_restore_plans(id) ON DELETE CASCADE,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NULL REFERENCES fugue_projects(id) ON DELETE CASCADE,
		app_id TEXT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		artifact_id TEXT NOT NULL REFERENCES fugue_backup_artifacts(id) ON DELETE CASCADE,
		mode TEXT NOT NULL,
		status TEXT NOT NULL,
		phases_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		error_code TEXT NOT NULL DEFAULT '',
		error_message TEXT NOT NULL DEFAULT '',
		requested_by_type TEXT NOT NULL DEFAULT '',
		requested_by_id TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		started_at TIMESTAMPTZ NULL,
		finished_at TIMESTAMPTZ NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backup_restore_runs_tenant_created ON fugue_backup_restore_runs (tenant_id, created_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_backup_restore_runs_plan_created ON fugue_backup_restore_runs (plan_id, created_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_data_workspaces (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NOT NULL DEFAULT '',
		name TEXT NOT NULL,
		slug TEXT NOT NULL,
		default_region TEXT NOT NULL DEFAULT '',
		storage_backend_id TEXT NOT NULL DEFAULT 'data_backend_fugue_default_r2',
		quota_bytes BIGINT NOT NULL DEFAULT 0,
		used_bytes BIGINT NOT NULL DEFAULT 0,
		assets_json JSONB NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_data_workspaces_tenant_slug ON fugue_data_workspaces ((COALESCE(tenant_id, '')), slug)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_data_workspaces_tenant_project ON fugue_data_workspaces (tenant_id, project_id, updated_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_data_snapshots (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NOT NULL DEFAULT '',
		workspace_id TEXT NOT NULL REFERENCES fugue_data_workspaces(id) ON DELETE CASCADE,
		version TEXT NOT NULL,
		message TEXT NOT NULL DEFAULT '',
		manifest_digest TEXT NOT NULL,
		manifest_json JSONB NOT NULL,
		asset_count INTEGER NOT NULL DEFAULT 0,
		file_count INTEGER NOT NULL DEFAULT 0,
		total_bytes BIGINT NOT NULL DEFAULT 0,
		created_by TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		deleted_at TIMESTAMPTZ NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_data_snapshots_workspace_version ON fugue_data_snapshots (workspace_id, version) WHERE deleted_at IS NULL`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_data_snapshots_workspace_created ON fugue_data_snapshots (workspace_id, created_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_data_transfers (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		workspace_id TEXT NOT NULL REFERENCES fugue_data_workspaces(id) ON DELETE CASCADE,
		snapshot_id TEXT NOT NULL DEFAULT '',
		direction TEXT NOT NULL,
		status TEXT NOT NULL,
		source TEXT NOT NULL DEFAULT '',
		target TEXT NOT NULL DEFAULT '',
		bytes_total BIGINT NOT NULL DEFAULT 0,
		bytes_done BIGINT NOT NULL DEFAULT 0,
		files_total INTEGER NOT NULL DEFAULT 0,
		files_done INTEGER NOT NULL DEFAULT 0,
		error_code TEXT NOT NULL DEFAULT '',
		error_message TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		started_at TIMESTAMPTZ NULL,
		finished_at TIMESTAMPTZ NULL
	)`,
	`ALTER TABLE fugue_data_transfers ADD COLUMN IF NOT EXISTS prewarm_cache_json JSONB NULL`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_data_prewarm_active ON fugue_data_transfers(workspace_id,snapshot_id,target) WHERE direction='prewarm' AND prewarm_cache_json IS NOT NULL AND status IN ('planned','running')`,
	`ALTER TABLE fugue_data_transfers ADD COLUMN IF NOT EXISTS version TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_data_transfers ADD COLUMN IF NOT EXISTS message TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_data_transfers ADD COLUMN IF NOT EXISTS manifest_json JSONB NOT NULL DEFAULT '{}'::jsonb`,
	`ALTER TABLE fugue_data_transfers ADD COLUMN IF NOT EXISTS plan_blobs_json JSONB NOT NULL DEFAULT '[]'::jsonb`,
	`ALTER TABLE fugue_data_transfers ADD COLUMN IF NOT EXISTS part_size BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_data_transfers ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ NULL`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_data_transfers_tenant_updated ON fugue_data_transfers (tenant_id, updated_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_data_transfers_workspace_updated ON fugue_data_transfers (workspace_id, updated_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_data_grants (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		workspace_id TEXT NOT NULL REFERENCES fugue_data_workspaces(id) ON DELETE CASCADE,
		snapshot_id TEXT NOT NULL DEFAULT '',
		asset_name TEXT NOT NULL DEFAULT '',
		mode TEXT NOT NULL,
		status TEXT NOT NULL DEFAULT 'active',
		token_prefix TEXT NOT NULL DEFAULT '',
		token_hash TEXT NOT NULL UNIQUE,
		created_by TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		expires_at TIMESTAMPTZ NULL,
		revoked_at TIMESTAMPTZ NULL,
		last_used_at TIMESTAMPTZ NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_data_grants_workspace_created ON fugue_data_grants (workspace_id, created_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_data_workspace_access_grants (
		workspace_id TEXT NOT NULL REFERENCES fugue_data_workspaces(id) ON DELETE CASCADE,
		subject_type TEXT NOT NULL,
		subject_id TEXT NOT NULL,
		role TEXT NOT NULL,
		created_by TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, subject_type, subject_id)
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_data_workspace_access_subject ON fugue_data_workspace_access_grants (subject_type, subject_id, updated_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_app_database_import_jobs (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		source_upload_id TEXT NOT NULL REFERENCES fugue_source_uploads(id) ON DELETE CASCADE,
		source_upload_filename TEXT NOT NULL DEFAULT '',
		source_upload_sha256 TEXT NOT NULL DEFAULT '',
		label TEXT NOT NULL DEFAULT '',
		format TEXT NOT NULL DEFAULT 'auto',
		clean BOOLEAN NOT NULL DEFAULT false,
		status TEXT NOT NULL,
		result_message TEXT NOT NULL DEFAULT '',
		error_message TEXT NOT NULL DEFAULT '',
		retry_count INTEGER NOT NULL DEFAULT 0,
		retry_of_job_id TEXT NOT NULL DEFAULT '',
		logs_json JSONB NULL,
		requested_by_type TEXT NOT NULL DEFAULT '',
		requested_by_id TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		started_at TIMESTAMPTZ NULL,
		completed_at TIMESTAMPTZ NULL
	)`,
	appDatabaseImportAppCreatedIndexDDL,
	appDatabaseImportStatusCreatedIndexDDL,
	appDatabaseImportTenantAppCreatedIndexDDL,
	`CREATE TABLE IF NOT EXISTS fugue_app_database_access_grants (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		app_id TEXT NOT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		label TEXT NOT NULL DEFAULT '',
		mode TEXT NOT NULL DEFAULT 'read-write',
		status TEXT NOT NULL DEFAULT 'active',
		token_prefix TEXT NOT NULL DEFAULT '',
		token_hash TEXT NOT NULL UNIQUE,
		requested_by_type TEXT NOT NULL DEFAULT '',
		requested_by_id TEXT NOT NULL DEFAULT '',
		expires_at TIMESTAMPTZ NULL,
		revoked_at TIMESTAMPTZ NULL,
		last_used_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_database_access_grants_app_created ON fugue_app_database_access_grants (app_id, created_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_database_access_grants_tenant_app_created ON fugue_app_database_access_grants (tenant_id, app_id, created_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_operations (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		type TEXT NOT NULL,
		status TEXT NOT NULL,
		execution_mode TEXT NOT NULL,
		requested_by_type TEXT NOT NULL,
		requested_by_id TEXT NOT NULL,
		app_id TEXT NOT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		service_id TEXT NOT NULL DEFAULT '',
		source_runtime_id TEXT NOT NULL DEFAULT '',
		target_runtime_id TEXT NOT NULL DEFAULT '',
		desired_replicas INTEGER NULL,
		desired_spec_json JSONB NULL,
		desired_source_json JSONB NULL,
		result_message TEXT NOT NULL DEFAULT '',
		manifest_path TEXT NOT NULL DEFAULT '',
		assigned_runtime_id TEXT NOT NULL DEFAULT '',
		error_message TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		started_at TIMESTAMPTZ NULL,
		completed_at TIMESTAMPTZ NULL
		)`,
	`CREATE TABLE IF NOT EXISTS fugue_database_migrations (
		id TEXT PRIMARY KEY,
		kind TEXT NOT NULL,
		resource_id TEXT NOT NULL,
		namespace TEXT NOT NULL,
		cluster_name TEXT NOT NULL,
		source_storage_class_name TEXT NOT NULL DEFAULT '',
		target_storage_class_name TEXT NOT NULL,
		storage_size TEXT NOT NULL DEFAULT '',
		temporary_replica_count INTEGER NOT NULL DEFAULT 1,
		status TEXT NOT NULL,
		phase TEXT NOT NULL DEFAULT '',
		error_message TEXT NOT NULL DEFAULT '',
		result_message TEXT NOT NULL DEFAULT '',
		requested_by_type TEXT NOT NULL DEFAULT '',
		requested_by_id TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		started_at TIMESTAMPTZ NULL,
		completed_at TIMESTAMPTZ NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_database_migrations_status_created ON fugue_database_migrations(status, created_at)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_database_migrations_active_resource ON fugue_database_migrations(kind, resource_id) WHERE status IN ('pending','running')`,
	`ALTER TABLE fugue_database_migrations ADD COLUMN IF NOT EXISTS cluster_uid TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_database_migrations ADD COLUMN IF NOT EXISTS initial_instances INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_database_migrations ADD COLUMN IF NOT EXISTS initial_system_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_operations ADD COLUMN IF NOT EXISTS service_id TEXT NOT NULL DEFAULT ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_operations_status_created_at ON fugue_operations (status, created_at)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_operations_assigned_runtime_status_created_at ON fugue_operations (assigned_runtime_id, status, created_at)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_operations_app_created_at ON fugue_operations (app_id, created_at)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_operations_app_status ON fugue_operations (app_id, status)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_operations_tenant_created_at ON fugue_operations (tenant_id, created_at)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_operations_tenant_app_created_at ON fugue_operations (tenant_id, app_id, created_at)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_operations_tenant_app_status ON fugue_operations (tenant_id, app_id, status)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_operations_service_status ON fugue_operations (service_id, status) WHERE service_id <> ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_operations_import_failed_app_updated_created ON fugue_operations (app_id, updated_at DESC, created_at DESC) WHERE type = 'import' AND status = 'failed'`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_operations_oom_right_sizing_event ON fugue_operations (tenant_id, requested_by_id) WHERE requested_by_type = 'system' AND requested_by_id LIKE 'fugue-api/oom-right-sizing/%'`,
	// This narrow projection is maintained by the database, so image summaries do
	// not repeatedly deserialize full historical deployment configurations.
	// A source envelope may contain only config_base_spec; strip that field
	// from legacy object shapes too, while preserving actual source fields.
	`CREATE TABLE IF NOT EXISTS fugue_image_candidate_operations (
		operation_id TEXT PRIMARY KEY REFERENCES fugue_operations(id) ON DELETE CASCADE,
		tenant_id TEXT NOT NULL,
		type TEXT NOT NULL,
		status TEXT NOT NULL,
		app_id TEXT NOT NULL,
		image TEXT NULL,
		source JSONB NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		started_at TIMESTAMPTZ NULL,
		completed_at TIMESTAMPTZ NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_candidate_operations_app_created ON fugue_image_candidate_operations (app_id, created_at)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_image_candidate_operations_tenant_app_created ON fugue_image_candidate_operations (tenant_id, app_id, created_at)`,
	`CREATE OR REPLACE FUNCTION fugue_sync_image_candidate_operation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	IF TG_OP = 'DELETE' THEN
		DELETE FROM fugue_image_candidate_operations WHERE operation_id = OLD.id;
		RETURN OLD;
	END IF;
	IF NEW.desired_source_json IS NULL THEN
		DELETE FROM fugue_image_candidate_operations WHERE operation_id = NEW.id;
		RETURN NEW;
	END IF;
	INSERT INTO fugue_image_candidate_operations (
		operation_id, tenant_id, type, status, app_id, image, source,
		created_at, updated_at, started_at, completed_at
	) VALUES (
		NEW.id, NEW.tenant_id, NEW.type, NEW.status, NEW.app_id,
		NEW.desired_spec_json->>'image',
		CASE WHEN NEW.desired_source_json ? 'desired_source' OR NEW.desired_source_json ? 'desired_origin_source'
			THEN jsonb_build_object('desired_source', NEW.desired_source_json->'desired_source')
			WHEN jsonb_typeof(NEW.desired_source_json) = 'object' THEN NEW.desired_source_json - 'config_base_spec'
			ELSE NEW.desired_source_json END,
		NEW.created_at, NEW.updated_at, NEW.started_at, NEW.completed_at
	) ON CONFLICT (operation_id) DO UPDATE SET
		tenant_id = EXCLUDED.tenant_id,
		type = EXCLUDED.type,
		status = EXCLUDED.status,
		app_id = EXCLUDED.app_id,
		image = EXCLUDED.image,
		source = EXCLUDED.source,
		created_at = EXCLUDED.created_at,
		updated_at = EXCLUDED.updated_at,
		started_at = EXCLUDED.started_at,
		completed_at = EXCLUDED.completed_at;
	RETURN NEW;
END;
$$`,
	`DO $$ BEGIN
		IF NOT EXISTS (
			SELECT 1 FROM pg_trigger
			WHERE tgname = 'fugue_image_candidate_operations_sync'
				AND tgrelid = 'fugue_operations'::regclass
		) THEN
			CREATE TRIGGER fugue_image_candidate_operations_sync
			AFTER INSERT OR UPDATE OR DELETE ON fugue_operations
			FOR EACH ROW EXECUTE FUNCTION fugue_sync_image_candidate_operation();
		END IF;
	END $$`,
	`INSERT INTO fugue_image_candidate_operations (
		operation_id, tenant_id, type, status, app_id, image, source,
		created_at, updated_at, started_at, completed_at
	)
	SELECT id, tenant_id, type, status, app_id, desired_spec_json->>'image',
		CASE WHEN desired_source_json ? 'desired_source' OR desired_source_json ? 'desired_origin_source'
			THEN jsonb_build_object('desired_source', desired_source_json->'desired_source')
			WHEN jsonb_typeof(desired_source_json) = 'object' THEN desired_source_json - 'config_base_spec'
			ELSE desired_source_json END,
		created_at, updated_at, started_at, completed_at
	FROM fugue_operations
	WHERE desired_source_json IS NOT NULL
	ON CONFLICT (operation_id) DO UPDATE SET
		tenant_id = EXCLUDED.tenant_id,
		type = EXCLUDED.type,
		status = EXCLUDED.status,
		app_id = EXCLUDED.app_id,
		image = EXCLUDED.image,
		source = EXCLUDED.source,
		created_at = EXCLUDED.created_at,
		updated_at = EXCLUDED.updated_at,
		started_at = EXCLUDED.started_at,
		completed_at = EXCLUDED.completed_at
	WHERE (fugue_image_candidate_operations.tenant_id,
		fugue_image_candidate_operations.type,
		fugue_image_candidate_operations.status,
		fugue_image_candidate_operations.app_id,
		fugue_image_candidate_operations.image,
		fugue_image_candidate_operations.source,
		fugue_image_candidate_operations.created_at,
		fugue_image_candidate_operations.updated_at,
		fugue_image_candidate_operations.started_at,
		fugue_image_candidate_operations.completed_at)
	IS DISTINCT FROM
		(EXCLUDED.tenant_id, EXCLUDED.type, EXCLUDED.status, EXCLUDED.app_id,
		EXCLUDED.image, EXCLUDED.source, EXCLUDED.created_at, EXCLUDED.updated_at,
		EXCLUDED.started_at, EXCLUDED.completed_at)`,
	`DELETE FROM fugue_image_candidate_operations p
	WHERE NOT EXISTS (
		SELECT 1 FROM fugue_operations o
		WHERE o.id = p.operation_id AND o.desired_source_json IS NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS fugue_operation_controller_timings (
		operation_id TEXT PRIMARY KEY REFERENCES fugue_operations(id) ON DELETE CASCADE,
		segments_json JSONB NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS fugue_release_attempts (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NOT NULL DEFAULT '',
		app_id TEXT NOT NULL REFERENCES fugue_apps(id) ON DELETE CASCADE,
		trigger_type TEXT NOT NULL,
		trigger_actor_type TEXT NOT NULL,
		trigger_actor_id TEXT NOT NULL DEFAULT '',
		source_operation_id TEXT NOT NULL DEFAULT '',
		root_operation_id TEXT NOT NULL DEFAULT '',
		image_ref TEXT NOT NULL DEFAULT '',
		target_digest TEXT NOT NULL DEFAULT '',
		previous_digest TEXT NOT NULL DEFAULT '',
		desired_source_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		status TEXT NOT NULL,
		confidence TEXT NOT NULL DEFAULT 'insufficient_evidence',
		failure_operation_id TEXT NOT NULL DEFAULT '',
		failure_evidence_id TEXT NOT NULL DEFAULT '',
		summary TEXT NOT NULL DEFAULT '',
		started_at TIMESTAMPTZ NOT NULL,
		finished_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_release_attempts_app_started ON fugue_release_attempts (app_id, started_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_release_attempts_tenant_started ON fugue_release_attempts (tenant_id, started_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_release_attempts_status_started ON fugue_release_attempts (status, started_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_release_attempts_root_operation ON fugue_release_attempts (root_operation_id) WHERE root_operation_id <> ''`,
	`CREATE TABLE IF NOT EXISTS fugue_release_steps (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		release_attempt_id TEXT NOT NULL REFERENCES fugue_release_attempts(id) ON DELETE CASCADE,
		operation_id TEXT NOT NULL DEFAULT '',
		step_type TEXT NOT NULL,
		status TEXT NOT NULL,
		started_at TIMESTAMPTZ NOT NULL,
		finished_at TIMESTAMPTZ NULL,
		summary TEXT NOT NULL DEFAULT '',
		evidence_id TEXT NOT NULL DEFAULT '',
		payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		created_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_release_steps_attempt_started ON fugue_release_steps (release_attempt_id, started_at ASC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_release_steps_operation ON fugue_release_steps (operation_id) WHERE operation_id <> ''`,
	`CREATE TABLE IF NOT EXISTS fugue_operation_evidence (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NOT NULL DEFAULT '',
		app_id TEXT NOT NULL DEFAULT '',
		operation_id TEXT NOT NULL REFERENCES fugue_operations(id) ON DELETE CASCADE,
		release_attempt_id TEXT NOT NULL DEFAULT '',
		evidence_type TEXT NOT NULL,
		source TEXT NOT NULL,
		severity TEXT NOT NULL,
		confidence TEXT NOT NULL,
		subject_kind TEXT NOT NULL DEFAULT '',
		subject_name TEXT NOT NULL DEFAULT '',
		subject_namespace TEXT NOT NULL DEFAULT '',
		subject_uid TEXT NOT NULL DEFAULT '',
		observed_at TIMESTAMPTZ NOT NULL,
		collected_at TIMESTAMPTZ NOT NULL,
		summary TEXT NOT NULL,
		message TEXT NOT NULL DEFAULT '',
		reason TEXT NOT NULL DEFAULT '',
		exit_code INTEGER NULL,
		started_at TIMESTAMPTZ NULL,
		finished_at TIMESTAMPTZ NULL,
		container_name TEXT NOT NULL DEFAULT '',
		pod_name TEXT NOT NULL DEFAULT '',
		deployment_name TEXT NOT NULL DEFAULT '',
		replica_set_name TEXT NOT NULL DEFAULT '',
		node_name TEXT NOT NULL DEFAULT '',
		redaction_status TEXT NOT NULL DEFAULT 'none',
		payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		payload_version INTEGER NOT NULL DEFAULT 1,
		created_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_operation_evidence_operation_collected ON fugue_operation_evidence (operation_id, collected_at ASC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_operation_evidence_app_collected ON fugue_operation_evidence (app_id, collected_at DESC) WHERE app_id <> ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_operation_evidence_release_collected ON fugue_operation_evidence (release_attempt_id, collected_at ASC) WHERE release_attempt_id <> ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_operation_evidence_tenant_collected ON fugue_operation_evidence (tenant_id, collected_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_operation_evidence_type_collected ON fugue_operation_evidence (evidence_type, collected_at DESC)`,
	// Migration ledgers cannot live exclusively under operation/app/tenant
	// foreign keys: those parents may be purged before the mandatory 90-day
	// audit window expires. This archive intentionally has no cascading FKs.
	`CREATE TABLE IF NOT EXISTS fugue_app_migration_ledgers (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL,
		project_id TEXT NOT NULL DEFAULT '',
		app_id TEXT NOT NULL,
		operation_id TEXT NOT NULL,
		observed_at TIMESTAMPTZ NOT NULL,
		collected_at TIMESTAMPTZ NOT NULL,
		retain_until TIMESTAMPTZ NOT NULL,
		ledger_json JSONB NOT NULL,
		created_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_migration_ledgers_operation_collected ON fugue_app_migration_ledgers (operation_id, collected_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_migration_ledgers_app_collected ON fugue_app_migration_ledgers (app_id, collected_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_migration_ledgers_tenant_collected ON fugue_app_migration_ledgers (tenant_id, collected_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_app_migration_ledgers_retain_until ON fugue_app_migration_ledgers (retain_until)`,
	// Backfill pre-archive migration evidence before a later app/tenant purge
	// can cascade it away. The payload already is the versioned ledger JSON.
	`INSERT INTO fugue_app_migration_ledgers (
		id, tenant_id, project_id, app_id, operation_id, observed_at,
		collected_at, retain_until, ledger_json, created_at
	)
	SELECT id, tenant_id, project_id, app_id, operation_id, observed_at,
		collected_at, collected_at + INTERVAL '90 days', payload_json, created_at
	FROM fugue_operation_evidence
	WHERE evidence_type IN ('migration_started', 'migration_completed', 'migration_failed')
	ON CONFLICT (id) DO NOTHING`,
	`CREATE TABLE IF NOT EXISTS fugue_audit_events (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL,
		actor_type TEXT NOT NULL,
		actor_id TEXT NOT NULL,
		action TEXT NOT NULL,
			target_type TEXT NOT NULL,
			target_id TEXT NOT NULL DEFAULT '',
			metadata_json JSONB NULL,
			chain_id TEXT NOT NULL DEFAULT '',
			chain_sequence BIGINT NOT NULL DEFAULT 0,
			previous_hash TEXT NOT NULL DEFAULT '',
			event_hash TEXT NOT NULL DEFAULT '',
			provenance_json JSONB NOT NULL DEFAULT '{}'::jsonb,
			created_at TIMESTAMPTZ NOT NULL
		)`,
	`ALTER TABLE fugue_audit_events ADD COLUMN IF NOT EXISTS chain_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_audit_events ADD COLUMN IF NOT EXISTS chain_sequence BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_audit_events ADD COLUMN IF NOT EXISTS previous_hash TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_audit_events ADD COLUMN IF NOT EXISTS event_hash TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_audit_events ADD COLUMN IF NOT EXISTS provenance_json JSONB NOT NULL DEFAULT '{}'::jsonb`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_audit_events_created_at ON fugue_audit_events (created_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_audit_events_tenant_created_at ON fugue_audit_events (tenant_id, created_at DESC)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_audit_events_chain_sequence ON fugue_audit_events (chain_id, chain_sequence) WHERE chain_id <> '' AND chain_sequence > 0`,
	`CREATE TABLE IF NOT EXISTS fugue_security_audit_chain_state (
			chain_id TEXT PRIMARY KEY,
			last_sequence BIGINT NOT NULL DEFAULT 0,
			last_hash TEXT NOT NULL DEFAULT '',
			updated_at TIMESTAMPTZ NOT NULL
		)`,
	`CREATE TABLE IF NOT EXISTS fugue_store_promotions (
		id TEXT PRIMARY KEY,
		source_kind TEXT NOT NULL,
		source_fingerprint TEXT NOT NULL DEFAULT '',
		target_store TEXT NOT NULL,
		generation TEXT NOT NULL,
		operator_type TEXT NOT NULL DEFAULT '',
		operator_id TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL,
		dry_run BOOLEAN NOT NULL DEFAULT false,
		backup_ref TEXT NOT NULL DEFAULT '',
		rollback_ref TEXT NOT NULL DEFAULT '',
		restore_manifest_ref TEXT NOT NULL DEFAULT '',
		permission_verification_status TEXT NOT NULL DEFAULT '',
		invariant_status TEXT NOT NULL DEFAULT '',
		message TEXT NOT NULL DEFAULT '',
		metadata_json JSONB NULL,
		started_at TIMESTAMPTZ NOT NULL,
		completed_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_store_promotions_updated_at ON fugue_store_promotions (updated_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_platform_artifact_contents (
		content_hash TEXT PRIMARY KEY,
		content_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		size_bytes BIGINT NOT NULL DEFAULT 0,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	schemamigrate.ArtifactContentKindSQL,
	`CREATE INDEX IF NOT EXISTS idx_fugue_platform_artifact_contents_updated_at ON fugue_platform_artifact_contents (updated_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_platform_artifacts (
		id TEXT PRIMARY KEY,
		artifact_kind TEXT NOT NULL,
		scope_key TEXT NOT NULL,
		scope_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		schema_version TEXT NOT NULL DEFAULT '',
		generation TEXT NOT NULL,
		generation_sequence BIGINT NOT NULL DEFAULT 0,
		status TEXT NOT NULL,
		content_hash TEXT NOT NULL,
		content_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		validation_results_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		compatibility_floor TEXT NOT NULL DEFAULT '',
		metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		created_by_type TEXT NOT NULL DEFAULT '',
		created_by_id TEXT NOT NULL DEFAULT '',
		provenance_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_platform_artifacts ADD COLUMN IF NOT EXISTS schema_version TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_artifacts ADD COLUMN IF NOT EXISTS generation_sequence BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_platform_artifacts ADD COLUMN IF NOT EXISTS provenance_json JSONB NOT NULL DEFAULT '{}'::jsonb`,
	schemamigrate.PlatformArtifactContentSQL,
	schemamigrate.CompilerInputLifecycleSQL,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_platform_artifacts_generation ON fugue_platform_artifacts (artifact_kind, scope_key, generation)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_platform_artifacts_sequence ON fugue_platform_artifacts (artifact_kind, scope_key, generation_sequence) WHERE generation_sequence > 0`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_platform_artifacts_kind_scope_updated ON fugue_platform_artifacts (artifact_kind, scope_key, updated_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_platform_artifacts_content_hash ON fugue_platform_artifacts (content_hash)`,
	`CREATE TABLE IF NOT EXISTS fugue_platform_artifact_generation_sequences (
		artifact_kind TEXT NOT NULL,
		scope_key TEXT NOT NULL,
		last_sequence BIGINT NOT NULL DEFAULT 0,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (artifact_kind, scope_key)
	)`,
	`CREATE TABLE IF NOT EXISTS fugue_platform_artifact_releases (
		id TEXT PRIMARY KEY,
		artifact_id TEXT NOT NULL REFERENCES fugue_platform_artifacts(id) ON DELETE CASCADE,
		artifact_kind TEXT NOT NULL,
		scope_key TEXT NOT NULL,
		scope_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		generation TEXT NOT NULL,
		release_channel TEXT NOT NULL,
		status TEXT NOT NULL,
		rollback_target_generation TEXT NOT NULL DEFAULT '',
		canary_rule_ref TEXT NOT NULL DEFAULT '',
		reason TEXT NOT NULL DEFAULT '',
		released_by_type TEXT NOT NULL DEFAULT '',
		released_by_id TEXT NOT NULL DEFAULT '',
		released_at TIMESTAMPTZ NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_platform_artifact_releases ADD COLUMN IF NOT EXISTS lane_key TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_artifact_releases ADD COLUMN IF NOT EXISTS fencing_token BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_platform_artifact_releases ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 1`,
	`ALTER TABLE fugue_platform_artifact_releases ADD COLUMN IF NOT EXISTS idempotency_key TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_artifact_releases ADD COLUMN IF NOT EXISTS candidate_generation TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_artifact_releases ADD COLUMN IF NOT EXISTS serving_unverified_generation TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_artifact_releases ADD COLUMN IF NOT EXISTS verified_lkg_generation TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_artifact_releases ADD COLUMN IF NOT EXISTS pinned_rollback_generation TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_artifact_releases ADD COLUMN IF NOT EXISTS verification_state TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_artifact_releases ADD COLUMN IF NOT EXISTS verification_evidence_json JSONB NOT NULL DEFAULT '{}'::jsonb`,
	`ALTER TABLE fugue_platform_artifact_releases ADD COLUMN IF NOT EXISTS verified_at TIMESTAMPTZ NULL`,
	`ALTER TABLE fugue_platform_artifact_releases ADD COLUMN IF NOT EXISTS override_mode TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_artifact_releases ADD COLUMN IF NOT EXISTS override_expires_at TIMESTAMPTZ NULL`,
	`ALTER TABLE fugue_platform_artifact_releases ADD COLUMN IF NOT EXISTS bypassed_invariants_json JSONB NOT NULL DEFAULT '[]'::jsonb`,
	`UPDATE fugue_platform_artifact_releases
	SET lane_key = LOWER(artifact_kind) || '|' || LOWER(scope_key) || '|' || LOWER(release_channel)
	WHERE lane_key = ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_platform_releases_active ON fugue_platform_artifact_releases (artifact_kind, scope_key, release_channel, status, released_at DESC)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_platform_releases_one_active ON fugue_platform_artifact_releases (artifact_kind, scope_key, release_channel) WHERE status = 'active'`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_platform_releases_idempotency ON fugue_platform_artifact_releases (lane_key, idempotency_key) WHERE idempotency_key <> ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_platform_releases_artifact ON fugue_platform_artifact_releases (artifact_id, released_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_platform_release_lanes (
		lane_key TEXT PRIMARY KEY,
		artifact_kind TEXT NOT NULL,
		scope_key TEXT NOT NULL,
		release_channel TEXT NOT NULL,
		fencing_token BIGINT NOT NULL DEFAULT 0,
		version BIGINT NOT NULL DEFAULT 0,
		active_release_id TEXT NOT NULL DEFAULT '',
		frozen BOOLEAN NOT NULL DEFAULT FALSE,
		freeze_reason TEXT NOT NULL DEFAULT '',
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_platform_release_lanes_active ON fugue_platform_release_lanes (active_release_id) WHERE active_release_id <> ''`,
	providergate.GlobalProducerFreezeSchema,
	`CREATE TABLE IF NOT EXISTS fugue_platform_release_messages (
		id TEXT PRIMARY KEY,
		release_id TEXT NOT NULL REFERENCES fugue_platform_artifact_releases(id) ON DELETE CASCADE,
		artifact_id TEXT NOT NULL REFERENCES fugue_platform_artifacts(id) ON DELETE CASCADE,
		artifact_kind TEXT NOT NULL,
		scope_key TEXT NOT NULL,
		scope_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		generation TEXT NOT NULL,
		release_channel TEXT NOT NULL,
		message_type TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		expires_at TIMESTAMPTZ NULL,
		ack_count INTEGER NOT NULL DEFAULT 0
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_platform_messages_kind_scope_created ON fugue_platform_release_messages (artifact_kind, scope_key, created_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_platform_messages_release_created_id ON fugue_platform_release_messages (release_id, created_at DESC, id ASC)`,
	`CREATE TABLE IF NOT EXISTS fugue_platform_consumer_instances (
		id TEXT PRIMARY KEY,
		consumer_id TEXT NOT NULL,
		credential_id TEXT NOT NULL DEFAULT '',
		token_id TEXT NOT NULL DEFAULT '',
		component TEXT NOT NULL DEFAULT '',
		node_id TEXT NOT NULL DEFAULT '',
		artifact_kind TEXT NOT NULL,
		scope_key TEXT NOT NULL,
		release_set_id TEXT NOT NULL DEFAULT '',
		expected_consumer_set_id TEXT NOT NULL DEFAULT '',
		fencing_token BIGINT NOT NULL DEFAULT 0,
		supported_kinds_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		protocol_version TEXT NOT NULL DEFAULT '',
		schema_version TEXT NOT NULL DEFAULT '',
		compatibility_capabilities_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		sequence BIGINT NOT NULL DEFAULT 0,
		issued_at TIMESTAMPTZ NULL,
		nonce TEXT NOT NULL DEFAULT '',
		generation_sequence BIGINT NOT NULL DEFAULT 0,
		evidence_hash TEXT NOT NULL DEFAULT '',
		identity_verified BOOLEAN NOT NULL DEFAULT FALSE,
		desired_generation TEXT NOT NULL DEFAULT '',
		actual_generation TEXT NOT NULL DEFAULT '',
		candidate_generation TEXT NOT NULL DEFAULT '',
		lkg_generation TEXT NOT NULL DEFAULT '',
		apply_status TEXT NOT NULL DEFAULT '',
		probe_status TEXT NOT NULL DEFAULT '',
		serving_lkg BOOLEAN NOT NULL DEFAULT FALSE,
		lkg_expired BOOLEAN NOT NULL DEFAULT FALSE,
		last_error TEXT NOT NULL DEFAULT '',
		last_heartbeat_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS credential_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS token_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS release_set_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS expected_consumer_set_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS fencing_token BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS protocol_version TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS schema_version TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS compatibility_capabilities_json JSONB NOT NULL DEFAULT '[]'::jsonb`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS sequence BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS issued_at TIMESTAMPTZ NULL`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS nonce TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS generation_sequence BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS evidence_hash TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS identity_verified BOOLEAN NOT NULL DEFAULT FALSE`,
	`ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS candidate_generation TEXT NOT NULL DEFAULT ''`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_platform_consumers_identity ON fugue_platform_consumer_instances (consumer_id, artifact_kind, scope_key)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_platform_consumers_kind_scope ON fugue_platform_consumer_instances (artifact_kind, scope_key, updated_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_platform_consumers_release_set ON fugue_platform_consumer_instances (release_set_id, artifact_kind, scope_key) WHERE release_set_id <> ''`,
	`CREATE TABLE IF NOT EXISTS fugue_platform_expected_consumer_sets (
		id TEXT PRIMARY KEY,
		release_set_id TEXT NOT NULL DEFAULT '',
		artifact_release_id TEXT NOT NULL DEFAULT '',
		artifact_kind TEXT NOT NULL,
		scope_key TEXT NOT NULL,
		scope_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		expected_generation TEXT NOT NULL,
		topology_revision TEXT NOT NULL,
		revision BIGINT NOT NULL,
		requires_consumers BOOLEAN NOT NULL DEFAULT FALSE,
		required_cardinality INTEGER NOT NULL DEFAULT 0,
		optional_cardinality INTEGER NOT NULL DEFAULT 0,
		heartbeat_deadline TIMESTAMPTZ NOT NULL,
		convergence_deadline TIMESTAMPTZ NOT NULL,
		consumers_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_platform_expected_consumers_release_revision ON fugue_platform_expected_consumer_sets (release_set_id, artifact_kind, scope_key, revision) WHERE release_set_id <> ''`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_platform_expected_consumers_artifact_release ON fugue_platform_expected_consumer_sets (artifact_release_id, revision) WHERE artifact_release_id <> ''`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_platform_expected_consumers_kind_scope ON fugue_platform_expected_consumer_sets (artifact_kind, scope_key, created_at DESC)`,
	`CREATE TABLE IF NOT EXISTS fugue_platform_lkg_snapshots (
		id TEXT PRIMARY KEY,
		artifact_id TEXT NOT NULL REFERENCES fugue_platform_artifacts(id) ON DELETE CASCADE,
		artifact_kind TEXT NOT NULL,
		scope_key TEXT NOT NULL,
		scope_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		schema_version TEXT NOT NULL DEFAULT '',
		generation TEXT NOT NULL,
		generation_sequence BIGINT NOT NULL DEFAULT 0,
		content_hash TEXT NOT NULL,
		artifact_provenance_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		expires_at TIMESTAMPTZ NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_platform_lkg_snapshots ADD COLUMN IF NOT EXISTS schema_version TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_lkg_snapshots ADD COLUMN IF NOT EXISTS generation_sequence BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE fugue_platform_lkg_snapshots ADD COLUMN IF NOT EXISTS artifact_provenance_json JSONB NOT NULL DEFAULT '{}'::jsonb`,
	`ALTER TABLE fugue_platform_lkg_snapshots ADD COLUMN IF NOT EXISTS verified_by_release_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_lkg_snapshots ADD COLUMN IF NOT EXISTS verification_evidence_hash TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE fugue_platform_lkg_snapshots ADD COLUMN IF NOT EXISTS snapshot_provenance_json JSONB NOT NULL DEFAULT '{}'::jsonb`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_platform_lkg_kind_scope ON fugue_platform_lkg_snapshots (artifact_kind, scope_key)`,
	`CREATE TABLE IF NOT EXISTS fugue_platform_lkg_snapshot_history (
		id TEXT PRIMARY KEY,
		artifact_id TEXT NOT NULL REFERENCES fugue_platform_artifacts(id) ON DELETE RESTRICT,
		artifact_kind TEXT NOT NULL,
		scope_key TEXT NOT NULL,
		scope_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		schema_version TEXT NOT NULL DEFAULT '',
		generation TEXT NOT NULL,
		generation_sequence BIGINT NOT NULL DEFAULT 0,
		content_hash TEXT NOT NULL,
		artifact_provenance_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		verified_by_release_id TEXT NOT NULL DEFAULT '',
		verification_evidence_hash TEXT NOT NULL DEFAULT '',
		snapshot_provenance_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		expires_at TIMESTAMPTZ NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`ALTER TABLE fugue_platform_lkg_snapshot_history DROP CONSTRAINT IF EXISTS fugue_platform_lkg_snapshot_h_artifact_kind_scope_key_gener_key`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_platform_lkg_history_kind_scope_sequence ON fugue_platform_lkg_snapshot_history (artifact_kind, scope_key, generation_sequence DESC, updated_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_platform_lkg_history_kind_scope_verified ON fugue_platform_lkg_snapshot_history (artifact_kind, scope_key, updated_at DESC, created_at DESC)`,
	`INSERT INTO fugue_platform_lkg_snapshot_history (
		id, artifact_id, artifact_kind, scope_key, scope_json, schema_version,
		generation, generation_sequence, content_hash, artifact_provenance_json,
		verified_by_release_id, verification_evidence_hash, snapshot_provenance_json,
		expires_at, created_at, updated_at
	)
	SELECT id, artifact_id, artifact_kind, scope_key, scope_json, schema_version,
		generation, generation_sequence, content_hash, artifact_provenance_json,
		verified_by_release_id, verification_evidence_hash, snapshot_provenance_json,
		expires_at, created_at, updated_at
	FROM fugue_platform_lkg_snapshots
	ON CONFLICT (id) DO NOTHING`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_projects_id_tenant ON fugue_projects (id, tenant_id)`,
	`CREATE TABLE IF NOT EXISTS fugue_automation_policies (
		id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NULL,
		name TEXT NOT NULL CHECK (btrim(name) <> ''),
		description TEXT NOT NULL DEFAULT '',
		kind TEXT NOT NULL CHECK (lower(kind) <> 'managed_system'),
		owner_type TEXT NOT NULL CHECK (owner_type = 'user'),
		scope_type TEXT NOT NULL CHECK (btrim(scope_type) <> ''),
		scope_id TEXT NOT NULL DEFAULT '' CHECK (lower(scope_type) = 'cluster' OR btrim(scope_id) <> ''),
		mode TEXT NOT NULL CHECK (mode IN ('disabled', 'shadow')),
		priority INTEGER NOT NULL DEFAULT 0 CHECK (priority >= 0),
		managed BOOLEAN NOT NULL DEFAULT FALSE CHECK (managed = FALSE),
		source_ref TEXT NOT NULL DEFAULT '',
		rules_json JSONB NOT NULL CHECK (
			CASE
				WHEN jsonb_typeof(rules_json) = 'array' THEN jsonb_array_length(rules_json) > 0
				ELSE FALSE
			END
		),
		generation BIGINT NOT NULL CHECK (generation > 0),
		metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(metadata_json) = 'object'),
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		FOREIGN KEY (project_id, tenant_id) REFERENCES fugue_projects(id, tenant_id) ON DELETE CASCADE
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_automation_policies_scope_name ON fugue_automation_policies (tenant_id, (COALESCE(project_id, '')), lower(btrim(name)))`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_automation_policies_tenant_updated ON fugue_automation_policies (tenant_id, updated_at DESC, id)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_automation_policies_project_updated ON fugue_automation_policies (project_id, updated_at DESC, id) WHERE project_id IS NOT NULL`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_automation_policies_scope ON fugue_automation_policies (scope_type, scope_id)`,
	`CREATE TABLE IF NOT EXISTS fugue_automation_action_intents (
		id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NOT NULL CHECK (btrim(project_id) <> ''),
		policy_id TEXT NOT NULL CHECK (btrim(policy_id) <> ''),
		policy_generation BIGINT NOT NULL CHECK (policy_generation > 0),
		rule_id TEXT NOT NULL CHECK (btrim(rule_id) <> ''),
		scope_type TEXT NOT NULL CHECK (scope_type = 'app'),
		scope_id TEXT NOT NULL CHECK (btrim(scope_id) <> ''),
		mode TEXT NOT NULL CHECK (mode = 'shadow'),
		source TEXT NOT NULL CHECK (source IN ('admin_replay', 'control_loop')),
		status TEXT NOT NULL CHECK (status = 'observed'),
		rule_snapshot_json JSONB NOT NULL CHECK (jsonb_typeof(rule_snapshot_json) = 'object'),
		evidence_json JSONB NOT NULL CHECK (jsonb_typeof(evidence_json) = 'object'),
		decision_json JSONB NOT NULL CHECK (jsonb_typeof(decision_json) = 'object'),
		evidence_hash TEXT NOT NULL CHECK (evidence_hash ~ '^sha256:[0-9a-f]{64}$'),
		idempotency_key TEXT NOT NULL UNIQUE CHECK (idempotency_key ~ '^sha256:[0-9a-f]{64}$'),
		rollback_target TEXT NOT NULL CHECK (btrim(rollback_target) <> ''),
		production_mutation_allowed BOOLEAN NOT NULL DEFAULT FALSE CHECK (production_mutation_allowed = FALSE),
		expires_at TIMESTAMPTZ NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL CHECK (updated_at = created_at),
		CHECK (expires_at > created_at)
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_automation_intents_tenant_created ON fugue_automation_action_intents (tenant_id, created_at DESC, id DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_automation_intents_project_created ON fugue_automation_action_intents (project_id, created_at DESC, id DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_automation_intents_policy_created ON fugue_automation_action_intents (policy_id, policy_generation DESC, created_at DESC, id DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_automation_intents_app_created ON fugue_automation_action_intents (scope_id, created_at DESC, id DESC) WHERE scope_type = 'app'`,
	`CREATE TABLE IF NOT EXISTS fugue_automation_action_fencing (
		subject_key TEXT PRIMARY KEY CHECK (btrim(subject_key) <> ''),
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		last_token BIGINT NOT NULL DEFAULT 0 CHECK (last_token >= 0),
		updated_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS fugue_automation_action_dispatches (
		id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
		intent_id TEXT NOT NULL UNIQUE REFERENCES fugue_automation_action_intents(id) ON DELETE CASCADE,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NOT NULL CHECK (btrim(project_id) <> ''),
		policy_id TEXT NOT NULL CHECK (btrim(policy_id) <> ''),
		policy_generation BIGINT NOT NULL CHECK (policy_generation > 0),
		rule_id TEXT NOT NULL CHECK (btrim(rule_id) <> ''),
		scope_type TEXT NOT NULL CHECK (btrim(scope_type) <> ''),
		scope_id TEXT NOT NULL CHECK (btrim(scope_id) <> ''),
		action_type TEXT NOT NULL CHECK (btrim(action_type) <> ''),
		contract_id TEXT NOT NULL CHECK (btrim(contract_id) <> ''),
		trigger_invariant TEXT NOT NULL CHECK (btrim(trigger_invariant) <> ''),
		subject TEXT NOT NULL CHECK (btrim(subject) <> ''),
		source_generation TEXT NOT NULL CHECK (btrim(source_generation) <> ''),
		rollback_target TEXT NOT NULL CHECK (btrim(rollback_target) <> ''),
		idempotency_key TEXT NOT NULL UNIQUE CHECK (idempotency_key ~ '^sha256:[0-9a-f]{64}$'),
		wal_hash TEXT NOT NULL CHECK (wal_hash ~ '^sha256:[0-9a-f]{64}$'),
		safety_decision_json JSONB NOT NULL CHECK (jsonb_typeof(safety_decision_json) = 'object'),
		status TEXT NOT NULL CHECK (status IN ('held', 'ready', 'claimed', 'executing', 'succeeded', 'failed', 'rolled_back', 'expired', 'cancelled')),
		fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
		version BIGINT NOT NULL DEFAULT 1 CHECK (version > 0),
		expires_at TIMESTAMPTZ NOT NULL,
		lease_owner TEXT NOT NULL DEFAULT '',
		lease_expires_at TIMESTAMPTZ NULL,
		cooldown_until TIMESTAMPTZ NULL,
		last_error TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		claimed_at TIMESTAMPTZ NULL,
		completed_at TIMESTAMPTZ NULL,
		CHECK (status NOT IN ('claimed', 'executing') OR (btrim(lease_owner) <> '' AND lease_expires_at IS NOT NULL)),
		CHECK (status IN ('held', 'ready') OR fencing_token > 0)
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_automation_dispatches_tenant_created ON fugue_automation_action_dispatches (tenant_id, created_at DESC, id DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_automation_dispatches_project_created ON fugue_automation_action_dispatches (project_id, created_at DESC, id DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_automation_dispatches_subject_status ON fugue_automation_action_dispatches (subject, status, updated_at DESC, id DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_automation_dispatches_status_updated ON fugue_automation_action_dispatches (status, updated_at ASC, id ASC)`,
	`CREATE TABLE IF NOT EXISTS fugue_resource_usage_samples (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		project_id TEXT NULL REFERENCES fugue_projects(id) ON DELETE SET NULL,
		target_kind TEXT NOT NULL,
		target_id TEXT NOT NULL,
		target_name TEXT NOT NULL DEFAULT '',
		service_type TEXT NOT NULL DEFAULT '',
		observed_at TIMESTAMPTZ NOT NULL,
		cpu_millicores BIGINT NULL,
		memory_bytes BIGINT NULL,
		ephemeral_storage_bytes BIGINT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_resource_usage_target_observed ON fugue_resource_usage_samples (target_kind, target_id, observed_at ASC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_resource_usage_tenant_observed ON fugue_resource_usage_samples (tenant_id, observed_at DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_fugue_resource_usage_observed ON fugue_resource_usage_samples (observed_at DESC)`,
}

func (s *Store) ensureDatabaseReady() error {
	s.dbInitMu.Lock()
	defer s.dbInitMu.Unlock()

	if s.dbReady {
		return nil
	}
	if strings.TrimSpace(s.databaseURL) == "" {
		return fmt.Errorf("FUGUE_DATABASE_URL is required for the PostgreSQL store")
	}

	if s.db == nil {
		db, err := openPostgresDatabase(s.databaseURL)
		if err != nil {
			return fmt.Errorf("open postgres: %w", err)
		}
		s.db = db
	}

	pingCtx, pingCancel := context.WithTimeout(context.Background(), postgresPingTimeout)
	defer pingCancel()

	if err := s.db.PingContext(pingCtx); err != nil {
		return fmt.Errorf("ping postgres: %w", err)
	}

	bootstrapCtx, bootstrapCancel := context.WithTimeout(context.Background(), postgresBootstrapTimeout)
	defer bootstrapCancel()

	if err := s.bootstrapDatabase(bootstrapCtx); err != nil {
		return err
	}

	s.dbReady = true
	return nil
}

func (s *Store) bootstrapDatabase(ctx context.Context) error {
	for attempt := 0; ; attempt++ {
		err := s.bootstrapDatabaseOnce(ctx)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil || !isRetryableBootstrapError(err) {
			return err
		}
		if sleepErr := sleepContext(ctx, bootstrapRetryDelay(attempt)); sleepErr != nil {
			return fmt.Errorf("retry postgres bootstrap after transient failure: %w", errors.Join(err, sleepErr))
		}
	}
}

func (s *Store) bootstrapDatabaseOnce(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin bootstrap transaction: %w", err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", postgresBootstrapLockID); err != nil {
		return fmt.Errorf("acquire postgres advisory lock: %w", err)
	}
	if _, err := s.applyPostgresSchemaTx(ctx, tx); err != nil {
		return err
	}

	schemaVersion, exists, err := s.getMetaTx(ctx, tx, postgresSchemaVersionMetaKey)
	if err != nil {
		return err
	}
	if !exists || schemaVersion != postgresSchemaVersionValue {
		if err := s.upsertMetaTx(ctx, tx, postgresSchemaVersionMetaKey, postgresSchemaVersionValue); err != nil {
			return err
		}
	}
	if err := s.ensureManagedPostgresServiceNamesTx(ctx, tx); err != nil {
		return err
	}
	if err := s.ensureManagedRuntimeTx(ctx, tx); err != nil {
		return err
	}
	if err := s.ensureRuntimeMetadataTx(ctx, tx); err != nil {
		return err
	}
	if err := s.ensureFailedImportAppStatusTx(ctx, tx); err != nil {
		return err
	}
	if err := s.ensureTenantBillingRecordsTx(ctx, tx); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit bootstrap transaction: %w", err)
	}
	return nil
}

func (s *Store) applyPostgresSchemaTx(ctx context.Context, tx *sql.Tx) (bool, error) {
	if _, err := tx.ExecContext(ctx, postgresMetaSchemaStatement); err != nil {
		return false, fmt.Errorf("ensure postgres meta table: %w", err)
	}

	desiredFingerprint := postgresSchemaFingerprint()
	currentFingerprint, exists, err := s.getMetaTx(ctx, tx, postgresSchemaFingerprintMetaKey)
	if err != nil {
		return false, err
	}
	if exists && currentFingerprint == desiredFingerprint {
		return false, nil
	}
	if _, err := tx.ExecContext(ctx, `SELECT set_config('lock_timeout', $1, true)`, formatPostgresDuration(postgresBootstrapLockTimeout)); err != nil {
		return false, fmt.Errorf("set postgres bootstrap lock timeout: %w", err)
	}
	// Send fixed repository DDL in one round trip. Replaying hundreds of
	// statements individually holds relation locks across every network RTT.
	// PostgreSQL still executes them in order in this transaction, and any
	// failure rolls back the batch before the fingerprint can be advanced.
	if _, err := tx.ExecContext(ctx, postgresSchemaBatch()); err != nil {
		return false, fmt.Errorf("apply postgres schema: %w", err)
	}
	if err := s.upsertMetaTx(ctx, tx, postgresSchemaFingerprintMetaKey, desiredFingerprint); err != nil {
		return false, err
	}
	return true, nil
}

func postgresSchemaBatch() string {
	statements := make([]string, 0, len(postgresSchemaStatements)-1)
	for _, statement := range postgresSchemaStatements[1:] {
		// Preserve the existing schema fingerprint across a binary rollback.
		// Only change how the three import indexes are applied on a DDL replay.
		switch statement {
		case appDatabaseImportAppCreatedIndexDDL:
			statement = appDatabaseImportIndexesSQL
		case appDatabaseImportStatusCreatedIndexDDL, appDatabaseImportTenantAppCreatedIndexDDL:
			continue
		}
		statements = append(statements, strings.TrimSuffix(strings.TrimSpace(statement), ";"))
	}
	return strings.Join(statements, ";\n") + ";"
}

type managedPostgresServiceNameUpdate struct {
	id       string
	oldName  string
	newName  string
	specJSON []byte
}

// ensureManagedPostgresServiceNamesTx repairs service names written before
// managed PostgreSQL names were canonicalized at the store boundary. The
// repair runs under the bootstrap advisory lock and in the bootstrap
// transaction, so every control-plane replica observes one atomic migration.
func (s *Store) ensureManagedPostgresServiceNamesTx(ctx context.Context, tx *sql.Tx) error {
	serviceRows, err := tx.QueryContext(ctx, `
SELECT id, spec_json
FROM fugue_backing_services
WHERE type = $1 AND provisioner = $2
`, model.BackingServiceTypePostgres, model.BackingServiceProvisionerManaged)
	if err != nil {
		return fmt.Errorf("query managed postgres service names: %w", err)
	}

	serviceUpdates := make([]managedPostgresServiceNameUpdate, 0)
	for serviceRows.Next() {
		var id string
		var specJSON []byte
		if err := serviceRows.Scan(&id, &specJSON); err != nil {
			serviceRows.Close()
			return fmt.Errorf("scan managed postgres service name: %w", err)
		}
		var spec model.BackingServiceSpec
		if err := json.Unmarshal(specJSON, &spec); err != nil {
			serviceRows.Close()
			return fmt.Errorf("decode managed postgres service %s spec: %w", id, err)
		}
		if spec.Postgres == nil {
			continue
		}
		storedName := spec.Postgres.ServiceName
		oldName := strings.TrimSpace(storedName)
		if oldName == "" {
			continue
		}
		newName := model.NormalizePostgresServiceName(oldName, "")
		if newName == storedName {
			continue
		}
		spec.Postgres.ServiceName = newName
		nextJSON, err := marshalJSON(spec)
		if err != nil {
			serviceRows.Close()
			return fmt.Errorf("encode managed postgres service %s spec: %w", id, err)
		}
		serviceUpdates = append(serviceUpdates, managedPostgresServiceNameUpdate{
			id:       id,
			oldName:  oldName,
			newName:  newName,
			specJSON: nextJSON,
		})
	}
	if err := serviceRows.Err(); err != nil {
		serviceRows.Close()
		return fmt.Errorf("iterate managed postgres service names: %w", err)
	}
	if err := serviceRows.Close(); err != nil {
		return fmt.Errorf("close managed postgres service name rows: %w", err)
	}

	for _, update := range serviceUpdates {
		if _, err := tx.ExecContext(ctx, `
UPDATE fugue_backing_services
SET spec_json = $2, updated_at = NOW()
WHERE id = $1
`, update.id, update.specJSON); err != nil {
			return fmt.Errorf("normalize managed postgres service %s name: %w", update.id, err)
		}
		// Only rewrite the generated DB_HOST value. A custom binding hostname
		// must remain untouched.
		if _, err := tx.ExecContext(ctx, `
UPDATE fugue_service_bindings
SET env_json = jsonb_set(env_json, '{DB_HOST}', to_jsonb($2::text), true),
	updated_at = NOW()
WHERE service_id = $1
  AND env_json IS NOT NULL
  AND LOWER(BTRIM(COALESCE(env_json->>'DB_HOST', ''))) = LOWER($3)
`, update.id, update.newName, update.oldName); err != nil {
			return fmt.Errorf("normalize managed postgres service %s binding host: %w", update.id, err)
		}
		// Older generated bindings used CloudNativePG's direct read/write
		// service rather than Fugue's stable service alias.
		if _, err := tx.ExecContext(ctx, `
UPDATE fugue_service_bindings
SET env_json = jsonb_set(env_json, '{DB_HOST}', to_jsonb($2::text), true),
	updated_at = NOW()
WHERE service_id = $1
  AND env_json IS NOT NULL
  AND LOWER(BTRIM(COALESCE(env_json->>'DB_HOST', ''))) = LOWER($3)
`, update.id, model.PostgresRWServiceName(update.newName), update.oldName+"-rw"); err != nil {
			return fmt.Errorf("normalize managed postgres service %s direct binding host: %w", update.id, err)
		}
	}

	appRows, err := tx.QueryContext(ctx, `
SELECT id, spec_json
FROM fugue_apps
WHERE spec_json->'postgres' IS NOT NULL
`)
	if err != nil {
		return fmt.Errorf("query app-owned managed postgres service names: %w", err)
	}
	type appUpdate struct {
		id       string
		specJSON []byte
	}
	appUpdates := make([]appUpdate, 0)
	for appRows.Next() {
		var id string
		var specJSON []byte
		if err := appRows.Scan(&id, &specJSON); err != nil {
			appRows.Close()
			return fmt.Errorf("scan app-owned managed postgres service name: %w", err)
		}
		var spec model.AppSpec
		if err := json.Unmarshal(specJSON, &spec); err != nil {
			appRows.Close()
			return fmt.Errorf("decode app %s managed postgres spec: %w", id, err)
		}
		if spec.Postgres == nil {
			continue
		}
		storedName := spec.Postgres.ServiceName
		oldName := strings.TrimSpace(storedName)
		if oldName == "" {
			continue
		}
		newName := model.NormalizePostgresServiceName(oldName, "")
		if newName == storedName {
			continue
		}
		spec.Postgres.ServiceName = newName
		nextJSON, err := marshalJSON(spec)
		if err != nil {
			appRows.Close()
			return fmt.Errorf("encode app %s managed postgres spec: %w", id, err)
		}
		appUpdates = append(appUpdates, appUpdate{id: id, specJSON: nextJSON})
	}
	if err := appRows.Err(); err != nil {
		appRows.Close()
		return fmt.Errorf("iterate app-owned managed postgres service names: %w", err)
	}
	if err := appRows.Close(); err != nil {
		return fmt.Errorf("close app-owned managed postgres service name rows: %w", err)
	}

	for _, update := range appUpdates {
		if _, err := tx.ExecContext(ctx, `
UPDATE fugue_apps
SET spec_json = $2, updated_at = NOW()
WHERE id = $1
`, update.id, update.specJSON); err != nil {
			return fmt.Errorf("normalize app %s managed postgres service name: %w", update.id, err)
		}
	}
	return nil
}

func (s *Store) ensureFailedImportAppStatusTx(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_apps AS a
SET status_json = jsonb_set(
		jsonb_set(
			jsonb_set(COALESCE(a.status_json, '{}'::jsonb), '{phase}', to_jsonb($1::text), true),
			'{last_operation_id}', to_jsonb(o.id::text), true
		),
		'{last_message}', to_jsonb(COALESCE(NULLIF(BTRIM(o.error_message), ''), $2)::text), true
	),
	updated_at = GREATEST(a.updated_at, o.updated_at)
FROM (
	SELECT DISTINCT ON (app_id) app_id, id, error_message, updated_at
	FROM fugue_operations
	WHERE type = $3 AND status = $4
	ORDER BY app_id, updated_at DESC, created_at DESC
) AS o
WHERE a.id = o.app_id
  AND COALESCE(a.status_json->>'phase', '') = $5
`, "failed", "operation failed", model.OperationTypeImport, model.OperationStatusFailed, "importing"); err != nil {
		return fmt.Errorf("repair stale importing apps from failed imports: %w", err)
	}
	return nil
}

func (s *Store) getMetaTx(ctx context.Context, tx *sql.Tx, key string) (string, bool, error) {
	var value string
	err := tx.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key = $1`, key).Scan(&value)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("query fugue_meta %s: %w", key, err)
	}
	return value, true, nil
}

func (s *Store) upsertMetaTx(ctx context.Context, tx *sql.Tx, key, value string) error {
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_meta (key, value, updated_at)
VALUES ($1, $2, NOW())
ON CONFLICT (key) DO UPDATE
SET value = EXCLUDED.value, updated_at = NOW()
`, key, value); err != nil {
		return fmt.Errorf("upsert fugue_meta %s: %w", key, err)
	}
	return nil
}

func (s *Store) ensureManagedRuntimeTx(ctx context.Context, tx *sql.Tx) error {
	now := time.Now().UTC()
	labelsJSON, err := marshalJSON(map[string]string{"managed": "true"})
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
INSERT INTO fugue_runtimes (id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at)
VALUES ($1, NULL, $2, $2, $3, $4, NULL, $5, '', $6, $7, $8, NULL, '', '', '', '', '', NULL, NULL, $9, $10)
ON CONFLICT (id) DO UPDATE SET
	name = EXCLUDED.name,
	machine_name = EXCLUDED.machine_name,
	type = EXCLUDED.type,
	access_mode = EXCLUDED.access_mode,
	public_offer_json = EXCLUDED.public_offer_json,
	pool_mode = EXCLUDED.pool_mode,
	status = EXCLUDED.status,
	endpoint = EXCLUDED.endpoint,
	labels_json = EXCLUDED.labels_json,
	updated_at = EXCLUDED.updated_at
`, "runtime_managed_shared", "managed-shared", model.RuntimeTypeManagedShared, model.RuntimeAccessModePlatformShared, model.RuntimePoolModeDedicated, model.RuntimeStatusActive, "in-cluster", labelsJSON, now, now)
	if err != nil {
		return fmt.Errorf("ensure managed shared runtime: %w", err)
	}
	return nil
}

func (s *Store) ensureRuntimeMetadataTx(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_runtimes AS r
SET machine_name = CASE WHEN r.machine_name = '' THEN m.name ELSE r.machine_name END,
	connection_mode = CASE WHEN r.connection_mode = '' THEN m.connection_mode ELSE r.connection_mode END,
	endpoint = CASE WHEN r.endpoint = '' THEN m.endpoint ELSE r.endpoint END,
	labels_json = CASE WHEN r.labels_json IS NULL THEN m.labels_json ELSE r.labels_json END,
	node_key_id = COALESCE(r.node_key_id, m.node_key_id),
	cluster_node_name = CASE WHEN r.cluster_node_name = '' THEN m.cluster_node_name ELSE r.cluster_node_name END,
	fingerprint_prefix = CASE WHEN r.fingerprint_prefix = '' THEN m.fingerprint_prefix ELSE r.fingerprint_prefix END,
	fingerprint_hash = CASE WHEN r.fingerprint_hash = '' THEN m.fingerprint_hash ELSE r.fingerprint_hash END,
	last_seen_at = COALESCE(r.last_seen_at, m.last_seen_at),
	last_heartbeat_at = COALESCE(r.last_heartbeat_at, m.last_seen_at)
FROM fugue_machines AS m
WHERE m.runtime_id <> ''
  AND r.id = m.runtime_id
`); err != nil {
		return fmt.Errorf("backfill runtime metadata from legacy machines: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_runtimes
SET machine_name = CASE WHEN machine_name = '' THEN name ELSE machine_name END,
	connection_mode = CASE
		WHEN connection_mode = '' AND type = $1 THEN 'cluster'
		WHEN connection_mode = '' AND type = $2 THEN 'agent'
		ELSE connection_mode
	END,
	cluster_node_name = CASE
		WHEN cluster_node_name = '' AND type = $1 AND (node_key_id IS NOT NULL OR fingerprint_hash <> '' OR status = $3) THEN name
		ELSE cluster_node_name
	END,
	last_seen_at = COALESCE(last_seen_at, last_heartbeat_at)
`, model.RuntimeTypeManagedOwned, model.RuntimeTypeExternalOwned, model.RuntimeStatusActive); err != nil {
		return fmt.Errorf("normalize runtime metadata defaults: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_runtimes
SET access_mode = CASE
	WHEN type = $1 THEN $2
	WHEN access_mode = $2 THEN $2
	WHEN access_mode = $3 THEN $3
	WHEN access_mode = $4 THEN $4
	ELSE $3
END
`, model.RuntimeTypeManagedShared, model.RuntimeAccessModePlatformShared, model.RuntimeAccessModePrivate, model.RuntimeAccessModePublic); err != nil {
		return fmt.Errorf("normalize runtime access mode defaults: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_runtimes
SET pool_mode = CASE
	WHEN type = $1 AND pool_mode = $2 THEN $2
	ELSE $3
END
`, model.RuntimeTypeManagedOwned, model.RuntimePoolModeInternalShared, model.RuntimePoolModeDedicated); err != nil {
		return fmt.Errorf("normalize runtime pool mode defaults: %w", err)
	}
	return nil
}

func nullIfEmpty(value string) any {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	return strings.TrimSpace(value)
}

func intPointerValue(value *int) any {
	if value == nil {
		return nil
	}
	return *value
}

func marshalJSON(value any) ([]byte, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("marshal json: %w", err)
	}
	return raw, nil
}

func marshalNullableJSON(value any) ([]byte, error) {
	if value == nil {
		return nil, nil
	}
	return marshalJSON(value)
}

func decodeJSONValue[T any](raw []byte) (T, error) {
	var out T
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return out, nil
	}
	if err := json.Unmarshal(trimmed, &out); err != nil {
		return out, fmt.Errorf("unmarshal json value: %w", err)
	}
	return out, nil
}

func decodeJSONPointer[T any](raw []byte) (*T, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var out T
	if err := json.Unmarshal(trimmed, &out); err != nil {
		return nil, fmt.Errorf("unmarshal json pointer: %w", err)
	}
	return &out, nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func isSerializationFailure(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "40001"
}

func isRetryableBootstrapError(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	_, retryable := postgresBootstrapRetryableCodes[pgErr.Code]
	return retryable
}

func postgresSchemaFingerprint() string {
	hasher := sha256.New()
	for _, stmt := range postgresSchemaStatements {
		_, _ = hasher.Write([]byte(strings.TrimSpace(stmt)))
		_, _ = hasher.Write([]byte{0})
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

func bootstrapRetryDelay(attempt int) time.Duration {
	delay := 250 * time.Millisecond
	for range attempt {
		if delay >= 2*time.Second {
			return 2 * time.Second
		}
		delay *= 2
	}
	if delay > 2*time.Second {
		return 2 * time.Second
	}
	return delay
}

func formatPostgresDuration(d time.Duration) string {
	if d%time.Second == 0 {
		return fmt.Sprintf("%ds", int(d/time.Second))
	}
	return fmt.Sprintf("%dms", d/time.Millisecond)
}

func sleepContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func mapDBErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, sql.ErrNoRows):
		return ErrNotFound
	case isUniqueViolation(err), isSerializationFailure(err):
		return ErrConflict
	default:
		return err
	}
}

func (s *Store) notifyOperationTx(ctx context.Context, tx *sql.Tx, operationID string) error {
	if _, err := tx.ExecContext(ctx, `SELECT pg_notify($1, $2)`, PostgresOperationChannel, strings.TrimSpace(operationID)); err != nil {
		return fmt.Errorf("notify operation channel: %w", err)
	}
	return nil
}
