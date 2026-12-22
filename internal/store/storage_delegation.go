package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	sc "fugue/internal/storagecapacity"
)

type StorageDelegation struct {
	Tenant   string    `json:"tenant_id"`
	Machine  string    `json:"machine_id"`
	Key      string    `json:"node_key_id"`
	Owner    string    `json:"owner_runtime_id"`
	Device   sc.Device `json:"device"`
	Evidence string    `json:"owner_evidence"`
	State    string    `json:"state"`
	Revision int64     `json:"expected_revision"`
}

type StorageDelegationReceipt struct {
	Updater  string `json:"updater_id"`
	Digest   string `json:"device_digest"`
	State    string `json:"state"`
	Revision int64  `json:"revision"`
}

// The host's owning runtime and the pool's consuming runtime are different
// identities. Only their exact current attachment can exercise this delegation.
// No runtime label, email address, or node name alone conveys authority.
const delegatedStorageExecutors = `SELECT u.id,u.cluster_node_name,d.device->>'runtime_id' AS runtime_id,
 CASE WHEN d.device ? 'root_directory' THEN '["storage_grant_v2","root_project_v1"]'::jsonb
 ELSE '["storage_grant_v2"]'::jsonb END AS capabilities_json,d.device AS authorized_device
 FROM fugue_storage_delegations d
 JOIN fugue_node_updaters u ON u.id=d.updater_id AND u.tenant_id=d.tenant_id AND u.machine_id=d.machine_id
  AND u.node_key_id=d.node_key_id AND u.runtime_id=d.owner_runtime_id AND u.cluster_node_name=d.device->>'node_name'
 JOIN fugue_machines m ON m.id=u.machine_id AND m.node_key_id=u.node_key_id AND m.cluster_node_name=u.cluster_node_name
  AND m.tenant_id=d.tenant_id AND m.runtime_id=d.owner_runtime_id
 JOIN fugue_node_keys k ON k.id=u.node_key_id AND k.tenant_id=d.tenant_id
 JOIN fugue_runtimes owned ON owned.id=d.owner_runtime_id AND owned.tenant_id=d.tenant_id
  AND owned.cluster_node_name=u.cluster_node_name AND owned.node_key_id=k.id
 JOIN fugue_runtimes target ON target.id=d.device->>'runtime_id'
 WHERE d.state='approved' AND u.status='active' AND u.capabilities_json ? 'storage_grant_v2'
 AND (NOT (d.device ? 'root_directory') OR u.capabilities_json ? 'root_project_v1')
 AND m.scope='tenant-runtime' AND k.scope='tenant-runtime' AND m.status='active' AND k.status='active'
 AND m.connection_mode='cluster' AND owned.connection_mode='cluster' AND owned.type='managed-owned'
 AND owned.pool_mode='internal-shared' AND owned.status='active'
 AND target.type='managed-shared' AND target.access_mode='platform-shared' AND target.status='active' AND target.tenant_id IS NULL`

func (s *Store) SetStorageDelegation(ctx context.Context, id string, r StorageDelegation) (StorageDelegationReceipt, error) {
	var out StorageDelegationReceipt
	if id == "" || r.Machine == "" || r.Owner == "" || r.Key == "" || r.Tenant == "" || r.Revision < 0 || strings.TrimSpace(r.Evidence) == "" || len(r.Evidence) > 256 || r.State != "approved" && r.State != "revoked" ||
		r.Device.Validate() != nil || r.Device.AccountOnly() || !r.Device.Supports(sc.Disabled(r.Device.Runtime)) {
		return out, ErrInvalidInput
	}
	raw, err := json.Marshal(r.Device)
	if err != nil {
		return out, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	if err = lockStorageRegistry(ctx, tx); err != nil {
		return out, err
	}
	// A revocation is allowed after a key has disappeared. It cannot silently
	// move grants to a new key, runtime or filesystem.
	var current int64
	var same bool
	err = tx.QueryRowContext(ctx, `SELECT revision,device=$2::jsonb AND machine_id=$3 AND node_key_id=$4 AND owner_runtime_id=$5 AND tenant_id=$6
 FROM fugue_storage_delegations WHERE updater_id=$1 FOR UPDATE`, id, raw, r.Machine, r.Key, r.Owner, r.Tenant).Scan(&current, &same)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return out, err
	}
	if current != r.Revision || current > 0 && !same || current == 0 && r.State != "approved" {
		return out, sc.RevisionChanged()
	}
	if r.State == "approved" {
		var incompatible bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_storage_node_pools WHERE updater_id=$1 AND device<>$2::jsonb)`, id, raw).Scan(&incompatible); err != nil {
			return out, err
		}
		if incompatible {
			return out, sc.RevisionChanged()
		}
	}
	err = tx.QueryRowContext(ctx, `INSERT INTO fugue_storage_delegations(updater_id,machine_id,node_key_id,owner_runtime_id,tenant_id,device,owner_evidence,state,revision)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,1) ON CONFLICT(updater_id) DO UPDATE SET state=excluded.state,
 owner_evidence=excluded.owner_evidence,updated_at=clock_timestamp(),revision=fugue_storage_delegations.revision+1
 RETURNING updater_id,state,revision`, id, r.Machine, r.Key, r.Owner, r.Tenant, raw, r.Evidence, r.State).Scan(&out.Updater, &out.State, &out.Revision)
	if err != nil {
		return out, err
	}
	out.Digest = sc.Digest(r.Device)
	if r.State == "approved" {
		var eligible bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM (`+delegatedStorageExecutors+`) t WHERE t.id=$1)`, id).Scan(&eligible); err != nil {
			return out, err
		}
		if !eligible {
			return out, sc.Detached()
		}
	}
	return out, tx.Commit()
}
