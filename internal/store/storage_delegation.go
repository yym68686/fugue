package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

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
 CASE WHEN d.device->'root_directory' ? 'sharing' THEN '["storage_grant_v2","root_project_v1","root_shared_v2"]'::jsonb
 WHEN d.device ? 'root_directory' THEN '["storage_grant_v2","root_project_v1"]'::jsonb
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
 AND (d.device #> '{root_directory,sharing}' IS NULL OR u.capabilities_json ? 'root_shared_v2')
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
	var sameOwner, sameDevice, approved bool
	var priorEvidence string
	err = tx.QueryRowContext(ctx, `SELECT revision,device=$2::jsonb,machine_id=$3 AND node_key_id=$4 AND owner_runtime_id=$5 AND tenant_id=$6,state='approved',owner_evidence
 FROM fugue_storage_delegations WHERE updater_id=$1 FOR UPDATE`, id, raw, r.Machine, r.Key, r.Owner, r.Tenant).Scan(&current, &sameDevice, &sameOwner, &approved, &priorEvidence)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return out, err
	}
	if current != r.Revision || current > 0 && !sameOwner || current == 0 && r.State != "approved" {
		return out, sc.RevisionChanged()
	}
	if current > 0 && !sameDevice {
		if !approved || r.State != "approved" || strings.TrimSpace(priorEvidence) == strings.TrimSpace(r.Evidence) {
			return out, sc.RevisionChanged()
		}
		if err = extendRootDelegation(ctx, tx, id, r.Device, raw); err != nil {
			return out, err
		}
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
 device=excluded.device,owner_evidence=excluded.owner_evidence,updated_at=clock_timestamp(),revision=fugue_storage_delegations.revision+1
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

// Only a monotonic extension of a drained directory is allowed. The
// original writer keeps its protected slice across every budget increase.
// Keep the domain, installation epoch and all existing claim identities.
// Replacing both references in one transaction prevents mixed authority.
func extendRootDelegation(ctx context.Context, tx *sql.Tx, updater string, d sc.Device, raw []byte) error {
	if d.Root == nil || d.Root.Sharing == nil {
		return sc.RevisionChanged()
	}
	var id string
	err := tx.QueryRowContext(ctx, `SELECT pool_id FROM fugue_storage_node_pools WHERE updater_id=$1`, updater).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return sc.RevisionChanged()
	}
	if err != nil {
		return err
	}
	p, err := lockNodePool(ctx, tx, id)
	if err != nil {
		return err
	}
	prev := p.Device.Root
	if prev == nil || p.State != "draining" || p.Count < 1 || d.Root.Budget <= prev.Budget {
		return sc.RevisionChanged()
	}
	now := time.Now().UTC()
	if err = p.Fresh(now); err != nil {
		return err
	}
	if err = p.CanGrow(sc.BlockUnit); err != nil {
		return err
	}
	expect := p.Device
	expanded := *prev
	expanded.Sharing = d.Root.Sharing
	expanded.Budget = d.Root.Budget
	expect.Root = &expanded
	if prev.Sharing == nil {
		if p.Count != 1 {
			return sc.RevisionChanged()
		}
		expect.Capabilities = append(slices.Clone(expect.Capabilities), sc.RootShared)
		slices.Sort(expect.Capabilities)
	} else {
		sharing := *prev.Sharing
		if d.Root.Sharing.MaxVolumes < sharing.MaxVolumes {
			return sc.RevisionChanged()
		}
		sharing.MaxVolumes = d.Root.Sharing.MaxVolumes
		if sharing != *d.Root.Sharing || sharing.ProtectedProject == 0 {
			return sc.RevisionChanged()
		}
	}
	if sc.Digest(expect) != sc.Digest(d) {
		return sc.RevisionChanged()
	}
	p.Device = d
	if err = checkRootCoverage(ctx, tx, p); err != nil {
		return err
	}
	p.Limits = d.Root.Limits(p.Snapshot.Device)
	if err = p.Fresh(now); err != nil {
		return err
	}
	if err = p.CanGrow(sc.BlockUnit); err != nil {
		return err
	}
	return replaceRootEnrollment(ctx, tx, p, raw)
}

func checkRootCoverage(ctx context.Context, tx *sql.Tx, p sc.NodePool) error {
	s := p.Device.Root.Sharing
	var covered int64
	var protected bool
	err := tx.QueryRowContext(ctx, `SELECT count(*),coalesce(bool_or(b.project_id=$2 AND b.limit_bytes=$3),false)
 FROM fugue_storage_bindings b
 JOIN fugue_storage_volume_evidence e USING(domain_id,pvc_uid)
 JOIN fugue_storage_holds h USING(domain_id,volume_id,generation)
 WHERE b.domain_id=$1 AND b.state='active' AND b.layout_version=2 AND b.project_id IS NOT NULL
 AND b.reservation_bytes=0 AND b.pv_uid IS NOT NULL AND b.backend_id=e.observation->>'backend_id'
 AND b.grant_revision=b.acknowledged_revision AND b.confirmed_bytes=b.target_bytes AND b.grant_error IS NULL
 AND e.sequence=$4 AND e.grant_revision=b.grant_revision AND h.reflected_at IS NOT NULL`, p.Domain, s.ProtectedProject, s.ProtectedBytes, p.Sequence).Scan(&covered, &protected)
	if err != nil {
		return err
	}
	if covered != p.Count || !protected {
		return sc.RevisionChanged()
	}
	return nil
}

func replaceRootEnrollment(ctx context.Context, tx *sql.Tx, p sc.NodePool, raw []byte) error {
	limits, err := json.Marshal(p.Limits)
	if err != nil {
		return err
	}
	// Keep monotonic sequence and project allocator. Require an entirely
	// new readback against the new fingerprint before admission.
	_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_node_pools SET device=$2,limits=$3,state='verifying',
 revision=revision+1,allocation_revision=allocation_revision+1,verified_after=clock_timestamp(),
 snapshot=NULL,observed_at=NULL,received_at=NULL,pressure='unknown' WHERE pool_id=$1`, p.ID, raw, limits)
	return err
}
