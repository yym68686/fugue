package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
)

// Only changes to the physical registry take this transaction lock. Placement,
// reads and heartbeats use the selected domain, never a global admission lock.
func lockStorageRegistry(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext('fugue:storage:devices'))`)
	return err
}

func (s *Store) managedStorageRuntime(ctx context.Context, tx *sql.Tx, id string, lock bool) error {
	rt, err := s.pgGetRuntimeTx(ctx, tx, id, lock)
	if err != nil {
		return err
	}
	if rt.Type != model.RuntimeTypeManagedShared || rt.AccessMode != model.RuntimeAccessModePlatformShared {
		return sc.Unsupported("node storage requires a platform managed shared runtime")
	}
	return nil
}

func readRuntimeStoragePolicy(ctx context.Context, q sqlQueryer, runtime string) (sc.RuntimePolicy, error) {
	var raw []byte
	err := q.QueryRowContext(ctx, `SELECT p.policy FROM fugue_storage_policies p JOIN fugue_runtimes r ON r.id=p.runtime_id
 WHERE p.runtime_id=$1 AND r.type=$2 AND r.access_mode=$3`, runtime, model.RuntimeTypeManagedShared, model.RuntimeAccessModePlatformShared).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return sc.Disabled(runtime), nil
	}
	if err != nil {
		return sc.RuntimePolicy{}, err
	}
	var p sc.RuntimePolicy
	if err = json.Unmarshal(raw, &p); err != nil {
		return p, err
	}
	return p, p.Validate()
}

// A review is bound to the old and new rules, the cohort and the eligible
// devices. A percentage never needs a per-tenant enabling row.
func (s *Store) ReviewStoragePolicy(ctx context.Context, runtime string, update *sc.PolicyUpdate) (sc.PolicyReview, error) {
	var result sc.PolicyReview
	write := update != nil && !update.Preview
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: !write, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	if err = s.managedStorageRuntime(ctx, tx, runtime, write); err != nil {
		return result, err
	}
	current, err := readRuntimeStoragePolicy(ctx, tx, runtime)
	if err != nil {
		return result, err
	}
	result.Current = current
	proposed := current
	if update != nil {
		proposed = update.Policy
		if err := proposed.Validate(); err != nil {
			return result, err
		}
		if proposed.Runtime != runtime || proposed.Revision != current.Revision {
			return result, sc.RevisionChanged()
		}
		result.Proposed = &proposed
	}
	rows, err := tx.QueryContext(ctx, `SELECT id FROM fugue_tenants ORDER BY id`)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	previous, next := current.Cohort(), proposed.Cohort()
	var cohort []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return result, err
		}
		was, will := previous(id), next(id)
		if will {
			result.Eligible++
			cohort = append(cohort, id)
		}
		if (was || will) && (was != will || current.Stage != proposed.Stage || current.Contract != proposed.Contract ||
			current.RootNodeUID != proposed.RootNodeUID || current.AllowFull != proposed.AllowFull ||
			current.Freeze != proposed.Freeze || current.AllowReplacement != proposed.AllowReplacement || current.AllowLegacyAdoption != proposed.AllowLegacyAdoption) {
			result.Changed++
		}
	}
	if err = rows.Err(); err != nil {
		return result, err
	}
	pools, err := nodePools(ctx, tx, PoolFilter{Runtime: runtime})
	if err != nil {
		return result, err
	}
	result.EvaluatedAt = time.Now().UTC()
	result.Registered = int64(len(pools))
	var devices []string
	for _, p := range pools {
		if p.State != "ready" || !p.Device.Supports(proposed) {
			continue
		}
		// Review does not reserve a grant. Shared roots must have room
		// for the default order, not just an empty project directory.
		var admission error
		switch proposed.Contract {
		case sc.AccountContract:
			admission = p.AdmitAccount(proposed, accountGiB, p.Limits.Inodes, result.EvaluatedAt)
		case "shared_ceiling":
			admission = p.CheckNewOrder(proposed, sc.BlockUnit, result.EvaluatedAt)
		default:
			continue
		}
		if admission == nil {
			devices = append(devices, sc.Digest([]any{p.ID, p.Updater, p.Revision, p.Fingerprint, p.Limits}))
			result.Ready++
		}
	}
	unavailable := result.Describe(proposed)
	if update == nil {
		return result, nil
	}
	result.Digest = sc.Digest([]any{current, proposed, cohort, devices, result.Changed})
	if !write {
		return result, nil
	}
	if result.Digest != update.Digest {
		return result, sc.RevisionChanged()
	}
	if unavailable != nil && proposed.Expands(current) {
		return result, unavailable
	}
	proposed.Revision++
	raw, err := json.Marshal(proposed)
	if err != nil {
		return result, err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO fugue_storage_policies(runtime_id,revision,policy) VALUES($1,$2,$3)
 ON CONFLICT(runtime_id) DO UPDATE SET revision=EXCLUDED.revision,policy=EXCLUDED.policy
 WHERE fugue_storage_policies.revision=EXCLUDED.revision-1`, runtime, proposed.Revision, raw)
	if err != nil {
		return result, mapDBErr(err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return result, sc.RevisionChanged()
	}
	result.Current = proposed
	result.Proposed = nil
	return result, tx.Commit()
}

type PoolFilter struct {
	Runtime, NodeUID, State, Cursor, ID string
	Limit                               int
}

// Pool inspection, app lists and tenant usage must all stop trusting
// measurements when the original hardware delegation no longer applies.
const nodeExecutorJoin = ` LEFT JOIN (` + storageExecutors + `) u ON u.id=d.updater_id AND u.cluster_node_name=d.device->>'node_name'
 AND (u.runtime_id='' OR u.runtime_id=d.runtime_id) AND (u.authorized_device IS NULL OR u.authorized_device=d.device)
 AND (NOT (d.device ? 'root_directory') OR u.capabilities_json ? 'root_project_v1')
 AND (d.device #> '{root_directory,sharing}' IS NULL OR u.capabilities_json ? 'root_shared_v2')
 AND EXISTS (SELECT 1 FROM fugue_runtimes rt WHERE rt.id=d.runtime_id AND rt.status='` + model.RuntimeStatusActive + `'
 AND rt.type='` + model.RuntimeTypeManagedShared + `' AND rt.access_mode='` + model.RuntimeAccessModePlatformShared + `')
 AND u.capabilities_json ? (CASE WHEN d.device->'capabilities' ? '` + sc.AccountTask + `' THEN '` + sc.AccountTask + `' ELSE '` + sc.GrantTask + `' END)
`

const nodePoolSelect = `SELECT d.pool_id,d.domain_id,d.updater_id,d.device,d.state,d.revision,d.allocation_revision,
 d.limits,d.snapshot,d.published_seq,d.pressure,
 coalesce(t.logical,0),coalesce(t.volumes,0),coalesce(t.reserved,0)+coalesce(a.reserved,0),coalesce(h.physical,0),
 CASE WHEN d.device->'root_directory' ? 'sharing' THEN coalesce(t.shared,0) END,
 coalesce(a.reserved,0),coalesce(a.inodes,0),coalesce(a.used,0),coalesce(a.files,0),u.id IS NOT NULL,
 coalesce((SELECT peak_bytes FROM fugue_storage_adoptions WHERE domain_id=d.domain_id AND failed_at IS NULL AND retained_at IS NULL),0)
 FROM fugue_storage_node_pools d
` + nodeExecutorJoin + `
 LEFT JOIN LATERAL (SELECT count(*) volumes, sum(limit_bytes) FILTER(WHERE reservation_bytes=0) logical,
 sum(reservation_bytes) reserved, sum(greatest(confirmed_bytes,target_bytes)) FILTER (
 WHERE project_id <> (d.device #>> '{root_directory,sharing,protected_project_id}')::bigint) shared FROM fugue_storage_bindings
 WHERE domain_id=d.domain_id AND layout_version IN (2,3) AND state<>'released') t ON true
 LEFT JOIN LATERAL (SELECT sum(target_bytes) reserved, sum(inode_limit) inodes,
 sum((observation->>'used_bytes')::bigint) FILTER(WHERE observed_sequence=d.published_seq) used,
 sum((observation->>'inodes_used')::bigint) FILTER(WHERE observed_sequence=d.published_seq) files
 FROM fugue_storage_account_quotas
 WHERE domain_id=d.domain_id AND state<>'released') a ON true
 LEFT JOIN LATERAL (SELECT sum(physical_bytes) physical FROM fugue_storage_holds
 WHERE domain_id=d.domain_id AND reflected_at IS NULL AND physical_bytes>0) h ON true `

func nodePools(ctx context.Context, q sqlQueryer, f PoolFilter) ([]sc.NodePool, error) {
	rows, err := q.QueryContext(ctx, nodePoolSelect+`WHERE ($1='' OR d.runtime_id=$1) AND ($2='' OR d.node_uid=$2)
 AND ($3='' OR d.state=$3) AND d.pool_id>$4 AND ($5='' OR d.pool_id=$5)
 ORDER BY d.pool_id LIMIT NULLIF($6::integer,0)`, f.Runtime, f.NodeUID, f.State, f.Cursor, f.ID, f.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []sc.NodePool{}
	for rows.Next() {
		var p sc.NodePool
		var device, limits, snapshot []byte
		if err := rows.Scan(&p.ID, &p.Domain, &p.Updater, &device, &p.State, &p.Revision, &p.Allocation, &limits, &snapshot, &p.Sequence, &p.Pressure, &p.Logical, &p.Count, &p.Reserved, &p.Holds,
			&p.SharedGranted, &p.Exposure.Bytes, &p.Exposure.Inodes, &p.Exposure.Used, &p.Exposure.Files, &p.Attached, &p.CopyPeak); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(device, &p.Device); err != nil {
			return nil, err
		}
		p.Fingerprint = sc.Digest(p.Device)
		if err = json.Unmarshal(limits, &p.Limits); err != nil {
			return nil, err
		}
		if len(snapshot) > 0 {
			if err = json.Unmarshal(snapshot, &p.Snapshot); err != nil {
				return nil, err
			}
		}
		if !p.Device.VerifiedAllocation() {
			p.Blockers = append(p.Blockers, *sc.AccountAllocationRequired())
		}
		if p.State != "ready" {
			p.Blockers = append(p.Blockers, *sc.Reject("storage_pool_"+p.State, "pool does not admit new placements", "review pool identity and lifecycle"))
		}
		if err := p.Fresh(time.Now().UTC()); err != nil {
			var b *sc.Blocker
			if errors.As(err, &b) {
				p.Blockers = append(p.Blockers, *b)
			}
			p.Pressure = "unknown"
		} else if p.Pressure == "blocked" {
			p.Blockers = append(p.Blockers, *sc.Reject("storage_pool_insufficient", "elastic admission paused at the watermark", "expand or recover shared space"))
		} else if p.Device.Root != nil {
			var blocker *sc.Blocker
			if errors.As(p.CanGrow(sc.BlockUnit), &blocker) {
				p.Blockers = append(p.Blockers, *blocker)
			}
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *Store) ListStorageNodePools(ctx context.Context, f PoolFilter) (sc.PoolPage, error) {
	if f.Limit == 0 {
		f.Limit = 50
	}
	if f.Limit < 1 || f.Limit > 100 {
		return sc.PoolPage{}, ErrInvalidInput
	}
	f.Limit++
	pools, err := nodePools(ctx, s.db, f)
	page := sc.PoolPage{Items: pools}
	if len(pools) == f.Limit {
		page.Items = pools[:f.Limit-1]
		page.Next = page.Items[len(page.Items)-1].ID
	}
	return page, err
}

func readNodePool(ctx context.Context, q sqlQueryer, id string) (sc.NodePool, error) {
	if id == "" {
		return sc.NodePool{}, ErrNotFound
	}
	pools, err := nodePools(ctx, q, PoolFilter{ID: id})
	if err != nil {
		return sc.NodePool{}, err
	}
	if len(pools) != 1 {
		return sc.NodePool{}, ErrNotFound
	}
	return pools[0], nil
}

func (s *Store) StorageNodePool(ctx context.Context, id string) (sc.NodePool, error) {
	return readNodePool(ctx, s.db, id)
}

// Re-read after acquiring the physical lock: a SELECT with a joined aggregate
// could otherwise retain the pre-wait snapshot of the previous transaction.
func lockNodePool(ctx context.Context, tx *sql.Tx, id string) (sc.NodePool, error) {
	var key string
	if err := tx.QueryRowContext(ctx, `SELECT pool_id FROM fugue_storage_node_pools WHERE pool_id=$1 FOR UPDATE`, id).Scan(&key); err != nil {
		return sc.NodePool{}, mapDBErr(err)
	}
	return readNodePool(ctx, tx, key)
}

func (s *Store) ConfigureStorageNodePool(ctx context.Context, id string, u sc.PoolUpdate) (sc.NodePool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return sc.NodePool{}, err
	}
	defer tx.Rollback()
	p, err := lockNodePool(ctx, tx, id)
	if err != nil {
		return p, err
	}
	if p.Revision != u.Revision || p.Fingerprint != u.Fingerprint {
		return p, sc.RevisionChanged()
	}
	if strings.TrimSpace(u.Evidence) == "" || len(u.Evidence) > 256 || p.State == "retired" {
		return p, ErrInvalidInput
	}
	if p.State == "discovered" && u.State == "verifying" {
		p.Limits = u.Limits
		if err := p.ValidateLimits(); err != nil {
			return p, err
		}
	} else if u.Limits != p.Limits {
		return p, sc.RevisionChanged()
	}
	if (u.State == "verifying" || u.State == "ready") && !p.Attached {
		return p, sc.Detached()
	}
	switch u.State {
	case "verifying":
		if p.State != "discovered" && p.State != "quarantined" && p.State != "draining" {
			return p, ErrConflict
		}
		probe := sc.Disabled(p.Device.Runtime)
		if p.Device.AccountOnly() {
			probe.Contract = sc.AccountContract
		}
		if err := p.CheckAccountLimits(); err != nil {
			return p, err
		}
		if !p.Device.VerifiedAllocation() {
			return p, sc.AccountAllocationRequired()
		}
		if !p.Device.Supports(probe) || p.Snapshot == nil || p.Snapshot.Device != u.Limits.Device {
			return p, sc.Unsupported("verify the measured device size and node capabilities")
		}
	case "ready":
		if p.Device.Root != nil && p.Device.Root.Image == 0 && p.Device.Root.Sharing != nil {
			var pending bool
			if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_storage_adoptions WHERE domain_id=$1 AND settlement ? 'archive_sha256' AND released_at IS NULL)`, p.Domain).Scan(&pending); err != nil {
				return p, err
			}
			if pending {
				return p, sc.Reject("storage_retirement_pending", "legacy source release is pending", "settle the measured archive retirement before reopening placement")
			}
		}
		if p.State != "verifying" {
			return p, ErrConflict
		}
		if err := p.Fresh(time.Now().UTC()); err != nil {
			return p, err
		}
		var verified bool
		if err := tx.QueryRowContext(ctx, `SELECT coalesce(received_at>verified_after AND published_revision=allocation_revision AND
 (published_revision>0 OR observed_at>verified_after), false)
 FROM fugue_storage_node_pools WHERE pool_id=$1`, id).Scan(&verified); err != nil {
			return p, err
		}
		if !verified || p.Pressure == "unknown" || p.Pressure == "blocked" {
			return p, sc.Stale(p.Snapshot.At)
		}
		if p.Device.Root != nil {
			if err := p.CanGrow(sc.BlockUnit); err != nil {
				return p, err
			}
		}
	case "draining":
		if p.State != "ready" {
			return p, ErrConflict
		}
	case "quarantined":
	case "retired":
		if p.Count != 0 || p.Reserved != 0 || p.Holds != 0 || p.State != "draining" && p.State != "quarantined" {
			return p, ErrConflict
		}
		var left bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_storage_volume_evidence WHERE domain_id=$1)`, p.Domain).Scan(&left); err != nil {
			return p, err
		}
		if left || p.Snapshot == nil || time.Since(p.Snapshot.At) > sc.FreshFor {
			return p, ErrConflict
		}
	default:
		return p, ErrInvalidInput
	}
	limits, err := json.Marshal(p.Limits)
	if err != nil {
		return p, err
	}
	// Entering verification invalidates every scan that started under
	// the old allocation. The updater learns the new revision from its
	// receipt and must take a complete matching scan. The inventory path
	// orders observations from the same device. Compare receipt and review
	// times on the DB clock. Keep the old check for pre-upgrade revision 0.
	_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_node_pools SET state=$2,revision=revision+1,limits=$3,evidence_reference=$4,
 allocation_revision=allocation_revision+CASE WHEN $2='verifying' THEN 1 ELSE 0 END,
 verified_after=CASE WHEN $2='verifying' THEN clock_timestamp() ELSE verified_after END WHERE pool_id=$1`, id, u.State, limits, u.Evidence)
	if err != nil {
		return p, err
	}
	// Explicit operator re-verification plus a covering scan is the retry
	// boundary for a failed command. Preserve the original revision, task and
	// maximum exposure. Only failures recorded before the operator's
	// review are covered. Later failures require another review.
	if u.State == "ready" {
		_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings
 SET grant_claimed_at=NULL,grant_completed_at=NULL,grant_error=NULL
 WHERE layout_version IN (2,3) AND domain_id=$1 AND state IN ('active','preparing')
 AND grant_error IS NOT NULL AND (layout_version=3 OR grant_revision>acknowledged_revision)
 AND grant_completed_at < (SELECT verified_after FROM fugue_storage_node_pools WHERE pool_id=$2)`, p.Domain, id)
		if err != nil {
			return p, err
		}
	}
	if u.State == "ready" && p.Device.AccountOnly() {
		_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_account_changes c SET claimed_at=NULL, reported_at=NULL,execution_failed=false
 FROM fugue_storage_account_quotas q WHERE c.quota_id=q.quota_id AND q.domain_id=$1 AND c.completed_at IS NULL
 AND c.execution_failed AND c.reported_at < (SELECT verified_after FROM fugue_storage_node_pools WHERE pool_id=$2)
 AND coalesce((q.observation->>'revision')::bigint,0)<c.revision`, p.Domain, id)
		if err != nil {
			return p, err
		}
	}
	p, err = readNodePool(ctx, tx, id)
	if err != nil {
		return p, err
	}
	return p, tx.Commit()
}
