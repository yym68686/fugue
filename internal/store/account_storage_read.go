package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
)

// The billing row serializes ownership changes. Inventory writers take only
// the domain lock, and settlement reacquires billing first after publication.
type accountQuota struct {
	node                                                                          string
	imageStorage                                                                  int64
	id, tenant, runtime, domain, pool, epoch, state, change                       string
	generation, project, inodes, revision, ack, confirmed, target, sequence, held int64
	observed                                                                      sc.AccountObservation
}

func readAccountQuota(ctx context.Context, q sqlQueryer, tenant string) (accountQuota, error) {
	var a accountQuota
	var observation []byte
	err := q.QueryRowContext(ctx, `SELECT q.quota_id,q.tenant_id,q.runtime_id,q.domain_id,q.pool_id,q.node_epoch,q.state,q.generation,
 q.project_id,q.inode_limit,q.revision,q.acknowledged_revision,q.confirmed_bytes,q.target_bytes,
 q.observation,coalesce(q.observed_sequence,0),coalesce(c.id,''),coalesce(c.old_budget_hold,0),d.device->>'node_name',b.managed_image_storage_gibibytes
 FROM fugue_storage_account_quotas q JOIN fugue_storage_node_pools d ON d.pool_id=q.pool_id
 JOIN fugue_tenant_billing b ON b.tenant_id=q.tenant_id LEFT JOIN fugue_storage_account_changes c ON
 c.tenant_id=q.tenant_id AND c.quota_id=q.quota_id AND c.completed_at IS NULL
 WHERE q.tenant_id=$1 AND q.state IN ('active','preparing')`, tenant).Scan(&a.id, &a.tenant, &a.runtime, &a.domain, &a.pool, &a.epoch, &a.state, &a.generation,
		&a.project, &a.inodes, &a.revision, &a.ack, &a.confirmed, &a.target, &observation, &a.sequence, &a.change, &a.held, &a.node, &a.imageStorage)
	if errors.Is(err, sql.ErrNoRows) {
		return accountQuota{}, nil
	}
	if err == nil && len(observation) > 0 {
		err = json.Unmarshal(observation, &a.observed)
	}
	return a, err
}

func (a accountQuota) matches(p sc.NodePool, revision, limit int64) bool {
	o := a.observed
	return a.domain == p.Domain && a.pool == p.ID && a.epoch == p.Device.Epoch && a.runtime == p.Device.Runtime && p.Device.AccountOnly() &&
		a.sequence == p.Sequence && o.ID == a.id && o.Project == a.project && o.Inodes == a.inodes && o.Revision == revision && o.Limit == limit && limit > 0
}

func (a accountQuota) capacity(p sc.NodePool, policy sc.RuntimePolicy, now time.Time) sc.AccountCapacity {
	c := sc.AccountCapacity{Capacity: a.confirmed, Revision: a.ack, Runtime: a.runtime, Change: a.change}
	// Usage freshness gates joining, never conversion to another contract.
	c.Default = policy.Contract == sc.AccountContract && policy.Select(a.tenant, false)
	c.FileLimit = a.inodes
	if a.target != a.confirmed {
		c.Pending = &a.target
	}
	if p.Snapshot != nil && a.observed.ID == a.id && a.sequence == p.Sequence {
		c.Observed = &p.Snapshot.At
	}
	if p.State == "quarantined" || p.State == "retired" {
		c.State = "unavailable"
		return c
	}
	if a.confirmed == 0 {
		c.State = "provisioning"
		return c
	}
	if p.Fresh(now) != nil {
		c.State = "stale"
		return c
	}
	if a.change != "" && a.matches(p, a.revision, a.target) {
		c.State = "verifying"
		return c
	}
	if !a.matches(p, a.ack, a.confirmed) {
		c.State = "unavailable"
		return c
	}
	c.State = "ready"
	remaining := max(0, a.confirmed-a.observed.Used)
	c.FilesUsed = &a.observed.Files
	c.Used = &a.observed.Used
	c.Remaining = &remaining
	switch {
	case a.observed.Files >= a.inodes:
		c.State = "files_full"
	case remaining < sc.BlockUnit:
		c.State = "full"
	}
	c.CanJoin = a.imageStorage == 0 && c.State == "ready" && a.state == "active" && a.change == "" && p.State == "ready" && p.Count < p.Limits.MaxVolumes && policy.AccountsEnabled(a.tenant) && p.Device.Supports(policy)
	return c
}

func accountView(ctx context.Context, q sqlQueryer, tenant string) (accountQuota, sc.AccountCapacity, error) {
	a, err := readAccountQuota(ctx, q, tenant)
	if err != nil {
		return a, sc.AccountCapacity{}, err
	}
	if a.id == "" {
		var exists bool
		if err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_tenants WHERE id=$1)`, tenant).Scan(&exists); err != nil {
			return a, sc.AccountCapacity{}, err
		}
		if !exists {
			return a, sc.AccountCapacity{}, ErrNotFound
		}
		policy, err := readRuntimeStoragePolicy(ctx, q, model.DefaultManagedRuntimeID)
		result := sc.AccountCapacity{State: "unconfigured"}
		if policy.AccountsEnabled(tenant) {
			result.Runtime = policy.Runtime
		}
		return a, result, err
	}
	p, err := readNodePool(ctx, q, a.pool)
	if err != nil {
		return a, sc.AccountCapacity{}, err
	}
	policy, err := readRuntimeStoragePolicy(ctx, q, a.runtime)
	return a, a.capacity(p, policy, time.Now().UTC()), err
}

// HasAccountStorage lets image imports choose the source-free path without
// fetching or exposing capacity. Registry admission is rechecked under the
// billing lock if the user buys capacity between lookup and creation.
func (s *Store) HasAccountStorage(ctx context.Context, tenant string) (bool, error) {
	var active bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_storage_account_quotas WHERE tenant_id=$1 AND state IN ('active','preparing'))`, tenant).Scan(&active)
	return active, err
}

func (s *Store) AccountStorageCapacity(ctx context.Context, tenant string) (sc.AccountCapacity, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return sc.AccountCapacity{}, err
	}
	defer tx.Rollback()
	a, capacity, err := accountView(ctx, tx, tenant)
	if err != nil {
		return sc.AccountCapacity{}, err
	}
	capacity.UsageScope = "ordinary_applications"
	if a.id == "" || a.change != "" {
		return capacity, nil
	}
	bill, err := s.pgGetTenantBillingRecordTx(ctx, tx, tenant, false)
	if err != nil {
		return sc.AccountCapacity{}, err
	}
	state, err := s.pgLoadTenantBillingStateTx(ctx, tx, tenant)
	if err != nil {
		return sc.AccountCapacity{}, err
	}
	budget, _ := storageTotals(state, bill)
	if other := budget.Authorized - a.confirmed; other >= 0 {
		capacity.IndependentCommitments = &other
	}
	return capacity, nil
}

func addAccountLedger(ctx context.Context, q sqlQueryer, r *sc.TenantCapacity, used *int64) error {
	a, c, err := accountView(ctx, q, r.Tenant)
	if err != nil || a.id == "" {
		return err
	}
	r.Account = &sc.AccountLedger{Node: a.node, Held: a.held, Sequence: a.sequence, ID: a.id, Domain: a.domain, Epoch: a.epoch, Project: a.project, Capacity: c, Members: []sc.AccountBinding{}}
	r.Account.Blocker = accountBudgetBlocker(r.Budget, a.imageStorage)
	r.Legacy -= a.confirmed + a.held
	if c.Used == nil {
		r.Budget.Unknown++
	} else {
		*used += *c.Used - a.confirmed - a.held
	}
	rows, err := q.QueryContext(ctx, `SELECT app_id,volume_id,generation,state,claim_name,coalesce(pvc_uid,''),coalesce(pv_uid,''),coalesce(backend_id,'')
 FROM fugue_storage_bindings WHERE tenant_id=$1 AND account_quota_id=$2 AND layout_version=3 AND state<>'released' ORDER BY volume_id,generation`, a.tenant, a.id)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var b sc.AccountBinding
		if err := rows.Scan(&b.App, &b.Volume, &b.Generation, &b.State, &b.Claim, &b.PVC, &b.PV, &b.Backend); err != nil {
			return err
		}
		r.Account.Members = append(r.Account.Members, b)
	}
	return rows.Err()
}

// Always account for actual consumption, even if it appeared after delivery.
// Keep the confirmed quota intact while blocking conflicting new commitments.
func accountBudgetBlocker(b sc.Budget, imageGiB int64) *sc.Blocker {
	if b.Authorized > b.Limit {
		return sc.Reject("storage_account_overcommitted", "observed commitments exceed the approved storage budget", "review commitments before admitting more storage")
	}
	if imageGiB > 0 {
		return accountImageBlocker()
	}
	return nil
}

func accountPoolExposure(ctx context.Context, q sqlQueryer, p sc.NodePool) (sc.AccountExposure, error) {
	var e sc.AccountExposure
	err := q.QueryRowContext(ctx, `SELECT coalesce(sum(target_bytes),0),coalesce(sum(inode_limit),0),
 coalesce(sum((observation->>'used_bytes')::bigint) FILTER(WHERE observed_sequence=$2),0),
 coalesce(sum((observation->>'inodes_used')::bigint) FILTER(WHERE observed_sequence=$2),0)
 FROM fugue_storage_account_quotas WHERE domain_id=$1 AND state<>'released'`, p.Domain, p.Sequence).Scan(&e.Bytes, &e.Inodes, &e.Used, &e.Files)
	return e, err
}
