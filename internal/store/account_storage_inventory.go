package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	sc "fugue/internal/storagecapacity"
)

// Match both directions before writing any new evidence. A task may still be
// in flight, but a positively observed quota or directory cannot disappear.
func matchAccounts(ctx context.Context, tx *sql.Tx, domain string, all sc.InventoryPart) (bool, error) {
	byID := make(map[string]sc.AccountObservation, len(all.Accounts))
	for _, a := range all.Accounts {
		byID[a.ID] = a
	}
	rows, err := tx.QueryContext(ctx, `SELECT q.quota_id,q.project_id,q.revision,q.acknowledged_revision,q.target_bytes,q.confirmed_bytes,q.inode_limit,
 coalesce((q.observation->>'revision')::bigint,0),c.claimed_at IS NOT NULL
 FROM fugue_storage_account_quotas q LEFT JOIN fugue_storage_account_changes c ON c.quota_id=q.quota_id AND c.revision=q.revision
 WHERE q.domain_id=$1 AND q.state<>'released'`, domain)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var project, revision, ack, target, confirmed, files, prior int64
		var claimed bool
		if err := rows.Scan(&id, &project, &revision, &ack, &target, &confirmed, &files, &prior, &claimed); err != nil {
			return false, err
		}
		a, ok := byID[id]
		if !ok && ack == 0 && prior == 0 {
			continue
		}
		if !ok || project != a.Project || files != a.Inodes || a.Revision < prior || !(a.Revision == ack && a.Limit == confirmed || claimed && a.Revision == revision && a.Limit == target) {
			return false, nil
		}
		delete(byID, id)
	}
	if len(byID) > 0 || rows.Err() != nil {
		return false, rows.Err()
	}
	members := make(map[string]sc.AccountMember, len(all.Members))
	for _, m := range all.Members {
		members[m.PVC] = m
	}
	rows, err = tx.QueryContext(ctx, `SELECT b.account_quota_id,b.volume_id,b.generation,b.pvc_uid,coalesce(b.backend_id,''),b.grant_claimed_at IS NOT NULL,
 coalesce(e.observation->>'backend_id','')
 FROM fugue_storage_bindings b LEFT JOIN fugue_storage_volume_evidence e USING(domain_id,pvc_uid)
 WHERE b.domain_id=$1 AND b.layout_version=3 AND b.state<>'released' AND b.pvc_uid IS NOT NULL`, domain)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var quota, volume, pvc, backend, prior string
		var gen int64
		var claimed bool
		if err := rows.Scan(&quota, &volume, &gen, &pvc, &backend, &claimed, &prior); err != nil {
			return false, err
		}
		m, ok := members[pvc]
		if !ok && backend == "" && prior == "" {
			continue
		}
		if !ok || !claimed || quota != m.Quota || volume != m.Volume || gen != m.Generation || backend != "" && backend != m.Backend || prior != "" && prior != m.Backend {
			return false, nil
		}
		delete(members, pvc)
	}
	return len(members) == 0, rows.Err()
}

func publishAccounts(ctx context.Context, tx *sql.Tx, p sc.NodePool, all sc.InventoryPart) ([]byte, error) {
	raw, err := json.Marshal(all.Accounts)
	if err != nil {
		return nil, err
	}
	if len(all.Accounts) > 0 {
		_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_account_quotas q SET observation=o, observed_sequence=$2
   FROM jsonb_array_elements($3::jsonb) o WHERE q.domain_id=$1 AND q.quota_id=o->>'quota_id'`, p.Domain, all.Sequence, raw)
		if err != nil {
			return nil, err
		}
	}
	if len(all.Members) == 0 {
		return []byte("[]"), nil
	}
	return json.Marshal(all.Members)
}

// Settle after publication so that a billing lock never follows a domain lock.
// A lost HTTP completion is recoverable from the exact claimed kernel revision.
func (s *Store) ReconcileAccountStorage(ctx context.Context, domain string, sequence int64) error {
	rows, err := s.db.QueryContext(ctx, `SELECT q.tenant_id,q.pool_id,c.id FROM fugue_storage_account_quotas q
 JOIN fugue_storage_account_changes c USING(quota_id,tenant_id,revision)
 WHERE q.domain_id=$1 AND q.observed_sequence=$2 AND c.completed_at IS NULL AND c.claimed_at IS NOT NULL
 AND (q.observation->>'revision')::bigint=q.revision ORDER BY c.created_at,c.id LIMIT 64`, domain, sequence)
	if err != nil {
		return err
	}
	defer rows.Close()
	type key struct{ tenant, pool, id string }
	var orders []key
	for rows.Next() {
		var k key
		if err := rows.Scan(&k.tenant, &k.pool, &k.id); err != nil {
			return err
		}
		orders = append(orders, k)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	var failed error
	for _, k := range orders {
		if err := s.settleAccount(ctx, k.tenant, k.pool, k.id, sequence); err != nil {
			failed = errors.Join(failed, err)
		}
	}
	return failed
}

func (s *Store) settleAccount(ctx context.Context, tenant, pool, id string, sequence int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = s.pgGetTenantBillingRecordTx(ctx, tx, tenant, true); err != nil {
		return err
	}
	p, err := lockNodePool(ctx, tx, pool)
	if err != nil {
		return err
	}
	if p.Sequence != sequence || p.State != "ready" && p.State != "draining" || p.Fresh(time.Now().UTC()) != nil {
		return nil
	}
	a, err := readAccountQuota(ctx, tx, tenant)
	if err != nil {
		return err
	}
	if a.change != id || !a.matches(p, a.revision, a.target) {
		return nil
	}
	c, _, err := readAccountChange(ctx, tx, tenant, id, "")
	if err != nil {
		return err
	}
	var envelope string
	err = tx.QueryRowContext(ctx, `SELECT c.envelope_hash FROM fugue_storage_account_changes c JOIN fugue_storage_node_pools d ON d.pool_id=$2
 WHERE c.id=$1 AND c.claimed_at IS NOT NULL AND c.completed_at IS NULL AND c.revision=$3 AND d.published_revision=d.allocation_revision`, id, pool, a.revision).Scan(&envelope)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	bill, state, _, err := s.pgAccrueTenantBillingTx(ctx, tx, tenant, now)
	if err != nil {
		return err
	}
	if accountEnvelope(bill) != envelope || c.Total != bill.ManagedCap.StorageGibibytes || c.Previous*accountGiB != a.confirmed || c.Capacity*accountGiB != a.target {
		return sc.RevisionChanged()
	}
	budget, _ := storageTotals(state, bill)
	if budget.Authorized-a.held-a.confirmed > (c.TargetTotal-c.Capacity)*accountGiB {
		return sc.AccountUnavailable("other commitments exceed the approved total")
	}
	bill.ManagedCap.StorageGibibytes = c.TargetTotal
	bill.UpdatedAt = now
	if err = s.pgUpdateTenantBillingRecordTx(ctx, tx, bill); err != nil {
		return err
	}
	if err = s.pgInsertTenantBillingEventTx(ctx, tx, newTenantBillingConfigUpdatedEvent(tenant, bill.ManagedCap, bill.BalanceMicroCents, now, map[string]string{"storage_change_id": id, "plan_digest": c.Digest})); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE fugue_storage_account_quotas SET state='active',confirmed_bytes=target_bytes,
  acknowledged_revision=revision,delivered_at=coalesce(delivered_at,$2) WHERE quota_id=$1`, a.id, now); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE fugue_storage_account_changes SET completed_at=$2,reported_at=coalesce(reported_at,$2),
  execution_failed=false WHERE id=$1`, id, now); err != nil {
		return err
	}
	return tx.Commit()
}
