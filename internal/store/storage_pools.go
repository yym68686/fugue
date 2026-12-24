package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"fugue/internal/model"
	cap "fugue/internal/storagecapacity"
)

// One indexed aggregation per requested tenant, independent of pilot pool
// membership. Only the compatibility projection rounds up to whole GiB.
const resourceCommitmentsSQL = resourceCommitmentSelect + `(SELECT DISTINCT unnest($1::text[]) tenant_id) t` + resourceCommitmentJoins
const resourceCommitmentSelect = `SELECT t.tenant_id,
 coalesce(p.elastic_bytes,0)+coalesce(b.amount,0)+coalesce(a.authorized,0) AS authorized,
 coalesce(p.elastic_bytes,0)+coalesce(b.delivered,0)+coalesce(a.delivered,0) AS delivered, a.enrolled AS account,
 j.job_cpu, j.job_memory, j.pending_job_cpu, j.pending_job_memory
 FROM `
const resourceCommitmentJoins = `
 LEFT JOIN fugue_storage_pools p USING(tenant_id)
 LEFT JOIN LATERAL (
 SELECT sum(amount)::bigint amount, sum(amount) FILTER(WHERE delivered)::bigint delivered
 FROM (SELECT CASE WHEN layout_version=2 AND reservation_bytes=0
 THEN greatest(confirmed_bytes,target_bytes) ELSE reservation_bytes END amount,
 (layout_version=1 OR delivered_at IS NOT NULL) delivered
 FROM fugue_storage_bindings WHERE tenant_id=t.tenant_id AND state<>'released' AND layout_version IN (1,2) AND NOT intent_only
 AND policy_source IS DISTINCT FROM 'postgres_adoption'
 UNION ALL SELECT source_bytes,false FROM fugue_storage_adoptions
 WHERE tenant_id=t.tenant_id AND failed_at IS NULL AND released_at IS NULL
 AND review->'source'->>'postgres_service_id' IS NULL) generation
 ) b ON true
 LEFT JOIN LATERAL (
 SELECT sum(q.confirmed_bytes+coalesce(c.old_budget_hold,0))::bigint authorized,
 sum(q.confirmed_bytes)::bigint delivered,count(*)>0 enrolled
 FROM fugue_storage_account_quotas q LEFT JOIN fugue_storage_account_changes c
 ON c.tenant_id=q.tenant_id AND c.quota_id=q.quota_id AND c.completed_at IS NULL
 WHERE q.tenant_id=t.tenant_id AND q.state<>'released'
 ) a ON true
 LEFT JOIN LATERAL (
 SELECT coalesce(sum(cpu_millicores),0) job_cpu,
 coalesce(sum(memory_mebibytes),0) job_memory,
 coalesce(sum(cpu_millicores) FILTER (WHERE started_at IS NULL),0) pending_job_cpu,
 coalesce(sum(memory_mebibytes) FILTER (WHERE started_at IS NULL),0) pending_job_memory
 FROM fugue_compute_jobs WHERE tenant_id=t.tenant_id AND finished_at IS NULL
 ) j ON true`

// Jobs reserve capacity at admission. A witnessed start activates delivery.
// A scratch limit never reserves persistent storage.
type resourceLedger struct {
	JobCPU           int64 `json:"job_cpu"`
	JobMemory        int64 `json:"job_memory"`
	PendingJobCPU    int64 `json:"pending_job_cpu"`
	PendingJobMemory int64 `json:"pending_job_memory"`
	Account          bool  `json:"account"`
	Authorized       int64 `json:"authorized"`
	Delivered        int64 `json:"delivered"`
}

func (s *storeProjection) applyResourceLedger(data map[string]resourceLedger) {
	s.ResourceLedger = data
	s.StorageCommitments = make(map[string]int64, len(data))
	for id, l := range data {
		if l.Authorized > 0 {
			s.StorageCommitments[id] = 1 + (l.Authorized-1)/(1<<30)
		}
	}
}

func (s *storeProjection) loadResourceLedger(ctx context.Context, tx *sql.Tx, tenants []string) error {
	query := resourceCommitmentsSQL
	var arg any = tenants
	if len(tenants) == 1 {
		query = resourceCommitmentSelect + `(SELECT $1::text tenant_id) t` + resourceCommitmentJoins
		arg = tenants[0]
	}
	rows, err := tx.QueryContext(ctx, query, arg)
	if err != nil {
		return fmt.Errorf("read tenant resource commitments: %w", err)
	}
	defer rows.Close()
	ledger := map[string]resourceLedger{}
	for rows.Next() {
		var tenant string
		var l resourceLedger
		if err := rows.Scan(&tenant, &l.Authorized, &l.Delivered, &l.Account,
			&l.JobCPU, &l.JobMemory, &l.PendingJobCPU, &l.PendingJobMemory); err != nil {
			return err
		}
		ledger[tenant] = l
	}
	if err := rows.Err(); err != nil {
		return err
	}
	s.applyResourceLedger(ledger)
	return nil
}

// Pending grants prevent over-admission. Only an actually delivered resource
// activates the existing rate. Pending GiB still appear in cap projections.
func deliveredResources(state *storeProjection, tenant string, committed model.BillingResourceSpec) model.BillingResourceSpec {
	if state != nil {
		ledger := state.ResourceLedger[tenant]
		committed.CPUMilliCores = max(0, committed.CPUMilliCores-ledger.PendingJobCPU)
		committed.MemoryMebibytes = max(0, committed.MemoryMebibytes-ledger.PendingJobMemory)
		if l, ok := state.ResourceLedger[tenant]; ok && l.Delivered == 0 {
			committed.StorageGibibytes = max(0, committed.StorageGibibytes-state.StorageCommitments[tenant])
		}
	}
	return committed
}

func readStoragePoolTx(ctx context.Context, tx *sql.Tx, tenant string, lock bool) (cap.Pool, error) {
	var p cap.Pool
	q := `SELECT policy,observation FROM fugue_storage_pools WHERE tenant_id=$1`
	if lock {
		q += " FOR UPDATE"
	}
	var raw, ev []byte
	if err := tx.QueryRowContext(ctx, q, tenant).Scan(&raw, &ev); err != nil {
		return p, mapDBErr(err)
	}
	if err := json.Unmarshal(raw, &p.Policy); err != nil {
		return p, err
	}
	if len(ev) > 0 {
		if err := json.Unmarshal(ev, &p.Evidence); err != nil {
			return p, err
		}
	}
	p.Bindings = []cap.Binding{}
	rows, err := tx.QueryContext(ctx, `SELECT b.app_id,b.volume_id,b.generation,b.state,b.limit_bytes,b.reservation_bytes,
 b.operation_id,b.claim_name,coalesce(b.pvc_uid,''),coalesce(b.pv_uid,''),coalesce(b.backend_id,''),coalesce(b.project_id,0),b.policy_revision,b.retained_at,
 CASE WHEN h.reflected_at IS NULL THEN h.physical_bytes ELSE 0 END
 FROM fugue_storage_bindings b JOIN fugue_storage_holds h USING(volume_id,generation)
 WHERE b.tenant_id=$1 AND b.layout_version=1 AND b.state<>'released' ORDER BY b.app_id,b.generation`, tenant)
	if err != nil {
		return p, err
	}
	defer rows.Close()
	for rows.Next() {
		var b cap.Binding
		var held int64
		if err := rows.Scan(&b.AppID, &b.ID, &b.Generation, &b.State, &b.Limit, &b.Reserved, &b.Operation, &b.Claim, &b.PVC, &b.PV, &b.Backend, &b.Project, &b.PolicyRevision, &b.RetainedAt, &held); err != nil {
			return p, err
		}
		if p.Holds > math.MaxInt64-held || p.Reserved > math.MaxInt64-b.Reserved || b.Reserved == 0 && p.LogicalUsed > math.MaxInt64-b.Limit {
			return p, ErrInvalidInput
		}
		p.Bindings = append(p.Bindings, b)
		p.Holds += held
		p.Reserved += b.Reserved
		if b.Reserved == 0 {
			p.LogicalUsed += b.Limit
		}
	}
	return p, rows.Err()
}

func (s *Store) StoragePool(ctx context.Context, tenant string) (cap.Pool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return cap.Pool{}, err
	}
	defer tx.Rollback()
	return readStoragePoolTx(ctx, tx, tenant, false)
}

func (s *Store) ConfigureStoragePool(ctx context.Context, p cap.Policy) (cap.Pool, error) {
	var zero cap.Pool
	if err := p.Validate(); err != nil {
		return zero, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	rt, err := s.pgGetRuntimeTx(ctx, tx, p.Runtime, false)
	if err != nil {
		return zero, err
	}
	if !isBillableManagedRuntimeType(rt.Type) || rt.AccessMode != model.RuntimeAccessModePlatformShared {
		return zero, cap.Unsupported("pilot enrollment requires the managed shared runtime")
	}
	var allowed bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_node_updaters
 WHERE id=$1 AND cluster_node_name=$2 AND status=$3 AND (tenant_id IS NULL OR tenant_id='' OR tenant_id=$4)
 AND (runtime_id='' OR runtime_id=$5))`, p.Updater, p.Node, model.NodeUpdaterStatusActive, p.Tenant, p.Runtime).Scan(&allowed); err != nil {
		return zero, err
	}
	if !allowed {
		return zero, cap.Unsupported("no matching active node updater for this runtime and tenant")
	}
	bill, state, _, err := s.pgAccrueTenantBillingTx(ctx, tx, p.Tenant, time.Now().UTC())
	if err != nil {
		return zero, err
	}
	old, err := readStoragePoolTx(ctx, tx, p.Tenant, true)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return zero, err
	}
	if old.Policy.Revision != p.Revision {
		return zero, cap.RevisionChanged()
	}
	if p.Revision > 0 {
		if !old.Policy.SameEnrollment(p) {
			return zero, cap.Reject("storage_plan_changed", "pool enrollment is immutable", "only rollout flags can change for an enrolled pool")
		}
	} else {
		if err := lockStorageRegistry(ctx, tx); err != nil {
			return zero, err
		}
		var taken bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_storage_node_pools WHERE node_uid=$1 OR updater_id=$2 OR vg_uuid=$3 OR filesystem_uuid=$4)`, p.NodeUID, p.Updater, p.VG, p.FS).Scan(&taken); err != nil {
			return zero, err
		}
		if taken {
			return zero, ErrConflict
		}
		free := remainingStorage(state, bill)
		if p.Elastic > free {
			return zero, cap.Shortage("storage_budget_exceeded", p.Elastic, free)
		}
	}
	p.Revision++
	doc, err := json.Marshal(p)
	if err != nil {
		return zero, err
	}
	if old.Policy.Revision == 0 {
		_, err = tx.ExecContext(ctx, `INSERT INTO fugue_storage_pools
   (tenant_id,updater_id,node_uid,filesystem_uuid,vg_uuid,elastic_bytes,policy) VALUES($1,$2,$3,$4,$5,$6,$7)`,
			p.Tenant, p.Updater, p.NodeUID, p.FS, p.VG, p.Elastic, doc)
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_pools SET policy=$2 WHERE tenant_id=$1`, p.Tenant, doc)
	}
	if err != nil {
		return zero, mapDBErr(err)
	}
	result, err := readStoragePoolTx(ctx, tx, p.Tenant, false)
	if err != nil {
		return zero, err
	}
	return result, tx.Commit()
}

func remainingStorage(state storeProjection, bill model.TenantBilling) int64 {
	enrolled := state.ResourceLedger[bill.TenantID].Authorized
	total := tenantManagedCommittedResourcesForBilling(&state, bill)
	total = addResourceSpec(total, tenantRecoveryReservedResources(&state, bill.TenantID))
	remaining := bill.ManagedCap.StorageGibibytes - (total.StorageGibibytes - state.StorageCommitments[bill.TenantID])
	if remaining <= 0 {
		return 0
	}
	return max(0, min(remaining, math.MaxInt64/(1<<30))*(1<<30)-enrolled)
}

func (s *Store) ReportStoragePool(ctx context.Context, u model.NodeUpdater, o cap.Observation) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var raw []byte
	var last sql.NullTime
	err = tx.QueryRowContext(ctx, `SELECT policy,observed_at FROM fugue_storage_pools WHERE updater_id=$1 FOR UPDATE`, u.ID).Scan(&raw, &last)
	if err != nil {
		return mapDBErr(err)
	}
	var p cap.Policy
	if err := json.Unmarshal(raw, &p); err != nil {
		return err
	}
	if u.Status != model.NodeUpdaterStatusActive || u.ID != p.Updater || u.ClusterNodeName != p.Node || u.TenantID != "" && u.TenantID != p.Tenant || u.RuntimeID != "" && u.RuntimeID != p.Runtime {
		return ErrNotFound
	}
	if err := o.Validate(p, time.Now().UTC()); err != nil {
		return err
	}
	o.At = o.At.UTC().Truncate(time.Microsecond)
	if last.Valid && !o.At.After(last.Time) {
		return cap.Stale(last.Time)
	}
	data, err := json.Marshal(o)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_pools SET observation=$2,observed_at=$3 WHERE tenant_id=$1`, p.Tenant, data, o.At)
	if err != nil {
		return err
	}
	return tx.Commit()
}
