package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"math"
	"time"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
)

// An observation is optional and unique by the binding's (domain, PVC).
// Resolve it by both keys in this statement. A join through the pool can
// scan all its volumes per app when PostgreSQL lacks fresh statistics.
const nodeBindingColumns = `b.tenant_id,b.app_id,b.volume_id,b.generation,b.state,b.limit_bytes,b.reservation_bytes,
 b.operation_id,b.claim_name,coalesce(b.pvc_uid,''),coalesce(b.pv_uid,''),coalesce(b.backend_id,''),coalesce(b.project_id,0),b.policy_revision,b.retained_at,
 b.runtime_id,coalesce(b.domain_id,''),coalesce(b.pool_id,''),coalesce(b.node_epoch,''),b.storage_class_name,b.policy_source,b.grant_revision,b.acknowledged_revision,
 coalesce(b.confirmed_bytes,0),coalesce(b.target_bytes,0),b.intent_only,b.policy_snapshot,coalesce(d.pool_id,''),
 (SELECT e.observation FROM fugue_storage_volume_evidence e
  WHERE e.domain_id=b.domain_id AND e.pvc_uid=b.pvc_uid AND e.sequence=d.published_seq)`

const nodeBindingTables = ` FROM fugue_storage_bindings b` + nodeBindingDomain
const nodeBindingDomain = `
 LEFT JOIN fugue_storage_node_pools d ON d.domain_id=b.domain_id `

type bindingRecord struct {
	tenant, pool string
	b            sc.Binding
	policy       sc.RuntimePolicy
	observation  *sc.Volume
}

func scanBinding(row interface{ Scan(...any) error }, extra ...any) (bindingRecord, error) {
	var r bindingRecord
	b := &r.b
	m := &b.Placement
	var policy, observation []byte
	columns := []any{&r.tenant, &b.AppID, &b.ID, &b.Generation, &b.State, &b.Limit, &b.Reserved, &b.Operation, &b.Claim, &b.PVC, &b.PV, &b.Backend, &b.Project, &b.PolicyRevision, &b.RetainedAt,
		&m.Runtime, &m.Domain, &m.Pool, &m.Epoch, &m.Class, &m.Source, &m.Revision, &m.Ack, &m.Confirmed, &m.Target, &m.IntentOnly, &policy, &r.pool, &observation}
	if err := row.Scan(append(columns, extra...)...); err != nil {
		return r, mapDBErr(err)
	}
	if err := json.Unmarshal(policy, &r.policy); err != nil {
		return r, err
	}
	if len(observation) > 0 {
		if err := json.Unmarshal(observation, &r.observation); err != nil {
			return r, err
		}
	}
	return r, nil
}

func bindingByGeneration(ctx context.Context, q sqlQueryer, tenant, id string, generation int64, lock bool) (bindingRecord, error) {
	sqlText := `SELECT ` + nodeBindingColumns + nodeBindingTables + `WHERE b.layout_version=2 AND b.tenant_id=$1 AND b.volume_id=$2 AND b.generation=$3`
	if lock {
		sqlText += " FOR UPDATE OF b"
	}
	return scanBinding(q.QueryRowContext(ctx, sqlText, tenant, id, generation))
}

// Active and preparing generations of one volume share a domain during the
// offline copy. Historical retained generations never enter a writer view.
func readNodeAppPool(ctx context.Context, tx *sql.Tx, tenant, app string, lock bool) (sc.Pool, error) {
	var out sc.Pool
	if lock {
		var id string
		err := tx.QueryRowContext(ctx, `SELECT d.pool_id FROM fugue_storage_node_pools d
 WHERE d.domain_id IN (SELECT domain_id FROM fugue_storage_bindings WHERE tenant_id=$1 AND app_id=$2 AND layout_version=2 AND state IN ('active','preparing'))
 ORDER BY d.pool_id FOR UPDATE`, tenant, app).Scan(&id)
		if err != nil && err != sql.ErrNoRows {
			return out, err
		}
	}
	stmt := `SELECT ` + nodeBindingColumns + nodeBindingTables + `WHERE b.tenant_id=$1 AND b.app_id=$2 AND b.layout_version=2
 AND b.state IN ('active','preparing') ORDER BY b.generation`
	if lock {
		stmt += " FOR UPDATE OF b"
	}
	rows, err := tx.QueryContext(ctx, stmt, tenant, app)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	var id, runtime string
	var observed []sc.Volume
	for rows.Next() {
		r, err := scanBinding(rows)
		if err != nil {
			return out, err
		}
		if len(out.Bindings) > 0 && (r.pool != id || r.b.Placement.Runtime != runtime) {
			return out, sc.RevisionChanged()
		}
		id = r.pool
		runtime = r.b.Placement.Runtime
		out.Bindings = append(out.Bindings, r.b)
		if r.observation != nil {
			observed = append(observed, *r.observation)
		}
	}
	if err := rows.Err(); err != nil {
		return out, err
	}
	if len(out.Bindings) == 0 {
		return out, ErrNotFound
	}
	current, err := readRuntimeStoragePolicy(ctx, tx, runtime)
	if err != nil {
		return out, err
	}
	var p sc.NodePool
	if id != "" {
		p, err = readNodePool(ctx, tx, id)
		if err != nil {
			return out, err
		}
		if p.Snapshot != nil {
			p.Snapshot.Volumes = append(p.Snapshot.Volumes, observed...)
		}
	}
	out.Node = &sc.NodeContext{Pool: p, Policy: current}
	out.Policy = p.LegacyPolicy()
	out.Policy.AllowReplacement = current.AllowReplacement && !current.Freeze
	out.Policy.Runtime = runtime
	out.Policy.Tenant = tenant
	out.Evidence = p.Snapshot
	out.Holds = p.Holds
	return out, nil
}

func readAppPool(ctx context.Context, tx *sql.Tx, app model.App, lock bool) (sc.Pool, error) {
	if app.Spec.PersistentStorage.AccountStorage() {
		return readAccountAppPool(ctx, tx, app.TenantID, app.ID, lock)
	}
	if ps := app.Spec.PersistentStorage; ps != nil && sc.NodeClass(ps.StorageClassName) {
		return readNodeAppPool(ctx, tx, app.TenantID, app.ID, lock)
	}
	return readStoragePoolTx(ctx, tx, app.TenantID, lock)
}

func (s *Store) AppStoragePool(ctx context.Context, app model.App) (sc.Pool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return sc.Pool{}, err
	}
	defer tx.Rollback()
	return readAppPool(ctx, tx, app, false)
}

func (s *Store) ProtectedStorageClaims(ctx context.Context, tenant, app string) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT claim_name,coalesce(pvc_uid,'') FROM fugue_storage_bindings WHERE tenant_id=$1 AND app_id=$2 AND state<>'released'
 UNION ALL SELECT source_claim,source_pvc_uid FROM fugue_storage_adoptions
 WHERE tenant_id=$1 AND app_id=$2 AND failed_at IS NULL AND released_at IS NULL`, tenant, app)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	claims := map[string]string{}
	for rows.Next() {
		var name, uid string
		if err := rows.Scan(&name, &uid); err != nil {
			return nil, err
		}
		claims[name] = uid
	}
	return claims, rows.Err()
}

func storageTotals(state storeProjection, bill model.TenantBilling) (sc.Budget, int64) {
	tenant := bill.TenantID
	gib := func(n int64) int64 { return min(max(0, n), math.MaxInt64>>30) << 30 }
	recovery := gib(tenantRecoveryReservedResources(&state, tenant).StorageGibibytes)
	other := gib(tenantManagedCommittedResourcesForBilling(&state, bill).StorageGibibytes - state.StorageCommitments[tenant])
	budget := sc.Budget{Limit: gib(bill.ManagedCap.StorageGibibytes), Available: remainingStorage(state, bill)}
	budget.Authorized = other + min(math.MaxInt64-other, recovery)
	budget.Authorized += min(math.MaxInt64-budget.Authorized, state.ResourceLedger[tenant].Authorized)
	return budget, recovery
}

func nodeTenantTotals(ctx context.Context, q sqlQueryer, tenant string) (logical, retained int64, err error) {
	err = q.QueryRowContext(ctx, `SELECT coalesce(sum(limit_bytes),0),count(*) FILTER(WHERE state IN ('retained','releasing')) FROM fugue_storage_bindings
 WHERE tenant_id=$1 AND layout_version=2 AND state<>'released'`, tenant).Scan(&logical, &retained)
	return
}

func fillNodeBudget(ctx context.Context, q sqlQueryer, n *sc.NodeContext, bill model.TenantBilling, state storeProjection) error {
	budget, _ := storageTotals(state, bill)
	n.Budget = &budget
	var err error
	n.TenantLogical, n.Retained, err = nodeTenantTotals(ctx, q, bill.TenantID)
	return err
}

// Keep one binding lookup for a whole application list. The join includes the
// tenant even though app IDs are currently unique across the installation.
func nodeStorageUsage(ctx context.Context, q sqlQueryer, apps []model.App, out map[string]sc.Effective) error {
	var tenants, ids []string
	intents := map[[2]string]sc.Intent{}
	for _, app := range apps {
		if ps := app.Spec.PersistentStorage; ps != nil && sc.NodeClass(ps.StorageClassName) {
			key := [2]string{app.TenantID, app.ID}
			if _, exists := intents[key]; exists {
				continue
			}
			intents[key] = storageIntent(app)
			tenants = append(tenants, app.TenantID)
			ids = append(ids, app.ID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	// Drive lookups from the requested pairs. The partial unique index
	// guarantees zero or one active binding. Keeping this bound explicit
	// prevents a cold planner from scanning the input list for every binding.
	rows, err := q.QueryContext(ctx, `SELECT `+nodeBindingColumns+`,d.device,d.snapshot,d.limits,d.state,d.pressure,u.id IS NOT NULL
 FROM unnest($1::text[],$2::text[]) AS a(tenant_id,app_id)
 CROSS JOIN LATERAL (SELECT * FROM fugue_storage_bindings
 WHERE tenant_id=a.tenant_id AND app_id=a.app_id AND layout_version=2 AND state='active' AND pv_uid IS NOT NULL
 LIMIT 1) b`+nodeBindingDomain+nodeExecutorJoin, tenants, ids)
	if err != nil {
		return err
	}
	defer rows.Close()
	now := time.Now().UTC()
	for rows.Next() {
		var p sc.NodePool
		var device, snapshot, limits []byte
		r, err := scanBinding(rows, &device, &snapshot, &limits, &p.State, &p.Pressure, &p.Attached)
		if err != nil {
			return err
		}
		if r.observation == nil || len(snapshot) == 0 {
			continue
		}
		if err = json.Unmarshal(device, &p.Device); err != nil {
			return err
		}
		if err = json.Unmarshal(limits, &p.Limits); err != nil {
			return err
		}
		if err = json.Unmarshal(snapshot, &p.Snapshot); err != nil {
			return err
		}
		p.Domain = r.b.Placement.Domain
		p.ID = r.pool
		p.Snapshot.Volumes = []sc.Volume{*r.observation}
		intent := intents[[2]string{r.tenant, r.b.AppID}]
		view := intent.View(sc.Pool{Node: &sc.NodeContext{Pool: p}, Policy: p.LegacyPolicy(), Evidence: p.Snapshot, Bindings: []sc.Binding{r.b}}, now)
		if view.Effective.State == "verified" {
			out[intent.App] = view.Effective
		}
	}
	return rows.Err()
}

func tenantNodeCapacity(ctx context.Context, q sqlQueryer, bill model.TenantBilling, state storeProjection) (sc.TenantCapacity, error) {
	result := sc.TenantCapacity{Tenant: bill.TenantID, Bindings: []sc.NodeBinding{}}
	result.Budget, result.Recovery = storageTotals(state, bill)
	result.Legacy = result.Budget.Authorized - result.Recovery
	used := result.Budget.Authorized
	rows, err := q.QueryContext(ctx, `SELECT `+nodeBindingColumns+`,coalesce(u.id IS NOT NULL AND d.state IN ('ready','draining','verifying') AND d.observed_at>=clock_timestamp()-interval '30 seconds',false)`+nodeBindingTables+nodeExecutorJoin+`
 WHERE b.tenant_id=$1 AND b.layout_version=2 AND b.state<>'released' ORDER BY b.volume_id,b.generation`, bill.TenantID)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var fresh bool
		r, err := scanBinding(rows, &fresh)
		if err != nil {
			return result, err
		}
		detail := r.b.Detail()
		result.Legacy -= r.b.Authorized()
		if v := r.observation; fresh && v != nil && v.Backend == r.b.Backend && v.Project == r.b.Project {
			detail.Used = v.Used
		}
		if r.b.Reserved == 0 && !r.b.Placement.IntentOnly {
			if detail.Used == nil {
				result.Budget.Unknown++
			} else {
				used += *detail.Used - r.b.Authorized()
			}
		}
		result.Bindings = append(result.Bindings, detail)
	}
	if err := rows.Err(); err != nil {
		return result, err
	}
	if err := addAccountLedger(ctx, q, &result, &used); err != nil {
		return result, err
	}
	if result.Budget.Unknown == 0 {
		result.Budget.Used = &used
	}
	return result, rows.Err()
}

func (s *Store) TenantStorageCapacity(ctx context.Context, tenant string) (sc.TenantCapacity, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return sc.TenantCapacity{}, err
	}
	defer tx.Rollback()
	bill, err := s.pgGetTenantBillingRecordTx(ctx, tx, tenant, false)
	if err != nil {
		return sc.TenantCapacity{}, err
	}
	state, err := s.pgLoadTenantBillingStateTx(ctx, tx, tenant)
	if err != nil {
		return sc.TenantCapacity{}, err
	}
	return tenantNodeCapacity(ctx, tx, bill, state)
}
