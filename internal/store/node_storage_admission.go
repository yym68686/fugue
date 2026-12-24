package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
)

// Keep V2 admission scoped to its own claims. Hashing the generation with
// the volume also avoids losing the generation to Kubernetes name truncation.
func nodeClaimName(id string, generation int64, a sc.Amount) string {
	kind := "e2"
	if a.Reserved != 0 {
		kind = "r2"
	}
	return "capacity-vol-" + kind + "-" + sc.Digest([]any{id, generation})[:32]
}

// Called only for a new independent claim and under the tenant billing lock.
// The decision is persisted in the spec before any import can lose the
// distinction between a pinned and a server-defaulted class.
func enrollNodeStorage(ctx context.Context, tx *sql.Tx, app *model.App, bill model.TenantBilling, state *storeProjection, actor string, op *model.Operation, now time.Time) (bool, error) {
	ps := app.Spec.PersistentStorage
	p, err := readRuntimeStoragePolicy(ctx, tx, app.Spec.RuntimeID)
	if err != nil {
		return false, err
	}
	decision, err := p.ResolveNew(app.TenantID, app.Spec, actor)
	if p.Contract == sc.AccountContract && p.Stage == "observe" && p.Eligible(app.TenantID) {
		observeAccountMember(ctx, tx, p, app, actor, now)
	}
	var grant int64
	var candidates int
	if err == nil && decision.Source != "" {
		grant, candidates, err = quoteNewNodeStorage(ctx, tx, p, decision.Amount, app, remainingStorage(*state, bill), now)
	}
	if decision.Shadow {
		observeStorageDecision(ctx, p, decision, grant, candidates, err)
		if sc.NodeClass(ps.StorageClassName) {
			return true, sc.Unsupported("node storage is observation only")
		}
		return false, nil
	}
	if err != nil || decision.Source == "" {
		return decision.Skip, err
	}
	mode, a := decision.Mode, decision.Amount
	ps.Mode = mode
	ps.StorageClassName = a.NodeClass()
	ps.StorageReservation = a.Spec().Reservation
	ps.StorageSize = a.Spec().Size
	ps.DefaultedClass = false
	// Imports adding a first volume to an existing app persist the decision
	// on the operation. New app imports persist it on a dormant binding.
	if op != nil && op.Type == model.OperationTypeImport {
		return true, nil
	}
	intentOnly := app.Spec.Replicas == 0 || strings.TrimSpace(app.Spec.Image) == ""
	if intentOnly {
		grant = 0
	}
	id := model.NewID("vol")
	ps.ClaimName = nodeClaimName(id, 1, a)
	b := sc.Binding{AppID: app.ID, ID: id, Generation: 1, PolicyRevision: p.Revision, Limit: a.Limit, Reserved: a.Reserved, State: "active", Claim: runtime.PersistentStoragePVCName(*app, *ps)}
	if op != nil {
		op.ID = model.NewID("op")
		b.Operation = op.ID
		b.State = "preparing"
	}
	if err = insertNodeBinding(ctx, tx, app.TenantID, b, p, decision.Source, grant, intentOnly); err != nil {
		return true, err
	}
	return true, state.loadResourceLedger(ctx, tx, []string{app.TenantID})
}

// Quote a requested start even before an import has produced its image.
// The quote never holds capacity. Assignment rechecks under the pool lock.
func quoteNewNodeStorage(ctx context.Context, tx *sql.Tx, p sc.RuntimePolicy, a sc.Amount, app *model.App, free int64, now time.Time) (int64, int, error) {
	logical, _, err := nodeTenantTotals(ctx, tx, app.TenantID)
	if err != nil {
		return 0, 0, err
	}
	if a.Limit > p.Logical-logical {
		return 0, 0, sc.Shortage("storage_budget_exceeded", a.Limit, p.Logical-logical)
	}
	if app.Spec.Replicas == 0 {
		return 0, 0, nil
	}
	grant, err := p.Initial(a, free, 0)
	if err != nil {
		return 0, 0, err
	}
	pools, err := eligibleNodePools(ctx, tx, p, a, now)
	return grant, len(pools), err
}

// The shadow branch never persists a spec, hold, or task. Its aggregate
// diagnostic uses bounded identifiers and no tenant, app or device names.
func observeStorageDecision(ctx context.Context, p sc.RuntimePolicy, d sc.Selection, grant int64, candidates int, decisionErr error) {
	reason := "eligible"
	if d.Skip {
		reason = "incompatible"
	} else if decisionErr == nil && grant == 0 {
		reason = "intent_only"
	}
	if decisionErr != nil {
		reason = "unavailable"
		var blocker *sc.Blocker
		if errors.As(decisionErr, &blocker) {
			reason = blocker.Code
		}
	}
	slog.InfoContext(ctx, "node storage shadow decision", "runtime", p.Runtime, "revision", p.Revision, "source", d.Source, "result", reason, "candidates", candidates, "initial_bytes", grant)
}

func eligibleNodePools(ctx context.Context, q sqlQueryer, p sc.RuntimePolicy, a sc.Amount, now time.Time) ([]sc.NodePool, error) {
	pools, err := nodePools(ctx, q, PoolFilter{Runtime: p.Runtime, State: "ready"})
	if err != nil {
		return nil, err
	}
	var blocked error
	out := make([]sc.NodePool, 0, len(pools))
	for _, pool := range pools {
		if _, err := pool.Admit(p, a, min(a.Limit, p.Startup), now); err != nil {
			blocked = err
			continue
		}
		out = append(out, pool)
	}
	if len(out) == 0 {
		if blocked == nil {
			b := sc.Reject("storage_pool_unavailable", "no compatible ready pool in the runtime", "wait for a qualified pool before requesting a new volume")
			b.RetryOwner, b.ObservedAt = "platform", &now
			blocked = b
		}
		return nil, blocked
	}
	return out, nil
}

func insertNodeBinding(ctx context.Context, tx *sql.Tx, tenant string, b sc.Binding, p sc.RuntimePolicy, source string, grant int64, intentOnly bool) error {
	raw, err := json.Marshal(p.BindingPolicy())
	if err != nil {
		return err
	}
	var target, confirmed any
	var revision int64
	if b.Reserved == 0 {
		target = grant
		confirmed = int64(0)
		if grant != 0 {
			revision = 1
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO fugue_storage_bindings
 (tenant_id,app_id,volume_id,generation,state,limit_bytes,reservation_bytes,operation_id,claim_name,policy_revision,
 layout_version,runtime_id,storage_class_name,policy_source,policy_snapshot,confirmed_bytes,target_bytes,grant_revision,intent_only)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,2,$11,$12,$13,$14,$15,$16,$17,$18)`,
		tenant, b.AppID, b.ID, b.Generation, b.State, b.Limit, b.Reserved, b.Operation, b.Claim, p.Revision, p.Runtime, b.Amount().NodeClass(), source, raw, confirmed, target, revision, intentOnly)
	return mapDBErr(err)
}

// Candidate enumeration is read-only. A losing scheduler must recompute from
// the remaining candidates, not change an existing device or reserve twice.
func (s *Store) StoragePlacementCandidates(ctx context.Context, app model.App, b sc.Binding) ([]sc.NodePool, error) {
	if b.Class() == sc.AccountClass {
		p, err := s.accountCandidate(ctx, app, b)
		if err != nil {
			return nil, err
		}
		return []sc.NodePool{p}, nil
	}
	r, err := bindingByGeneration(ctx, s.db, app.TenantID, b.ID, b.Generation, false)
	if err != nil {
		return nil, err
	}
	if r.b.AppID != app.ID || r.b.Claim != b.Claim || r.b.Amount() != b.Amount() || r.b.Placement.Runtime != app.Spec.RuntimeID {
		return nil, sc.RevisionChanged()
	}
	if r.pool != "" {
		p, err := readNodePool(ctx, s.db, r.pool)
		if err != nil {
			return nil, err
		}
		if err = p.Fresh(time.Now().UTC()); err != nil {
			return nil, err
		}
		return []sc.NodePool{p}, nil
	}
	return eligibleNodePools(ctx, s.db, r.policy, b.Amount(), time.Now().UTC())
}

func (s *Store) AssignStorage(ctx context.Context, app model.App, b sc.Binding, node, uid string) error {
	if b.Class() == sc.AccountClass {
		p, err := s.accountCandidate(ctx, app, b)
		if err != nil {
			return err
		}
		if p.Device.Node != node || p.Device.NodeUID != uid {
			return sc.RevisionChanged()
		}
		return nil
	}
	if !sc.NodeClass(b.Class()) || node == "" || uid == "" {
		return ErrInvalidInput
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	owner, err := s.pgGetAppTx(ctx, tx, app.ID, true)
	if err != nil {
		return err
	}
	if owner.TenantID != app.TenantID || isDeletedApp(owner) {
		return sc.RevisionChanged()
	}
	bill, err := s.pgGetTenantBillingRecordTx(ctx, tx, app.TenantID, true)
	if err != nil {
		return err
	}
	var id string
	if err = tx.QueryRowContext(ctx, `SELECT pool_id FROM fugue_storage_node_pools WHERE runtime_id=$1 AND node_uid=$2`, app.Spec.RuntimeID, uid).Scan(&id); err != nil {
		return mapDBErr(err)
	}
	p, err := lockNodePool(ctx, tx, id)
	if err != nil {
		return err
	}
	if p.Device.Node != node || p.Device.NodeUID != uid {
		return sc.RevisionChanged()
	}
	r, err := bindingByGeneration(ctx, tx, app.TenantID, b.ID, b.Generation, true)
	if err != nil {
		return err
	}
	if r.b.AppID != app.ID || r.b.Claim != b.Claim || r.b.Amount() != b.Amount() || r.b.Placement.Runtime != app.Spec.RuntimeID ||
		r.b.State != b.State || r.b.State != "active" && r.b.State != "preparing" || r.b.Operation != b.Operation {
		return sc.RevisionChanged()
	}
	if r.pool != "" {
		if r.pool != p.ID {
			return sc.RevisionChanged()
		}
		return p.Fresh(time.Now().UTC())
	}
	// A root pilot may be withdrawn between quoting and node assignment.
	// Never move that pending order to another profile or another node.
	if r.b.Placement.IntentOnly || p.Device.Root != nil {
		current, err := readRuntimeStoragePolicy(ctx, tx, r.b.Placement.Runtime)
		if err != nil {
			return err
		}
		if current.Freeze || p.Device.Root != nil && (!current.AdmitsNew() || current.RootNodeUID != p.Device.NodeUID || !current.Eligible(app.TenantID)) {
			return sc.Reject("storage_pool_draining", "new storage assignments are paused", "wait for an administrator to resume assignments")
		}
	}
	if r.b.Placement.IntentOnly {
		// Dormant intents have no prior admission or budget.
		state, err := s.pgLoadTenantBillingStateTx(ctx, tx, app.TenantID)
		if err != nil {
			return err
		}
		grant, err := r.policy.Initial(b.Amount(), remainingStorage(state, bill), 0)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET intent_only=false,
 target_bytes=CASE WHEN reservation_bytes=0 THEN $3::bigint END,grant_revision=CASE WHEN reservation_bytes=0 THEN 1 ELSE 0 END
 WHERE volume_id=$1 AND generation=$2`, b.ID, b.Generation, grant); err != nil {
			return err
		}
	}
	if err = assignNodeBinding(ctx, tx, p, r.policy, b, time.Now().UTC()); err != nil {
		return err
	}
	return tx.Commit()
}

// Domain and tenant locks are already held. Projects are monotonically
// allocated per filesystem and never recycled, even across release.
func assignNodeBinding(ctx context.Context, tx *sql.Tx, p sc.NodePool, policy sc.RuntimePolicy, b sc.Binding, now time.Time) error {
	physical, err := p.Admit(policy, b.Amount(), min(b.Limit, policy.Startup), now)
	if err != nil {
		return err
	}
	var project, allocation int64
	err = tx.QueryRowContext(ctx, `UPDATE fugue_storage_node_pools SET allocation_revision=allocation_revision+1,
 next_project=next_project+CASE WHEN $2 THEN 1 ELSE 0 END WHERE domain_id=$1 RETURNING next_project-1,allocation_revision`, p.Domain, b.Reserved == 0).Scan(&project, &allocation)
	if err != nil {
		return err
	}
	var fs, id any
	if b.Reserved == 0 {
		if p.Device.Root != nil && (project < 10000 || project >= 1048576) {
			return sc.Invalid("root directory project range exhausted")
		}
		fs = p.ID
		id = project
	}
	res, err := tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET domain_id=$3,pool_id=$4,node_epoch=$5,project_id=$6
 WHERE volume_id=$1 AND generation=$2 AND layout_version=2 AND domain_id IS NULL AND NOT intent_only`, b.ID, b.Generation, p.Domain, fs, p.Device.Epoch, id)
	if err != nil {
		return mapDBErr(err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return sc.RevisionChanged()
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO fugue_storage_holds(volume_id,generation,operation_id,physical_bytes,domain_id,allocation_revision,inventory_epoch)
 VALUES($1,$2,$3,$4,$5,$6,$7)`, b.ID, b.Generation, b.Operation, physical, p.Domain, allocation, p.Device.Epoch)
	return mapDBErr(err)
}
