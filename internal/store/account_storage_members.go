package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
)

func validateAccountMember(spec model.AppSpec, actor string) error {
	ps := spec.PersistentStorage
	if actor == model.ActorTypeWorkload {
		return sc.Reject("storage_reservation_forbidden", "child workloads have no workspace storage delegation", "ask the workspace owner to create the member")
	}
	if !ps.AccountStorage() || ps.ValidateCapacityScope() != nil || ps.ClaimName != "" || ps.StorageClassName != "" || !sc.IndependentWriter(spec) ||
		ps.Mode != "" && ps.Mode != model.AppPersistentStorageModeMovableRWO || spec.Postgres != nil {
		return sc.Invalid("workspace storage requires one independent movable RWO writer and no volume size, class, existing claim or managed database")
	}
	return nil
}

// Observe ordinary, unpriced directory mounts without changing the legacy
// outcome. A dry run may find a compatible mount but no delivered quota.
func observeAccountMember(ctx context.Context, tx *sql.Tx, policy sc.RuntimePolicy, app *model.App, actor string, now time.Time) {
	ps := *app.Spec.PersistentStorage
	if ps.StorageSize != "" || ps.StorageReservation != "" || ps.StorageClassName != "" && !ps.DefaultedClass {
		return
	}
	ps.CapacityScope, ps.StorageClassName = model.StorageScopeAccount, ""
	spec := app.Spec
	spec.PersistentStorage = &ps
	reason := "incompatible"
	if validateAccountMember(spec, actor) == nil {
		reason = "unavailable"
		a, err := readAccountQuota(ctx, tx, app.TenantID)
		switch {
		case err != nil:
			reason = "unknown"
		case a.id == "":
			reason = "unconfigured"
		case a.runtime != policy.Runtime:
			reason = "location_mismatch"
		default:
			// Evaluate as enrolled, without persisting a policy change.
			policy.Stage = "explicit"
			if p, err := readNodePool(ctx, tx, a.pool); err == nil {
				c := a.capacity(p, policy, now)
				if c.CanJoin {
					reason = "eligible"
				} else if c.State != "ready" {
					reason = c.State
				}
			}
		}
	}
	slog.InfoContext(ctx, "workspace storage shadow decision", "runtime", policy.Runtime, "revision", policy.Revision, "result", reason)
}

// Called only for a new app or a first deploy, holding the billing lock.
// Nothing in this path can create a quota or request additional bytes.
func enrollAccountMember(ctx context.Context, tx *sql.Tx, app *model.App, actor string, op *model.Operation, now time.Time) error {
	ps := app.Spec.PersistentStorage
	if err := validateAccountMember(app.Spec, actor); err != nil {
		return err
	}
	var rev int64
	if err := tx.QueryRowContext(ctx, `SELECT revision FROM fugue_storage_policies WHERE runtime_id=$1 FOR SHARE`, app.Spec.RuntimeID).Scan(&rev); errors.Is(err, sql.ErrNoRows) {
		return sc.AccountUnavailable("workspace storage is not enabled")
	} else if err != nil {
		return err
	}
	policy, err := readRuntimeStoragePolicy(ctx, tx, app.Spec.RuntimeID)
	if err != nil {
		return err
	}
	a, err := readAccountQuota(ctx, tx, app.TenantID)
	if err != nil {
		return err
	}
	if a.id == "" || a.runtime != app.Spec.RuntimeID || a.state != "active" || !policy.AccountsEnabled(app.TenantID) {
		return sc.AccountUnavailable("no delivered workspace storage is available for this runtime")
	}
	p, err := lockNodePool(ctx, tx, a.pool)
	if err != nil {
		return err
	}
	a, err = readAccountQuota(ctx, tx, app.TenantID)
	if err != nil {
		return err
	}
	c := a.capacity(p, policy, now)
	switch c.State {
	case "full":
		return sc.Reject("storage_account_full", "workspace storage is full", "release space or increase workspace storage")
	case "files_full":
		return sc.Reject("storage_account_files_full", "workspace file count is exhausted", "remove files or contact the operator about the file count")
	case "stale":
		return sc.Stale(time.Time{})
	}
	if !c.CanJoin {
		return sc.AccountUnavailable("the workspace cannot accept a new member at this time")
	}
	e, err := accountPoolExposure(ctx, tx, p)
	if err != nil {
		return err
	}
	if err = p.AdmitAccount(policy, e, 0, 0, now); err != nil {
		return err
	}
	ps.Mode = model.AppPersistentStorageModeMovableRWO
	ps.WriterPolicy = model.AppStorageWriterPolicyExclusive
	if op != nil && op.Type == model.OperationTypeImport {
		return nil
	}
	id, state, operation := model.NewID("vol"), "active", ""
	if op != nil {
		op.ID = model.NewID("op")
		state, operation = "preparing", op.ID
	}
	ps.StorageClassName = sc.AccountClass
	ps.DefaultedClass = false
	ps.ClaimName = "capacity-vol-a3-" + sc.Digest([]any{id, 1})[:32]
	raw, err := json.Marshal(policy)
	if err != nil {
		return err
	}
	var allocation int64
	if err = tx.QueryRowContext(ctx, `UPDATE fugue_storage_node_pools SET allocation_revision=allocation_revision+1
 WHERE domain_id=$1 RETURNING allocation_revision`, a.domain).Scan(&allocation); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO fugue_storage_bindings(tenant_id,app_id,volume_id,generation,state,operation_id,claim_name,
 policy_revision,layout_version,runtime_id,storage_class_name,policy_source,policy_snapshot,domain_id,pool_id,node_epoch,account_quota_id,account_generation)
 VALUES($1,$2,$3,1,$4,$5,$6,$7,3,$8,$9,'account',$10,$11,$12,$13,$14,$15)`,
		a.tenant, app.ID, id, state, operation, ps.ClaimName, policy.Revision, a.runtime, sc.AccountClass, raw, a.domain, a.pool, a.epoch, a.id, a.generation)
	if err != nil {
		return mapDBErr(err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO fugue_storage_holds(volume_id,generation,operation_id,physical_bytes,domain_id,allocation_revision,inventory_epoch)
 VALUES($1,1,$2,0,$3,$4,$5)`, id, operation, a.domain, allocation, a.epoch)
	return mapDBErr(err)
}

func readAccountAppPool(ctx context.Context, tx *sql.Tx, tenant, app string, lock bool) (sc.Pool, error) {
	var out sc.Pool
	a, err := readAccountQuota(ctx, tx, tenant)
	if err != nil {
		return out, err
	}
	if a.state != "active" {
		return out, sc.AccountUnavailable("no verified workspace quota")
	}
	var p sc.NodePool
	if lock {
		p, err = lockNodePool(ctx, tx, a.pool)
		if err == nil {
			a, err = readAccountQuota(ctx, tx, tenant)
		}
	} else {
		p, err = readNodePool(ctx, tx, a.pool)
	}
	if err != nil {
		return out, err
	}
	if !(a.matches(p, a.ack, a.confirmed) || a.matches(p, a.revision, a.target)) {
		return out, sc.Stale(time.Time{})
	}
	stmt := `SELECT b.volume_id,b.generation,b.state,b.operation_id,b.claim_name,coalesce(b.pvc_uid,''),coalesce(b.pv_uid,''),
 coalesce(b.backend_id,''),b.policy_revision,b.policy_snapshot,e.observation FROM fugue_storage_bindings b
 LEFT JOIN fugue_storage_volume_evidence e ON e.domain_id=b.domain_id AND e.pvc_uid=b.pvc_uid AND e.sequence=$4
 WHERE b.tenant_id=$1 AND b.app_id=$2 AND b.account_quota_id=$3 AND b.layout_version=3 AND b.state IN ('active','preparing')`
	if lock {
		stmt += " FOR UPDATE OF b"
	}
	b := sc.Binding{AppID: app, Project: a.project, Placement: sc.Placement{Quota: a.id, Runtime: a.runtime, Domain: a.domain, Pool: a.pool, Epoch: a.epoch, Source: sc.AccountContract, Class: sc.AccountClass}}
	n := &sc.NodeContext{Pool: p}
	var policy, raw []byte
	if err = tx.QueryRowContext(ctx, stmt, tenant, app, a.id, p.Sequence).Scan(&b.ID, &b.Generation, &b.State, &b.Operation, &b.Claim, &b.PVC, &b.PV, &b.Backend, &b.PolicyRevision, &policy, &raw); err != nil {
		return out, mapDBErr(err)
	}
	if err = json.Unmarshal(policy, &n.Policy); err != nil {
		return out, err
	}
	if len(raw) > 0 {
		var m sc.AccountMember
		if err = json.Unmarshal(raw, &m); err != nil {
			return out, err
		}
		n.Members = map[string]sc.AccountMember{b.PVC: m}
	}
	out.Node = n
	out.Policy = p.LegacyPolicy()
	out.Policy.Tenant = tenant
	out.Evidence = p.Snapshot
	out.Bindings = []sc.Binding{b}
	return out, nil
}

// A member is already located by the quota. The scheduler can only confirm
// the exact existing incarnation, never move it or select another domain.
func (s *Store) accountCandidate(ctx context.Context, app model.App, b sc.Binding) (sc.NodePool, error) {
	pool, err := s.AppStoragePool(ctx, app)
	if err != nil {
		return sc.NodePool{}, err
	}
	if !app.Spec.PersistentStorage.AccountStorage() || len(pool.Bindings) != 1 || !sameClaim(pool.Bindings[0], b) || pool.Policy.Runtime != app.Spec.RuntimeID || pool.Bindings[0].Claim != app.Spec.PersistentStorage.ClaimName {
		return sc.NodePool{}, sc.RevisionChanged()
	}
	p := pool.Node.Pool
	return p, p.Fresh(time.Now().UTC())
}

// PopulateAccountMounts reads just the binding proof for the requested apps.
// A stopped app can still have a verified volume and a running replica does
// not prove that its storage is intact. Never copy account counters here.
func (s *Store) PopulateAccountMounts(ctx context.Context, apps []model.App) error {
	var tenants, ids, claims []string
	var positions []int
	for i, app := range apps {
		ps := app.Spec.PersistentStorage
		if !ps.AccountStorage() {
			continue
		}
		apps[i].StorageSummary = &model.AppStorageSummary{CapacityScope: model.StorageScopeAccount, State: "unavailable"}
		positions = append(positions, i)
		tenants = append(tenants, app.TenantID)
		ids = append(ids, app.ID)
		claims = append(claims, ps.ClaimName)
	}
	if len(ids) == 0 {
		return nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT a.ordinal,
 CASE WHEN d.state NOT IN ('ready','draining') OR d.observed_at IS NULL OR d.observed_at < $4 THEN 'unavailable'
      WHEN b.state='preparing' OR b.pv_uid IS NULL THEN 'pending'
      WHEN e.observation->>'backend_id'=b.backend_id AND e.observation->>'volume_id'=b.volume_id
           AND e.observation->>'quota_id'=b.account_quota_id THEN 'bound'
      ELSE 'unavailable' END
 FROM unnest($1::text[],$2::text[],$3::text[]) WITH ORDINALITY AS a(tenant_id,app_id,claim_name,ordinal)
 JOIN fugue_storage_bindings b ON b.tenant_id=a.tenant_id AND b.app_id=a.app_id AND b.claim_name=a.claim_name
 AND b.layout_version=3 AND b.state IN ('active','preparing')
 JOIN fugue_storage_node_pools d ON b.domain_id=d.domain_id AND b.node_epoch=d.node_epoch
 LEFT JOIN fugue_storage_volume_evidence e ON e.domain_id=b.domain_id AND e.pvc_uid=b.pvc_uid AND e.sequence=d.published_seq`, tenants, ids, claims, time.Now().UTC().Add(-sc.FreshFor))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var ordinal int
		var state string
		if err = rows.Scan(&ordinal, &state); err != nil {
			return err
		}
		apps[positions[ordinal-1]].StorageSummary.State = state
	}
	return rows.Err()
}
