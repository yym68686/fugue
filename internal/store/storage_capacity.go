package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
)

func capacityClaimName(name string) bool {
	return strings.HasPrefix(runtime.NormalizePersistentStorageClaimName(name), "capacity-vol-")
}

func parseNewStorage(spec model.AppSpec) (sc.Amount, error) {
	if ps := spec.PersistentStorage; ps.AccountStorage() {
		return sc.Amount{}, ps.ValidateCapacityScope()
	}
	return sc.Parse(storageIntent(model.App{Spec: spec}).Desired)
}
func storageIntent(app model.App) sc.Intent {
	v := sc.Intent{App: app.ID, Hash: model.AppSpecSHA256(app.Spec), Runtime: app.Spec.RuntimeID, Stopped: app.Spec.Replicas == 0 && app.Status.CurrentReplicas == 0}
	if ps := app.Spec.PersistentStorage; ps != nil {
		v.Desired = sc.Spec{Size: ps.StorageSize, Reservation: ps.StorageReservation}
		if v.Desired.Size == "" && !ps.AccountStorage() {
			v.Desired.Size = model.DefaultManagedWorkspaceStorageSize
		}
		v.Claim = ps.ClaimName
		v.Class = ps.StorageClassName
		v.Mode = ps.Mode
	}
	return v
}

// StorageCapacityUsage reads one inventory for all enrolled apps in a tenant.
// Ordinary apps require no extra query, including during a rolling upgrade.
func (s *Store) StorageCapacityUsage(ctx context.Context, apps []model.App) (map[string]sc.Effective, error) {
	groups := map[string]map[string]sc.Intent{}
	for _, app := range apps {
		ps := app.Spec.PersistentStorage
		if ps == nil || ps.StorageReservation == "" || sc.NodeClass(ps.StorageClassName) {
			continue
		}
		if groups[app.TenantID] == nil {
			groups[app.TenantID] = map[string]sc.Intent{}
		}
		groups[app.TenantID][app.ID] = storageIntent(app)
	}
	result := map[string]sc.Effective{}
	if err := nodeStorageUsage(ctx, s.db, apps, result); err != nil {
		return nil, err
	}
	for tenant, intents := range groups {
		pool, err := s.StoragePool(ctx, tenant)
		if err != nil {
			return nil, err
		}
		for id, usage := range pool.Usage(intents, time.Now().UTC()) {
			result[id] = usage
		}
	}
	return result, nil
}

func (s *Store) StorageCapacity(ctx context.Context, app model.App, r sc.Request) (sc.View, error) {
	if app.Spec.PersistentStorage.AccountStorage() {
		return sc.View{}, sc.AccountScoped()
	}
	if app.Spec.PersistentStorage == nil {
		return sc.View{}, ErrNotFound
	}
	i := storageIntent(app)
	if i.Desired.Reservation == "" {
		return sc.Preview(i, sc.Pool{}, r, time.Now().UTC())
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return sc.View{}, err
	}
	defer tx.Rollback()
	p, err := readAppPool(ctx, tx, app, false)
	if err != nil {
		return sc.View{}, err
	}
	if r.Size != "" || r.Reservation != "" || p.Node != nil {
		bill, err := s.pgGetTenantBillingRecordTx(ctx, tx, app.TenantID, false)
		if err != nil {
			return sc.View{}, err
		}
		state, err := s.pgLoadTenantBillingStateTx(ctx, tx, app.TenantID)
		if err != nil {
			return sc.View{}, err
		}
		i.BudgetFree = remainingStorage(state, bill)
		if p.Node != nil {
			if err := fillNodeBudget(ctx, tx, p.Node, bill, state); err != nil {
				return sc.View{}, err
			}
			cap, err := tenantNodeCapacity(ctx, tx, bill, state)
			if err != nil {
				return sc.View{}, err
			}
			p.Node.Budget = &cap.Budget
		}
	}
	return sc.Preview(i, p, r, time.Now().UTC())
}

// Resolve only a new platform-owned volume. The caller must hold the billing
// row before taking a pool lock. No policy change can reclassify a bound PVC.
func enrollStorageTx(ctx context.Context, tx *sql.Tx, app *model.App, bill model.TenantBilling, state *storeProjection, actor string, op *model.Operation, now time.Time) error {
	ps := app.Spec.PersistentStorage
	if ps == nil {
		return nil
	}
	if capacityClaimName(ps.ClaimName) {
		return sc.Unsupported("capacity claim names belong to their enrolled volume")
	}
	if state.ResourceLedger[app.TenantID].Account {
		budget, _ := storageTotals(*state, bill)
		if blocker := accountBudgetBlocker(budget, bill.ManagedImageStorageGibibytes); blocker != nil {
			return blocker
		}
	}
	if ps.AccountStorage() {
		return enrollAccountMember(ctx, tx, app, actor, op, now)
	}
	if ps.ValidateCapacityScope() != nil {
		return sc.Invalid("invalid capacity scope or class")
	}
	explicit := ps.StorageReservation != ""
	class := strings.TrimSpace(ps.StorageClassName)
	managed := sc.ManagedClass(class)
	if !explicit && !managed && !ps.DefaultedClass && class != "" {
		return nil
	}
	if ps.ClaimName != "" || ps.SharedSubPath != "" || ps.StoragePath != "" || model.AppPersistentStorageSpecUsesSharedProjectRWX(ps) {
		if explicit || managed {
			return sc.Unsupported("only independent platform-owned volumes can use managed capacity")
		}
		return nil
	}
	if selected, err := enrollNodeStorage(ctx, tx, app, bill, state, actor, op, now); selected || err != nil {
		return err
	}
	if !explicit && managed {
		// An explicitly chosen managed class carries its approved default.
		// A pinned legacy class never participates in this resolution.
		ps.StorageReservation = "0"
		if class == sc.FullClass {
			ps.StorageReservation = sc.Quantity(storageIntent(*app).Desired.Size)
		}
		explicit = true
	}
	if !explicit && state.StorageCommitments[app.TenantID] == 0 {
		return nil
	}
	if explicit {
		if _, err := sc.Parse(storageIntent(*app).Desired); err != nil {
			return err
		}
	}
	p, err := readStoragePoolTx(ctx, tx, app.TenantID, true)
	if errors.Is(err, ErrNotFound) {
		if !explicit {
			return nil
		}
		return sc.Unsupported("no storage pool is enrolled for this tenant")
	}
	if err != nil {
		return err
	}
	if !explicit && (!p.Policy.DefaultElastic || !p.Policy.Enabled || p.Policy.Runtime != app.Spec.RuntimeID) {
		return nil
	}
	if p.Policy.Runtime != app.Spec.RuntimeID {
		return sc.Unsupported("no enrolled storage pool at this runtime")
	}
	if app.Spec.Replicas > 1 || app.Spec.Failover != nil || model.AppSpecVolumeReplicationEnabled(app.Spec) {
		return sc.Unsupported("replicated capacity needs per-replica placement evidence")
	}
	if !explicit {
		ps.StorageReservation = "0"
	}
	a, err := sc.Parse(storageIntent(*app).Desired)
	if err != nil {
		return err
	}
	if class != "" && !ps.DefaultedClass && class != a.Class() {
		return sc.Reject("storage_class_incompatible", "pinned class cannot enforce the requested reservation", "omit the storage class for new managed storage")
	}
	if actor == model.ActorTypeWorkload && a.Reserved != 0 {
		return sc.Reject("storage_reservation_forbidden", "child workloads cannot purchase independent capacity", "use a tenant resource administrator")
	}
	ps.StorageSize = string(sc.Canonical(a.Limit))
	ps.StorageReservation = sc.Canonical(a.Reserved)
	ps.StorageClassName = a.Class()
	ps.DefaultedClass = false
	if ps.Mode == "" {
		ps.Mode = model.AppPersistentStorageModeMovableRWO
	}
	peak, err := p.Authorize(a, now)
	if err != nil {
		return err
	}
	free := remainingStorage(*state, bill)
	if a.Reserved > free {
		return sc.Shortage("storage_budget_exceeded", a.Reserved, free)
	}
	// The normalized build request is serialized before deploy. Resolve
	// unpinned defaults now so JSON cannot turn a server default into a
	// user pin. Deploy will re-authorize the selected class under lock.
	if op != nil && op.Type == model.OperationTypeImport {
		return nil
	}
	id := model.NewID("vol")
	ps.ClaimName = runtime.NormalizePersistentStorageClaimName("capacity-" + id + "-1")
	b := sc.Binding{AppID: app.ID, ID: id, Generation: 1, PolicyRevision: p.Policy.Revision, Limit: a.Limit, Reserved: a.Reserved, State: "active", Claim: runtime.PersistentStoragePVCName(*app, *ps)}
	if op != nil {
		op.ID = model.NewID("op")
		b.State = "preparing"
		b.Operation = op.ID
	}
	if err := insertStorageBindingTx(ctx, tx, app.TenantID, b, peak); err != nil {
		return err
	}
	// Include this admission in the same CPU + memory + storage cap check.
	return state.loadResourceLedger(ctx, tx, []string{app.TenantID})
}

func firstStorageDeploy(op model.Operation) bool {
	return op.Type == model.OperationTypeDeploy && op.ConfigBaseSpec != nil && op.ConfigBaseSpec.PersistentStorage == nil &&
		op.DesiredSpec != nil && op.DesiredSpec.PersistentStorage.CapacityManaged()
}

// An import builds an image. Only its subsequent deploy can grant a new volume.
func (s *Store) prepareFirstStorageTx(ctx context.Context, tx *sql.Tx, app model.App, op *model.Operation) error {
	ps := op.DesiredSpec.PersistentStorage
	if capacityClaimName(ps.ClaimName) {
		return sc.NeedsAction()
	}
	if !ps.CapacityManaged() && ps.StorageClassName != "" && !ps.DefaultedClass && !sc.ManagedClass(ps.StorageClassName) {
		return nil
	}
	now := time.Now().UTC()
	billing, state, _, err := s.pgAccrueTenantBillingTx(ctx, tx, app.TenantID, now)
	if err != nil {
		return err
	}
	desired := app
	desired.Spec = op.DesiredSpec.DeepCopy()
	if err := enrollStorageTx(ctx, tx, &desired, billing, &state, op.RequestedByType, op, now); err != nil {
		return err
	}
	if !desired.Spec.PersistentStorage.CapacityManaged() {
		return nil
	}
	op.DesiredSpec = &desired.Spec
	if op.Type == model.OperationTypeImport {
		return nil
	}
	return requireIdleAppTx(ctx, tx, app.ID)
}

func activateFirstStorageTx(ctx context.Context, tx *sql.Tx, app model.App, op model.Operation) error {
	desired := app
	desired.Spec = *op.DesiredSpec
	p, err := readAppPool(ctx, tx, desired, true)
	if err != nil {
		return err
	}
	ps := op.DesiredSpec.PersistentStorage
	for _, b := range p.Bindings {
		if b.AppID != app.ID || b.Operation != op.ID || b.State != "preparing" || b.Generation != 1 || b.Claim != ps.ClaimName {
			continue
		}
		a, err := parseNewStorage(*op.DesiredSpec)
		if err != nil || a != b.Amount() || ps.StorageClassName != b.Class() || op.DesiredSpec.RuntimeID != p.Policy.Runtime {
			return sc.RevisionChanged()
		}
		if op.DesiredSpec.Replicas > 0 {
			if _, err := p.VerifyBinding(b, time.Now().UTC()); err != nil {
				return err
			}
		}
		_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET state='active',delivered_at=CASE WHEN layout_version IN (2,3) AND pv_uid IS NOT NULL THEN clock_timestamp() END WHERE volume_id=$1 AND generation=$2`, b.ID, b.Generation)
		return err
	}
	return sc.RevisionChanged()
}

func insertStorageBindingTx(ctx context.Context, tx *sql.Tx, tenant string, b sc.Binding, physical int64) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO fugue_storage_bindings
 (tenant_id,app_id,volume_id,generation,state,limit_bytes,reservation_bytes,operation_id,claim_name,policy_revision)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, tenant, b.AppID, b.ID, b.Generation, b.State, b.Limit, b.Reserved, b.Operation, b.Claim, b.PolicyRevision); err != nil {
		return mapDBErr(err)
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO fugue_storage_holds(volume_id,generation,operation_id,physical_bytes)
 VALUES($1,$2,$3,$4)`, b.ID, b.Generation, b.Operation, physical)
	return mapDBErr(err)
}

func (s *Store) CreateStorageCapacityAction(op model.Operation, r sc.Request, expected, scope, key, hash string) (model.Operation, error) {
	if op.Type != sc.Action || op.DesiredSpec != nil || len(expected) != 64 || key == "" || len(key) > 200 || scope == "" || hash == "" || op.RequestedByType == model.ActorTypeWorkload {
		return model.Operation{}, ErrInvalidInput
	}
	op, _, err := s.createOperationWithPolicy(op, operationCreatePolicy{ExpectedAppSpecHash: expected, StorageCapacity: &r, IdempotencyScope: scope, IdempotencyKey: key, RequestHash: hash})
	return op, err
}

func (s *Store) prepareStorageCapacityTx(ctx context.Context, tx *sql.Tx, app model.App, op *model.Operation, req *sc.Request) error {
	if app.Spec.PersistentStorage.AccountStorage() {
		return sc.AccountScoped()
	}
	if req == nil || op.DesiredSource != nil || op.DesiredOriginSource != nil {
		return ErrInvalidInput
	}
	if req.Adoption != nil {
		if op.ServiceID != req.Adoption.Source.ServiceID || op.ServiceID != req.Adoption.Approval.ServiceID {
			return sc.RevisionChanged()
		}
		return s.prepareAdoption(ctx, tx, app, op, *req.Adoption)
	}
	if app.Spec.PersistentStorage == nil || op.ServiceID != "" {
		return ErrInvalidInput
	}
	i := storageIntent(app)
	if i.Desired.Reservation == "" {
		return sc.Unsupported("existing unverified claim cannot be changed without adoption")
	}
	now := time.Now().UTC()
	bill, state, _, err := s.pgAccrueTenantBillingTx(ctx, tx, app.TenantID, now)
	if err != nil {
		return err
	}
	p, err := readAppPool(ctx, tx, app, true)
	if err != nil {
		return err
	}
	if p.Node != nil {
		if err := fillNodeBudget(ctx, tx, p.Node, bill, state); err != nil {
			return err
		}
	}
	i.BudgetFree = remainingStorage(state, bill)
	view, err := sc.Preview(i, p, *req, now)
	if err != nil {
		return err
	}
	if err := view.Confirm(*req); err != nil {
		return err
	}
	target := app.Spec.DeepCopy()
	op.ConfigBaseSpec = cloneAppSpec(&app.Spec)
	op.DesiredSpec = &target
	op.TargetRuntimeID = app.Spec.RuntimeID
	op.ID = model.NewID("op")
	if view.Plan.Action == "no_change" {
		return nil
	}
	b, _ := p.Active(app.ID)
	a, err := sc.Parse(view.Plan.Target)
	if err != nil {
		return err
	}
	ps := target.PersistentStorage
	ps.StorageSize = view.Plan.Target.Size
	ps.StorageReservation = view.Plan.Target.Reservation
	ps.StorageClassName = a.Class()
	var generation int64
	if err := tx.QueryRowContext(ctx, `SELECT max(generation)+1 FROM fugue_storage_bindings WHERE volume_id=$1`, b.ID).Scan(&generation); err != nil {
		return err
	}
	if p.Node != nil {
		ps.StorageClassName = a.NodeClass()
		ps.ClaimName = nodeClaimName(b.ID, generation, a)
	} else {
		ps.ClaimName = runtime.NormalizePersistentStorageClaimName(fmt.Sprintf("capacity-%s-%d", b.ID, generation))
	}
	next := sc.Binding{AppID: app.ID, ID: b.ID, State: "preparing", Generation: generation, PolicyRevision: p.Policy.Revision, Operation: op.ID, Claim: ps.ClaimName, Limit: a.Limit, Reserved: a.Reserved}
	if p.Node != nil {
		next.PolicyRevision = p.Node.Policy.Revision
		if err := insertNodeBinding(ctx, tx, app.TenantID, next, p.Node.Policy, "replacement", view.Plan.Tenant, false); err != nil {
			return err
		}
		return assignNodeBinding(ctx, tx, p.Node.Pool, p.Node.Policy, next, now)
	}
	return insertStorageBindingTx(ctx, tx, app.TenantID, next, view.Plan.Parent)
}

// This guard is shared by import/deploy/rollback, not just the PATCH handler.
func preserveStorageContract(app model.App, op *model.Operation) error {
	current := app.Spec.PersistentStorage
	if current.CapacityManaged() {
		if op.Type == model.OperationTypeMigrate || op.Type == model.OperationTypeFailover {
			return sc.Unsupported("moving an enrolled volume needs a compatible destination and retained source")
		}
		if op.Type == model.OperationTypeScale && op.DesiredReplicas != nil && *op.DesiredReplicas > 1 {
			return ErrInvalidInput
		}
	}
	if op.DesiredSpec == nil || op.Type == sc.Action {
		return nil
	}
	next := op.DesiredSpec.PersistentStorage
	if !current.CapacityManaged() {
		if next != nil && (next.CapacityManaged() || sc.ManagedClass(next.StorageClassName) || capacityClaimName(next.ClaimName)) {
			return sc.NeedsAction()
		}
		return nil
	}
	if next == nil || current.AccountStorage() && !sc.IndependentWriter(*op.DesiredSpec) || op.DesiredSpec.Replicas > 1 || op.DesiredSpec.RuntimeID != app.Spec.RuntimeID || op.DesiredSpec.Failover != nil || model.AppSpecVolumeReplicationEnabled(*op.DesiredSpec) {
		return sc.NeedsAction()
	}
	return PreserveEnrolledStorage(current, next)
}

// PreserveEnrolledStorage merges fields an old client omits, then compares
// immutable capacity and binding intent before any side effect.
func PreserveEnrolledStorage(current, next *model.AppPersistentStorageSpec) error {
	if next == nil || !current.CapacityManaged() {
		return sc.NeedsAction()
	}
	if next.Mode == "" {
		next.Mode = current.Mode
	}
	if next.StorageReservation == "" {
		next.StorageReservation = current.StorageReservation
	}
	if next.StorageSize == "" {
		next.StorageSize = current.StorageSize
	}
	if next.StorageClassName == "" || next.DefaultedClass {
		next.StorageClassName = current.StorageClassName
		next.DefaultedClass = false
	}
	if next.ClaimName == "" {
		next.ClaimName = current.ClaimName
	}
	if next.CapacityScope == "" {
		next.CapacityScope = current.CapacityScope
	}
	if next.CapacityScope != current.CapacityScope {
		return sc.NeedsAction()
	}
	if current.AccountStorage() {
		if next.WriterPolicy == "" {
			next.WriterPolicy = current.WriterPolicy
		}
		if next.ValidateCapacityScope() != nil || next.WriterPolicy != current.WriterPolicy || next.Mode != current.Mode || next.StorageClassName != current.StorageClassName || next.ClaimName != current.ClaimName {
			return sc.NeedsAction()
		}
		return nil
	}
	size, err := sc.Bytes(next.StorageSize)
	if err != nil {
		return err
	}
	if sc.Canonical(size) != sc.Quantity(current.StorageSize) || next.StorageReservation != current.StorageReservation || next.StorageClassName != current.StorageClassName ||
		next.ClaimName != current.ClaimName || next.Mode != current.Mode || next.ResetToken != current.ResetToken || next.SharedSubPath != current.SharedSubPath || next.StoragePath != current.StoragePath {
		return sc.NeedsAction()
	}
	next.StorageSize = current.StorageSize
	return nil
}
