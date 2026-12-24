package store

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
)

// Preview uses a read-only billing snapshot. Admission repeats the same quote
// under the existing app -> tenant -> physical domain lock order.
func (s *Store) PreviewStorageAdoption(ctx context.Context, app model.App, source sc.LegacySource, pool string, peak int64) (sc.AdoptionPlan, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return sc.AdoptionPlan{}, err
	}
	defer tx.Rollback()
	v, _, _, err := s.quoteAdoption(ctx, tx, app, source, pool, peak, false)
	return v, err
}

func (s *Store) quoteAdoption(ctx context.Context, tx *sql.Tx, app model.App, source sc.LegacySource, id string, peak int64, lock bool) (sc.AdoptionPlan, sc.NodePool, sc.RuntimePolicy, error) {
	v := sc.AdoptionPlan{At: time.Now().UTC(), Tenant: app.TenantID, App: app.ID, Runtime: app.Spec.RuntimeID, Hash: model.AppSpecSHA256(app.Spec), Source: source, Pool: id, Class: sc.NodeElasticClass, Peak: peak, Downtime: true, Retain: true, RequireRecovery: true, RequireCostReview: true, Blockers: []sc.Blocker{}}
	var pool sc.NodePool
	var policy sc.RuntimePolicy
	finish := func(err error) (sc.AdoptionPlan, sc.NodePool, sc.RuntimePolicy, error) {
		var blocker *sc.Blocker
		if errors.As(err, &blocker) {
			v.Block(blocker)
			err = nil
		}
		return v, pool, policy, err
	}
	v.CheckApp(app)
	if source.Limit <= 0 || source.Limit > sc.MaxCapacity || capacityClaimName(source.Claim) || source.Namespace != runtime.NamespaceForTenant(app.TenantID) {
		return finish(sc.Invalid("verified legacy capacity required"))
	}
	var err error
	limit, owner := source.Limit, app.ID
	if source.ServiceID != "" {
		owner = source.ServiceID
		if _, err = s.adoptionService(ctx, tx, app, source, lock); err != nil {
			return finish(err)
		}
	} else {
		ps := app.Spec.PersistentStorage
		if ps == nil {
			return finish(sc.RevisionChanged())
		}
		size, e := model.ParseStorageBytes(ps.StorageSize)
		if e != nil || size != limit || source.Claim != runtime.PersistentStoragePVCName(app, *ps) || source.Class != ps.StorageClassName {
			return finish(sc.RevisionChanged())
		}
	}
	if v.Peak == 0 {
		v.Peak = limit
	}
	if v.Peak < sc.BlockUnit || v.Peak > limit {
		return finish(sc.Invalid("copy peak must fit the unchanged volume limit"))
	}
	var busy bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_backup_runs WHERE
 (target_app_id=$1 OR app_id=$1 OR ($2<>$1 AND tenant_id=$3 AND target_json->>'service_name'=$4)) AND status IN ('pending','running')) OR
 EXISTS(SELECT 1 FROM fugue_storage_bindings WHERE app_id=$2 AND state<>'released')`, app.ID, owner, app.TenantID, source.Cluster).Scan(&busy); err != nil {
		return finish(err)
	}
	if busy {
		v.Block(sc.Reject("storage_operation_active", "a backup or earlier volume is outstanding", "settle the prior operation and retained target first"))
	}
	if err = requireIdleAppTx(ctx, tx, app.ID); err != nil {
		if !errors.Is(err, ErrConflict) {
			return finish(err)
		}
		v.Block(sc.Reject("storage_operation_active", "another app operation is active", "wait for completion and review again"))
	}
	var bill model.TenantBilling
	var state storeProjection
	if lock {
		bill, state, _, err = s.pgAccrueTenantBillingTx(ctx, tx, app.TenantID, v.At)
	} else {
		bill, err = s.pgGetTenantBillingRecordTx(ctx, tx, app.TenantID, false)
		if err == nil {
			state, err = s.pgLoadTenantBillingStateTx(ctx, tx, app.TenantID)
		}
	}
	if err != nil {
		return finish(err)
	}
	if state.ResourceLedger[app.TenantID].Account {
		return finish(sc.AccountScoped())
	}
	free := remainingStorage(state, bill)
	v.Free = &free
	// The legacy application is stopped, so the replica-based commitment has
	// fallen out of billing. Hold its original rounded authorization until release.
	old := appStorageGibibytes(app.Spec) << 30
	if app.Status.CurrentReplicas == 0 && free < old {
		v.Block(sc.Shortage("storage_budget_exceeded", old, free))
	}
	if id == "" {
		return finish(nil)
	}
	if lock {
		var revision int64
		if err = tx.QueryRowContext(ctx, `SELECT revision FROM fugue_storage_policies WHERE runtime_id=$1 FOR SHARE`, app.Spec.RuntimeID).Scan(&revision); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return finish(sc.RevisionChanged())
			}
			return finish(err)
		}
		pool, err = lockNodePool(ctx, tx, id)
	} else {
		pool, err = readNodePool(ctx, tx, id)
	}
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return finish(sc.Unsupported("target pool is not registered"))
		}
		return finish(err)
	}
	policy, err = readRuntimeStoragePolicy(ctx, tx, v.Runtime)
	if err != nil {
		return finish(err)
	}
	v.PolicyRevision, v.PoolRevision, v.Fingerprint = policy.Revision, pool.Revision, pool.Fingerprint
	if !policy.Select(app.TenantID, true) || !policy.AllowsAdoption(pool.Device) {
		return finish(sc.Unsupported("runtime is not accepting reviewed offline replacements for this workspace"))
	}
	if pool.Device.Node != source.Node || pool.Device.NodeUID != source.UID || pool.Device.Runtime != v.Runtime || pool.Device.AccountOnly() {
		return finish(sc.Unsupported("target must be a distinct verified V2 pool on the source node and runtime"))
	}
	// On a shared root the inventory budgets the full outstanding growth
	// of old volumes until the image is sealed. Only the actual copy must
	// be exclusive. Other devices still require a reclamation receipt.
	database := source.ServiceID != ""
	shared := pool.Device.Root != nil && pool.Device.Root.Sharing != nil
	if database && !shared {
		return finish(sc.Unsupported("database adoption requires a shared directory with independent write grants"))
	}
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_storage_adoptions
 WHERE domain_id=$1 AND failed_at IS NULL AND released_at IS NULL AND (retained_at IS NULL OR NOT $2))`, pool.Domain, shared).Scan(&busy); err != nil {
		return finish(err)
	}
	if busy {
		return finish(sc.Reject("storage_operation_active", "another adoption is copying or retaining its source", "finish acceptance and verify source reclamation before the next copy"))
	}
	logical, _, err := nodeTenantTotals(ctx, tx, app.TenantID)
	if err != nil {
		return finish(err)
	}
	if limit > policy.Logical-logical {
		return finish(sc.Shortage("storage_budget_exceeded", limit, policy.Logical-logical))
	}
	amount := sc.Amount{Limit: limit}
	if _, err = pool.Admit(policy, amount, v.Peak, v.At); err != nil {
		return finish(err)
	}
	if len(v.Blockers) > 0 {
		return finish(nil)
	}
	// Physical copy pressure and tenant authorization have different units.
	// The grant covers the copy including its first quota block and startup.
	available := free - old
	if database {
		// The service already owns a fixed storage entitlement. Its write
		// grant is a subset of that entitlement, not a second charge.
		available = limit
	}
	v.Grant, err = policy.Initial(amount, min(available, pool.GrantRoom(0, 0)), v.Peak-sc.BlockUnit)
	if err != nil {
		return finish(err)
	}
	v.Seal(app.ProjectID)
	return finish(nil)
}

func (s *Store) prepareAdoption(ctx context.Context, tx *sql.Tx, app model.App, op *model.Operation, review sc.Adoption) error {
	if review.Copy != nil || review.Source.SystemID != review.Approval.SystemID {
		return ErrInvalidInput
	}
	c := review.Approval
	if err := c.Validate(time.Now().UTC()); err != nil {
		return err
	}
	v, p, policy, err := s.quoteAdoption(ctx, tx, app, review.Source, c.Pool, c.Peak, true)
	if err != nil {
		return err
	}
	if len(v.Blockers) > 0 {
		return &v.Blockers[0]
	}
	if !v.Executable || c.Digest != v.Digest {
		return sc.RevisionChanged()
	}
	id := model.NewID("vol")
	op.ID = model.NewID("op")
	op.ConfigBaseSpec = cloneAppSpec(&app.Spec)
	op.DesiredSpec = cloneAppSpec(&app.Spec)
	op.TargetRuntimeID = app.Spec.RuntimeID
	source, owner, old := "adoption", app.ID, appStorageGibibytes(app.Spec)<<30
	claim := nodeClaimName(id, 1, sc.Amount{Limit: v.Source.Limit})
	if op.ServiceID != "" {
		claim = sc.PostgresTarget(op.ID) + "-1"
		source, owner, old = sc.PostgresAdoption, op.ServiceID, v.Source.Limit
	} else {
		ps := op.DesiredSpec.PersistentStorage
		ps.StorageClassName, ps.StorageReservation, ps.DefaultedClass, ps.ClaimName = sc.NodeElasticClass, "0", false, claim
	}
	b := sc.Binding{AppID: owner, ID: id, Generation: 1, State: "preparing", Claim: claim, PolicyRevision: policy.Revision, Operation: op.ID, Limit: v.Source.Limit}
	if err = insertNodeBinding(ctx, tx, app.TenantID, b, policy, source, v.Grant, false); err != nil {
		return err
	}
	if err = assignNodeBinding(ctx, tx, p, policy, b, time.Now().UTC()); err != nil {
		return err
	}
	raw, err := json.Marshal(review)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO fugue_storage_adoptions
 (operation_id,tenant_id,app_id,project_id,volume_id,generation,domain_id,source_claim,source_pvc_uid,source_pv_uid,source_bytes,peak_bytes,review,device_digest,pool_revision)
 VALUES($1,$2,$3,$4,$5,1,$6,$7,$8,$9,$10,$11,$12,$13,$14)`,
		op.ID, app.TenantID, app.ID, app.ProjectID, id, p.Domain, v.Source.Claim, v.Source.PVC, v.Source.PV, old, v.Peak, raw, p.Fingerprint, p.Revision)
	return mapDBErr(err)
}

func readAdoption(ctx context.Context, q sqlQueryer, app model.App, operation string) (sc.Adoption, error) {
	var r sc.Adoption
	var raw []byte
	err := q.QueryRowContext(ctx, `SELECT a.review FROM fugue_storage_adoptions a
 JOIN fugue_storage_bindings b ON (a.volume_id,a.generation)=(b.volume_id,b.generation)
 JOIN fugue_storage_node_pools p ON p.domain_id=a.domain_id AND p.domain_id=b.domain_id
 JOIN fugue_storage_policies r ON r.runtime_id=p.runtime_id AND r.revision=b.policy_revision
 WHERE a.operation_id=$1 AND a.tenant_id=$2 AND a.app_id=$3 AND a.project_id=$4 AND a.failed_at IS NULL
 AND a.retained_at IS NULL AND b.state='preparing' AND b.operation_id=a.operation_id AND ((b.policy_source='adoption' AND b.app_id=a.app_id AND a.review->'source'->>'postgres_service_id' IS NULL)
 OR (b.policy_source='postgres_adoption' AND b.app_id=a.review->'source'->>'postgres_service_id'))
 AND p.revision=a.pool_revision AND p.state='ready'`, operation, app.TenantID, app.ID, app.ProjectID).Scan(&raw)
	if err != nil {
		return r, mapDBErr(err)
	}
	if err = json.Unmarshal(raw, &r); err != nil {
		return r, err
	}
	if !r.Source.Retained().Valid() || r.Source.ServiceID != r.Approval.ServiceID || r.Source.SystemID != r.Approval.SystemID {
		return r, sc.RevisionChanged()
	}
	return r, r.Approval.Validate(time.Now().UTC())
}

func (s *Store) StorageAdoption(ctx context.Context, app model.App, operation string) (sc.Adoption, error) {
	return readAdoption(ctx, s.db, app, operation)
}

// Persist the only successful copy before removing the deterministic helper.
// Recovery must resume with the same UID and digest or stop, even on an
// empty volume on which a repeated extraction might otherwise succeed.
func (s *Store) RecordAdoptionCopy(ctx context.Context, op model.Operation, receipt sc.CopyReceipt) error {
	digest, err := hex.DecodeString(receipt.Digest)
	if err != nil || len(digest) != 32 || receipt.PVC == "" || receipt.PV == "" || receipt.PodUID == "" || receipt.Finished.IsZero() || op.Type != sc.Action {
		return ErrInvalidInput
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	result, err := s.db.ExecContext(ctx, `UPDATE fugue_storage_adoptions a SET review=jsonb_set(a.review,'{copy}',$4::jsonb)
 FROM fugue_storage_bindings b,fugue_operations o
 WHERE a.operation_id=$1 AND a.tenant_id=$2 AND a.app_id=$3 AND a.failed_at IS NULL AND a.retained_at IS NULL
 AND (a.review->'copy' IS NULL OR a.review->'copy'=$4::jsonb)
 AND b.operation_id=$1 AND b.state='preparing' AND b.volume_id=a.volume_id AND b.generation=a.generation
 AND b.pvc_uid=$5 AND b.pv_uid=$6 AND o.id=a.operation_id AND o.status='running'
 AND clock_timestamp()<(a.review->'approval'->>'maintenance_ends_at')::timestamptz`, op.ID, op.TenantID, op.AppID, raw, receipt.PVC, receipt.PV)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return sc.RevisionChanged()
	}
	return nil
}

// Submit the new binding and retain the exact unmodified source in the same
// transaction that persists the app spec and terminal operation.
func finalizeAdoption(ctx context.Context, tx *sql.Tx, app model.App, op model.Operation, proof StorageCutover) error {
	if proof.Legacy == nil || app.Spec.Replicas != 0 || app.Status.CurrentReplicas != 0 || op.DesiredSpec.Replicas != 0 {
		return ErrConflict
	}
	owner := app.ID
	if op.ServiceID != "" {
		owner = op.ServiceID
	}
	pool, err := readNodeAppPool(ctx, tx, app.TenantID, owner, true)
	if err != nil {
		return err
	}
	r, err := readAdoption(ctx, tx, app, op.ID)
	if err != nil {
		return err
	}
	t := proof.Target
	digest, err := hex.DecodeString(proof.CopySHA256)
	if err != nil || len(digest) != 32 || r.Source.ServiceID != op.ServiceID || r.Copy == nil || r.Copy.PVC != t.PVC || r.Copy.PV != t.PV || r.Copy.Digest != proof.CopySHA256 || pool.Evidence == nil || !pool.Evidence.At.After(r.Copy.Finished) || !proof.Legacy.Valid() || sc.Digest(r.Source.Retained()) != sc.Digest(*proof.Legacy) || len(pool.Bindings) != 1 || pool.Bindings[0] != t ||
		t.Operation != op.ID || t.Generation != 1 || t.State != "preparing" || t.Class() != sc.NodeElasticClass || t.Limit != r.Source.Limit || t.Reserved != 0 ||
		t.PVC == r.Source.PVC || t.PV == r.Source.PV || pool.Node == nil || !pool.Node.Pool.Attached || pool.Node.Pool.ID != r.Approval.Pool ||
		!pool.Node.Policy.AllowsAdoption(pool.Node.Pool.Device) || pool.Policy.NodeUID != r.Source.UID {
		return sc.RevisionChanged()
	}
	expected := app.Spec.DeepCopy()
	if op.ServiceID == "" {
		ps := expected.PersistentStorage
		ps.ClaimName, ps.StorageClassName, ps.StorageReservation = t.Claim, sc.NodeElasticClass, "0"
		ps.DefaultedClass = false
	} else if t.Claim != sc.PostgresTarget(op.ID)+"-1" || t.Placement.Source != sc.PostgresAdoption {
		return sc.RevisionChanged()
	}
	if !finalizationIntentEqual(expected, *op.DesiredSpec) {
		return sc.RevisionChanged()
	}
	if _, err = pool.VerifyBinding(t, time.Now().UTC()); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE fugue_storage_adoptions SET retained_at=clock_timestamp(),copy_sha256=$2,
 review=jsonb_set(review,'{source,reclaim_policy}','"Retain"'::jsonb)
 WHERE operation_id=$1 AND failed_at IS NULL AND retained_at IS NULL AND device_digest=$3`, op.ID, proof.CopySHA256, pool.Node.Pool.Fingerprint)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return sc.RevisionChanged()
	}
	_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET state='active',delivered_at=clock_timestamp()
 WHERE volume_id=$1 AND generation=1 AND state='preparing'`, t.ID)
	return err
}

// Apply the same app lock on run creation and delayed execution. Otherwise
// a scheduled backup can race the last no-writers check before cutover.
func lockStorageBackup(ctx context.Context, tx *sql.Tx, run model.BackupRun) error {
	if run.Target.Type != model.BackupTargetPersistentStorage {
		return nil
	}
	id := run.Target.AppID
	if id == "" {
		id = run.AppID
	}
	if id == "" || run.AppID != "" && id != run.AppID {
		return ErrInvalidInput
	}
	if err := pgLockAppRowForBackupTx(ctx, tx, id); err != nil {
		return err
	}
	var active bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_storage_bindings WHERE app_id=$1 AND state='preparing')`, id).Scan(&active); err != nil {
		return err
	}
	if active {
		return ErrConflict
	}
	return nil
}
