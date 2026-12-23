package store

import (
	"context"
	"database/sql"
	"encoding/hex"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
)

// An empty identity reserves the provisioning lane, a PVC UID records creation,
// and the matching PV UID plus a fresh device readback completes materialization.
// Never hold a SQL transaction across a Kubernetes request.
func (s *Store) RecordStorageClaim(ctx context.Context, tenant string, expected sc.Binding, pvc, pv string) (sc.Binding, error) {
	if sc.NodeClass(expected.Class()) {
		return s.recordNodeClaim(ctx, tenant, expected, pvc, pv)
	}
	var zero sc.Binding
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	pool, err := readStoragePoolTx(ctx, tx, tenant, true)
	if err != nil {
		return zero, err
	}
	var b sc.Binding
	for _, item := range pool.Bindings {
		if item.ID == expected.ID && item.Generation == expected.Generation {
			b = item
			break
		}
	}
	if b.ID == "" || b.AppID != expected.AppID || b.State != expected.State || b.Operation != expected.Operation ||
		b.Claim != expected.Claim || b.Amount() != expected.Amount() || (b.State != "active" && b.State != "preparing") ||
		(b.PVC != "" && pvc != b.PVC) || (b.PV != "" && pv != b.PV) || (pv != "" && pvc == "") {
		return zero, sc.RevisionChanged()
	}
	now := time.Now().UTC()
	if b.PV != "" {
		_, err = pool.VerifyBinding(b, now)
		return b, err
	}
	if pool.Evidence == nil {
		return zero, sc.Stale(time.Time{})
	}
	if err := pool.Evidence.Validate(pool.Policy, now); err != nil {
		return zero, err
	}
	// A bound, observed device may have consumed the hold before our
	// controller restarted. Recover its identity without spending it again.
	if pv == "" {
		if _, observed := pool.Evidence.Volume(pvc); !observed {
			if err := pool.CheckProvision(b.Amount()); err != nil {
				return zero, err
			}
		}
	}
	if b.Reserved == 0 {
		if !pool.Evidence.Quota {
			return zero, sc.Stale(pool.Evidence.At)
		}
		// The Hostpath provisioner assigns project IDs by scanning one FS.
		// Serialize first consumption per filesystem, including across restarts.
		res, err := tx.ExecContext(ctx, `UPDATE fugue_storage_pools SET provisioning_claim=$2 WHERE tenant_id=$1 AND (provisioning_claim IS NULL OR provisioning_claim=$2)`, tenant, b.Claim)
		if err != nil {
			return zero, err
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return zero, sc.Reject("storage_operation_active", "another project quota is being prepared", "wait for its binding or inspect retained resources")
		}
	} else if !pool.Evidence.Thick {
		return zero, sc.Stale(pool.Evidence.At)
	}
	if pvc != "" && b.PVC == "" {
		if _, err := tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET pvc_uid=$3 WHERE volume_id=$1 AND generation=$2`, b.ID, b.Generation, pvc); err != nil {
			return zero, mapDBErr(err)
		}
		b.PVC = pvc
	}
	if pv != "" {
		v, err := pool.Evidence.Verify(pool.Policy, pvc, b.Amount(), now)
		if err != nil {
			return zero, err
		}
		b.PV, b.Backend, b.Project = pv, v.Backend, v.Project
		if _, err := tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET pv_uid=$3,backend_id=$4,project_id=nullif($5::bigint,0)
    WHERE volume_id=$1 AND generation=$2`, b.ID, b.Generation, pv, b.Backend, b.Project); err != nil {
			return zero, mapDBErr(err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE fugue_storage_holds SET reflected_at=$3 WHERE volume_id=$1 AND generation=$2 AND reflected_at IS NULL`, b.ID, b.Generation, pool.Evidence.At); err != nil {
			return zero, err
		}
		if err := finishProvisioningTx(ctx, tx, tenant, b.Claim); err != nil {
			return zero, err
		}
	}
	return b, tx.Commit()
}

func finishProvisioningTx(ctx context.Context, tx *sql.Tx, tenant, claim string) error {
	_, err := tx.ExecContext(ctx, `UPDATE fugue_storage_pools SET provisioning_claim=NULL WHERE tenant_id=$1 AND provisioning_claim=$2`, tenant, claim)
	return err
}

// Only the journal executor supplies these facts. The HTTP request cannot
// substitute a PVC name or a user-provided digest for the observed copy result.
type StorageCutover struct {
	Database       *PostgresCutover
	Legacy         *sc.LegacySource
	Source, Target sc.Binding
	CopySHA256     string
}

func (s *Store) CompleteStorageCapacity(expected model.Operation, app model.App, proof StorageCutover) (model.Operation, error) {
	if expected.Type != sc.Action {
		return model.Operation{}, ErrInvalidInput
	}
	message := "storage capacity verified"
	if proof.CopySHA256 != "" {
		message = "verified offline copy sha256=" + proof.CopySHA256 + "; prior generation retained"
	}
	return s.completeOperationGuarded(expected.ID, "", "", message, nil, nil, nil, &operationFinalizationGuard{Operation: expected, App: &app, Storage: &proof})
}

func finalizeStorageCapacityTx(ctx context.Context, tx *sql.Tx, app model.App, op model.Operation, proof StorageCutover) error {
	if op.DesiredSpec == nil || op.ConfigBaseSpec == nil || !finalizationIntentEqual(*op.ConfigBaseSpec, app.Spec) || op.DesiredSpec.PersistentStorage == nil && op.ServiceID == "" {
		return ErrConflict
	}
	if !app.Spec.PersistentStorage.CapacityManaged() {
		return finalizeAdoption(ctx, tx, app, op, proof)
	}
	pool, err := readAppPool(ctx, tx, app, true)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	b, ok := pool.Active(app.ID)
	if !ok || proof.Source != b || storageIntent(app).View(pool, now).Effective.State != "verified" {
		return sc.RevisionChanged()
	}
	target := proof.Target
	if target == b && finalizationIntentEqual(app.Spec, *op.DesiredSpec) {
		return nil
	}
	if app.Spec.Replicas != 0 || app.Status.CurrentReplicas != 0 || target.Operation != op.ID || target.State != "preparing" ||
		target.ID != b.ID || target.Generation <= b.Generation || target.AppID != app.ID || target.PVC == b.PVC {
		return ErrConflict
	}
	digest, err := hex.DecodeString(proof.CopySHA256)
	if err != nil || len(digest) != 32 {
		return ErrConflict
	}
	found := false
	for _, candidate := range pool.Bindings {
		if candidate == target {
			found = true
			break
		}
	}
	ps := op.DesiredSpec.PersistentStorage
	amount, err := parseNewStorage(*op.DesiredSpec)
	if !found || err != nil || amount != target.Amount() || ps.StorageClassName != target.Class() || runtime.PersistentStoragePVCName(app, *ps) != target.Claim {
		return ErrConflict
	}
	if _, err = pool.VerifyBinding(target, now); err != nil {
		return err
	}
	// Retire the source first to preserve the unique active-generation index.
	// Both changes are committed together with the operation and app spec.
	if _, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET state='retained',retained_at=now() WHERE volume_id=$1 AND generation=$2 AND state='active'`, b.ID, b.Generation); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET state='active',delivered_at=CASE WHEN layout_version=2 THEN clock_timestamp() END WHERE volume_id=$1 AND generation=$2 AND state='preparing'`, target.ID, target.Generation)
	return err
}

type StorageReleaseConfirmation struct {
	ID         string `json:"volume_id"`
	Generation int64  `json:"generation"`
	Claim      string `json:"claim_name"`
	PVC        string `json:"pvc_uid,omitempty"`
	PV         string `json:"pv_uid,omitempty"`
	Backend    string `json:"backend_id,omitempty"`
	Project    int64  `json:"project_id,omitempty"`
	Verified   bool   `json:"cleanup_verified"`
	Evidence   string `json:"evidence_reference"`
}

// Enforce a separate, explicit operator attestation even for a failed first
// allocation. Absence from a single scan is never authority to destroy data.
func (s *Store) ConfirmStorageRelease(ctx context.Context, tenant string, r StorageReleaseConfirmation) (sc.Pool, error) {
	var zero sc.Pool
	if !r.Verified || strings.TrimSpace(r.Evidence) == "" || len(r.Evidence) > 256 || r.ID == "" || r.Generation < 1 || r.Claim == "" {
		return zero, ErrInvalidInput
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	if _, err := s.pgGetTenantBillingRecordTx(ctx, tx, tenant, true); err != nil {
		return zero, err
	}
	pool, err := readStoragePoolTx(ctx, tx, tenant, true)
	if err != nil {
		return zero, err
	}
	var state, claim, pvc, pv, backend string
	var project int64
	var since sql.NullTime
	err = tx.QueryRowContext(ctx, `SELECT state,claim_name,coalesce(pvc_uid,''),coalesce(pv_uid,''),coalesce(backend_id,''),coalesce(project_id,0),retained_at
 FROM fugue_storage_bindings WHERE layout_version=1 AND tenant_id=$1 AND volume_id=$2 AND generation=$3 FOR UPDATE`, tenant, r.ID, r.Generation).Scan(&state, &claim, &pvc, &pv, &backend, &project, &since)
	if err != nil {
		return zero, mapDBErr(err)
	}
	if claim != r.Claim || pvc != r.PVC || pv != r.PV || backend != r.Backend || project != r.Project {
		return zero, sc.RevisionChanged()
	}
	if state == "released" {
		return pool, nil
	}
	if state != "retained" || !since.Valid {
		return zero, ErrConflict
	}
	o := pool.Evidence
	if o == nil || !o.Complete || !o.At.After(since.Time) || !o.Quota || !o.Thick {
		return zero, sc.Stale(since.Time)
	}
	if err := o.Validate(pool.Policy, time.Now().UTC()); err != nil {
		return zero, err
	}
	for _, v := range o.Volumes {
		if v.PVC == pvc || v.Backend == backend || project > 0 && v.Project == project {
			return zero, sc.Reject("storage_release_pending", "physical storage is still present", "verify cleanup before releasing this generation")
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET state='released',released_at=now(),release_evidence=$3 WHERE volume_id=$1 AND generation=$2`, r.ID, r.Generation, r.Evidence); err != nil {
		return zero, err
	}
	if err := finishProvisioningTx(ctx, tx, tenant, claim); err != nil {
		return zero, err
	}
	result, err := readStoragePoolTx(ctx, tx, tenant, false)
	if err != nil {
		return zero, err
	}
	return result, tx.Commit()
}
