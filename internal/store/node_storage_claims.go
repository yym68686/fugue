package store

import (
	"context"
	"strings"
	"time"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
)

func sameClaim(a, b sc.Binding) bool {
	return a.ID == b.ID && a.Generation == b.Generation && a.AppID == b.AppID && a.Operation == b.Operation && a.Claim == b.Claim && a.Amount() == b.Amount() &&
		a.Placement.Quota == b.Placement.Quota && a.Placement.Domain == b.Placement.Domain && a.Placement.Epoch == b.Placement.Epoch && a.Class() == b.Class() && a.Project == b.Project && a.State == b.State
}

// Persist the PVC UID before issuing a grant. Only the already-approved
// read-only consumer may run until matching kernel and PV identities arrive.
func (s *Store) recordNodeClaim(ctx context.Context, tenant string, expected sc.Binding, pvc, pv string) (sc.Binding, error) {
	var zero sc.Binding
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	now := time.Now().UTC()
	account := expected.Class() == sc.AccountClass
	if !account && pv != "" && expected.PV == "" && expected.State == "active" {
		if _, _, _, err = s.pgAccrueTenantBillingTx(ctx, tx, tenant, now); err != nil {
			return zero, err
		}
	} else if _, err = s.pgGetTenantBillingRecordTx(ctx, tx, tenant, true); err != nil {
		return zero, err
	}
	readPool := readNodeAppPool
	if account {
		readPool = readAccountAppPool
	}
	pool, err := readPool(ctx, tx, tenant, expected.AppID, true)
	if err != nil {
		return zero, err
	}
	var b sc.Binding
	for _, item := range pool.Bindings {
		if sameClaim(item, expected) {
			b = item
			break
		}
	}
	if b.ID == "" || b.Placement.Domain == "" || b.PVC != "" && b.PVC != pvc || b.PV != "" && b.PV != pv || pv != "" && b.PVC == "" {
		return zero, sc.RevisionChanged()
	}
	p := pool.Node.Pool
	if err := p.Fresh(now); err != nil {
		return zero, err
	}
	if b.PV != "" {
		_, err = pool.VerifyBinding(b, now)
		return b, err
	}
	v, observed := pool.Evidence.Volume(pvc)
	if account {
		member, ok := pool.Node.Members[pvc]
		observed = ok
		v.Backend = member.Backend
	}
	if !observed && !account {
		if b.Reserved == 0 {
			if err = p.CanGrow(sc.BlockUnit); err != nil {
				return zero, err
			}
		} else if err = pool.CheckProvision(b.Amount()); err != nil {
			return zero, err
		}
	}
	if pvc != "" && b.PVC == "" {
		if _, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET pvc_uid=$3
 WHERE volume_id=$1 AND generation=$2 AND layout_version IN (2,3)`, b.ID, b.Generation, pvc); err != nil {
			return zero, mapDBErr(err)
		}
		b.PVC = pvc
	}
	if pv != "" {
		// The controller has now validated the bound PV (including its exact
		// local path and node affinity). Issuing on PVC creation would race WFFC.
		// The hold exists before allocation and survives until reflection.
		// Pin the first PV identity even while the kernel readback is pending.
		var witnessed string
		if err = tx.QueryRowContext(ctx, `UPDATE fugue_storage_holds SET prepared_pv_uid=coalesce(prepared_pv_uid,$3)
 WHERE volume_id=$1 AND generation=$2 AND domain_id=$4 RETURNING prepared_pv_uid`, b.ID, b.Generation, pv, b.Placement.Domain).Scan(&witnessed); err != nil {
			return zero, mapDBErr(err)
		}
		if witnessed != pv {
			return zero, sc.RevisionChanged()
		}
		if b.Reserved == 0 && !observed && b.Placement.Ack == 0 {
			prefix := storageGrantPrefix
			if account {
				prefix = "storagemember"
			}
			if _, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET grant_task_id=$3 WHERE volume_id=$1 AND generation=$2 AND grant_task_id IS NULL AND layout_version IN (2,3)`, b.ID, b.Generation, model.NewID(prefix)); err != nil {
				return zero, err
			}
		}
		if !observed || b.Reserved == 0 && b.Placement.Ack != b.Placement.Revision {
			if err = tx.Commit(); err != nil {
				return zero, err
			}
			return zero, sc.Stale(pool.Evidence.At)
		}
		b.PV = pv
		b.Backend = v.Backend
		if _, err = pool.VerifyBinding(b, now); err != nil {
			return zero, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET pv_uid=$3,backend_id=$4,
 grant_completed_at=CASE WHEN layout_version=3 THEN coalesce(grant_completed_at,clock_timestamp()) ELSE grant_completed_at END,
 delivered_at=CASE WHEN state='active' THEN clock_timestamp() END WHERE volume_id=$1 AND generation=$2 AND layout_version IN (2,3)`, b.ID, b.Generation, pv, b.Backend); err != nil {
			return zero, mapDBErr(err)
		}
		// The exact volume and claim were verified above. A covering allocation
		// revision proves causality. Compare the hold to the database receipt,
		// not a clock on the remote storage device.
		res, err := tx.ExecContext(ctx, `UPDATE fugue_storage_holds h SET reflected_at=d.received_at,reflected_seq=d.published_seq
 FROM fugue_storage_node_pools d WHERE h.volume_id=$1 AND h.generation=$2 AND h.domain_id=d.domain_id AND h.inventory_epoch=d.node_epoch
 AND h.reflected_at IS NULL AND d.published_revision>=h.allocation_revision AND d.received_at>=h.created_at`, b.ID, b.Generation)
		if err != nil {
			return zero, err
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return zero, sc.Stale(pool.Evidence.At)
		}
	}
	return b, tx.Commit()
}

type ReleaseNodeVolume struct {
	Tenant       string                     `json:"tenant_id"`
	Domain       string                     `json:"domain_id"`
	Epoch        string                     `json:"node_epoch"`
	Cleanup      time.Time                  `json:"cleanup_at"`
	Confirmation StorageReleaseConfirmation `json:"confirmation"`
}

// Cleanup is separate from ledger settlement. No PVC, file or quota is
// removed here. An unassigned intent has never authorized any node action.
func (s *Store) ReleaseStorageGeneration(ctx context.Context, req ReleaseNodeVolume) (sc.NodeBinding, error) {
	var result sc.NodeBinding
	r := req.Confirmation
	now := time.Now().UTC()
	if !r.Verified || strings.TrimSpace(r.Evidence) == "" || len(r.Evidence) > 256 || r.ID == "" || r.Generation < 1 || r.Claim == "" || req.Tenant == "" || req.Cleanup.IsZero() {
		return result, ErrInvalidInput
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	// retained_at and grant_completed_at are both recorded by PostgreSQL.
	// Bound an operator's cleanup receipt on the same clock, before any
	// settlement. A later, complete empty device scan is still required.
	var inFuture bool
	if err = tx.QueryRowContext(ctx, `SELECT $1::timestamptz > clock_timestamp()`, req.Cleanup).Scan(&inFuture); err != nil {
		return result, err
	}
	if inFuture {
		return result, ErrInvalidInput
	}
	if _, _, _, err = s.pgAccrueTenantBillingTx(ctx, tx, req.Tenant, now); err != nil {
		return result, err
	}
	prior, err := bindingByGeneration(ctx, tx, req.Tenant, r.ID, r.Generation, false)
	if err != nil {
		return result, err
	}
	var p sc.NodePool
	if prior.pool != "" {
		if p, err = lockNodePool(ctx, tx, prior.pool); err != nil {
			return result, err
		}
	}
	rec, err := bindingByGeneration(ctx, tx, req.Tenant, r.ID, r.Generation, true)
	if err != nil {
		return result, err
	}
	b := rec.b
	if b.Placement.Domain != req.Domain || b.Placement.Epoch != req.Epoch || b.Claim != r.Claim || b.PVC != r.PVC || b.PV != r.PV || b.Project != r.Project || b.Backend != r.Backend || rec.pool != prior.pool {
		return result, sc.RevisionChanged()
	}
	if b.State == "released" {
		var evidence string
		if err = tx.QueryRowContext(ctx, `SELECT release_evidence FROM fugue_storage_bindings WHERE volume_id=$1 AND generation=$2`, r.ID, r.Generation).Scan(&evidence); err != nil {
			return result, err
		}
		if evidence != sc.Digest(req) {
			return result, ErrConflict
		}
		return b.Detail(), nil
	}
	if b.State != "retained" || b.RetainedAt == nil || req.Cleanup.Before(*b.RetainedAt) {
		return result, ErrConflict
	}
	if rec.pool != "" {
		if err = p.Fresh(now); err != nil {
			return result, err
		}
		if !p.Snapshot.At.After(req.Cleanup) || rec.observation != nil {
			return result, sc.Stale(p.Snapshot.At)
		}
		var clear bool
		err = tx.QueryRowContext(ctx, `SELECT d.published_revision=d.allocation_revision AND
 (b.grant_claimed_at IS NULL OR b.grant_completed_at IS NOT NULL AND b.grant_completed_at<=$3)
 AND (b.project_id IS NULL OR b.pvc_uid IS NULL OR b.project_id=ANY(d.cleared_projects))
 AND NOT EXISTS(SELECT 1 FROM fugue_storage_volume_evidence e WHERE e.domain_id=d.domain_id
 AND (e.pvc_uid=b.pvc_uid OR e.observation->>'backend_id'=b.backend_id OR (e.observation->>'project_id')::bigint=b.project_id))
 FROM fugue_storage_node_pools d JOIN fugue_storage_bindings b USING(domain_id)
 WHERE b.volume_id=$1 AND b.generation=$2`, b.ID, b.Generation, req.Cleanup).Scan(&clear)
		if err != nil {
			return result, err
		}
		if !clear {
			return result, ErrConflict
		}
		if _, err = tx.ExecContext(ctx, `UPDATE fugue_storage_holds SET reflected_at=coalesce(reflected_at,$3),reflected_seq=coalesce(reflected_seq,$4)
 WHERE volume_id=$1 AND generation=$2`, b.ID, b.Generation, p.Snapshot.At, p.Sequence); err != nil {
			return result, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE fugue_storage_node_pools SET allocation_revision=allocation_revision+1 WHERE domain_id=$1`, p.Domain); err != nil {
			return result, err
		}
	}
	if _, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET state='released',released_at=clock_timestamp(),release_evidence=$3
 WHERE volume_id=$1 AND generation=$2 AND layout_version IN (2,3)`, b.ID, b.Generation, sc.Digest(req)); err != nil {
		return result, err
	}
	b.State = "released"
	return b.Detail(), tx.Commit()
}
