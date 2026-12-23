package store

import (
	"context"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
)

// The binding is also the durable, single outstanding command for its
// generation. The existing updater claim and complete protocol delivers it
// on an opt-in queue. Completion alone never refunds or activates capacity.
const storageGrantPrefix = "storagegrant"

func IsStorageGrantTask(id string) bool {
	return strings.HasPrefix(id, storageGrantPrefix+"_") || accountTaskID(id)
}

func storageTask(ctx context.Context, q sqlQueryer, id, updater string) (model.NodeUpdateTask, error) {
	var t model.NodeUpdateTask
	var p sc.PoolLimits
	var domain, pool, epoch, uid, fs, volume, pvc, backend, vg, lv string
	var generation, revision, target, confirmed, project int64
	err := q.QueryRowContext(ctx, `SELECT b.grant_task_id,d.updater_id,d.runtime_id,d.device->>'node_name',
 d.domain_id,d.pool_id,d.node_epoch,d.node_uid,d.filesystem_uuid,coalesce(d.vg_uuid,''),coalesce(d.lv_uuid,''),b.volume_id,b.generation,b.pvc_uid,
 coalesce(b.backend_id,''),b.project_id,b.grant_revision,b.target_bytes,b.confirmed_bytes,(d.limits->>'inode_limit')::bigint,
 b.created_at,b.grant_claimed_at,b.grant_completed_at,coalesce(b.grant_error,'')
 FROM fugue_storage_bindings b JOIN fugue_storage_node_pools d ON d.domain_id=b.domain_id
 WHERE b.layout_version=2 AND b.grant_task_id=$1 AND d.updater_id=$2 AND b.state IN ('active','preparing')
 AND b.pvc_uid IS NOT NULL AND d.state IN ('ready','draining') AND d.observed_at>=clock_timestamp()-interval '30 seconds'
 AND b.node_epoch=d.node_epoch`, id, updater).Scan(&t.ID, &t.NodeUpdaterID, &t.RuntimeID, &t.ClusterNodeName,
		&domain, &pool, &epoch, &uid, &fs, &vg, &lv, &volume, &generation, &pvc, &backend, &project, &revision, &target, &confirmed, &p.Inodes,
		&t.CreatedAt, &t.ClaimedAt, &t.CompletedAt, &t.ErrorMessage)
	if err != nil {
		return t, mapDBErr(err)
	}
	if err = authorizeStorageUpdater(ctx, q, updater, t.ClusterNodeName, t.RuntimeID); err != nil {
		return t, err
	}
	t.UpdatedAt = t.CreatedAt
	t.Type = sc.GrantTask
	t.Status = model.NodeUpdateTaskStatusPending
	if t.ClaimedAt != nil {
		t.Status = model.NodeUpdateTaskStatusRunning
		t.UpdatedAt = *t.ClaimedAt
	}
	if t.CompletedAt != nil {
		t.Status = model.NodeUpdateTaskStatusCompleted
		t.UpdatedAt = *t.CompletedAt
		if t.ErrorMessage != "" {
			t.Status = model.NodeUpdateTaskStatusFailed
		}
	}
	number := func(n int64) string { return strconv.FormatInt(n, 10) }
	t.Payload = map[string]string{"domain_id": domain, "pool_id": pool, "node_epoch": epoch, "node_uid": uid, "filesystem_uuid": fs, "vg_uuid": vg, "lv_uuid": lv,
		"volume_id": volume, "generation": number(generation), "pvc_uid": pvc, "project_id": number(project), "grant_revision": number(revision),
		"target_bytes": number(target), "confirmed_bytes": number(confirmed), "inode_limit": number(p.Inodes), "backend_id": backend}
	return t, nil
}

func (s *Store) PendingStorageGrants(ctx context.Context, updater string, limit int) ([]model.NodeUpdateTask, error) {
	if limit < 1 || limit > 64 {
		return nil, ErrInvalidInput
	}
	var node, runtime string
	if err := s.db.QueryRowContext(ctx, `SELECT device->>'node_name',runtime_id FROM fugue_storage_node_pools WHERE updater_id=$1`, updater).Scan(&node, &runtime); err != nil {
		return nil, mapDBErr(err)
	}
	if err := authorizeStorageUpdater(ctx, s.db, updater, node, runtime); err != nil {
		return nil, err
	}
	// Only deliver IDs here. Claim rechecks the exact command and obtains its
	// immutable payload. Lost acknowledgements replay only this same revision.
	rows, err := s.db.QueryContext(ctx, `SELECT b.grant_task_id,b.created_at FROM fugue_storage_bindings b
 JOIN fugue_storage_node_pools d USING(domain_id)
 WHERE b.layout_version=2 AND b.state IN ('active','preparing') AND d.updater_id=$1
 AND d.state IN ('ready','draining') AND d.observed_at>=clock_timestamp()-interval '30 seconds'
 AND b.grant_task_id IS NOT NULL AND b.acknowledged_revision<b.grant_revision
 AND b.grant_completed_at IS NULL AND (b.grant_claimed_at IS NULL OR b.grant_claimed_at<clock_timestamp()-interval '10 seconds')
 ORDER BY b.grant_claimed_at NULLS FIRST,b.created_at,b.volume_id LIMIT $2`, updater, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	tasks := []model.NodeUpdateTask{}
	for rows.Next() {
		task := model.NodeUpdateTask{NodeUpdaterID: updater, Type: sc.GrantTask, Status: model.NodeUpdateTaskStatusPending}
		if err := rows.Scan(&task.ID, &task.CreatedAt); err != nil {
			return nil, err
		}
		task.UpdatedAt = task.CreatedAt
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

func (s *Store) UpdateStorageGrantTask(ctx context.Context, updater, id, status string) (model.NodeUpdateTask, error) {
	if accountTaskID(id) {
		return s.updateAccountTask(ctx, updater, id, status)
	}
	var t model.NodeUpdateTask
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return t, err
	}
	defer tx.Rollback()
	var poolID string
	err = tx.QueryRowContext(ctx, `SELECT d.pool_id FROM fugue_storage_node_pools d JOIN fugue_storage_bindings b USING(domain_id)
 WHERE b.grant_task_id=$1 AND d.updater_id=$2 FOR UPDATE OF d,b`, id, updater).Scan(&poolID)
	if err != nil {
		return t, mapDBErr(err)
	}
	t, err = storageTask(ctx, tx, id, updater)
	if err != nil {
		return t, err
	}
	if t.CompletedAt != nil {
		if t.Status == status {
			return t, nil
		}
		return t, ErrConflict
	}
	switch status {
	case model.NodeUpdateTaskStatusRunning:
		if _, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET grant_claimed_at=clock_timestamp() WHERE grant_task_id=$1`, id); err != nil {
			return t, err
		}
	case model.NodeUpdateTaskStatusCompleted, model.NodeUpdateTaskStatusFailed:
		if t.ClaimedAt == nil {
			return t, ErrConflict
		}
		_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET grant_completed_at=clock_timestamp(),
 grant_error=CASE WHEN $2 THEN 'kernel_readback_failed' ELSE NULL END WHERE grant_task_id=$1`, id, status == model.NodeUpdateTaskStatusFailed)
		if err != nil {
			return t, err
		}
	default:
		return t, ErrInvalidInput
	}
	t, err = storageTask(ctx, tx, id, updater)
	if err != nil {
		return t, err
	}
	return t, tx.Commit()
}

// Consume only exact, fresh readbacks. Growth and reclamation run in new
// transactions after publication. No domain lock is held while finding and
// locking a tenant, even when two nodes request its last bytes concurrently.
func (s *Store) ReconcileStorageGrants(ctx context.Context, domain string, sequence int64) error {
	rows, err := s.db.QueryContext(ctx, `SELECT b.tenant_id,b.app_id,b.volume_id,b.generation,b.policy_source='postgres_adoption' FROM fugue_storage_bindings b
 JOIN fugue_storage_volume_evidence e USING(domain_id,pvc_uid)
 LEFT JOIN fugue_apps a ON a.id=b.app_id AND a.tenant_id=b.tenant_id
 LEFT JOIN fugue_backing_services svc ON b.policy_source='postgres_adoption' AND svc.id=b.app_id AND svc.tenant_id=b.tenant_id
 WHERE (a.id IS NOT NULL OR svc.id IS NOT NULL) AND b.domain_id=$1 AND e.sequence=$2 AND b.layout_version=2 AND b.reservation_bytes=0
 AND b.state IN ('active','preparing') AND e.grant_revision=b.grant_revision AND
 ((b.acknowledged_revision<>b.grant_revision AND b.grant_claimed_at IS NOT NULL) OR
 (b.state='active' AND b.pv_uid IS NOT NULL AND b.acknowledged_revision=b.grant_revision AND (
 (svc.id IS NOT NULL AND b.confirmed_bytes<b.limit_bytes)
 OR (coalesce((a.spec_json->>'replicas')::int,0)>0 AND b.confirmed_bytes<b.limit_bytes
 AND b.confirmed_bytes-(e.observation->>'used_bytes')::bigint<=(b.policy_snapshot->>'trigger_bytes')::bigint)
 OR (a.id IS NOT NULL AND coalesce((a.spec_json->>'replicas')::int,0)=0 AND b.confirmed_bytes>(e.observation->>'used_bytes')::bigint+(b.policy_snapshot->>'startup_bytes')::bigint+4096))))
 ORDER BY (b.acknowledged_revision<>b.grant_revision) DESC,(svc.id IS NOT NULL) DESC, md5(b.volume_id||$2::bigint::text) LIMIT 64`, domain, sequence)
	if err != nil {
		return err
	}
	defer rows.Close()
	type key struct {
		tenant, app, id string
		generation      int64
		database        bool
	}
	keys := []key{}
	for rows.Next() {
		var k key
		if err = rows.Scan(&k.tenant, &k.app, &k.id, &k.generation, &k.database); err != nil {
			return err
		}
		keys = append(keys, k)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for _, k := range keys {
		if err = s.reconcileStorageGrant(ctx, k.tenant, k.app, k.id, k.generation, sequence, k.database); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) reconcileStorageGrant(ctx context.Context, tenant, appID, id string, generation, sequence int64, database bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var app model.App
	var service model.BackingService
	if database {
		service, err = s.pgGetBackingServiceTx(ctx, tx, appID, true)
		if err != nil {
			return err
		}
		if isDeletedBackingService(service) || service.TenantID != tenant || !isManagedPostgresService(service) || service.Spec.Postgres == nil {
			return nil
		}
	} else {
		app, err = s.pgGetAppTx(ctx, tx, appID, true)
		if err != nil {
			return err
		}
		if isDeletedApp(app) || app.TenantID != tenant {
			return nil
		}
	}
	bill, err := s.pgGetTenantBillingRecordTx(ctx, tx, tenant, true)
	if err != nil {
		return err
	}
	rec, err := bindingByGeneration(ctx, tx, tenant, id, generation, false)
	if err != nil {
		return err
	}
	p, err := lockNodePool(ctx, tx, rec.pool)
	if err != nil {
		return err
	}
	if p.Sequence != sequence || p.Fresh(time.Now().UTC()) != nil {
		return nil
	}
	rec, err = bindingByGeneration(ctx, tx, tenant, id, generation, true)
	if err != nil {
		return err
	}
	b, m, v := rec.b, rec.b.Placement, rec.observation
	if database != (m.Source == sc.PostgresAdoption) || b.AppID != appID || b.Reserved != 0 || v == nil || v.Used == nil || v.Project != b.Project || v.Limit != m.Target || b.State != "active" && b.State != "preparing" {
		return nil
	}
	if m.Ack != m.Revision {
		res, err := tx.ExecContext(ctx, `UPDATE fugue_storage_bindings b SET confirmed_bytes=b.target_bytes,acknowledged_revision=b.grant_revision,
 grant_completed_at=coalesce(grant_completed_at,clock_timestamp()),grant_error=NULL
 FROM fugue_storage_volume_evidence e WHERE b.volume_id=$1 AND b.generation=$2 AND b.grant_claimed_at IS NOT NULL
 AND e.domain_id=b.domain_id AND e.pvc_uid=b.pvc_uid AND e.grant_revision=b.grant_revision AND e.sequence=$3`, id, generation, sequence)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return sc.RevisionChanged()
		}
		return tx.Commit()
	}
	if b.State != "active" || b.PV == "" || b.Backend != v.Backend || p.State != "ready" && p.State != "draining" {
		return nil
	}
	var target int64
	policy := rec.policy
	if !database {
		if held, err := appMutationHeldTx(ctx, tx, appID); err != nil || held {
			return err
		}
		if err = requireIdleAppTx(ctx, tx, appID); err != nil {
			if err == ErrConflict {
				return nil
			}
			return err
		}
	}
	if database {
		pg := service.Spec.Postgres
		if pg.StorageClassName != b.Class() || pg.ServiceName+"-1" != b.Claim || pg.Suspended || pg.PrimaryNodeName != p.Device.Node ||
			p.CanGrow(sc.BlockUnit) != nil {
			return nil
		}
		// Prefer already billed database space before issuing more app
		// windows. WAL can grow faster than the polling interval. Raising a
		// project ceiling consumes grant room, never preallocates data blocks.
		policy.Window = b.Limit
		target, err = policy.Grant(b.Limit, *v.Used, m.Confirmed, p.GrantRoom(b.Project, m.Confirmed), 0)
	} else if app.Spec.Replicas == 0 {
		// The dedicated-volume writer scan is not suitable on the host
		// filesystem. Retain and charge the last confirmed grant on stop.
		if p.Device.Root != nil {
			return nil
		}
		// The executor also requires no writer mounts and a synced, covered usage
		// sample. Re-starts are fenced by PendingDecrease until readback arrives.
		if app.Status.CurrentReplicas != 0 {
			return nil
		}
		target, err = policy.Reclaim(*v.Used, m.Confirmed)
	} else {
		if m.Confirmed-*v.Used > policy.Trigger || m.Confirmed >= b.Limit || p.CanGrow(sc.BlockUnit) != nil {
			return nil
		}
		state, loadErr := s.pgLoadTenantBillingStateTx(ctx, tx, tenant)
		if loadErr != nil {
			return loadErr
		}
		free := min(remainingStorage(state, bill), p.GrantRoom(b.Project, m.Confirmed))
		target, err = policy.Grant(b.Limit, *v.Used, m.Confirmed, free, 0)
	}
	if err != nil {
		return err
	}
	if target == m.Confirmed {
		return nil
	}
	_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET target_bytes=$3,grant_revision=grant_revision+1,grant_task_id=$4,
 grant_claimed_at=NULL,grant_completed_at=NULL,grant_error=NULL WHERE volume_id=$1 AND generation=$2`, id, generation, target, model.NewID(storageGrantPrefix))
	if err != nil {
		return err
	}
	return tx.Commit()
}
