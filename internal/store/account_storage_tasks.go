package store

import (
	"context"
	"database/sql"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
)

func accountTaskID(id string) bool {
	return strings.HasPrefix(id, "storageaccount_") || strings.HasPrefix(id, "storagemember_")
}

// Claims and completions use the normal updater protocol, but the read models
// are separate. Member commands cannot express a new hard limit.
const accountCommands = `WITH cmd AS (
 SELECT c.id,c.created_at,c.claimed_at,c.reported_at,c.execution_failed,c.quota_id,'quota' kind,
 '' volume,0::bigint generation,'' pvc,c.revision
 FROM fugue_storage_account_changes c WHERE c.completed_at IS NULL
 UNION ALL
 SELECT b.grant_task_id,b.created_at,b.grant_claimed_at,b.grant_completed_at,b.grant_error IS NOT NULL,
 b.account_quota_id,'member',b.volume_id,b.generation,b.pvc_uid,0::bigint
 FROM fugue_storage_bindings b JOIN fugue_storage_holds h USING(volume_id,generation)
 WHERE b.layout_version=3 AND b.state IN ('active','preparing') AND b.pv_uid IS NULL
 AND h.prepared_pv_uid IS NOT NULL AND b.grant_task_id IS NOT NULL
) `
const accountCommandDomain = ` FROM cmd JOIN fugue_storage_account_quotas q ON q.quota_id=cmd.quota_id
 JOIN fugue_storage_node_pools d ON d.domain_id=q.domain_id
 WHERE d.updater_id=$1 AND d.state IN ('ready','draining') AND d.observed_at>=clock_timestamp()-interval '30 seconds'
 AND q.state IN ('active','preparing') AND ((cmd.kind='quota' AND cmd.revision=q.revision AND q.acknowledged_revision<q.revision)
 OR (cmd.kind='member' AND q.state='active' AND q.revision=q.acknowledged_revision AND q.observed_sequence=d.published_seq)) `

func (s *Store) PendingAccountStorage(ctx context.Context, updater string, limit int) ([]model.NodeUpdateTask, error) {
	if limit < 1 || limit > 64 {
		return nil, ErrInvalidInput
	}
	var runtime, node string
	if err := s.db.QueryRowContext(ctx, `SELECT runtime_id,device->>'node_name' FROM fugue_storage_node_pools
 WHERE updater_id=$1 AND (device->'capabilities') ? $2`, updater, sc.AccountTask).Scan(&runtime, &node); err != nil {
		return nil, mapDBErr(err)
	}
	if err := authorizeStorageCapability(ctx, s.db, updater, node, runtime, sc.AccountTask); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, accountCommands+`SELECT cmd.id,cmd.created_at`+accountCommandDomain+`
 AND cmd.reported_at IS NULL AND (cmd.claimed_at IS NULL OR cmd.claimed_at<clock_timestamp()-interval '10 seconds')
 ORDER BY cmd.claimed_at NULLS FIRST,cmd.created_at,cmd.id LIMIT $2`, updater, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	tasks := []model.NodeUpdateTask{}
	for rows.Next() {
		task := model.NodeUpdateTask{Type: sc.AccountTask, Status: model.NodeUpdateTaskStatusPending, NodeUpdaterID: updater}
		if err := rows.Scan(&task.ID, &task.CreatedAt); err != nil {
			return nil, err
		}
		task.UpdatedAt = task.CreatedAt
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

func readAccountTask(ctx context.Context, tx *sql.Tx, updater, id string, p sc.NodePool) (model.NodeUpdateTask, error) {
	t := model.NodeUpdateTask{ID: id, NodeUpdaterID: updater, Type: sc.AccountTask, ClusterNodeName: p.Device.Node, RuntimeID: p.Device.Runtime, Status: model.NodeUpdateTaskStatusPending}
	var kind, quota, volume, pvc string
	var generation, revision, quotaGeneration, project, confirmed, target, inodes int64
	var failed bool
	err := tx.QueryRowContext(ctx, accountCommands+`SELECT cmd.kind,cmd.created_at,cmd.claimed_at,cmd.reported_at,cmd.execution_failed,
 cmd.volume,cmd.generation,cmd.pvc,q.quota_id,q.generation,q.project_id,q.revision,q.confirmed_bytes,q.target_bytes,q.inode_limit`+
		accountCommandDomain+`AND cmd.id=$2 AND q.domain_id=$3`, updater, id, p.Domain).Scan(&kind, &t.CreatedAt, &t.ClaimedAt, &t.CompletedAt, &failed, &volume, &generation, &pvc, &quota, &quotaGeneration, &project, &revision, &confirmed, &target, &inodes)
	if err != nil {
		return t, mapDBErr(err)
	}
	t.UpdatedAt = t.CreatedAt
	if t.ClaimedAt != nil {
		t.Status = model.NodeUpdateTaskStatusRunning
		t.UpdatedAt = *t.ClaimedAt
	}
	if t.CompletedAt != nil {
		t.Status = model.NodeUpdateTaskStatusCompleted
		t.UpdatedAt = *t.CompletedAt
		if failed {
			t.Status = model.NodeUpdateTaskStatusFailed
			t.ErrorMessage = "storage verification failed"
		}
	}
	number := func(n int64) string { return strconv.FormatInt(n, 10) }
	t.Payload = map[string]string{"task_kind": kind, "domain_id": p.Domain, "pool_id": p.ID, "node_epoch": p.Device.Epoch, "node_uid": p.Device.NodeUID,
		"vg_uuid": p.Device.VG, "lv_uuid": p.Device.LV, "filesystem_uuid": p.Device.FS, "quota_id": quota, "quota_generation": number(quotaGeneration), "project_id": number(project), "revision": number(revision)}
	if kind == "quota" {
		t.Payload["target_bytes"] = number(target)
		t.Payload["confirmed_bytes"] = number(confirmed)
		t.Payload["inode_limit"] = number(inodes)
	} else {
		t.Payload["volume_id"] = volume
		t.Payload["generation"] = number(generation)
		t.Payload["pvc_uid"] = pvc
	}
	return t, nil
}

func (s *Store) updateAccountTask(ctx context.Context, updater, id, status string) (model.NodeUpdateTask, error) {
	var t model.NodeUpdateTask
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return t, err
	}
	defer tx.Rollback()
	var pool string
	if err = tx.QueryRowContext(ctx, `SELECT pool_id FROM fugue_storage_node_pools WHERE updater_id=$1`, updater).Scan(&pool); err != nil {
		return t, mapDBErr(err)
	}
	p, err := lockNodePool(ctx, tx, pool)
	if err != nil {
		return t, err
	}
	if !p.Device.AccountOnly() || p.Fresh(time.Now().UTC()) != nil {
		return t, sc.AccountUnavailable("a fresh account device observation is required")
	}
	if err = authorizeStorageCapability(ctx, tx, updater, p.Device.Node, p.Device.Runtime, sc.AccountTask); err != nil {
		return t, err
	}
	t, err = readAccountTask(ctx, tx, updater, id, p)
	if err != nil {
		return t, err
	}
	if t.CompletedAt != nil {
		if status == t.Status {
			return t, nil
		}
		return t, ErrConflict
	}
	member := t.Payload["task_kind"] == "member"
	switch status {
	case model.NodeUpdateTaskStatusRunning:
		if member {
			_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET grant_claimed_at=clock_timestamp() WHERE grant_task_id=$1 AND layout_version=3`, id)
		} else {
			_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_account_changes SET claimed_at=clock_timestamp() WHERE id=$1`, id)
		}
	case model.NodeUpdateTaskStatusCompleted, model.NodeUpdateTaskStatusFailed:
		if t.ClaimedAt == nil {
			return t, ErrConflict
		}
		failed := status == model.NodeUpdateTaskStatusFailed
		if member {
			_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_bindings SET grant_completed_at=clock_timestamp(),
    grant_error=CASE WHEN $2 THEN 'member_verification_failed' ELSE NULL END WHERE grant_task_id=$1 AND layout_version=3`, id, failed)
		} else {
			_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_account_changes SET reported_at=clock_timestamp(),execution_failed=$2 WHERE id=$1`, id, failed)
		}
	default:
		return t, ErrInvalidInput
	}
	if err != nil {
		return t, err
	}
	t, err = readAccountTask(ctx, tx, updater, id, p)
	if err != nil {
		return t, err
	}
	return t, tx.Commit()
}
