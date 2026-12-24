package store

import (
	"fugue/internal/model"
	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
	"regexp"
	"slices"
	"testing"
)

func TestPostgresStorageRescueDeliveryOrder(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	testkit.NoErr(t, testkit.Err(s.db.ExecContext(t.Context(), `
INSERT INTO fugue_node_updaters(id,status,token_prefix,token_hash,created_at,updated_at)
VALUES ('updater','active','test','test',now(),now());
INSERT INTO fugue_node_update_tasks(id,node_updater_id,task_type,status,payload_json,created_at,updated_at)
SELECT id,'updater',kind,'pending',payload::jsonb,now()-age::interval,now()
FROM (VALUES
 ('inventory','report-lvm-localpv-inventory','{}','1 minute'),
 ('overdue','report-image-cache-inventory','{}','31 minutes'),
 ('rescue','expand-lvm-localpv','{}','1 second'),
 ('root','reconcile-root-storage','{}','4 seconds'),
 ('prune','prune-image-cache','{}','11 minutes'),
 ('upgrade','upgrade-node-updater','{}','1 second'),
 ('deploy','replicate-app-image','{"priority":"deploy_blocking"}','1 second'),
 ('memory','reconcile-k3s-agent-memory','{}','3 seconds'),
 ('capacity','refresh-join-config','{"pod_capacity_mode":"resources","dry_run":"true"}','2 seconds'),
 ('refresh','refresh-join-config','{}','1 second'),
 ('policy','reconcile-host-inotify-policy','{}','11 minutes'),
 ('journald','reconcile-host-journald-policy','{}','11 minutes'),
 ('fresh-policy','reconcile-host-inotify-policy','{}','1 minute')) AS f(id,kind,payload,age)`)))
	want := []string{"upgrade", "overdue", "root", "memory", "capacity", "rescue", "deploy", "journald", "policy", "prune", "inventory", "fresh-policy", "refresh"}
	for _, limit := range []int{1, 6, len(want)} {
		tasks := testkit.Must(s.ListPendingNodeUpdateTasks("updater", limit))(t)
		got := make([]string, 0, len(tasks))
		for _, task := range tasks {
			got = append(got, task.ID)
		}
		testkit.Requiref(t, slices.Equal(got, want[:limit]), "PostgreSQL delivery with limit %d: got %v, want %v", limit, got, want[:limit])
	}
	// Poll with another fresh inventory task as each waiting policy and prune
	// completes. New periodic inventory must not starve either recovery class.
	for i, expected := range want[6:9] {
		testkit.NoErr(t, testkit.Err(s.db.ExecContext(t.Context(), `UPDATE fugue_node_update_tasks SET status='completed' WHERE id=ANY($1)`, want[:6+i])))
		testkit.NoErr(t, testkit.Err(s.db.ExecContext(t.Context(), `INSERT INTO fugue_node_update_tasks
(id,node_updater_id,task_type,status,created_at,updated_at)
VALUES ($1,'updater','report-image-cache-inventory','pending',now(),now())`, "inventory-"+expected)))
		tasks, err := s.ListPendingNodeUpdateTasks("updater", 1)
		testkit.Requiref(t, !(err != nil || len(tasks) != 1 || tasks[0].ID != expected), "delivery after replenishing inventory: got %v, want %s: %v", tasks, expected, err)
	}
}

func TestPGListPendingNodeUpdateTasksPromotesOverdueInventory(t *testing.T) {
	t.Parallel()
	db, mock := testkit.Must2(sqlmock.New())(t)
	defer db.Close()
	stateStore := &Store{databaseURL: "postgres://example", db: db, dbReady: true}
	query := regexp.QuoteMeta(`
SELECT id, tenant_id, node_updater_id, machine_id, runtime_id, node_key_id, cluster_node_name, task_type, status, payload_json, result_message, error_message, logs_json, requested_by_type, requested_by_id, created_at, updated_at, claimed_at, completed_at
FROM fugue_node_update_tasks
WHERE node_updater_id = $1 AND status = $2
AND EXISTS (SELECT 1 FROM fugue_node_updaters WHERE id=$1 AND ` + acceptsUpdaterTask + `)
ORDER BY CASE
	WHEN task_type = 'upgrade-node-updater' THEN 0
	WHEN task_type = 'refresh-join-config' AND COALESCE(payload_json->>'pod_capacity_mode', '') <> '' THEN 1
	WHEN task_type IN ('reconcile-k3s-agent-memory','reconcile-edge-host','prepare-edge-host','pair-edge-gateway','operate-edge-host') THEN 1
	WHEN task_type IN ('expand-lvm-localpv','reconcile-root-storage') THEN 1
	WHEN task_type IN ('report-image-cache-inventory', 'report-lvm-localpv-inventory') AND created_at <= $3 THEN 1
	WHEN task_type = 'replicate-app-image' AND COALESCE(payload_json->>'priority', '') = 'deploy_blocking' THEN 2
	WHEN task_type = 'prune-image-cache' AND created_at <= $5 THEN 3
	WHEN task_type IN ('reconcile-host-journald-policy', 'reconcile-host-inotify-policy') AND created_at <= $6 THEN 3
	WHEN task_type IN ('report-image-cache-inventory', 'report-lvm-localpv-inventory') THEN 3
	WHEN task_type IN ('reconcile-host-journald-policy', 'reconcile-host-inotify-policy') THEN 4
	WHEN task_type IN ('prune-image-cache', 'decommission-lvm-localpv') THEN 4
	ELSE 5
END, created_at ASC, id ASC
LIMIT $4
`)
	mock.ExpectQuery(query).WithArgs("nodeupdater_test", model.NodeUpdateTaskStatusPending, sqlmock.AnyArg(), 1, sqlmock.AnyArg(), sqlmock.AnyArg()).WillReturnRows(sqlmock.NewRows([]string{"id", "tenant_id", "node_updater_id", "machine_id", "runtime_id", "node_key_id", "cluster_node_name", "task_type", "status", "payload_json", "result_message", "error_message", "logs_json", "requested_by_type", "requested_by_id", "created_at", "updated_at", "claimed_at", "completed_at"}))
	tasks := testkit.Must(stateStore.ListPendingNodeUpdateTasks("nodeupdater_test", 1))(t)
	testkit.Requiref(t, len(tasks) == 0, "expected no mocked tasks, got %+v", tasks)
	mustNoErr(t, mock.ExpectationsWereMet())
}

func TestHostHeartbeatFencesPreviouslyQueuedClusterTasks(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	testkit.NoErr(t, testkit.Err(s.db.ExecContext(t.Context(), `
 INSERT INTO fugue_node_updaters(id,status,token_prefix,token_hash,created_at,updated_at)
 VALUES ('owner','active','test','test',now(),now());
 INSERT INTO fugue_node_update_tasks(id,node_updater_id,task_type,status,payload_json,created_at,updated_at)
 VALUES ('queued','owner','restart-k3s-agent','pending','{}',now(),now())`)))
	if got := testkit.Must(s.ListPendingNodeUpdateTasks("owner", 1))(t); len(got) != 1 {
		t.Fatal("cluster work missing before migration")
	}
	host := testkit.Must(s.UpdateNodeUpdaterHeartbeat("owner", model.NodeUpdater{Capabilities: []string{"heartbeat", "standalone-host"}}))(t)
	if nodeUpdaterSupportsTask(host, model.NodeUpdateTaskTypeUpgradeUpdater) {
		t.Fatal("host accepted cluster updater replacement")
	}
	if got := testkit.Must(s.ListPendingNodeUpdateTasks("owner", 1))(t); len(got) != 0 {
		t.Fatal("listed stale tasks after migration")
	}
	if job, err := s.ClaimNodeUpdateTask("queued", "owner"); err == nil || job.ID != "" {
		t.Fatal("stale claim accepted")
	}
	var status string
	testkit.NoErr(t, s.db.QueryRowContext(t.Context(), "SELECT status FROM fugue_node_update_tasks WHERE id='queued'").Scan(&status))
	if status != "pending" {
		t.Fatal("blocked claim changed task")
	}
}

func TestHostCapabilityOverridesMixedUpdaterList(t *testing.T) {
	updater := model.NodeUpdater{Capabilities: []string{"standalone-host", "restart-k3s-agent", "upgrade-node-updater"}}
	for _, task := range []string{model.NodeUpdateTaskTypeRestartK3SAgent, model.NodeUpdateTaskTypeUpgradeUpdater} {
		if nodeUpdaterSupportsTask(updater, task) {
			t.Fatalf("standalone updater allowed to run %s", task)
		}
	}
}
