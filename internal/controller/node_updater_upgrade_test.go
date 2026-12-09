package controller

import (
	"context"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestReconcileNodeUpdaterVersionsSchedulesUpgradeOnce(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Node Updater Upgrade Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	for _, item := range []struct {
		node    string
		version string
	}{
		{"worker-old", "v12"},
		{"worker-current", model.NodeUpdaterCurrentVersion},
		{"worker-future", "v99"},
	} {
		if _, _, err := stateStore.EnrollNodeUpdater(nodeSecret, item.node, "https://"+item.node+".example.com", nil, "machine-"+item.node, "fingerprint-"+item.node, item.version, "join-v10", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypeUpgradeUpdater}); err != nil {
			t.Fatalf("enroll updater %s: %v", item.node, err)
		}
	}
	svc := &Service{Store: stateStore}
	mustNoErr(t, svc.reconcileNodeUpdaterVersions(context.Background()))
	mustNoErr(t, svc.reconcileNodeUpdaterVersions(context.Background()))
	tasks, err := stateStore.ListNodeUpdateTasks("", true, "", model.NodeUpdateTaskStatusPending)
	mustNoErr(t, err)
	testkit.Requiref(t, len(tasks) == 1, "expected one upgrade task, got %+v", tasks)
	task := tasks[0]
	testkit.Requiref(t, !(task.Type != model.NodeUpdateTaskTypeUpgradeUpdater || task.ClusterNodeName != "worker-old"), "unexpected upgrade task: %+v", task)
	testkit.Requiref(t, !(task.Payload["target_version"] != model.NodeUpdaterCurrentVersion || task.RequestedByID != "fugue-controller/node-updater-upgrade"), "unexpected upgrade payload/requester: %+v", task)
}

func TestControllerNodeUpdaterNeedsUpgrade(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		current string
		target  string
		want    bool
	}{
		{name: "older", current: "v13", target: "v14", want: true},
		{name: "same", current: "v14", target: "v14", want: false},
		{name: "future", current: "v15", target: "v14", want: false},
		{name: "empty", current: "", target: "v14", want: true},
		{name: "unknown", current: "legacy", target: "v14", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := controllerNodeUpdaterNeedsUpgrade(tt.current, tt.target); got != tt.want {
				t.Fatalf("needs upgrade = %v, want %v", got, tt.want)
			}
		})
	}
}
