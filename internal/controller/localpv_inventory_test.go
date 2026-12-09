package controller

import (
	"context"
	"testing"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestScheduleLocalPVInventoryReportsRequiresCapabilityAndDeduplicates(t *testing.T) {
	t.Parallel()

	stateStore, nodeSecret := newImageCacheControllerTestStore(t)
	for _, item := range []struct {
		node         string
		capabilities []string
	}{
		{"worker-1", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypeReportLocalPV}},
		{"worker-2", []string{"heartbeat", "tasks"}},
	} {
		if _, _, err := stateStore.EnrollNodeUpdater(
			nodeSecret,
			item.node,
			"https://"+item.node+".example.com",
			nil,
			item.node,
			"fingerprint-"+item.node,
			"v10",
			"join-v10",
			item.capabilities,
		); err != nil {
			t.Fatalf("enroll updater %s: %v", item.node, err)
		}
	}

	svc := &Service{
		Store:  stateStore,
		Config: config.ControllerConfig{LocalPVInventoryEnabled: true},
	}
	mustNoErr(t, svc.scheduleLocalPVInventoryReports(context.Background()))
	mustNoErr(t, svc.scheduleLocalPVInventoryReports(context.Background()))

	tasks, err := stateStore.ListNodeUpdateTasks("", true, "", model.NodeUpdateTaskStatusPending)
	mustNoErr(t, err)

	testkit.Requiref(t, len(tasks) == 2, "expected inventory and protocol upgrade, got %+v", tasks)
	kinds := map[string]int{}
	for _, task := range tasks {
		testkit.Requiref(t, task.ClusterNodeName == "worker-1", "upgraded a node without inventory capability: %+v", task)
		kinds[task.Type]++
	}
	testkit.Requiref(t, !(kinds[model.NodeUpdateTaskTypeReportLocalPV] != 1 || kinds[model.NodeUpdateTaskTypeUpgradeUpdater] != 1), "missing or duplicate inventory/upgrade task: %+v", kinds)

}

func TestControllerLocalPVInventoryHasStorageDoesNotInventVolumeGroup(t *testing.T) {
	t.Parallel()

	testkit.Require(t, !controllerLocalPVInventoryHasStorage(model.LocalPVInventory{
		VGName:         "fugue-vg",
		ImagePath:      "/var/lib/fugue/lvm-localpv/fugue-vg.img",
		ImageSizeBytes: 32 << 30,
		UnsafeReasons:  []string{"loop_device_missing", "lvm_tools_unavailable_or_vg_missing"},
	}), "an unattached backing file without observed storage must not emit capacity metrics")
	testkit.Require(t, controllerLocalPVInventoryHasStorage(model.LocalPVInventory{
		VGName:      "fugue-vg",
		PVSizeBytes: 96 << 30,
	}), "an observed LocalPV physical-volume size must emit capacity metrics")
	testkit.Require(t, controllerLocalPVInventoryHasStorage(model.LocalPVInventory{
		VGName:     "fugue-vg",
		LoopDevice: "/dev/loop0",
	}), "an attached LocalPV backing device with unavailable volume-group capacity must emit fail-closed capacity metrics")
}
