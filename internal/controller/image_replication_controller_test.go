package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestNodeEligibleForAppImageReplicationSkipsEdgeDNSOfflineAndPressure(t *testing.T) {
	svc := &Service{}
	eligibility := imageReplicationEligibility{
		runtimeByID: map[string]model.Runtime{
			"runtime-offline": {ID: "runtime-offline", Status: model.RuntimeStatusOffline},
			"runtime-active":  {ID: "runtime-active", Status: model.RuntimeStatusActive},
		},
		machineByID: map[string]model.Machine{
			"edge-machine": {ID: "edge-machine", Policy: model.MachinePolicy{AllowEdge: true}},
			"app-machine":  {ID: "app-machine", Policy: model.MachinePolicy{AllowAppRuntime: true}},
			"cp-machine":   {ID: "cp-machine", Policy: model.MachinePolicy{DesiredControlPlaneRole: model.MachineControlPlaneRoleMember}},
		},
		machineByNode:    map[string]model.Machine{},
		pressureByTarget: map[string]struct{}{"cluster:pressure-node": {}},
	}
	cases := []struct {
		name     string
		updater  model.NodeUpdater
		priority string
		want     string
	}{
		{
			name:     "edge only",
			updater:  model.NodeUpdater{Status: model.NodeUpdaterStatusActive, MachineID: "edge-machine", RuntimeID: "runtime-active", ClusterNodeName: "edge-node", Labels: map[string]string{runtimepkg.EdgeRoleLabelKey: runtimepkg.NodeRoleLabelValue}},
			priority: model.ImageReplicationPriorityRepair,
			want:     "edge_or_dns_only",
		},
		{
			name:     "offline runtime",
			updater:  model.NodeUpdater{Status: model.NodeUpdaterStatusActive, MachineID: "app-machine", RuntimeID: "runtime-offline", ClusterNodeName: "offline-node"},
			priority: model.ImageReplicationPriorityRepair,
			want:     "runtime_not_active",
		},
		{
			name:     "pressure repair",
			updater:  model.NodeUpdater{Status: model.NodeUpdaterStatusActive, MachineID: "app-machine", RuntimeID: "runtime-active", ClusterNodeName: "pressure-node"},
			priority: model.ImageReplicationPriorityRepair,
			want:     "filesystem_pressure",
		},
		{
			name:     "control plane only",
			updater:  model.NodeUpdater{Status: model.NodeUpdaterStatusActive, MachineID: "cp-machine", RuntimeID: "runtime-active", ClusterNodeName: "cp-node"},
			priority: model.ImageReplicationPriorityRepair,
			want:     "control_plane_only",
		},
		{
			name:     "app runtime allowed",
			updater:  model.NodeUpdater{Status: model.NodeUpdaterStatusActive, MachineID: "app-machine", RuntimeID: "runtime-active", ClusterNodeName: "app-node", Labels: map[string]string{runtimepkg.AppRuntimeRoleLabelKey: runtimepkg.NodeRoleLabelValue}},
			priority: model.ImageReplicationPriorityRepair,
			want:     "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ok, reason := svc.nodeEligibleForAppImageReplication(tc.updater, tc.priority, deployImageTarget{}, eligibility)
			if tc.want == "" {
				testkit.Requiref(t, !(!ok || reason != ""), "expected eligible, got ok=%t reason=%q", ok, reason)
				return
			}
			testkit.Requiref(t, !(ok || reason != tc.want), "expected ineligible reason %q, got ok=%t reason=%q", tc.want, ok, reason)
		})
	}
}

func TestImageTargetReplicaCountTreatsLegacyTwoAsDefaultOne(t *testing.T) {
	svc := &Service{}
	image := model.Image{RequiredReplicaCount: 2, MinAvailableReplicaCount: 2}
	testkit.Equal(t, svc.imageTargetReplicaCount(image), 1, "target replicas")
	image.RequiredReplicaCount = 3
	testkit.Equal(t, svc.imageTargetReplicaCount(image), 3, "explicit larger target replicas")
}

func TestImageReplicaLeaseTTLUsesInventoryEvidenceHorizon(t *testing.T) {
	t.Parallel()

	svc := &Service{Config: config.ControllerConfig{ImageStoreReplicaLeaseTTL: 30 * time.Minute, ImageCacheInventoryTTL: 2 * time.Hour}}
	if got := svc.imageReplicaLeaseTTL(); got != 2*time.Hour {
		t.Fatalf("replica lease TTL = %s, want inventory evidence horizon 2h", got)
	}
}

func TestCancelObsoletePendingNodeImageUpdateTasksSkipsEdgeBacklog(t *testing.T) {
	stateStore := newStoreTestDatabase(t, "")
	_, secret := testkit.Must2(stateStore.CreateScopedNodeKey("", "platform", model.NodeKeyScopePlatformNode))(t)
	edgeUpdater, _ := testkit.Must2(stateStore.EnrollNodeUpdater(
		secret,
		"edge-only",
		"https://edge-only.example.com",
		map[string]string{runtimepkg.EdgeRoleLabelKey: runtimepkg.NodeRoleLabelValue},
		"edge-only",
		"edge-fingerprint",
		"v1",
		"join-v1",
		[]string{"heartbeat", "tasks", model.NodeUpdateTaskTypePrepullAppImages},
	))(t)
	appUpdater, _ := testkit.Must2(stateStore.EnrollNodeUpdater(
		secret,
		"app-node",
		"https://app-node.example.com",
		map[string]string{runtimepkg.AppRuntimeRoleLabelKey: runtimepkg.NodeRoleLabelValue},
		"app-node",
		"app-fingerprint",
		"v1",
		"join-v1",
		[]string{"heartbeat", "tasks", model.NodeUpdateTaskTypePrepullAppImages},
	))(t)

	admin := model.Principal{ActorType: model.ActorTypeSystem, ActorID: "test", Scopes: map[string]struct{}{"platform.admin": {}}}
	edgeRepair := testkit.Must(stateStore.CreateNodeUpdateTask(admin, edgeUpdater.ID, "", "", model.NodeUpdateTaskTypePrepullAppImages, map[string]string{"priority": model.ImageReplicationPriorityRepair, "image_ref": "registry.fugue.internal:5000/fugue-apps/demo:old"}))(t)
	edgeDeploy := testkit.Must(stateStore.CreateNodeUpdateTask(admin, edgeUpdater.ID, "", "", model.NodeUpdateTaskTypePrepullAppImages, map[string]string{"priority": model.ImageReplicationPriorityDeployBlocking, "image_ref": "registry.fugue.internal:5000/fugue-apps/demo:deploy"}))(t)
	appRepair := testkit.Must(stateStore.CreateNodeUpdateTask(admin, appUpdater.ID, "", "", model.NodeUpdateTaskTypePrepullAppImages, map[string]string{"priority": model.ImageReplicationPriorityRepair, "image_ref": "registry.fugue.internal:5000/fugue-apps/demo:current"}))(t)

	svc := &Service{Store: stateStore}
	eligibility := testkit.Must(svc.loadImageReplicationEligibility())(t)
	mustNoErr(t, svc.cancelObsoletePendingNodeImageUpdateTasks(context.Background(), eligibility))

	tasks := testkit.Must(stateStore.ListNodeUpdateTasks("", true, "", ""))(t)
	byID := map[string]model.NodeUpdateTask{}
	for _, task := range tasks {
		byID[task.ID] = task
	}
	if got := byID[edgeRepair.ID]; got.Status != model.NodeUpdateTaskStatusCanceled || !strings.Contains(got.ResultMessage, "edge_or_dns_only") {
		t.Fatalf("expected edge repair task canceled as edge_or_dns_only, got %+v", got)
	}
	if got := byID[edgeDeploy.ID]; got.Status != model.NodeUpdateTaskStatusPending {
		t.Fatalf("expected deploy-blocking edge task preserved, got %+v", got)
	}
	if got := byID[appRepair.ID]; got.Status != model.NodeUpdateTaskStatusPending {
		t.Fatalf("expected app repair task preserved, got %+v", got)
	}
}

func TestCancelObsoletePendingNodeImageUpdateTasksCancelsOrphanReplicationLinks(t *testing.T) {
	stateStore := newStoreTestDatabase(t, "")
	_, secret := testkit.Must2(stateStore.CreateScopedNodeKey("", "platform", model.NodeKeyScopePlatformNode))(t)
	updater, _ := testkit.Must2(stateStore.EnrollNodeUpdater(
		secret,
		"app-node",
		"https://app-node.example.com",
		map[string]string{runtimepkg.AppRuntimeRoleLabelKey: runtimepkg.NodeRoleLabelValue},
		"app-node",
		"app-fingerprint",
		"v1",
		"join-v1",
		[]string{"heartbeat", "tasks", model.NodeUpdateTaskTypeReplicateAppImage},
	))(t)
	tenant := mustCreateTenant(t, stateStore, "orphan-replication")
	image := testkit.Must(stateStore.UpsertImage(model.Image{
		ID:              "img_keep",
		TenantID:        tenant.ID,
		AppID:           "app",
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:current",
		CanonicalDigest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		LifecycleState:  model.ImageLifecycleAvailable,
	}))(t)
	completedReplication := testkit.Must(stateStore.UpsertImageReplicationTask(model.ImageReplicationTask{
		ID:                    "imgtask_done",
		ImageID:               image.ID,
		TenantID:              image.TenantID,
		AppID:                 image.AppID,
		TargetNodeID:          updater.MachineID,
		TargetRuntimeID:       updater.RuntimeID,
		TargetClusterNodeName: updater.ClusterNodeName,
		Priority:              model.ImageReplicationPriorityRepair,
		Status:                model.ImageReplicationTaskStatusCompleted,
	}))(t)
	pendingReplication := testkit.Must(stateStore.UpsertImageReplicationTask(model.ImageReplicationTask{
		ID:                    "imgtask_pending",
		ImageID:               image.ID,
		TenantID:              image.TenantID,
		AppID:                 image.AppID,
		TargetNodeID:          updater.MachineID,
		TargetRuntimeID:       updater.RuntimeID,
		TargetClusterNodeName: updater.ClusterNodeName,
		Priority:              model.ImageReplicationPriorityRepair,
		Status:                model.ImageReplicationTaskStatusPending,
	}))(t)

	admin := model.Principal{ActorType: model.ActorTypeSystem, ActorID: "test", TenantID: image.TenantID, Scopes: map[string]struct{}{"platform.admin": {}}}
	completedTask := testkit.Must(stateStore.CreateNodeUpdateTask(admin, updater.ID, "", "", model.NodeUpdateTaskTypeReplicateAppImage, map[string]string{
		"image_id":            image.ID,
		"replication_task_id": completedReplication.ID,
		"priority":            model.ImageReplicationPriorityRepair,
	}))(t)
	missingTask := testkit.Must(stateStore.CreateNodeUpdateTask(admin, updater.ID, "", "", model.NodeUpdateTaskTypeReplicateAppImage, map[string]string{"image_id": image.ID, "replication_task_id": "imgtask_missing", "priority": model.ImageReplicationPriorityRepair}))(t)
	pendingTask := testkit.Must(stateStore.CreateNodeUpdateTask(admin, updater.ID, "", "", model.NodeUpdateTaskTypeReplicateAppImage, map[string]string{
		"image_id":            image.ID,
		"replication_task_id": pendingReplication.ID,
		"priority":            model.ImageReplicationPriorityRepair,
	}))(t)

	svc := &Service{Store: stateStore}
	eligibility := testkit.Must(svc.loadImageReplicationEligibility())(t)
	mustNoErr(t, svc.cancelObsoletePendingNodeImageUpdateTasks(context.Background(), eligibility))

	tasks := testkit.Must(stateStore.ListNodeUpdateTasks("", true, "", ""))(t)
	byID := map[string]model.NodeUpdateTask{}
	for _, task := range tasks {
		byID[task.ID] = task
	}
	if got := byID[completedTask.ID]; got.Status != model.NodeUpdateTaskStatusCanceled || !strings.Contains(got.ResultMessage, "linked_replication_task_completed") {
		t.Fatalf("expected completed-linked task canceled, got %+v", got)
	}
	if got := byID[missingTask.ID]; got.Status != model.NodeUpdateTaskStatusCanceled || !strings.Contains(got.ResultMessage, "linked_replication_task_missing") {
		t.Fatalf("expected missing-linked task canceled, got %+v", got)
	}
	if got := byID[pendingTask.ID]; got.Status != model.NodeUpdateTaskStatusPending {
		t.Fatalf("expected pending-linked task preserved, got %+v", got)
	}
}

func TestLostImageRepairWaitsForVerifiedSource(t *testing.T) {
	for _, mode := range []string{"distributed", "distributed-with-registry-fallback"} {
		t.Run(mode, func(t *testing.T) {
			stateStore := newStoreTestDatabase(t, "")
			_, secret := testkit.Must2(stateStore.CreateScopedNodeKey("", "platform", model.NodeKeyScopePlatformNode))(t)
			updater, _ := testkit.Must2(stateStore.EnrollNodeUpdater(secret, "worker-target", "https://worker-target.example.com", map[string]string{runtimepkg.AppRuntimeRoleLabelKey: runtimepkg.NodeRoleLabelValue}, "worker-target", "worker-fingerprint", "v1", "join-v1", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypeReplicateAppImage}))(t)
			tenant := mustCreateTenant(t, stateStore, "replica-repair")
			image := testkit.Must(stateStore.UpsertImage(model.Image{TenantID: tenant.ID, AppID: "app_fixture", ImageRef: "registry.example/project:v1", CanonicalDigest: "sha256:" + strings.Repeat("a", 64), LifecycleState: model.ImageLifecycleLost, RequiredReplicaCount: 3}))(t)
			svc := &Service{Store: stateStore, Config: config.ControllerConfig{ImageStoreMode: mode}}
			for pass := 0; pass < 3; pass++ {
				mustNoErr(t, svc.reconcileImageReplication(context.Background()))
			}
			tasks := testkit.Must(stateStore.ListNodeUpdateTasks("", true, "", ""))(t)
			testkit.Requiref(t, len(tasks) == 0, "lost image without a source created %d node tasks across reconciliation passes", len(tasks))
			replicationTasks := testkit.Must(stateStore.ListImageReplicationTasks(model.ImageReplicationTaskFilter{ImageID: image.ID, PlatformAdmin: true}))(t)
			testkit.Requiref(t, len(replicationTasks) == 0, "lost image without a source created %d replication tasks", len(replicationTasks))

			now := time.Now().UTC()
			lease := now.Add(time.Hour)
			source := testkit.Must(stateStore.UpsertImageReplica(model.ImageReplica{ImageID: image.ID, TenantID: image.TenantID, Digest: image.CanonicalDigest, ClusterNodeName: "worker-source", CacheEndpoint: "http://worker-source:5000", Status: model.ImageReplicaStatusPresent, LastVerifiedAt: &now, LeaseExpiresAt: &lease}))(t)
			for pass := 0; pass < 3; pass++ {
				mustNoErr(t, svc.reconcileImageReplication(context.Background()))
			}
			restored := testkit.Must(stateStore.GetImage(image.ID, "", true))(t)
			testkit.Requiref(t, restored.LifecycleState == model.ImageLifecycleAvailable, "verified source did not restore image: %s", restored.LifecycleState)
			tasks = testkit.Must(stateStore.ListNodeUpdateTasks("", true, "", ""))(t)
			testkit.Requiref(t, !(len(tasks) != 1 || tasks[0].Status != model.NodeUpdateTaskStatusPending || tasks[0].NodeUpdaterID != updater.ID || tasks[0].Payload["source_replica_id"] != source.ID), "expected one stable pending repair with verified source, got %+v", tasks)
		})
	}
}
