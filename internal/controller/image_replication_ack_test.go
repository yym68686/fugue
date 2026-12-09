package controller

import (
	"context"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestCompleteSatisfiedImageReplicationTasksRequiresTargetCanonicalReplica(t *testing.T) {
	t.Parallel()

	const fixture = "image-evidence"
	s := newStoreTestDatabase(t, fixture)
	seedControllerStoreTenant(t, fixture, "tenant")
	mustNoErr(t, s.Init())
	digest := "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	image := testkit.Must(s.UpsertImage(model.Image{
		TenantID:        "tenant",
		AppID:           "app",
		ImageRef:        "registry.example/app:current",
		CanonicalDigest: digest,
		LifecycleState:  model.ImageLifecycleAvailable,
	}))(t)
	testkit.NoErr(t, testkit.Err(s.UpsertImageReplicationTask(model.ImageReplicationTask{
		ID:                    "replication-1",
		ImageID:               image.ID,
		TenantID:              image.TenantID,
		TargetNodeID:          "target-node",
		TargetRuntimeID:       "target-runtime",
		TargetClusterNodeName: "target-cluster",
		Priority:              model.ImageReplicationPriorityDeployBlocking,
		Status:                model.ImageReplicationTaskStatusPending,
	})))
	now := time.Now().UTC()
	testkit.NoErr(t, testkit.Err(s.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		Digest:          digest,
		NodeID:          "other-node",
		RuntimeID:       "other-runtime",
		ClusterNodeName: "other-cluster",
		Status:          model.ImageReplicaStatusPresent,
		LastVerifiedAt:  &now,
	})), "create wrong-target replica")
	svc := &Service{Store: s}
	mustNoErr(t, svc.completeSatisfiedImageReplicationTasks(context.Background()))
	refreshed := testkit.Must(s.ListImageReplicationTasks(model.ImageReplicationTaskFilter{ImageID: image.ID, PlatformAdmin: true}))(t)
	testkit.Requiref(t, !(len(refreshed) != 1 || refreshed[0].Status != model.ImageReplicationTaskStatusPending), "wrong-target replica must not complete task: %+v", refreshed)
	testkit.NoErr(t, testkit.Err(s.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		Digest:          digest,
		NodeID:          "target-node",
		RuntimeID:       "target-runtime",
		ClusterNodeName: "target-cluster",
		Status:          model.ImageReplicaStatusPresent,
		LastVerifiedAt:  &now,
	})), "create target replica")
	mustNoErr(t, svc.completeSatisfiedImageReplicationTasks(context.Background()))
	refreshed = testkit.Must(s.ListImageReplicationTasks(model.ImageReplicationTaskFilter{ImageID: image.ID, PlatformAdmin: true}))(t)
	testkit.Requiref(t, !(len(refreshed) != 1 || refreshed[0].Status != model.ImageReplicationTaskStatusCompleted), "canonical target replica should complete task: %+v", refreshed)
}
