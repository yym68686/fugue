package store

import (
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestImageStoreReplicaPinAndTaskSemantics(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "image-store")
	image, err := s.UpsertImage(model.Image{
		TenantID:                 tenant.ID,
		AppID:                    "app_1",
		ImageRef:                 "registry.fugue.internal:5000/fugue-apps/demo:git-abc",
		CanonicalDigest:          "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		LifecycleState:           model.ImageLifecycleAvailable,
		RequiredReplicaCount:     2,
		MinAvailableReplicaCount: 2,
	})
	mustNoErr(t, err)
	now := time.Now().UTC()
	first, err := s.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        image.TenantID,
		AppID:           image.AppID,
		RuntimeID:       "runtime_1",
		ClusterNodeName: "worker-1",
		CacheEndpoint:   "http://worker-1.example.com:5000/",
		Status:          model.ImageReplicaStatusPresent,
		LastVerifiedAt:  &now,
	})
	mustNoErr(t, err)
	second, err := s.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        image.TenantID,
		AppID:           image.AppID,
		RuntimeID:       "runtime_1",
		ClusterNodeName: "worker-1",
		CacheEndpoint:   "http://worker-1.example.com:5000",
		Status:          model.ImageReplicaStatusPresent,
		LastVerifiedAt:  &now,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, second.ID == first.ID, "expected duplicate target to update same replica, got %s and %s", first.ID, second.ID)
	staleCutoff := now.Add(time.Minute)
	stale, err := s.MarkStaleImageReplicas(staleCutoff, staleCutoff)
	mustNoErr(t, err)
	testkit.Requiref(t, stale == 1, "expected one stale replica, got %d", stale)
	replicas, err := s.ListImageReplicas(model.ImageReplicaFilter{ImageID: image.ID, TenantID: image.TenantID, Status: model.ImageReplicaStatusStale})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(replicas) != 1 || replicas[0].ID != first.ID), "expected first replica stale, got %+v", replicas)

	pin, err := s.UpsertImagePin(model.ImagePin{
		ImageID:     image.ID,
		TenantID:    image.TenantID,
		AppID:       image.AppID,
		OperationID: "op_1",
		Reason:      model.ImagePinReasonCurrentDeploy,
		MinReplicas: 2,
	})
	mustNoErr(t, err)
	mustNoErr(t, s.DeleteImagePin(pin.ID, image.TenantID, false))
	pins, err := s.ListImagePins(model.ImagePinFilter{ImageID: image.ID, TenantID: image.TenantID})
	mustNoErr(t, err)
	testkit.Requiref(t, len(pins) == 0, "expected pin deleted, got %+v", pins)

	task, err := s.UpsertImageReplicationTask(model.ImageReplicationTask{
		ImageID:               image.ID,
		TenantID:              image.TenantID,
		AppID:                 image.AppID,
		TargetRuntimeID:       "runtime_2",
		TargetClusterNodeName: "worker-2",
		Priority:              model.ImageReplicationPriorityRepair,
		Status:                model.ImageReplicationTaskStatusPending,
	})
	mustNoErr(t, err)
	duplicate, err := s.UpsertImageReplicationTask(model.ImageReplicationTask{
		ImageID:               image.ID,
		TenantID:              image.TenantID,
		AppID:                 image.AppID,
		TargetRuntimeID:       "runtime_2",
		TargetClusterNodeName: "worker-2",
		Priority:              model.ImageReplicationPriorityRepair,
		Status:                model.ImageReplicationTaskStatusPending,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, duplicate.ID == task.ID, "expected task dedupe, got %s and %s", task.ID, duplicate.ID)
	deployBlocking, err := s.UpsertImageReplicationTask(model.ImageReplicationTask{
		ImageID:               image.ID,
		TenantID:              image.TenantID,
		AppID:                 image.AppID,
		TargetRuntimeID:       "runtime_3",
		TargetClusterNodeName: "worker-3",
		Priority:              model.ImageReplicationPriorityDeployBlocking,
		Status:                model.ImageReplicationTaskStatusPending,
	})
	mustNoErr(t, err)
	pendingTasks, err := s.ListImageReplicationTasks(model.ImageReplicationTaskFilter{
		ImageID:  image.ID,
		TenantID: image.TenantID,
		Status:   model.ImageReplicationTaskStatusPending,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, len(pendingTasks) == 2, "expected repair and deploy-blocking pending tasks, got %+v", pendingTasks)
	foundDeployBlocking := false
	for _, pending := range pendingTasks {
		if pending.ID == deployBlocking.ID {
			foundDeployBlocking = true
		}
	}
	testkit.Requiref(t, foundDeployBlocking, "expected status-only task filter to include deploy-blocking task, got %+v", pendingTasks)
}

func TestImageMetadataStripsNULBytesBeforePersistence(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	seedStoreTestIdentity(t, s, "tenant", "", "")
	image, err := s.UpsertImage(model.Image{
		TenantID: "tenant\x00", AppID: "app\x00", ImageRef: " registry.fugue.internal:5000/fugue-apps/demo:tag\x00 ",
		CanonicalDigest: "sha256:" + "a" + strings.Repeat("a", 63) + "\x00", MediaType: "application/vnd.oci.image.manifest.v1+json\x00",
		ManifestJSON: "{\"config\":null}\x00", LifecycleState: model.ImageLifecycleAvailable,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !strings.ContainsAny(image.ImageRef+image.CanonicalDigest+image.MediaType+image.ManifestJSON, "\x00"), "persisted image metadata still contains NUL: %+v", image)
	got, err := s.GetImage(image.ID, "", true)
	mustNoErr(t, err)
	testkit.Requiref(t, !strings.ContainsAny(got.ImageRef+got.CanonicalDigest+got.MediaType+got.ManifestJSON, "\x00"), "read image metadata still contains NUL: %+v", got)
}
