package controller

import (
	"context"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/operationqueue"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/store/storetest"
	"fugue/internal/testkit"
	"strings"
	"testing"
	"time"
)

func TestHistoricalImageAttributionRequiresCompletedImmutableReference(t *testing.T) {
	for _, tc := range []struct {
		name, status, ref string
		receipt           bool
		want              int
	}{
		{"completed digest", model.OperationStatusCompleted, "registry.example/fugue-apps/sample@sha256:" + strings.Repeat("a", 64), false, 1},
		{"mutable tag", model.OperationStatusCompleted, "registry.example/fugue-apps/sample:old", false, 0},
		{"failed operation", model.OperationStatusFailed, "registry.example/fugue-apps/sample@sha256:" + strings.Repeat("a", 64), false, 0},
		{"failed deployment with receipt", model.OperationStatusFailed, "registry.example/fugue-apps/sample:old", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newStoreTestDatabase(t, "")
			tenant := mustCreateTenant(t, s, "history")
			project := mustCreateProject(t, s, tenant.ID, "sample", "")
			app, err := s.CreateApp(tenant.ID, project.ID, "sample", "", model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Image: "registry.example/fugue-apps/sample:current", Replicas: 1})
			mustNoErr(t, err)
			op, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSource: &model.AppSource{Type: model.AppSourceTypeDockerImage, ResolvedImageRef: tc.ref}, DesiredSpec: &model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Image: tc.ref, Replicas: 1}})
			mustNoErr(t, err)
			testkit.NoErr(t, testkit.Err2(queuetest.Claim(s.OperationQueue(), operationqueue.ForegroundActivate)))
			if tc.status == model.OperationStatusCompleted {
				_, err = storetest.Complete(s, op.ID, "manifest", "complete")
			} else {
				_, err = queuetest.FailCurrent(s, op.ID, "failed")
			}
			mustNoErr(t, err)
			now := time.Now()
			old := now.Add(-72 * time.Hour)
			_, err = s.UpsertImageCacheInventory(model.ImageCacheNodeInventory{NodeID: "node", ClusterNodeName: "worker", ObservedAt: now}, []model.ImageCacheManifest{{Repo: "fugue-apps/sample", Target: "old", Digest: "sha256:" + strings.Repeat("a", 64), Present: true, TotalBlobBytes: 100, ReferencedBlobs: []string{"sha256:" + strings.Repeat("b", 64)}, LastSeenAt: now, CreatedAtObserved: &old}})
			mustNoErr(t, err)
			if tc.receipt {
				testkit.NoErr(t, testkit.Err(s.SaveBuildArtifact(model.BuildArtifact{TenantID: tenant.ID, AppID: app.ID, OperationID: op.ID, JobName: "build", ImageRef: tc.ref, Digest: "sha256:" + strings.Repeat("a", 64), CacheEndpoint: "http://worker:5000", ClusterNodeName: "worker", VerifiedAt: &now})))
			}
			svc := &Service{Store: s, registryPushBase: "registry.example", Config: config.ControllerConfig{ImageStoreMode: "distributed"}}
			mustNoErr(t, svc.reconcileHistoricalImageProvenance(context.Background()))
			images, err := s.ListImages(model.ImageFilter{PlatformAdmin: true})
			testkit.Requiref(t, !(err != nil || len(images) != tc.want), "historical attribution: %+v %v", images, err)
			testkit.Requiref(t, !(tc.want == 1 && (images[0].SourceOperationID != op.ID || images[0].LifecycleState != model.ImageLifecycleLost)), "recovery invented serving/deletion authority: %+v", images)
		})
	}
}
