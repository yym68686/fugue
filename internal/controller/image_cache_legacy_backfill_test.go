package controller

import (
	"context"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestLegacyDistributedImageManifestForRefsMatchesTaggedDigestReference(t *testing.T) {
	t.Parallel()

	const digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	ref := "registry.push.example/fugue-apps/demo:build-a@" + digest
	manifest := model.ImageCacheManifest{
		Repo:            "fugue-apps/demo",
		Target:          "build-a",
		Digest:          digest,
		ReferencedBlobs: []string{"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
		TotalBlobBytes:  100,
		Present:         true,
	}
	group, ok := legacyDistributedImageManifestForRefs([]string{ref}, []model.ImageCacheManifest{manifest})
	testkit.Requiref(t, !(!ok || group.repo != manifest.Repo || group.digest != digest || len(group.manifests) != 1), "expected tagged digest ref to select its physical manifest, got group=%#v ok=%t", group, ok)
}

func TestReconcileLegacyDistributedImageMetadataBackfillsCurrentPhysicalImage(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Legacy Distributed Image Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "Legacy Distributed Image Project", "")
	digest := "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	managedRef := "registry.push.example/fugue-apps/demo@" + digest
	runtimeRef := "registry.pull.example/fugue-apps/demo@" + digest
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "legacy-app", "", model.AppSpec{
		Image:     runtimeRef,
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         "ghcr.io/example/demo@" + digest,
		ResolvedImageRef: managedRef,
	})
	mustNoErr(t, err)
	now := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := stateStore.UpsertImageCacheInventory(model.ImageCacheNodeInventory{
		NodeID:          "machine-1",
		RuntimeID:       "runtime_managed_shared",
		ClusterNodeName: "worker-1",
		CacheEndpoint:   "http://worker-1:5000",
		ObservedAt:      now,
		Status:          "reported",
	}, []model.ImageCacheManifest{{
		Repo:              "fugue-apps/demo",
		Target:            digest,
		Digest:            digest,
		MediaType:         "application/vnd.oci.image.manifest.v1+json",
		ManifestSizeBytes: 100,
		TotalBlobBytes:    500,
		ReferencedBlobs:   []string{"sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"},
		LastSeenAt:        now,
		Present:           true,
	}}); err != nil {
		t.Fatalf("upsert cache inventory: %v", err)
	}

	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreMode:           "distributed",
			ImageStoreMinReplicas:    1,
			ImageStoreTargetReplicas: 2,
			ImageCacheInventoryTTL:   2 * time.Hour,
		},
		registryPushBase: "registry.push.example",
		registryPullBase: "registry.pull.example",
		now:              func() time.Time { return now },
	}
	mustNoErr(t, svc.reconcileLegacyDistributedImageMetadata(context.Background()))
	firstPassImages, err := stateStore.ListImages(model.ImageFilter{TenantID: tenant.ID, AppID: app.ID})
	mustNoErr(t, err)
	testkit.Requiref(t, len(firstPassImages) == 1, "unexpected first-pass images: %+v", firstPassImages)
	mustNoErr(t, svc.reconcileLegacyDistributedImageMetadata(context.Background()))

	images, err := stateStore.ListImages(model.ImageFilter{TenantID: tenant.ID, AppID: app.ID})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(images) != 1 || images[0].CanonicalDigest != digest || images[0].LifecycleState != model.ImageLifecycleAvailable), "unexpected backfilled images: %+v", images)
	if !images[0].UpdatedAt.Equal(firstPassImages[0].UpdatedAt) {
		t.Fatalf("complete metadata should not be rewritten: first=%s second=%s", firstPassImages[0].UpdatedAt, images[0].UpdatedAt)
	}
	aliases, err := stateStore.ListImageAliases(model.ImageAliasFilter{ImageID: images[0].ID, TenantID: tenant.ID})
	mustNoErr(t, err)
	testkit.Requiref(t, !(!legacyBackfillHasAlias(aliases, managedRef) || !legacyBackfillHasAlias(aliases, runtimeRef)), "expected managed and runtime aliases, got %+v", aliases)
	pins, err := stateStore.ListImagePins(model.ImagePinFilter{ImageID: images[0].ID, TenantID: tenant.ID, AppID: app.ID})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(pins) != 1 || pins[0].Reason != model.ImagePinReasonCurrentDeploy), "unexpected current image pins: %+v", pins)
	replicas, err := stateStore.ListImageReplicas(model.ImageReplicaFilter{ImageID: images[0].ID, TenantID: tenant.ID})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(replicas) != 1 || replicas[0].ClusterNodeName != "worker-1" || replicas[0].Status != model.ImageReplicaStatusPresent), "unexpected backfilled replicas: %+v", replicas)
	locations, err := stateStore.ListImageLocations(model.ImageLocationFilter{
		TenantID: tenant.ID,
		ImageRef: images[0].ImageRef,
		Digest:   digest,
		Status:   model.ImageLocationStatusPresent,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(locations) != 1 || locations[0].ClusterNodeName != "worker-1" || locations[0].LastSeenAt == nil || !locations[0].LastSeenAt.Equal(now)), "unexpected backfilled image locations: %+v", locations)
}

func TestReconcileLegacyDistributedImageMetadataRepairsLostImageFromFreshPhysicalInventory(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Lost Distributed Image Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "Lost Distributed Image Project", "")
	digest := "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	managedRef := "registry.push.example/fugue-apps/repair:git-current"
	runtimeRef := "registry.pull.example/fugue-apps/repair:git-current"
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "repair-app", "", model.AppSpec{
		Image:     runtimeRef,
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         "ghcr.io/example/repair:git-current",
		ResolvedImageRef: managedRef,
	})
	mustNoErr(t, err)
	image, err := stateStore.UpsertImage(model.Image{
		TenantID:                 tenant.ID,
		AppID:                    app.ID,
		ImageRef:                 "registry.push.example/fugue-apps/repair:historical-alias",
		CanonicalDigest:          digest,
		SourceOperationID:        "op_original",
		LifecycleState:           model.ImageLifecycleLost,
		RequiredReplicaCount:     2,
		MinAvailableReplicaCount: 1,
	})
	mustNoErr(t, err)
	if _, err := stateStore.UpsertImageAlias(model.ImageAlias{
		ImageID:  image.ID,
		TenantID: tenant.ID,
		AliasRef: managedRef,
		Digest:   digest,
	}); err != nil {
		t.Fatalf("create current image alias: %v", err)
	}
	staleAt := time.Now().UTC().Add(-3 * time.Hour)
	expiredAt := staleAt.Add(time.Hour)
	staleReplica, err := stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        tenant.ID,
		AppID:           app.ID,
		Digest:          digest,
		NodeID:          "machine-1",
		RuntimeID:       "runtime_managed_shared",
		ClusterNodeName: "worker-1",
		CacheEndpoint:   "http://worker-1:5000",
		Status:          model.ImageReplicaStatusStale,
		LastVerifiedAt:  &staleAt,
		LeaseExpiresAt:  &expiredAt,
		LastError:       "verification expired",
	})
	mustNoErr(t, err)

	now := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := stateStore.UpsertImageCacheInventory(model.ImageCacheNodeInventory{
		NodeID:          "machine-1",
		RuntimeID:       "runtime_managed_shared",
		ClusterNodeName: "worker-1",
		CacheEndpoint:   "http://worker-1:5000",
		ObservedAt:      now,
		Status:          "reported",
	}, []model.ImageCacheManifest{{
		ImageRef:       managedRef,
		Repo:           "fugue-apps/repair",
		Target:         "git-current",
		Digest:         digest,
		MediaType:      "application/vnd.oci.image.manifest.v1+json",
		TotalBlobBytes: 700,
		ReferencedBlobs: []string{
			"sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
		},
		LastSeenAt: now,
		Present:    true,
	}}); err != nil {
		t.Fatalf("upsert fresh cache inventory: %v", err)
	}

	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreMode:           "distributed",
			ImageStoreMinReplicas:    1,
			ImageStoreTargetReplicas: 1,
			ImageCacheInventoryTTL:   2 * time.Hour,
		},
		registryPushBase: "registry.push.example",
		registryPullBase: "registry.pull.example",
		now:              func() time.Time { return now },
	}
	mustNoErr(t, svc.reconcileLegacyDistributedImageMetadata(context.Background()))

	images, err := stateStore.ListImages(model.ImageFilter{TenantID: tenant.ID, AppID: app.ID})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(images) != 1 || images[0].ID != image.ID), "repair must update the existing image without duplicating it: %+v", images)
	if images[0].LifecycleState != model.ImageLifecycleAvailable || images[0].SourceOperationID != "op_original" {
		t.Fatalf("repair must restore availability while preserving provenance: %+v", images[0])
	}

	replicas, err := stateStore.ListImageReplicas(model.ImageReplicaFilter{ImageID: image.ID, TenantID: tenant.ID})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(replicas) != 1 || replicas[0].ID != staleReplica.ID || replicas[0].Status != model.ImageReplicaStatusPresent), "repair must refresh the existing physical replica: %+v", replicas)
	if replicas[0].LastVerifiedAt == nil || !replicas[0].LastVerifiedAt.Equal(now) ||
		replicas[0].LeaseExpiresAt == nil || !replicas[0].LeaseExpiresAt.Equal(now.Add(2*time.Hour)) ||
		replicas[0].LastError != "" {
		t.Fatalf("unexpected repaired replica evidence: %+v", replicas[0])
	}

	aliases, err := stateStore.ListImageAliases(model.ImageAliasFilter{ImageID: image.ID, TenantID: tenant.ID})
	mustNoErr(t, err)
	testkit.Requiref(t, !(!legacyBackfillHasAlias(aliases, managedRef) || !legacyBackfillHasAlias(aliases, runtimeRef)), "repair must restore current managed and runtime aliases: %+v", aliases)
	pins, err := stateStore.ListImagePins(model.ImagePinFilter{
		ImageID:  image.ID,
		TenantID: tenant.ID,
		AppID:    app.ID,
		Reason:   model.ImagePinReasonCurrentDeploy,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(pins) != 1 || pins[0].MinReplicas != 1), "repair must restore the current-deploy pin: %+v", pins)
	locations, err := stateStore.ListImageLocations(model.ImageLocationFilter{
		TenantID: tenant.ID,
		ImageRef: images[0].ImageRef,
		Digest:   digest,
		Status:   model.ImageLocationStatusPresent,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(locations) != 1 || locations[0].ClusterNodeName != "worker-1" ||
		locations[0].LastSeenAt == nil || !locations[0].LastSeenAt.Equal(now)), "repair must materialize fresh digest-bound location evidence: %+v", locations)
}

func TestLegacyDistributedImageManifestForRefsRejectsDigestOnlyEvidence(t *testing.T) {
	t.Parallel()

	digest := "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	ref := "registry.push.example/fugue-apps/incomplete:current"
	manifest := model.ImageCacheManifest{
		ImageRef:       ref,
		Repo:           "fugue-apps/incomplete",
		Target:         "current",
		Digest:         digest,
		TotalBlobBytes: 100,
		Present:        true,
	}
	if group, ok := legacyDistributedImageManifestForRefs([]string{ref}, []model.ImageCacheManifest{manifest}); ok {
		t.Fatalf("digest-only evidence must not become distributed image authority: %+v", group)
	}

	manifest.ReferencedBlobs = []string{
		"sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
	}
	group, ok := legacyDistributedImageManifestForRefs([]string{ref}, []model.ImageCacheManifest{manifest})
	testkit.Requiref(t, !(!ok || group.digest != digest || len(group.manifests) != 1), "complete manifest graph should remain eligible for repair: ok=%t group=%+v", ok, group)
}

func legacyBackfillHasAlias(aliases []model.ImageAlias, want string) bool {
	for _, alias := range aliases {
		if alias.AliasRef == want {
			return true
		}
	}
	return false
}
