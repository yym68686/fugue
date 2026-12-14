package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"fugue/internal/appimages"
	"fugue/internal/buildadmission"
	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store"
)

type deployImageTarget struct {
	RuntimeID       string
	ClusterNodeName string
}

var errDeployImageReplicationPending = errors.New(model.OperationResultDeployImageReplicationPending)

const imageHydrationMissingRetryAfter = 6 * time.Hour
const imageRebuildFailureBackoff = 6 * time.Hour
const imageRebuildDeployFailureBackoff = time.Hour

func (s *Service) ensureDeployableImage(ctx context.Context, op model.Operation, app model.App, scheduling runtimepkg.SchedulingConstraints) error {
	if s == nil || app.Spec.Replicas <= 0 {
		return nil
	}
	if !s.deployImageAvailabilityCheckEnabled() {
		return nil
	}

	managedImageRef := strings.TrimSpace(s.managedDeployImageRef(app))
	if managedImageRef == "" {
		return nil
	}
	target := s.deployImageTarget(app, scheduling)

	exists, err := s.deployImageRefAvailable(ctx, app, target, managedImageRef)
	if err != nil {
		if errors.Is(err, errDeployImageReplicationPending) {
			return s.handlePendingDeployImageReplication(op, err)
		}
		return fmt.Errorf("inspect managed image %s before deploy: %w", managedImageRef, err)
	}
	if !exists {
		if strings.TrimSpace(op.ID) == "" && s.runtimeDigestCoversStaleManagedImageRef(ctx, app, target, managedImageRef) {
			return nil
		}
		return s.handleMissingDeployImage(ctx, op, app, target, managedImageRef, "managed image")
	}
	runtimeImageRef := strings.TrimSpace(app.Spec.Image)
	if runtimeImageRef == "" || runtimeImageRef == managedImageRef {
		return nil
	}
	runtimeInspectionRef := strings.TrimSpace(s.runtimeImageInspectionRef(runtimeImageRef))
	if runtimeInspectionRef == "" {
		runtimeInspectionRef = runtimeImageRef
	}
	if runtimeInspectionRef == managedImageRef {
		s.scheduleImageHydration(ctx, app, target, runtimeImageRef)
		return nil
	}
	exists, err = s.deployImageRefAvailable(ctx, app, target, runtimeInspectionRef, runtimeImageRef)
	if err != nil {
		if errors.Is(err, errDeployImageReplicationPending) {
			return s.handlePendingDeployImageReplication(op, err)
		}
		return fmt.Errorf("inspect runtime image %s before deploy using %s: %w", runtimeImageRef, runtimeInspectionRef, err)
	}
	if !exists {
		return s.handleMissingDeployImage(ctx, op, app, target, runtimeImageRef, "runtime image")
	}
	return nil
}

func (s *Service) runtimeDigestCoversStaleManagedImageRef(ctx context.Context, app model.App, target deployImageTarget, managedImageRef string) bool {
	runtimeImageRef := strings.TrimSpace(app.Spec.Image)
	if runtimeImageRef == "" || model.ImageDigestFromReference(runtimeImageRef) == "" {
		return false
	}
	runtimeInspectionRef := strings.TrimSpace(s.runtimeImageInspectionRef(runtimeImageRef))
	if runtimeInspectionRef == "" {
		runtimeInspectionRef = runtimeImageRef
	}
	managedImageRef = strings.TrimSpace(managedImageRef)
	if runtimeInspectionRef == "" ||
		runtimeInspectionRef == managedImageRef ||
		runtimeImageRef == managedImageRef {
		return false
	}
	exists, err := s.deployImageRefAvailable(ctx, app, target, runtimeInspectionRef, runtimeImageRef)
	if err != nil {
		if s != nil && s.Logger != nil {
			s.Logger.Printf("inspect runtime digest fallback for stale managed image app=%s image=%s runtime=%s failed: %v", app.ID, managedImageRef, runtimeImageRef, err)
		}
		return false
	}
	return exists
}

func (s *Service) deployImageAvailabilityCheckEnabled() bool {
	if s == nil {
		return false
	}
	return s.inspectManagedImage != nil || s.imageStoreDistributedMode()
}

func (s *Service) ensureManagedDeployImageReady(ctx context.Context, app model.App, scheduling runtimepkg.SchedulingConstraints) error {
	return s.ensureDeployableImage(ctx, model.Operation{}, app, scheduling)
}

// ensureManagedReconcileDeployImageReady protects a new rollout without
// invalidating an already-serving release when inventory metadata is late.
// A fully observed Deployment that matches the desired image and release key
// is direct evidence that the image is running on the target. Requiring a
// separate cache heartbeat for that no-op reconcile can turn an inventory
// outage into a control-plane induced application outage.
func (s *Service) ensureManagedReconcileDeployImageReady(
	ctx context.Context,
	client *kubeClient,
	namespace string,
	app model.App,
	scheduling runtimepkg.SchedulingConstraints,
) error {
	if client != nil {
		deployment, found, err := client.getDeploymentObserved(ctx, namespace, runtimepkg.RuntimeAppResourceName(app))
		if err != nil {
			return fmt.Errorf("read current deployment before managed image check: %w", err)
		}
		if found &&
			deploymentTargetsExpectedRollout(
				deployment,
				s.expectedManagedAppReleaseKey(app, scheduling),
				strings.TrimSpace(app.Spec.Image),
			) &&
			managedDeploymentStatusReady(deployment, app.Spec.Replicas) {
			return nil
		}
	}
	return s.ensureManagedDeployImageReady(ctx, app, scheduling)
}

func (s *Service) deployImageRefAvailable(ctx context.Context, app model.App, target deployImageTarget, refs ...string) (bool, error) {
	refs = compactImageRefs(refs)
	if len(refs) == 0 {
		return true, nil
	}
	// Inventory rows are deliberately lease-based, so an old row cannot prove
	// that a blob is still complete.  The selected runtime cache is the
	// authoritative physical witness; verify its full manifest/blob graph before
	// falling back to the metadata tables.  This also makes a DNS outage in the
	// control-plane registry harmless for an image already on the target node.
	for _, ref := range refs {
		if verified, err := s.verifyTargetImageCache(ctx, app, target, ref); verified {
			return true, nil
		} else if err != nil && s.Logger != nil {
			s.Logger.Printf("target image-cache verification unavailable app=%s image=%s node=%s: %v", app.ID, ref, target.ClusterNodeName, err)
		}
	}
	if s.imageStoreDistributedMode() {
		exists, checked, err := s.deployImageReplicaAvailable(ctx, app, target, refs...)
		if err != nil {
			return false, err
		}
		if exists {
			return true, nil
		}
		if !s.imageStoreRegistryFallbackEnabled() {
			if !checked {
				locations, err := s.presentImageLocations(app, refs...)
				if err != nil {
					return false, err
				}
				if len(locations) > 0 {
					if imageLocationPresentOnTarget(locations, target) {
						return true, nil
					}
					s.scheduleImageHydration(ctx, app, target, refs[0])
					return true, nil
				}
			}
			return false, nil
		}
	}
	var inspectErr error
	if s.inspectManagedImage != nil {
		for _, ref := range refs {
			if !s.shouldInspectControllerImageRef(ref) {
				continue
			}
			exists, err := s.inspectManagedImageWithRetry(ctx, ref)
			if err != nil {
				if !s.nodeLocalBuilderRegistryEnabled() {
					return false, err
				}
				if inspectErr == nil {
					inspectErr = err
				}
				if s.Logger != nil {
					s.Logger.Printf("inspect deploy image failed; checking node-local image location evidence app=%s image=%s: %v", app.ID, ref, err)
				}
				continue
			}
			if exists {
				s.scheduleImageHydration(ctx, app, target, ref)
				return true, nil
			}
		}
	}
	locations, err := s.presentImageLocations(app, refs...)
	if err != nil {
		return false, err
	}
	if len(locations) == 0 {
		if inspectErr != nil {
			return false, inspectErr
		}
		return false, nil
	}
	if imageLocationPresentOnTarget(locations, target) {
		return true, nil
	}
	s.scheduleImageHydration(ctx, app, target, refs[0])
	return true, nil
}

func (s *Service) verifyTargetImageCache(ctx context.Context, app model.App, target deployImageTarget, ref string) (bool, error) {
	if s == nil || s.Store == nil || s.verifyDestinationImageCache == nil || strings.TrimSpace(ref) == "" {
		return false, nil
	}
	pushBase := strings.Trim(strings.TrimSpace(s.registryPushBase), "/")
	pullBase := strings.Trim(strings.TrimSpace(s.registryPullBase), "/")
	if (pushBase == "" || !strings.HasPrefix(strings.TrimSpace(ref), pushBase+"/")) &&
		(pullBase == "" || !strings.HasPrefix(strings.TrimSpace(ref), pullBase+"/")) {
		return false, nil
	}
	node := strings.TrimSpace(target.ClusterNodeName)
	if node == "" && strings.TrimSpace(target.RuntimeID) != "" {
		if runtimeObj, err := s.Store.GetRuntime(strings.TrimSpace(target.RuntimeID)); err == nil {
			node = strings.TrimSpace(runtimeObj.ClusterNodeName)
		}
	}
	if node == "" {
		return false, nil
	}
	runtimeObj, found := s.runtimeForClusterNode(ctx, node)
	if !found {
		return false, nil
	}
	_, endpoint := s.controllerReachableImageCacheEndpoint(runtimeObj)
	if endpoint == "" {
		return false, nil
	}
	verified, err := s.verifyDestinationImageCache(ctx, endpoint, ref)
	if err != nil {
		return false, err
	}
	if err := validateDestinationImageCacheVerification(verified, ref); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Service) nodeLocalBuilderRegistryEnabled() bool {
	if s == nil {
		return false
	}
	builderPushBase := strings.Trim(strings.TrimSpace(s.builderRegistryPushBase), "/")
	registryPushBase := strings.Trim(strings.TrimSpace(s.registryPushBase), "/")
	return builderPushBase != "" && builderPushBase != registryPushBase
}

func (s *Service) shouldInspectControllerImageRef(imageRef string) bool {
	imageRef = strings.TrimSpace(imageRef)
	if imageRef == "" {
		return false
	}
	if s == nil {
		return true
	}
	pushBase := strings.Trim(strings.TrimSpace(s.registryPushBase), "/")
	pullBase := strings.Trim(strings.TrimSpace(s.registryPullBase), "/")
	if pushBase != "" && pullBase != "" && pullBase != pushBase && strings.HasPrefix(imageRef, pullBase+"/") {
		return false
	}
	return true
}

func (s *Service) presentImageLocations(app model.App, refs ...string) ([]model.ImageLocation, error) {
	if s == nil || s.Store == nil {
		return nil, nil
	}
	seen := map[string]struct{}{}
	out := []model.ImageLocation{}
	appendLocation := func(location model.ImageLocation) {
		if !s.imageLocationEvidenceFresh(location) {
			return
		}
		key := strings.TrimSpace(location.ID)
		if key == "" {
			key = strings.Join([]string{location.ImageRef, location.Digest, location.NodeID, location.RuntimeID, location.ClusterNodeName}, "\x00")
		}
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		out = append(out, location)
	}
	for _, ref := range compactImageRefs(refs) {
		images, err := s.distributedImagesForRef(app, ref)
		if err != nil {
			return nil, err
		}
		for _, image := range images {
			replicas, err := s.Store.ListImageReplicas(model.ImageReplicaFilter{
				ImageID:  image.ID,
				TenantID: image.TenantID,
				Status:   model.ImageReplicaStatusPresent,
			})
			if err != nil {
				return nil, err
			}
			for _, replica := range healthyImageReplicas(replicas, time.Now().UTC()) {
				appendLocation(imageLocationFromDistributedReplica(image, replica))
			}
		}
		locations, err := s.Store.ListImageLocations(model.ImageLocationFilter{
			TenantID: strings.TrimSpace(app.TenantID),
			ImageRef: ref,
			Status:   model.ImageLocationStatusPresent,
		})
		if err != nil {
			return nil, err
		}
		// Image locations are tenant-scoped physical evidence. app_id is
		// compatibility attribution and is not part of the location's unique
		// identity, so filtering by it can hide a fresh location last observed by
		// another app that uses the same image.
		for _, location := range locations {
			appendLocation(location)
		}
	}
	return out, nil
}

func (s *Service) deployImageReplicaAvailable(ctx context.Context, app model.App, target deployImageTarget, refs ...string) (bool, bool, error) {
	images, err := s.distributedImagesForRefs(app, refs...)
	if err != nil {
		return false, false, err
	}
	if len(images) == 0 {
		return false, false, nil
	}
	now := time.Now().UTC()
	for _, image := range images {
		replicas, err := s.Store.ListImageReplicas(model.ImageReplicaFilter{
			ImageID:  image.ID,
			TenantID: image.TenantID,
			Status:   model.ImageReplicaStatusPresent,
		})
		if err != nil {
			return false, true, err
		}
		healthy := healthyImageReplicas(replicas, now)
		locations, err := s.presentImageLocations(app, image.ImageRef, image.CanonicalDigest)
		if err != nil {
			return false, true, err
		}
		if len(locations) > 0 {
			s.restoreLostDistributedImageFromLocations(image, locations)
		}
		if imageLocationPresentOnTarget(locations, target) {
			return true, true, nil
		}
		if len(healthy) == 0 {
			if len(locations) > 0 {
				continue
			}
			if s.imageStoreStrictDistributedMode() && strings.TrimSpace(image.LifecycleState) == model.ImageLifecycleAvailable {
				image.LifecycleState = model.ImageLifecycleLost
				if _, err := s.Store.UpsertImage(image); err != nil && s.Logger != nil {
					s.Logger.Printf("mark lost distributed image failed image=%s ref=%s: %v", image.ID, image.ImageRef, err)
				}
			}
			continue
		}
		if imageLocationPresentOnTarget(imageLocationsFromReplicas(image, healthy), target) {
			return true, true, nil
		}
		if !s.deployImageTargetRequiresExactReplica(target) {
			return true, true, nil
		}
		scheduled, err := s.scheduleDeployTargetImageReplica(ctx, image, healthy[0], target)
		if err != nil {
			return false, true, err
		}
		if s.imageStoreStrictDistributedMode() {
			if scheduled {
				return false, true, fmt.Errorf("%w: image %s is being replicated to runtime=%s node=%s", errDeployImageReplicationPending, image.ImageRef, target.RuntimeID, target.ClusterNodeName)
			}
			return false, true, fmt.Errorf("%w: no image-cache updater can prepare image %s for runtime=%s node=%s", errDeployImageReplicationPending, image.ImageRef, target.RuntimeID, target.ClusterNodeName)
		}
		return true, true, nil
	}
	return false, true, nil
}

func (s *Service) deployImageTargetRequiresExactReplica(target deployImageTarget) bool {
	if strings.TrimSpace(target.ClusterNodeName) != "" {
		return true
	}
	runtimeID := strings.TrimSpace(target.RuntimeID)
	if runtimeID == "" {
		return false
	}
	if s == nil || s.Store == nil {
		return true
	}
	runtimeObj, err := s.Store.GetRuntime(runtimeID)
	if err != nil {
		return true
	}
	return strings.TrimSpace(runtimeObj.ClusterNodeName) != "" || runtimeObj.Type != model.RuntimeTypeManagedShared
}

func (s *Service) distributedImagesForRefs(app model.App, refs ...string) ([]model.Image, error) {
	seen := map[string]struct{}{}
	out := []model.Image{}
	for _, ref := range compactImageRefs(refs) {
		images, err := s.distributedImagesForRef(app, ref)
		if err != nil {
			return nil, err
		}
		for _, image := range images {
			if strings.TrimSpace(image.ID) == "" {
				continue
			}
			if _, ok := seen[image.ID]; ok {
				continue
			}
			seen[image.ID] = struct{}{}
			out = append(out, image)
		}
	}
	return out, nil
}

func (s *Service) distributedImagesForRef(app model.App, ref string) ([]model.Image, error) {
	ref = strings.TrimSpace(ref)
	if s == nil || s.Store == nil || ref == "" {
		return nil, nil
	}
	seen := map[string]struct{}{}
	out := []model.Image{}
	appendImage := func(image model.Image) {
		if strings.TrimSpace(image.ID) == "" {
			return
		}
		if _, ok := seen[image.ID]; ok {
			return
		}
		seen[image.ID] = struct{}{}
		out = append(out, image)
	}
	for _, filter := range []model.ImageFilter{
		{TenantID: app.TenantID, AppID: app.ID, ImageRef: ref},
		{TenantID: app.TenantID, ImageRef: ref},
		{TenantID: app.TenantID, AppID: app.ID, CanonicalDigest: imageDigest(ref)},
		{TenantID: app.TenantID, CanonicalDigest: imageDigest(ref)},
	} {
		if filter.ImageRef == "" && filter.CanonicalDigest == "" {
			continue
		}
		images, err := s.Store.ListImages(filter)
		if err != nil {
			return nil, err
		}
		for _, image := range images {
			appendImage(image)
		}
	}
	for _, aliasFilter := range []model.ImageAliasFilter{
		{TenantID: app.TenantID, AliasRef: ref},
		{TenantID: app.TenantID, Digest: imageDigest(ref)},
	} {
		if aliasFilter.AliasRef == "" && aliasFilter.Digest == "" {
			continue
		}
		aliases, err := s.Store.ListImageAliases(aliasFilter)
		if err != nil {
			return nil, err
		}
		for _, alias := range aliases {
			image, err := s.Store.GetImage(alias.ImageID, app.TenantID, false)
			if err != nil {
				if errors.Is(err, store.ErrNotFound) {
					continue
				}
				return nil, err
			}
			appendImage(image)
		}
	}
	return out, nil
}

func imageLocationsFromReplicas(image model.Image, replicas []model.ImageReplica) []model.ImageLocation {
	out := make([]model.ImageLocation, 0, len(replicas))
	for _, replica := range replicas {
		out = append(out, imageLocationFromDistributedReplica(image, replica))
	}
	return out
}

func (s *Service) handlePendingDeployImageReplication(op model.Operation, cause error) error {
	message := strings.TrimSpace(cause.Error())
	if strings.TrimSpace(op.ID) == "" {
		return cause
	}
	// Image replication is an asynchronous, recoverable prerequisite.  A
	// transient pending task must not turn the user operation into a terminal
	// failure (which previously required a manual second migration). Requeue
	// the same operation so the normal controller loop can claim it again after
	// the updater reports the replica.
	if _, err := s.Store.DeferManagedOperation(op, model.WaitImageReplication, message); err != nil {
		if errors.Is(err, store.ErrConflict) || errors.Is(err, store.ErrNotFound) {
			return errOperationNoLongerActive
		}
		return fmt.Errorf("requeue deploy operation pending image replication: %w", err)
	}
	return errOperationNoLongerActive
}

func (s *Service) handleMissingDeployImage(ctx context.Context, op model.Operation, app model.App, target deployImageTarget, imageRef, label string) error {
	imageRef = strings.TrimSpace(imageRef)
	if imageRef == "" {
		return nil
	}
	backgroundReconcile := strings.TrimSpace(op.ID) == ""
	if existing, ok := s.activeImportOperationForApp(app); ok {
		if !backgroundReconcile {
			_, _ = s.Store.FailManagedOperationGuarded(op, fmt.Errorf("%s %s is missing; waiting for rebuild operation %s", label, imageRef, existing.ID))
			return errOperationNoLongerActive
		}
		return fmt.Errorf("deploy blocked because %s %s is missing; rebuild operation %s is already active", label, imageRef, existing.ID)
	}
	if evidence, err := s.deployImageInventoryEvidence(app, target, imageRef); err == nil && evidence.PresentLocations > 0 {
		return fmt.Errorf("deploy blocked because %s %s is not verified by a healthy image-cache replica; %s", label, imageRef, evidence.Message(target))
	} else if err != nil && s.Logger != nil {
		s.Logger.Printf("inspect missing deploy image inventory app=%s image=%s failed: %v", app.ID, imageRef, err)
	}
	source := s.deployImageRebuildSource(app)
	if source == nil {
		return fmt.Errorf("deploy blocked because %s %s is missing and app has no rebuildable source; provide an external image or source archive", label, imageRef)
	}
	if backgroundReconcile && (s == nil || s.Store == nil) {
		return fmt.Errorf("deploy blocked because %s %s is missing and needs rebuild", label, imageRef)
	}
	if retryAt, blocked, err := s.imageRebuildRetryAt(ctx, app, *source); err != nil {
		return fmt.Errorf("check image rebuild retry backoff: %w", err)
	} else if blocked {
		message := fmt.Sprintf("%s %s is missing; image rebuild deferred until %s after a recent failed rebuild", label, imageRef, retryAt.Format(time.RFC3339))
		if !backgroundReconcile {
			if _, err := s.Store.FailManagedOperationGuarded(op, errors.New(message)); err != nil {
				return fmt.Errorf("mark deploy operation waiting for image rebuild backoff: %w", err)
			}
		}
		if s.Logger != nil {
			s.Logger.Printf("image rebuild suppressed by failure backoff app=%s missing_%s=%s retry_at=%s", app.ID, strings.ReplaceAll(label, " ", "_"), imageRef, retryAt.Format(time.RFC3339))
		}
		if backgroundReconcile {
			return fmt.Errorf("deploy blocked because %s", message)
		}
		return errOperationNoLongerActive
	}
	if !backgroundReconcile {
		if _, err := s.Store.FailManagedOperationGuarded(op, fmt.Errorf("%s %s is missing; queued image rebuild", label, imageRef)); err != nil {
			return fmt.Errorf("mark deploy operation waiting for rebuild: %w", err)
		}
	}
	spec := app.Spec
	if spec.Replicas <= 0 {
		spec.Replicas = 1
	}
	buildSource := model.CloneAppSource(source)
	buildSource.ResolvedImageRef = ""
	originSource := model.AppOriginSource(app)
	if originSource == nil {
		originSource = model.CloneAppSource(buildSource)
	}
	rebuildOp, createResult, err := s.Store.CreateImageRebuildOperation(model.Operation{
		TenantID:            app.TenantID,
		Type:                model.OperationTypeImport,
		RequestedByType:     model.ActorTypeSystem,
		RequestedByID:       model.OperationRequestedByImageRebuild,
		AppID:               app.ID,
		TargetRuntimeID:     strings.TrimSpace(target.RuntimeID),
		DesiredSpec:         &spec,
		DesiredSource:       buildSource,
		DesiredOriginSource: originSource,
	})
	if err != nil {
		return fmt.Errorf("queue image rebuild for missing %s %s: %w", label, imageRef, err)
	}
	if s.Logger != nil {
		action := "reused"
		if createResult.Created {
			action = "queued"
		}
		s.Logger.Printf("%s image rebuild operation %s for app=%s missing_%s=%s target_runtime=%s target_node=%s", action, rebuildOp.ID, app.ID, strings.ReplaceAll(label, " ", "_"), imageRef, target.RuntimeID, target.ClusterNodeName)
	}
	_ = ctx
	if backgroundReconcile {
		return fmt.Errorf("deploy blocked because %s %s is missing; queued image rebuild operation %s", label, imageRef, rebuildOp.ID)
	}
	return errOperationNoLongerActive
}

// Artifact metadata may point at an internal cached image while immutable
// origin intent still contains the source needed to recreate it. A resolved
// output is never an upstream source, but it must not invalidate an external
// ImageRef that remains usable.
func (s *Service) deployImageRebuildSource(app model.App) *model.AppSource {
	for _, source := range []*model.AppSource{model.AppBuildSource(app), model.AppOriginSource(app)} {
		if !deployImageSourceCanRebuild(source) {
			continue
		}
		if strings.TrimSpace(source.Type) == model.AppSourceTypeDockerImage && s.imageRefUsesConfiguredInternalRegistry(source.ImageRef) {
			continue
		}
		return source
	}
	return nil
}

func (s *Service) imageRefUsesConfiguredInternalRegistry(ref string) bool {
	ref = strings.TrimSpace(ref)
	if ref == "" || s == nil {
		return false
	}
	for _, base := range []string{s.registryPushBase, s.registryPullBase} {
		base = strings.Trim(strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(base), "https://"), "http://"), "/")
		if base != "" && strings.HasPrefix(ref, base+"/") {
			return true
		}
	}
	return false
}

// A mutable import would resolve the branch again, bypassing the sync
// controller's per-commit retry budget and admission checks. Leave changed
// heads to that controller. A missing image of the current head still needs
// recovery here, since sync deliberately skips already applied commits.
func (s *Service) checkRebuildSourceSync(app model.App, source model.AppSource) error {
	sync := app.Status.SourceSync
	if sync == nil || sync.Provider != model.AppSourceSyncProviderGitHub || !shouldAutoSyncGitHubApp(app) {
		return nil
	}
	origin := model.AppOriginSource(app)
	key := gitHubHeadFor(app, origin)
	if key.family.repository == "" || key != gitHubHeadFor(app, &source) {
		return nil
	}
	if sync.Phase == model.AppSourceSyncPhaseSuspended {
		return errors.New("image rebuild blocked while GitHub source sync is suspended")
	}
	if s.Config.GitHubSyncInterval <= 0 || app.Spec.ComposeRuntime != nil || source.CommitSHA != origin.CommitSHA {
		return nil
	}
	if sync.Phase == model.AppSourceSyncPhaseOK && sync.LastCheckedCommitSHA != "" && sync.LastCheckedCommitSHA != origin.CommitSHA {
		return errors.New("image rebuild deferred to GitHub sync for the changed branch")
	}
	return nil
}

func (s *Service) imageRebuildRetryAt(ctx context.Context, app model.App, source model.AppSource) (time.Time, bool, error) {
	if err := s.checkRebuildSourceSync(app, source); err != nil {
		return time.Time{}, false, err
	}
	// Import resolves a mutable branch before checking its actual commit. Only
	// the archive digest or a pinned Compose commit is known before enqueue.
	var ledger buildadmission.FailureLedger
	var fingerprint string
	if source.Type == model.AppSourceTypeUpload && source.ArchiveSHA256 != "" ||
		model.IsGitHubAppSourceType(source.Type) && app.Spec.ComposeRuntime != nil && source.CommitSHA != "" {
		if source.Type == model.AppSourceTypeUpload {
			source.CommitSHA = source.ArchiveSHA256
		}
		fingerprint = buildadmission.InputFingerprint(source, app.Spec, s.effectiveImportBuilderPolicy(s.importBuilderMemoryCeilingBytes(app.TenantID)))
		var err error
		ledger, err = s.buildAdmission().ReadFailureLedger(ctx, app)
		if err != nil {
			return time.Time{}, false, err
		}
		if rejection := buildadmission.CachedRejection(ledger, fingerprint); rejection != nil {
			return time.Time{}, false, fmt.Errorf("automatic image rebuild blocked until build inputs or resource policy change: %w", rejection)
		}
	}
	ops, err := s.Store.ListOperationsByApp(app.TenantID, false, app.ID)
	if err != nil {
		return time.Time{}, false, err
	}
	now := time.Now().UTC()
	if s != nil && s.now != nil {
		now = s.now().UTC()
	}
	for _, candidate := range ops {
		if candidate.Status != model.OperationStatusFailed ||
			candidate.RequestedByType != model.ActorTypeSystem || candidate.RequestedByID != model.OperationRequestedByImageRebuild {
			continue
		}
		backoff := time.Duration(0)
		switch candidate.Type {
		case model.OperationTypeImport:
			if buildadmission.PolicyChangedSinceFailure(ledger, candidate, fingerprint) {
				continue
			}
			backoff = imageRebuildFailureBackoff
		case model.OperationTypeDeploy:
			backoff = imageRebuildDeployFailureBackoff
		default:
			continue
		}
		failedAt := candidate.CompletedAt
		if failedAt == nil {
			failedAt = &candidate.UpdatedAt
		}
		retryAt := failedAt.UTC().Add(backoff)
		if retryAt.After(now) {
			return retryAt, true, nil
		}
	}
	return time.Time{}, false, nil
}

type deployImageInventoryEvidence struct {
	Images                 int
	ImageStates            []string
	PresentLocations       int
	TargetPresentLocations int
	PresentReplicas        int
	HealthyReplicas        int
	ExpiredPresentReplicas int
	StaleReplicas          int
}

func (s *Service) deployImageInventoryEvidence(app model.App, target deployImageTarget, refs ...string) (deployImageInventoryEvidence, error) {
	evidence := deployImageInventoryEvidence{}
	if s == nil || s.Store == nil {
		return evidence, nil
	}
	refs = compactImageRefs(refs)
	images, err := s.distributedImagesForRefs(app, refs...)
	if err != nil {
		return evidence, err
	}
	evidence.Images = len(images)
	seenStates := map[string]struct{}{}
	now := time.Now().UTC()
	for _, image := range images {
		state := strings.TrimSpace(image.LifecycleState)
		if state == "" {
			state = model.ImageLifecycleAvailable
		}
		if _, ok := seenStates[state]; !ok {
			seenStates[state] = struct{}{}
			evidence.ImageStates = append(evidence.ImageStates, state)
		}
		replicas, err := s.Store.ListImageReplicas(model.ImageReplicaFilter{
			ImageID:  image.ID,
			TenantID: image.TenantID,
		})
		if err != nil {
			return evidence, err
		}
		for _, replica := range replicas {
			switch strings.TrimSpace(replica.Status) {
			case model.ImageReplicaStatusPresent:
				evidence.PresentReplicas++
				if replica.LeaseExpiresAt != nil && replica.LeaseExpiresAt.Before(now) {
					evidence.ExpiredPresentReplicas++
				} else {
					evidence.HealthyReplicas++
				}
			case model.ImageReplicaStatusStale:
				evidence.StaleReplicas++
			}
		}
	}
	locations, err := s.presentImageLocations(app, refs...)
	if err != nil {
		return evidence, err
	}
	evidence.PresentLocations = len(locations)
	for _, location := range locations {
		if imageLocationPresentOnTarget([]model.ImageLocation{location}, target) {
			evidence.TargetPresentLocations++
		}
	}
	return evidence, nil
}

func (e deployImageInventoryEvidence) Message(target deployImageTarget) string {
	parts := []string{
		fmt.Sprintf("image-cache inventory is stale/incomplete: images=%d", e.Images),
		fmt.Sprintf("present_locations=%d", e.PresentLocations),
		fmt.Sprintf("target_present_locations=%d", e.TargetPresentLocations),
		fmt.Sprintf("healthy_replicas=%d", e.HealthyReplicas),
		fmt.Sprintf("expired_present_replicas=%d", e.ExpiredPresentReplicas),
		fmt.Sprintf("stale_replicas=%d", e.StaleReplicas),
	}
	if len(e.ImageStates) > 0 {
		parts = append(parts, "image_states="+strings.Join(e.ImageStates, ","))
	}
	if targetText := deployImageTargetDescription(target); targetText != "" {
		parts = append(parts, "target="+targetText)
	}
	return strings.Join(parts, " ")
}

func (s *Service) activeImportOperationForApp(app model.App) (model.Operation, bool) {
	if s == nil || s.Store == nil {
		return model.Operation{}, false
	}
	ops, err := s.Store.ListOperationsByApp(app.TenantID, true, app.ID)
	if err != nil {
		return model.Operation{}, false
	}
	for _, candidate := range ops {
		if strings.TrimSpace(candidate.Type) != model.OperationTypeImport {
			continue
		}
		switch strings.TrimSpace(candidate.Status) {
		case model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent:
			return candidate, true
		}
	}
	return model.Operation{}, false
}

func deployImageSourceCanRebuild(source *model.AppSource) bool {
	if source == nil {
		return false
	}
	switch strings.TrimSpace(source.Type) {
	case model.AppSourceTypeDockerImage:
		return strings.TrimSpace(source.ImageRef) != ""
	case model.AppSourceTypeGitHubPublic, model.AppSourceTypeGitHubPrivate:
		return strings.TrimSpace(source.RepoURL) != ""
	case model.AppSourceTypeUpload:
		return strings.TrimSpace(source.UploadID) != ""
	default:
		return false
	}
}

func (s *Service) deployImageTarget(app model.App, scheduling runtimepkg.SchedulingConstraints) deployImageTarget {
	target := deployImageTarget{RuntimeID: strings.TrimSpace(app.Spec.RuntimeID)}
	if scheduling.NodeSelector != nil {
		target.ClusterNodeName = strings.TrimSpace(scheduling.NodeSelector[kubeHostnameLabelKey])
		if target.ClusterNodeName != "" {
			target.RuntimeID = ""
		}
	}
	if target.ClusterNodeName != "" || target.RuntimeID == "" || s == nil || s.Store == nil {
		return target
	}
	runtimeObj, err := s.Store.GetRuntime(target.RuntimeID)
	if err == nil {
		target.ClusterNodeName = strings.TrimSpace(runtimeObj.ClusterNodeName)
	}
	return target
}

func imageLocationPresentOnTarget(locations []model.ImageLocation, target deployImageTarget) bool {
	for _, location := range locations {
		if target.ClusterNodeName != "" && strings.TrimSpace(location.ClusterNodeName) == target.ClusterNodeName {
			return true
		}
		if target.RuntimeID != "" && strings.TrimSpace(location.RuntimeID) == target.RuntimeID {
			return true
		}
	}
	return false
}

func deployImageTargetDescription(target deployImageTarget) string {
	parts := []string{}
	if runtimeID := strings.TrimSpace(target.RuntimeID); runtimeID != "" {
		parts = append(parts, "runtime="+runtimeID)
	}
	if node := strings.TrimSpace(target.ClusterNodeName); node != "" {
		parts = append(parts, "node="+node)
	}
	return strings.Join(parts, ",")
}

func (s *Service) restoreLostDistributedImageFromLocations(image model.Image, locations []model.ImageLocation) {
	if s == nil || s.Store == nil || len(locations) == 0 {
		return
	}
	if strings.TrimSpace(image.LifecycleState) != model.ImageLifecycleLost {
		return
	}
	proven := false
	for _, location := range locations {
		if location.Status == model.ImageLocationStatusPresent && location.TenantID == image.TenantID &&
			store.CanonicalImageDigest(location.Digest) == store.CanonicalImageDigest(image.CanonicalDigest) &&
			s.imageLocationEvidenceFresh(location) {
			proven = true
			break
		}
	}
	if !proven {
		return
	}
	if err := s.Store.RestoreLostImageAvailability(image.ID, image.TenantID, image.CanonicalDigest); err != nil && s.Logger != nil {
		s.Logger.Printf("restore lost distributed image from present location failed image=%s ref=%s: %v", image.ID, image.ImageRef, err)
	}
}

func (s *Service) scheduleImageHydration(ctx context.Context, app model.App, target deployImageTarget, imageRef string) {
	if s == nil || s.Store == nil || strings.TrimSpace(imageRef) == "" {
		return
	}
	imageRef = s.nodeHydrationImageRef(imageRef)
	if imageRef == "" {
		return
	}
	if strings.TrimSpace(target.ClusterNodeName) == "" && strings.TrimSpace(target.RuntimeID) == "" {
		return
	}
	if s.recentMissingImageLocation(app, target, imageRef, imageHydrationMissingRetryAfter) {
		return
	}
	supported, err := s.Store.NodeUpdaterTargetSupportsTask("", target.ClusterNodeName, target.RuntimeID, model.NodeUpdateTaskTypePrepullAppImages)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return
		}
		if s.Logger != nil {
			s.Logger.Printf("inspect image hydrate target app=%s image=%s runtime=%s node=%s failed: %v", app.ID, imageRef, target.RuntimeID, target.ClusterNodeName, err)
		}
		return
	}
	if !supported {
		return
	}
	updater, found, err := s.nodeUpdaterForImageHydrationTarget(target)
	if err != nil {
		if s.Logger != nil {
			s.Logger.Printf("inspect image hydrate eligibility app=%s image=%s runtime=%s node=%s failed: %v", app.ID, imageRef, target.RuntimeID, target.ClusterNodeName, err)
		}
		return
	}
	if !found {
		return
	}
	eligibility, err := s.loadImageReplicationEligibility()
	if err != nil {
		if s.Logger != nil {
			s.Logger.Printf("load image hydrate eligibility app=%s image=%s runtime=%s node=%s failed: %v", app.ID, imageRef, target.RuntimeID, target.ClusterNodeName, err)
		}
		return
	}
	if ok, reason := s.nodeEligibleForAppImageReplication(updater, model.ImageReplicationPriorityRepair, target, eligibility); !ok {
		if s.Logger != nil {
			s.Logger.Printf("skip image hydrate task app=%s image=%s runtime=%s node=%s reason=%s", app.ID, imageRef, target.RuntimeID, target.ClusterNodeName, reason)
		}
		return
	}
	_, err = s.Store.CreateNodeUpdateTask(model.Principal{
		ActorType: model.ActorTypeSystem,
		ActorID:   "fugue-controller/image-hydrate",
		TenantID:  strings.TrimSpace(app.TenantID),
		Scopes:    map[string]struct{}{"platform.admin": {}},
	}, "", target.ClusterNodeName, target.RuntimeID, model.NodeUpdateTaskTypePrepullAppImages, map[string]string{
		"images":    imageRef,
		"image_ref": imageRef,
		"app_id":    strings.TrimSpace(app.ID),
	})
	if err != nil && s.Logger != nil {
		s.Logger.Printf("schedule image hydrate task app=%s image=%s runtime=%s node=%s failed: %v", app.ID, imageRef, target.RuntimeID, target.ClusterNodeName, err)
	}
	_ = ctx
}

func (s *Service) nodeUpdaterForImageHydrationTarget(target deployImageTarget) (model.NodeUpdater, bool, error) {
	if s == nil || s.Store == nil {
		return model.NodeUpdater{}, false, nil
	}
	clusterNodeName := strings.TrimSpace(target.ClusterNodeName)
	runtimeID := strings.TrimSpace(target.RuntimeID)
	if clusterNodeName == "" && runtimeID == "" {
		return model.NodeUpdater{}, false, nil
	}
	updaters, err := s.Store.ListNodeUpdaters("", true)
	if err != nil {
		return model.NodeUpdater{}, false, err
	}
	var fallback model.NodeUpdater
	found := false
	for _, updater := range updaters {
		if clusterNodeName != "" {
			if strings.TrimSpace(updater.ClusterNodeName) != clusterNodeName {
				continue
			}
		} else if runtimeID != "" && strings.TrimSpace(updater.RuntimeID) != runtimeID {
			continue
		}
		if !found {
			fallback = updater
			found = true
		}
		if strings.TrimSpace(updater.Status) == model.NodeUpdaterStatusActive {
			return updater, true, nil
		}
	}
	return fallback, found, nil
}

func (s *Service) recentMissingImageLocation(app model.App, target deployImageTarget, imageRef string, retryAfter time.Duration) bool {
	if s == nil || s.Store == nil || retryAfter <= 0 {
		return false
	}
	locations, err := s.Store.ListImageLocations(model.ImageLocationFilter{
		ImageRef:      imageRef,
		Status:        model.ImageLocationStatusMissing,
		PlatformAdmin: true,
	})
	if err != nil {
		if s.Logger != nil {
			s.Logger.Printf("list missing image locations for hydrate suppression app=%s image=%s failed: %v", app.ID, imageRef, err)
		}
		return false
	}
	cutoff := time.Now().UTC().Add(-retryAfter)
	for _, location := range locations {
		if !imageLocationPresentOnTarget([]model.ImageLocation{location}, target) {
			continue
		}
		if !imageLocationObservedAt(location).Before(cutoff) {
			return true
		}
	}
	return false
}

func imageLocationObservedAt(location model.ImageLocation) time.Time {
	observedAt := location.UpdatedAt.UTC()
	if location.LastSeenAt != nil && !location.LastSeenAt.IsZero() {
		lastSeenAt := location.LastSeenAt.UTC()
		if lastSeenAt.After(observedAt) {
			return lastSeenAt
		}
	}
	return observedAt
}

func (s *Service) imageLocationEvidenceFresh(location model.ImageLocation) bool {
	observedAt := imageLocationObservedAt(location)
	if observedAt.IsZero() {
		return false
	}
	ttl := 2 * time.Hour
	if s != nil && s.Config.ImageCacheInventoryTTL > 0 {
		ttl = s.Config.ImageCacheInventoryTTL
	}
	now := time.Now().UTC()
	if s != nil && s.now != nil {
		now = s.now().UTC()
	}
	return !observedAt.Before(now.Add(-ttl))
}

func (s *Service) nodeHydrationImageRef(imageRef string) string {
	imageRef = strings.TrimSpace(imageRef)
	if s == nil || imageRef == "" {
		return imageRef
	}
	managedRef := strings.TrimSpace(managedRegistryRefFromRuntimeImageRef(imageRef, s.registryPushBase, s.registryPullBase))
	if managedRef == "" {
		return imageRef
	}
	runtimeRef := strings.TrimSpace(appimages.RuntimeImageRefFromManagedRef(managedRef, s.registryPushBase, s.registryPullBase))
	if runtimeRef == "" {
		return imageRef
	}
	return runtimeRef
}

func compactImageRefs(refs []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(refs))
	for _, ref := range refs {
		ref = strings.TrimSpace(ref)
		if ref == "" {
			continue
		}
		if _, ok := seen[ref]; ok {
			continue
		}
		seen[ref] = struct{}{}
		out = append(out, ref)
	}
	return out
}

func (s *Service) recordImportedImageLocation(app model.App, op model.Operation, refs ...string) {
	if s == nil || s.Store == nil {
		return
	}
	now := time.Now().UTC()
	if s.now != nil {
		now = s.now().UTC()
	}
	for _, ref := range compactImageRefs(refs) {
		if _, err := s.Store.UpsertImageLocation(model.ImageLocation{
			TenantID:          strings.TrimSpace(app.TenantID),
			AppID:             strings.TrimSpace(app.ID),
			ImageRef:          ref,
			SourceOperationID: strings.TrimSpace(op.ID),
			Status:            model.ImageLocationStatusPresent,
			LastSeenAt:        &now,
		}); err != nil && s.Logger != nil {
			s.Logger.Printf("record imported image location app=%s op=%s image=%s failed: %v", app.ID, op.ID, ref, err)
		}
	}
}

func (s *Service) recordImportedImageLocationOnTarget(app model.App, op model.Operation, target deployImageTarget, cacheEndpoint string, refs ...string) {
	if s == nil || s.Store == nil || strings.TrimSpace(cacheEndpoint) == "" {
		return
	}
	now := time.Now().UTC()
	if s.now != nil {
		now = s.now().UTC()
	}
	for _, ref := range compactImageRefs(refs) {
		if _, err := s.Store.UpsertImageLocation(model.ImageLocation{
			TenantID:          strings.TrimSpace(app.TenantID),
			AppID:             strings.TrimSpace(app.ID),
			ImageRef:          ref,
			SourceOperationID: strings.TrimSpace(op.ID),
			RuntimeID:         strings.TrimSpace(target.RuntimeID),
			ClusterNodeName:   strings.TrimSpace(target.ClusterNodeName),
			CacheEndpoint:     strings.TrimRight(strings.TrimSpace(cacheEndpoint), "/"),
			Status:            model.ImageLocationStatusPresent,
			LastSeenAt:        &now,
		}); err != nil && s.Logger != nil {
			s.Logger.Printf("record target image location app=%s op=%s image=%s runtime=%s node=%s failed: %v", app.ID, op.ID, ref, target.RuntimeID, target.ClusterNodeName, err)
		}
	}
}

func (s *Service) recordImportedDistributedImage(ctx context.Context, app model.App, op model.Operation, managedImageRef, runtimeImageRef string, destination importImageDestination) error {
	if s == nil || s.Store == nil || !s.imageStoreDistributedMode() {
		return nil
	}
	now := time.Now().UTC()
	if s.now != nil {
		now = s.now().UTC()
	}
	digest, digestRef := s.resolveImportedImageDigest(ctx, managedImageRef, runtimeImageRef)
	if digest == "" && s.imageStoreStrictDistributedMode() {
		var verifyErr error
		digest, digestRef, verifyErr = s.resolveImportedImageDigestFromDestinationCache(ctx, managedImageRef, destination)
		if verifyErr != nil {
			return fmt.Errorf("verify imported distributed image on destination cache: %w", verifyErr)
		}
	}
	image, err := s.Store.UpsertImage(model.Image{
		TenantID:                 strings.TrimSpace(app.TenantID),
		AppID:                    strings.TrimSpace(app.ID),
		ImageRef:                 strings.TrimSpace(managedImageRef),
		CanonicalDigest:          digest,
		SourceOperationID:        strings.TrimSpace(op.ID),
		LifecycleState:           model.ImageLifecycleAvailable,
		RequiredReplicaCount:     s.imageTargetReplicaCount(model.Image{}),
		MinAvailableReplicaCount: s.imageMinReplicaCount(),
	})
	if err != nil {
		return fmt.Errorf("record distributed image: %w", err)
	}
	for _, aliasRef := range compactImageRefs([]string{managedImageRef, runtimeImageRef, digestRef}) {
		if _, err := s.Store.UpsertImageAlias(model.ImageAlias{
			ImageID:  image.ID,
			TenantID: image.TenantID,
			AliasRef: aliasRef,
			Digest:   digest,
		}); err != nil {
			return fmt.Errorf("record distributed image alias %s: %w", aliasRef, err)
		}
	}
	for _, pin := range []model.ImagePin{
		{
			ImageID:     image.ID,
			TenantID:    image.TenantID,
			AppID:       strings.TrimSpace(app.ID),
			OperationID: strings.TrimSpace(op.ID),
			Reason:      model.ImagePinReasonCurrentDeploy,
			MinReplicas: 1,
		},
		{
			ImageID:     image.ID,
			TenantID:    image.TenantID,
			AppID:       strings.TrimSpace(app.ID),
			OperationID: strings.TrimSpace(op.ID),
			Reason:      model.ImagePinReasonRollbackWindow,
			MinReplicas: 1,
			ExpiresAt:   timePointer(now.Add(7 * 24 * time.Hour)),
		},
	} {
		if _, err := s.Store.UpsertImagePin(pin); err != nil {
			return fmt.Errorf("record distributed image pin %s: %w", pin.Reason, err)
		}
	}
	if strings.TrimSpace(destination.CacheEndpoint) != "" {
		leaseExpiresAt := now.Add(s.imageReplicaLeaseTTL())
		replica, err := s.Store.UpsertImageReplica(model.ImageReplica{
			ImageID:         image.ID,
			TenantID:        image.TenantID,
			AppID:           image.AppID,
			Digest:          digest,
			RuntimeID:       strings.TrimSpace(destination.Target.RuntimeID),
			ClusterNodeName: strings.TrimSpace(destination.Target.ClusterNodeName),
			CacheEndpoint:   strings.TrimRight(strings.TrimSpace(destination.CacheEndpoint), "/"),
			Status:          model.ImageReplicaStatusPresent,
			LastVerifiedAt:  &now,
			LeaseExpiresAt:  &leaseExpiresAt,
		})
		if err != nil {
			return fmt.Errorf("record distributed first replica: %w", err)
		}
		_, _ = s.Store.UpsertImageLocation(imageLocationFromDistributedReplica(image, replica))
	} else if s.imageStoreStrictDistributedMode() {
		return fmt.Errorf("distributed image import for app %s produced no verified image-cache replica for %s", app.ID, managedImageRef)
	}
	replicas, err := s.Store.ListImageReplicas(model.ImageReplicaFilter{
		ImageID:  image.ID,
		TenantID: image.TenantID,
		Status:   model.ImageReplicaStatusPresent,
	})
	if err != nil {
		return fmt.Errorf("verify distributed image write quorum: %w", err)
	}
	if len(healthyImageReplicas(replicas, now)) == 0 {
		if s.imageStoreStrictDistributedMode() {
			return fmt.Errorf("distributed image import for app %s has no healthy source replica for %s", app.ID, managedImageRef)
		}
		if s.Logger != nil {
			s.Logger.Printf("distributed image import completed without a healthy source replica app=%s op=%s image=%s", app.ID, op.ID, managedImageRef)
		}
	}
	if err := s.ensureImageReplicaPolicy(ctx, image); err != nil && s.Logger != nil {
		s.Logger.Printf("schedule distributed image replicas app=%s op=%s image=%s failed: %v", app.ID, op.ID, image.ID, err)
	}
	return nil
}

func (s *Service) resolveImportedImageDigest(ctx context.Context, refs ...string) (string, string) {
	for _, ref := range compactImageRefs(refs) {
		if digest := imageDigest(ref); digest != "" {
			return digest, imageRefWithDigest(ref, digest)
		}
	}
	// In strict distributed mode a tag-only import may still be safely reused
	// when the control plane already has one unambiguous, content-addressed
	// image identity for that reference (for example, a previous verified
	// replica report).  Resolve from local metadata before considering any
	// registry lookup; never infer a digest from a tag or a manifest HEAD.
	if s != nil && s.Store != nil {
		digests := map[string]struct{}{}
		for _, ref := range compactImageRefs(refs) {
			ref = strings.TrimSpace(ref)
			if ref == "" {
				continue
			}
			images, err := s.Store.ListImages(model.ImageFilter{ImageRef: ref, PlatformAdmin: true})
			if err == nil {
				for _, image := range images {
					if digest := store.CanonicalImageDigest(image.CanonicalDigest); digest != "" {
						digests[digest] = struct{}{}
					}
				}
			}
			aliases, err := s.Store.ListImageAliases(model.ImageAliasFilter{AliasRef: ref, PlatformAdmin: true})
			if err == nil {
				for _, alias := range aliases {
					if digest := store.CanonicalImageDigest(alias.Digest); digest != "" {
						digests[digest] = struct{}{}
						continue
					}
					if strings.TrimSpace(alias.ImageID) == "" {
						continue
					}
					if image, imageErr := s.Store.GetImage(alias.ImageID, "", true); imageErr == nil {
						if digest := store.CanonicalImageDigest(image.CanonicalDigest); digest != "" {
							digests[digest] = struct{}{}
						}
					}
				}
			}
		}
		if len(digests) == 1 {
			for digest := range digests {
				return digest, imageRefWithDigest(refs[0], digest)
			}
		}
	}
	if s == nil || s.resolveManagedImageDigestRef == nil || s.imageStoreStrictDistributedMode() {
		return "", ""
	}
	resolveCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for _, ref := range compactImageRefs(refs) {
		resolved, err := s.resolveManagedImageDigestRef(resolveCtx, ref)
		if err != nil {
			if s.Logger != nil {
				s.Logger.Printf("resolve imported distributed image digest failed image=%s: %v", ref, err)
			}
			continue
		}
		if digest := imageDigest(resolved); digest != "" {
			return digest, imageRefWithDigest(ref, digest)
		}
	}
	return "", ""
}

func (s *Service) resolveImportedImageDigestFromDestinationCache(
	ctx context.Context,
	managedImageRef string,
	destination importImageDestination,
) (string, string, error) {
	if cacheEndpointImageRef(destination.CacheEndpoint, managedImageRef) == "" {
		return "", "", fmt.Errorf("exact destination image-cache reference is unavailable")
	}
	if s == nil || s.verifyDestinationImageCache == nil {
		return "", "", fmt.Errorf("destination image-cache local graph verifier is not configured")
	}

	verification, err := s.verifyDestinationImageCache(ctx, destination.CacheEndpoint, managedImageRef)
	if err != nil {
		return "", "", err
	}
	if err := validateDestinationImageCacheVerification(verification, managedImageRef); err != nil {
		return "", "", err
	}
	digest := store.CanonicalImageDigest(verification.CanonicalDigest)
	return digest, imageRefWithDigest(managedImageRef, digest), nil
}

func imageRefWithDigest(ref, digest string) string {
	ref = strings.TrimSpace(ref)
	digest = normalizeControllerImageDigest(digest)
	if ref == "" || digest == "" {
		return ""
	}
	if index := strings.LastIndex(ref, "@sha256:"); index >= 0 {
		ref = ref[:index]
	} else if slash := strings.LastIndex(ref, "/"); slash >= 0 {
		if colon := strings.LastIndex(ref, ":"); colon > slash {
			ref = ref[:colon]
		}
	}
	if ref == "" {
		return ""
	}
	return ref + "@" + digest
}

func normalizeControllerImageDigest(raw string) string {
	raw = strings.TrimSpace(raw)
	if strings.HasPrefix(raw, "@sha256:") {
		raw = strings.TrimPrefix(raw, "@")
	}
	if strings.HasPrefix(raw, "sha256:") && len(raw) == len("sha256:")+64 {
		return strings.ToLower(raw)
	}
	return imageDigest(raw)
}

func imageLocationFromDistributedReplica(image model.Image, replica model.ImageReplica) model.ImageLocation {
	return model.ImageLocation{
		TenantID:        replica.TenantID,
		AppID:           replica.AppID,
		ImageRef:        firstNonEmptyControllerString(image.ImageRef, image.CanonicalDigest),
		Digest:          firstNonEmptyControllerString(replica.Digest, image.CanonicalDigest),
		NodeID:          replica.NodeID,
		RuntimeID:       replica.RuntimeID,
		ClusterNodeName: replica.ClusterNodeName,
		CacheEndpoint:   replica.CacheEndpoint,
		Status:          imageLocationStatusFromReplicaStatus(replica.Status),
		LastSeenAt:      replica.LastVerifiedAt,
		SizeBytes:       replica.SizeBytes,
		LastError:       replica.LastError,
	}
}

func imageLocationStatusFromReplicaStatus(status string) string {
	switch strings.TrimSpace(status) {
	case model.ImageReplicaStatusPresent:
		return model.ImageLocationStatusPresent
	case model.ImageReplicaStatusCopying, model.ImageReplicaStatusVerifying, model.ImageReplicaStatusPlanned:
		return model.ImageLocationStatusPulling
	case model.ImageReplicaStatusMissing, model.ImageReplicaStatusStale:
		return model.ImageLocationStatusMissing
	case model.ImageReplicaStatusFailed:
		return model.ImageLocationStatusFailed
	default:
		return model.ImageLocationStatusPresent
	}
}

func firstNonEmptyControllerString(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func timePointer(value time.Time) *time.Time {
	return &value
}

func (s *Service) managedDeployImageRef(app model.App) string {
	if s == nil {
		return ""
	}
	if app.Source != nil {
		if ref := strings.TrimSpace(app.Source.ResolvedImageRef); ref != "" {
			return ref
		}
		if ref := strings.TrimSpace(managedRegistryRefFromRuntimeImageRef(app.Spec.Image, s.registryPushBase, s.registryPullBase)); ref != "" {
			return ref
		}
		if strings.TrimSpace(s.registryPushBase) != "" {
			if ref := strings.TrimSpace(appimages.ManagedImageRefForSource(app, app.Source, app.Spec.Image, s.registryPushBase, s.registryPullBase)); ref != "" {
				return ref
			}
		}
	}
	return managedRegistryRefFromRuntimeImageRef(app.Spec.Image, s.registryPushBase, s.registryPullBase)
}

func (s *Service) runtimeImageInspectionRef(runtimeImageRef string) string {
	if s == nil {
		return ""
	}
	return managedRegistryRefFromRuntimeImageRef(runtimeImageRef, s.registryPushBase, s.registryPullBase)
}
