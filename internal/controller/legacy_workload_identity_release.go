package controller

import (
	"context"
	"errors"
	"strings"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

// Only the canonical Deployment owned by this ManagedApp can supply the
// retired platform field. The caller must also prove the recorded release
// (ManagedApp serving status or the existing, UID-bound handoff checkpoint).
func (s *Service) matchesLegacyCanonicalRelease(app model.App, live kubeDeployment, managedUID, key string, scheduling runtime.SchedulingConstraints) bool {
	if key == "" || managedUID == "" || live.Metadata.UID == "" || live.Metadata.DeletionTimestamp != "" ||
		live.Metadata.Name != runtime.RuntimeAppResourceName(app) || live.Metadata.Namespace != runtime.NamespaceForTenant(app.TenantID) ||
		live.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] != key ||
		live.Spec.Template.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] != key ||
		live.Spec.Template.Metadata.Labels[runtime.FugueLabelAppID] != app.ID ||
		live.Spec.Template.Metadata.Labels[runtime.FugueLabelTenantID] != app.TenantID ||
		len(live.Spec.Template.Spec.Containers) == 0 || !s.migrationImageRefsEquivalent(app, app.Spec.Image, deploymentPrimaryContainerImage(live)) {
		return false
	}
	owners := live.Metadata.OwnerReferences
	if len(owners) != 1 || owners[0].APIVersion != runtime.ManagedAppAPIVersion || owners[0].Kind != runtime.ManagedAppKind ||
		owners[0].Name != runtime.ManagedAppResourceName(app) || owners[0].UID != managedUID {
		return false
	}
	var token string
	seen := false
	for _, entry := range live.Spec.Template.Spec.Containers[0].Env {
		if entry.Name != "FUGUE_TOKEN" {
			continue
		}
		if seen || entry.ValueFrom != nil || strings.TrimSpace(entry.Value) == "" {
			return false
		}
		seen, token = true, entry.Value
	}
	return seen && s.Renderer.MatchesLegacyWorkloadIdentityReleaseKey(app, scheduling, token, key)
}

// For a safe canonical handoff, matching a historical source is not permission
// to roll it. This verifies an independent promotion; the handoff still checks
// the actual target, Edge dispatch, storage and drain evidence.
func (s *Service) legacyCanonicalReplacementPromoted(app model.App) (bool, error) {
	if s.Store == nil || !model.AppSafeZeroDowntimeRolloutEnabled(app.Spec) {
		return false, nil
	}
	policy, err := s.Store.GetAppTrafficPolicy(app.TenantID, true, app.ID)
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if policy.Mode != model.AppTrafficModeSingle || policy.StableWeight != 100 || policy.CandidateWeight != 0 ||
		policy.CandidateReleaseID != "" || policy.StableReleaseID == "" {
		return false, nil
	}
	target, err := s.Store.GetAppRelease(app.TenantID, true, policy.StableReleaseID)
	if err != nil {
		return false, err
	}
	return target.Role == model.AppReleaseRoleStable && target.Status == model.AppReleaseStatusServing &&
		target.RevisionWorkload != nil && target.DeploymentName == target.RevisionWorkload.DeploymentName &&
		target.DeploymentName != "" && target.DeploymentName != runtime.RuntimeAppResourceName(app) &&
		s.safeRolloutBoundReleaseMatchesApp(app, target), nil
}

// An unchanged-spec deploy cannot bypass the independent promotion gate when
// the canonical Deployment is still on a verified legacy workload identity.
// Triggering a candidate rollout lets the normal safe-rollout flow promote an
// independent revision before aligning the canonical target.
func (s *Service) safeRolloutAwaitsLegacyCanonicalPromotion(ctx context.Context, previous, candidate model.App, scheduling runtime.SchedulingConstraints) (bool, error) {
	if s == nil || !s.Config.KubectlApply {
		return false, nil
	}
	promoted, err := s.legacyCanonicalReplacementPromoted(candidate)
	if err != nil || promoted {
		return false, err
	}
	client, err := s.kubeClient()
	if err != nil {
		return false, err
	}
	namespace := runtime.NamespaceForTenant(candidate.TenantID)
	managed, found, err := client.getManagedApp(ctx, namespace, runtime.ManagedAppResourceName(candidate))
	if err != nil || !found || managed.Metadata.UID == "" {
		return false, err
	}
	deployment, found, err := client.getDeployment(ctx, namespace, runtime.RuntimeAppResourceName(candidate))
	if err != nil || !found {
		return false, err
	}
	liveKey := strings.TrimSpace(deployment.Metadata.Annotations[runtime.FugueAnnotationReleaseKey])
	if liveKey == "" {
		return false, nil
	}
	observedScheduling := runtime.SchedulingConstraints{
		NodeSelector: clonePlacementStringMap(deployment.Spec.Template.Spec.NodeSelector),
		Tolerations:  append([]runtime.Toleration(nil), deployment.Spec.Template.Spec.Tolerations...),
	}
	if s.matchesLegacyCanonicalRelease(previous, deployment, managed.Metadata.UID, liveKey, observedScheduling) {
		return true, nil
	}
	return s.matchesLegacyCanonicalRelease(previous, deployment, managed.Metadata.UID, liveKey, scheduling), nil
}

// A retired injected field may be the only difference between a running
// worker and today's renderer. Prove the recorded identity against both
// snapshots before observing it. An audit must never restart the worker
// to normalize that field or copy it into a new manifest.
func (s *Service) observeUnchangedLegacyWorker(ctx context.Context, client *kubeClient, namespace string, managed runtime.ManagedAppObject, desired model.App, scheduling runtime.SchedulingConstraints) (bool, error) {
	current := runtime.AppFromManagedApp(managed)
	key := managed.Status.CurrentReleaseKey
	if key == "" || desired.Spec.Replicas <= 0 || current.Spec.Replicas != desired.Spec.Replicas ||
		model.AppRequiresKubernetesService(current.Spec) || model.AppRequiresKubernetesService(desired.Spec) ||
		managed.Status.ObservedGeneration != managed.Metadata.Generation || managed.Status.PendingReleaseKey != "" ||
		parseManagedAppStatusTimestamp(managed.Status.CurrentReleaseStartedAt) == nil ||
		parseManagedAppStatusTimestamp(managed.Status.CurrentReleaseReadyAt) == nil ||
		managedAppApplySourceFromContext(ctx).Source != managedAppApplySourceBackgroundReconcile ||
		!managedSchedulingConstraintsEqual(managed.Spec.Scheduling, scheduling) ||
		key == s.Renderer.ManagedAppReleaseKey(desired, scheduling) {
		return false, nil
	}
	if _, migrating := s.activeAdministratorMigration(ctx, desired); migrating {
		return false, nil
	}
	live, found, err := client.getDeployment(ctx, namespace, runtime.RuntimeAppResourceName(desired))
	if err != nil || !found {
		return false, err
	}
	if !s.matchesLegacyCanonicalRelease(current, live, managed.Metadata.UID, key, scheduling) ||
		!s.matchesLegacyCanonicalRelease(desired, live, managed.Metadata.UID, key, scheduling) {
		return false, nil
	}
	if _, proven, err := blockedReleaseReadiness(ctx, client, namespace, managed, desired, live); err != nil || !proven {
		return false, err
	}
	if ready, err := liveManagedAppHasReadyEndpoint(ctx, client, namespace, current); err != nil || ready {
		return false, err
	}
	placements, err := s.managedPostgresPlacements(ctx, desired)
	if err != nil {
		return false, err
	}
	return true, s.syncManagedAppDeploymentStatus(ctx, client, namespace, managed, desired, placements, key, false, live, true)
}
