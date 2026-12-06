package controller

import (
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

// Matching a historical source is not permission to roll it. Until an
// independent replacement is promoted, the old canonical workload remains
// untouched. The regular canonical handoff then rechecks the actual target,
// Edge dispatch, storage and drain evidence before replacing it.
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
