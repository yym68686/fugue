package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"fugue/internal/model"
	"fugue/internal/releaseflow"
	releasevalues "fugue/internal/releaseflow/contract"
	"fugue/internal/store"
)

// Recover before canonical baseline reconciliation: that reconciliation resets
// traffic and is only valid before this operation creates its first candidate.
func (s *Service) resumeSafeRollout(ctx context.Context, op model.Operation, previous, candidate model.App) (*safeRolloutState, error) {
	if op.ID == "" || op.AppID != candidate.ID || op.TenantID != candidate.TenantID {
		return nil, fmt.Errorf("rollout operation ownership differs")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	facts, err := s.Store.ReadRolloutRecovery(ctx, op)
	if err != nil || facts == nil {
		return nil, err
	}
	release, stable := facts.Candidate, facts.Rollback
	if release.SpecSnapshot == nil ||
		!s.safeRolloutResumeSpecMatches(candidate, *release.SpecSnapshot) || release.RuntimeID != candidate.Spec.RuntimeID ||
		!s.migrationImageRefsEquivalent(candidate, release.ResolvedImageRef, candidate.Spec.Image) || release.SourceRef != releaseflow.AppReleaseSourceRef(candidate) {
		return nil, fmt.Errorf("rollout candidate no longer matches operation executable intent")
	}
	state := &safeRolloutState{Enabled: true, PreviousApp: previous, CandidateApp: candidate, StableRelease: stable, Candidate: release, Resumed: true, AlreadyPromoted: facts.AlreadyPromoted, ResumeWeight: facts.Weight, PromotionPending: facts.PromotionPending}
	state.PreviousApp.Spec = *cloneControllerAppSpec(stable.SpecSnapshot)
	if s.Config.KubectlApply && (release.Status != model.AppReleaseStatusCreating) && release.RevisionWorkload == nil {
		return nil, fmt.Errorf("resumed active revision has no immutable workload binding")
	}
	if state.ResumeWeight > 0 {
		allowed := false
		for _, weight := range s.safeRolloutPlanForApp(candidate).CanarySteps {
			if weight == state.ResumeWeight {
				allowed = true
			}
		}
		if !allowed {
			return nil, fmt.Errorf("resumed canary weight is not in the current rollout plan")
		}
	}
	return state, nil
}

func (s *Service) safeRolloutResumeSpecMatches(app model.App, stored model.AppSpec) bool {
	normalize := func(spec model.AppSpec) model.AppSpec {
		spec, _ = model.StripFugueInjectedAppEnvFromSpec(spec)
		spec = normalizeBuildpacksLaunchOverrideSpec(app, spec)
		spec.RolloutIntent = ""
		if s.migrationImageRefsEquivalent(app, spec.Image, app.Spec.Image) {
			spec.Image = app.Spec.Image
		}
		model.ApplyAppSpecDefaults(&spec)
		return spec
	}
	return reflect.DeepEqual(normalize(stored), normalize(app.Spec))
}

func (s *Service) createSafeRolloutCandidate(op model.Operation, app model.App, stable model.AppRelease) (model.AppRelease, error) {
	if op.ID == "" || op.AppID != app.ID || op.TenantID != app.TenantID {
		return model.AppRelease{}, fmt.Errorf("candidate operation owner is incomplete")
	}
	spec := *cloneControllerAppSpec(&app.Spec)
	r, err := s.Store.CreateAppRelease(model.AppRelease{ID: releasevalues.CandidateID(op), TenantID: app.TenantID, AppID: app.ID, Role: model.AppReleaseRoleCandidate,
		SourceRef: releaseflow.AppReleaseSourceRef(app), ResolvedImageRef: app.Spec.Image, RuntimeID: app.Spec.RuntimeID, Status: model.AppReleaseStatusCreating, SpecSnapshot: &spec, RollbackTargetID: stable.ID})
	if errors.Is(err, store.ErrConflict) {
		return model.AppRelease{}, fmt.Errorf("operation candidate already exists; resume required: %w", err)
	}
	return r, err
}

func (s *Service) verifyResumedSafeRolloutWorkload(ctx context.Context, client *kubeClient, op model.Operation, state *safeRolloutState, objects []map[string]any) error {
	if state.Candidate.RevisionWorkload == nil {
		return fmt.Errorf("resumed workload is unbound")
	}
	// Use the original revision solely for verification, keeping the currently
	// serving canonical target and published weights unchanged.
	copy := *state
	copy.Candidate.DeploymentName = copy.Candidate.RevisionWorkload.DeploymentName
	copy.Candidate.ServiceName = copy.Candidate.RevisionWorkload.ServiceName
	return s.bindSafeRolloutWorkload(ctx, client, op, &copy, objects)
}
