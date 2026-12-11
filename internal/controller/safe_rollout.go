package controller

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"fugue/internal/config"
	"fugue/internal/controller/internal/edgeevidence"
	"fugue/internal/model"
	"fugue/internal/releaseflow"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

type safeRolloutState struct {
	Enabled                bool
	PreviousApp            model.App
	CandidateApp           model.App
	StableRelease          model.AppRelease
	Candidate              model.AppRelease
	StableAlignmentAllowed bool
	Resumed                bool
	ResumeWeight           int
	AlreadyPromoted        bool
	PromotionPending       bool
	ServingVerified        bool
}

var errSafeRolloutTrafficPending = errors.New(model.OperationResultTrafficConfirmationPending)

// An observer owns a shorter budget than the operation. Its timeout must not
// become a successful nil parent-context error, nor a failed executable.
func safeRolloutTrafficPending(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errSafeRolloutTrafficPending
}

type safeRolloutPlan struct {
	Gate        model.AppReleaseGatePolicy
	Canary      model.AppRolloutCanarySpec
	CanarySteps []int
}

func (s *Service) prepareSafeZeroDowntimeRollout(ctx context.Context, op model.Operation, previous, candidate model.App, schedulingValues ...runtime.SchedulingConstraints) (*safeRolloutState, error) {
	if op.Type != model.OperationTypeDeploy ||
		!model.AppSafeZeroDowntimeRolloutEnabled(previous.Spec) ||
		!model.AppSafeZeroDowntimeRolloutEnabled(candidate.Spec) {
		return nil, nil
	}
	if !model.AppExposesPublicService(candidate.Spec) {
		return nil, fmt.Errorf("safe zero downtime rollout requires a public or internal cluster service")
	}
	if candidate.Spec.PersistentStorage != nil && !model.AppPersistentStorageSpecUsesSharedProjectRWX(candidate.Spec.PersistentStorage) {
		return nil, fmt.Errorf("safe zero downtime rollout does not support non-RWX persistent storage yet")
	}
	if candidate.Spec.Workspace != nil {
		return nil, fmt.Errorf("safe zero downtime rollout does not support workspace storage yet")
	}
	if resumed, err := s.resumeSafeRollout(ctx, op, previous, candidate); err != nil || resumed != nil {
		if err == nil {
			s.recordSafeRolloutReleaseStep(op, candidate, "resume", model.ReleaseStepStatusCompleted, "resumed existing operation release without resetting traffic", resumed.Candidate.ID, map[string]any{
				"stable_release_id": resumed.StableRelease.ID, "candidate_release_id": resumed.Candidate.ID, "candidate_weight": resumed.ResumeWeight, "already_promoted": resumed.AlreadyPromoted, "promotion_pending": resumed.PromotionPending,
			})
		}
		return resumed, err
	}
	if err := s.checkCandidateStartupRetryBudget(ctx, candidate, op); err != nil {
		return nil, err
	}
	scheduling := runtime.SchedulingConstraints{}
	if len(schedulingValues) > 0 {
		scheduling = schedulingValues[0]
	}
	needsCandidate := s.safeRolloutCandidateChangesPodTemplate(previous, candidate, scheduling)
	if !needsCandidate {
		awaitsLegacyPromotion, err := s.safeRolloutAwaitsLegacyCanonicalPromotion(ctx, previous, candidate, scheduling)
		if err != nil {
			return nil, fmt.Errorf("check legacy canonical promotion baseline before safe rollout: %w", err)
		}
		needsCandidate = awaitsLegacyPromotion
	}
	if needsCandidate {
		if err := s.checkSafeRolloutCandidateAdmission(ctx, candidate, ""); err != nil {
			return nil, err
		}
	}
	principal := model.Principal{
		TenantID:  candidate.TenantID,
		ActorType: model.ActorTypeSystem,
		ActorID:   "safe-rollout-controller",
	}
	stable, err := s.ensureSafeRolloutCanonicalStableBaseline(ctx, op, previous, principal)
	if err != nil {
		return nil, fmt.Errorf("ensure canonical stable release before safe rollout: %w", err)
	}
	if !needsCandidate {
		s.recordSafeRolloutReleaseStep(op, candidate, "candidate_create", model.ReleaseStepStatusSkipped, "safe rollout skipped: candidate pod template unchanged", stable.ID, map[string]any{
			"stable_release_id":     stable.ID,
			"previous_release_key":  strings.TrimSpace(s.Renderer.ManagedAppReleaseKey(s.Renderer.PrepareApp(previous), scheduling)),
			"candidate_release_key": strings.TrimSpace(s.Renderer.ManagedAppReleaseKey(s.Renderer.PrepareApp(candidate), scheduling)),
		})
		return nil, nil
	}
	candidateRelease, err := s.createSafeRolloutCandidate(op, candidate, stable)
	if err != nil {
		return nil, fmt.Errorf("create candidate release before safe rollout: %w", err)
	}
	s.recordSafeRolloutReleaseStep(op, candidate, "candidate_create", model.ReleaseStepStatusCompleted, "candidate release created", candidateRelease.ID, map[string]any{
		"stable_release_id":    stable.ID,
		"candidate_release_id": candidateRelease.ID,
	})
	return &safeRolloutState{Enabled: true, PreviousApp: previous, CandidateApp: candidate, StableRelease: stable, Candidate: candidateRelease}, nil
}

func (s *Service) safeRolloutCandidateChangesPodTemplate(previous, candidate model.App, scheduling runtime.SchedulingConstraints) bool {
	previousKey := strings.TrimSpace(s.Renderer.ManagedAppReleaseKey(s.Renderer.PrepareApp(previous), scheduling))
	candidateKey := strings.TrimSpace(s.Renderer.ManagedAppReleaseKey(s.Renderer.PrepareApp(candidate), scheduling))
	if previousKey == "" || candidateKey == "" {
		return true
	}
	return previousKey != candidateKey
}

func (s *Service) completeSafeZeroDowntimeRollout(ctx context.Context, op model.Operation, state *safeRolloutState) error {
	if state == nil || !state.Enabled {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !state.AlreadyPromoted && !state.PromotionPending {
		promoted, err := s.safeRolloutAlreadyPromoted(state)
		if err != nil {
			return err
		}
		state.AlreadyPromoted = promoted
	}
	if state.AlreadyPromoted || state.PromotionPending {
		if state.PromotionPending {
			if !s.recheckSafeRolloutCandidateBeforeRetire(ctx, op, state, "resume_promotion_gate", true) {
				return safeRolloutTrafficPending(ctx)
			}
			principal := model.Principal{TenantID: state.CandidateApp.TenantID, ActorType: model.ActorTypeSystem, ActorID: "safe-rollout-controller"}
			if _, err := s.appReleaseService().PromoteRelease(ctx, principal, state.CandidateApp, state.Candidate, 100); err != nil {
				return err
			}
			updated, err := s.Store.GetAppRelease(state.CandidateApp.TenantID, true, state.Candidate.ID)
			if err != nil {
				return err
			}
			state.Candidate = updated
		}
		if !s.waitSafeRolloutEdgeRouteBundleApplied(ctx, op, state) {
			return safeRolloutTrafficPending(ctx)
		}
		if !s.recheckSafeRolloutCandidateBeforeRetire(ctx, op, state, "resume_promoted_gate", false) {
			return safeRolloutHandoffProbePending(ctx)
		}
		state.ServingVerified = true
		state.StableAlignmentAllowed = true
		return nil
	}
	service := s.appReleaseService()
	now := time.Now().UTC()
	candidate := state.Candidate
	revision := safeRolloutCandidateRevision(candidate.ID)
	candidate.UpstreamURL = s.controllerRevisionServiceURLForApp(ctx, state.CandidateApp, revision)
	candidate.DeploymentName = runtime.RuntimeAppResourceNameWithOptions(s.Renderer.PrepareApp(state.CandidateApp), runtime.RenderOptions{StrictDrain: s.Renderer.StrictDrain, Revision: revision})
	candidate.ServiceName = runtime.RuntimeAppServiceNameWithOptions(s.Renderer.PrepareApp(state.CandidateApp), runtime.RenderOptions{StrictDrain: s.Renderer.StrictDrain, Revision: revision})
	candidate.Status = model.AppReleaseStatusReady
	candidate.StatusReason = ""
	candidate.ReleaseMessage = "candidate rollout ready"
	candidate.ReadyAt = releaseflow.FirstNonNilTime(candidate.ReadyAt, &now)
	updated, err := s.Store.UpdateAppRelease(candidate)
	if err != nil {
		return fmt.Errorf("mark candidate release ready: %w", err)
	}
	state.Candidate = updated
	s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "candidate_ready", model.ReleaseStepStatusCompleted, "candidate rollout ready", updated.ID, map[string]any{
		"upstream_url": updated.UpstreamURL,
	})

	plan := s.safeRolloutPlanForApp(state.CandidateApp)
	initialPolicy := plan.Gate
	initialPolicy.MinCandidateRequests = 0
	gate := s.releaseGateEvaluator().Evaluate(ctx, state.CandidateApp, state.Candidate, initialPolicy)
	if err := ctx.Err(); err != nil {
		return err
	}
	if gate.Status == model.AppReleaseGateStatusFail {
		evidenceID := s.recordSafeRolloutGateFailureEvidence(op, state.CandidateApp, state.Candidate, gate, "candidate active gate failed")
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "gate_check", model.ReleaseStepStatusFailed, "candidate gate failed", state.Candidate.ID, map[string]any{
			"gate":        gate,
			"evidence_id": evidenceID,
		})
		s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.gate.fail", state.Candidate.ID, map[string]string{
			"operation_id": op.ID,
			"phase":        "gate_check",
			"evidence_id":  evidenceID,
		})
		_ = s.abortSafeZeroDowntimeRollout(ctx, op, state, "candidate gate failed: "+strings.Join(gate.Failures, "; "))
		return fmt.Errorf("safe zero downtime rollout gate failed: %s", strings.Join(gate.Failures, "; "))
	}
	s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "gate_check", model.ReleaseStepStatusCompleted, "candidate gate passed", state.Candidate.ID, map[string]any{
		"gate": gate,
	})
	s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.gate.pass", state.Candidate.ID, map[string]string{
		"operation_id": op.ID,
		"phase":        "gate_check",
	})

	principal := model.Principal{TenantID: state.CandidateApp.TenantID, ActorType: model.ActorTypeSystem, ActorID: "safe-rollout-controller"}
	observedCanaryTraffic := false
	if plan.Canary.Enabled && len(plan.CanarySteps) > 0 {
		for index, weight := range plan.CanarySteps {
			if weight <= 0 || weight >= 100 {
				continue
			}
			if weight < state.ResumeWeight {
				continue
			}
			if promoted, err := s.safeRolloutAlreadyPromoted(state); err != nil {
				return err
			} else if promoted {
				observedCanaryTraffic = false
				break
			}
			traffic, err := s.Store.GetAppTrafficPolicy(state.CandidateApp.TenantID, true, state.CandidateApp.ID)
			if err == nil && !(state.Resumed && weight == state.ResumeWeight) {
				traffic, err = service.PromoteRelease(ctx, principal, state.CandidateApp, state.Candidate, weight)
			}
			if err != nil {
				return fmt.Errorf("shift safe rollout canary to %d%%: %w", weight, err)
			}
			s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "canary_shift", model.ReleaseStepStatusCompleted, fmt.Sprintf("candidate canary shifted to %d%%", weight), state.Candidate.ID, map[string]any{
				"candidate_weight":  weight,
				"stable_weight":     traffic.StableWeight,
				"traffic_policy_id": traffic.ID,
			})
			s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.canary.shifted", state.Candidate.ID, map[string]string{
				"operation_id":     op.ID,
				"candidate_weight": fmt.Sprintf("%d", weight),
			})
			routePolicyUpdatedAt := time.Now().UTC()
			if !s.waitSafeRolloutCanaryEdgeRouteBundleApplied(ctx, op, state, weight, routePolicyUpdatedAt) {
				if promoted, err := s.safeRolloutAlreadyPromoted(state); err != nil {
					return err
				} else if promoted {
					observedCanaryTraffic = false
					break
				}
				// A publication wait is not evidence of a bad executable. Keep
				// the exact shifted weight and resume before the observation gate.
				return safeRolloutTrafficPending(ctx)
			}
			observedCanaryTraffic = true
			if err := s.sleepSafeRolloutObservation(ctx, time.Duration(plan.Canary.MinObservationSeconds)*time.Second); err != nil {
				return err
			}
			if promoted, err := s.safeRolloutAlreadyPromoted(state); err != nil {
				return err
			} else if promoted {
				observedCanaryTraffic = false
				break
			}
			gate = s.evaluateSafeRolloutCandidateCanaryGate(ctx, state, plan.Gate)
			if err := ctx.Err(); err != nil {
				return err
			}
			if gate.Status == model.AppReleaseGateStatusFail {
				if safeRolloutCanaryGateOnlySampleDeficit(gate, plan.Gate) && safeRolloutHasLaterCanaryStep(plan.CanarySteps, index) {
					s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "canary_gate", model.ReleaseStepStatusSkipped, fmt.Sprintf("candidate canary gate inconclusive at %d%%; continuing to next canary weight", weight), state.Candidate.ID, map[string]any{
						"candidate_weight": weight,
						"gate":             gate,
						"reason":           "candidate or matched latency cohort samples below minimum",
					})
					s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.gate.inconclusive", state.Candidate.ID, map[string]string{
						"operation_id":      op.ID,
						"phase":             "canary_gate",
						"candidate_weight":  fmt.Sprintf("%d", weight),
						"candidate_release": state.Candidate.ID,
						"reason":            "candidate or matched latency cohort samples below minimum",
					})
					continue
				}
				evidenceID := s.recordSafeRolloutGateFailureEvidence(op, state.CandidateApp, state.Candidate, gate, fmt.Sprintf("candidate canary gate failed at %d%%", weight))
				s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "canary_gate", model.ReleaseStepStatusFailed, fmt.Sprintf("candidate canary gate failed at %d%%", weight), state.Candidate.ID, map[string]any{
					"candidate_weight": weight,
					"gate":             gate,
					"evidence_id":      evidenceID,
				})
				s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.gate.fail", state.Candidate.ID, map[string]string{
					"operation_id":      op.ID,
					"phase":             "canary_gate",
					"candidate_weight":  fmt.Sprintf("%d", weight),
					"evidence_id":       evidenceID,
					"candidate_release": state.Candidate.ID,
				})
				_ = s.abortSafeZeroDowntimeRollout(ctx, op, state, fmt.Sprintf("candidate canary gate failed at %d%%: %s", weight, strings.Join(gate.Failures, "; ")))
				return fmt.Errorf("safe zero downtime rollout canary gate failed at %d%%: %s", weight, strings.Join(gate.Failures, "; "))
			}
			s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "canary_gate", model.ReleaseStepStatusCompleted, fmt.Sprintf("candidate canary gate passed at %d%%", weight), state.Candidate.ID, map[string]any{
				"candidate_weight": weight,
				"gate":             gate,
			})
			s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.gate.pass", state.Candidate.ID, map[string]string{
				"operation_id":      op.ID,
				"phase":             "canary_gate",
				"candidate_weight":  fmt.Sprintf("%d", weight),
				"candidate_release": state.Candidate.ID,
			})
		}
	}
	finalPolicy := plan.Gate
	if !observedCanaryTraffic {
		finalPolicy.MinCandidateRequests = 0
	}
	if observedCanaryTraffic {
		gate = s.evaluateSafeRolloutCandidateCanaryGate(ctx, state, finalPolicy)
	} else {
		gate = s.releaseGateEvaluator().Evaluate(ctx, state.CandidateApp, state.Candidate, finalPolicy)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if gate.Status == model.AppReleaseGateStatusFail {
		evidenceID := s.recordSafeRolloutGateFailureEvidence(op, state.CandidateApp, state.Candidate, gate, "candidate final gate failed")
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "final_gate", model.ReleaseStepStatusFailed, "candidate final gate failed", state.Candidate.ID, map[string]any{
			"gate":        gate,
			"evidence_id": evidenceID,
		})
		s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.gate.fail", state.Candidate.ID, map[string]string{
			"operation_id": op.ID,
			"phase":        "final_gate",
			"evidence_id":  evidenceID,
		})
		_ = s.abortSafeZeroDowntimeRollout(ctx, op, state, "candidate final gate failed: "+strings.Join(gate.Failures, "; "))
		return fmt.Errorf("safe zero downtime rollout final gate failed: %s", strings.Join(gate.Failures, "; "))
	}
	s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "final_gate", model.ReleaseStepStatusCompleted, "candidate final gate passed", state.Candidate.ID, map[string]any{
		"gate": gate,
	})
	traffic, err := service.PromoteRelease(ctx, principal, state.CandidateApp, state.Candidate, 100)
	if err != nil {
		return fmt.Errorf("promote candidate release after safe rollout gate: %w", err)
	}
	if promoted, err := s.Store.GetAppRelease(state.CandidateApp.TenantID, true, state.Candidate.ID); err == nil {
		state.Candidate = promoted
	}
	s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "promote", model.ReleaseStepStatusCompleted, "candidate promoted to stable", state.Candidate.ID, map[string]any{
		"traffic_policy_id": traffic.ID,
	})
	s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.promote", state.Candidate.ID, map[string]string{
		"operation_id": op.ID,
		"mode":         "safe_zero_downtime",
	})
	if !s.waitSafeRolloutEdgeRouteBundleApplied(ctx, op, state) {
		return safeRolloutTrafficPending(ctx)
	}
	if !s.recheckSafeRolloutCandidateBeforeRetire(ctx, op, state, "pre_alignment_retire_gate", false) {
		return safeRolloutHandoffProbePending(ctx)
	}
	state.ServingVerified = true
	state.StableAlignmentAllowed = true
	return nil
}

// Manual promotion is authoritative traffic intent. Resume at the normal
// readiness and canonical-drain gates instead of overwriting it with a stale step.
func (s *Service) safeRolloutAlreadyPromoted(state *safeRolloutState) (bool, error) {
	policy, err := s.Store.GetAppTrafficPolicy(state.CandidateApp.TenantID, true, state.CandidateApp.ID)
	if err != nil {
		return false, err
	}
	if policy.Mode != model.AppTrafficModeSingle || policy.StableReleaseID != state.Candidate.ID ||
		policy.StableWeight != 100 || policy.CandidateWeight != 0 || policy.CandidateReleaseID != "" {
		return false, nil
	}
	current, err := s.Store.GetAppRelease(state.CandidateApp.TenantID, true, state.Candidate.ID)
	if err != nil {
		return false, err
	}
	if current.Role != model.AppReleaseRoleStable || current.Status != model.AppReleaseStatusServing ||
		!s.safeRolloutBoundReleaseMatchesApp(state.CandidateApp, current) {
		return false, fmt.Errorf("promoted release does not match the verified candidate")
	}
	state.Candidate = current
	return true, nil
}

func (s *Service) alignSafeRolloutPromotedStableRelease(ctx context.Context, op model.Operation, state *safeRolloutState) (bool, error) {
	if state == nil || !state.Enabled || !state.StableAlignmentAllowed {
		return true, nil
	}
	latest, err := s.Store.GetAppRelease(state.CandidateApp.TenantID, true, state.Candidate.ID)
	if err != nil {
		return false, fmt.Errorf("read promoted safe rollout release: %w", err)
	}
	if !s.safeRolloutBoundReleaseMatchesApp(state.CandidateApp, latest) {
		return false, fmt.Errorf("canonical target differs from bound release executable intent")
	}
	aligned := s.safeRolloutApplyCanonicalStableFields(ctx, state.CandidateApp, latest, "safe rollout promoted stable aligned to canonical service")
	aligned.Role = model.AppReleaseRoleStable
	aligned.Status = model.AppReleaseStatusServing
	aligned.StatusReason = ""
	// A retry must not reset when the canonical target was first published.
	if latest.DeploymentName != aligned.DeploymentName || latest.ServiceName != aligned.ServiceName || latest.UpstreamURL != aligned.UpstreamURL {
		updated, err := s.Store.UpdateAppRelease(aligned)
		if err != nil {
			return false, fmt.Errorf("align promoted safe rollout release to canonical stable service: %w", err)
		}
		latest = updated
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "stable_release_alignment", model.ReleaseStepStatusCompleted, "promoted stable release points to canonical service", updated.ID, map[string]any{
			"upstream_url":      updated.UpstreamURL,
			"deployment_name":   updated.DeploymentName,
			"service_name":      updated.ServiceName,
			"stable_release_id": updated.ID,
		})
	}
	state.Candidate = latest
	if !s.waitSafeRolloutStableReleaseEdgeRouteBundleApplied(ctx, op, state, latest.UpdatedAt) {
		return false, ctx.Err()
	}
	return true, nil
}

func (s *Service) ensureSafeRolloutCanonicalStableBaseline(ctx context.Context, op model.Operation, app model.App, principal model.Principal) (model.AppRelease, error) {
	if s == nil || s.Store == nil {
		return model.AppRelease{}, fmt.Errorf("app release store is nil")
	}
	releases, err := s.Store.ListAppReleases(model.AppReleaseFilter{
		TenantID:      app.TenantID,
		AppID:         app.ID,
		ActiveOnly:    true,
		PlatformAdmin: true,
	})
	if err != nil {
		return model.AppRelease{}, err
	}
	policy, policyFound, err := s.safeRolloutTrafficPolicyForApp(app, principal)
	if err != nil {
		return model.AppRelease{}, err
	}

	stable, found := safeRolloutSelectStableBaselineRelease(releases, policy, policyFound)
	if !found {
		stable = s.safeRolloutNewCanonicalStableRelease(ctx, app)
		created, err := s.Store.CreateAppRelease(stable)
		if err != nil {
			return model.AppRelease{}, err
		}
		stable = created
	} else if stable.RevisionWorkload == nil {
		aligned := s.safeRolloutApplyCanonicalStableFields(ctx, app, stable, "safe rollout canonical stable baseline")
		updated, err := s.Store.UpdateAppRelease(aligned)
		if err != nil {
			return model.AppRelease{}, err
		}
		stable = updated
	} else if stable.Role != model.AppReleaseRoleStable ||
		(stable.Status != model.AppReleaseStatusReady && stable.Status != model.AppReleaseStatusServing) {
		return model.AppRelease{}, fmt.Errorf("bound baseline is not an active stable release")
	}
	// An already bound stable keeps its verified target and executable intent.
	// A later AppSpec is not evidence that the canonical workload serves it.

	for _, release := range releases {
		if release.ID == stable.ID || release.Role != model.AppReleaseRoleStable {
			continue
		}
		release.Role = model.AppReleaseRolePrevious
		release.Status = model.AppReleaseStatusDraining
		release.StatusReason = "superseded by canonical safe rollout stable baseline " + stable.ID
		release.ReleaseMessage = "previous stable kept draining as rollback target"
		_, _ = s.Store.UpdateAppRelease(release)
	}

	policy = safeRolloutCanonicalStableTrafficPolicy(policy, policyFound, app, principal, stable.ID)
	if _, err := s.Store.UpsertAppTrafficPolicy(policy); err != nil {
		return model.AppRelease{}, err
	}
	s.recordSafeRolloutReleaseStep(op, app, "stable_baseline", model.ReleaseStepStatusCompleted, "canonical stable release ready before safe rollout", stable.ID, map[string]any{
		"stable_release_id": stable.ID,
		"upstream_url":      stable.UpstreamURL,
		"deployment_name":   stable.DeploymentName,
		"service_name":      stable.ServiceName,
	})
	return stable, nil
}

func (s *Service) safeRolloutTrafficPolicyForApp(app model.App, principal model.Principal) (model.AppTrafficPolicy, bool, error) {
	policy, err := s.Store.GetAppTrafficPolicy(principal.TenantID, principal.IsPlatformAdmin(), app.ID)
	if err == nil {
		return policy, true, nil
	}
	if errors.Is(err, store.ErrNotFound) {
		return model.AppTrafficPolicy{}, false, nil
	}
	return model.AppTrafficPolicy{}, false, err
}

func safeRolloutSelectStableBaselineRelease(releases []model.AppRelease, policy model.AppTrafficPolicy, policyFound bool) (model.AppRelease, bool) {
	if policyFound && strings.TrimSpace(policy.StableReleaseID) != "" {
		for _, release := range releases {
			if release.ID == strings.TrimSpace(policy.StableReleaseID) && release.AppID == policy.AppID {
				return release, true
			}
		}
	}
	for _, release := range releases {
		if release.Role == model.AppReleaseRoleStable {
			return release, true
		}
	}
	for _, release := range releases {
		if release.Role == model.AppReleaseRolePrevious {
			return release, true
		}
	}
	return model.AppRelease{}, false
}

func safeRolloutCanonicalStableTrafficPolicy(policy model.AppTrafficPolicy, policyFound bool, app model.App, principal model.Principal, stableReleaseID string) model.AppTrafficPolicy {
	if !policyFound {
		policy = model.AppTrafficPolicy{
			TenantID:      app.TenantID,
			AppID:         app.ID,
			StickyCookie:  "Fugue-Release-Stickiness",
			UpdatedByType: principal.ActorType,
			UpdatedByID:   principal.ActorID,
		}
	}
	policy.Mode = model.AppTrafficModeSingle
	policy.StableReleaseID = strings.TrimSpace(stableReleaseID)
	policy.CandidateReleaseID = ""
	policy.StableWeight = 100
	policy.CandidateWeight = 0
	policy.UpdatedByType = principal.ActorType
	policy.UpdatedByID = principal.ActorID
	if strings.TrimSpace(policy.StickyCookie) == "" {
		policy.StickyCookie = "Fugue-Release-Stickiness"
	}
	return policy
}

func (s *Service) safeRolloutNewCanonicalStableRelease(ctx context.Context, app model.App) model.AppRelease {
	now := time.Now().UTC()
	status := model.AppReleaseStatusReady
	if app.Status.CurrentReplicas <= 0 {
		status = model.AppReleaseStatusCreating
	}
	spec := cloneControllerAppSpec(&app.Spec)
	release := model.AppRelease{
		TenantID:         app.TenantID,
		AppID:            app.ID,
		Role:             model.AppReleaseRoleStable,
		SourceRef:        releaseflow.AppReleaseSourceRef(app),
		ResolvedImageRef: strings.TrimSpace(app.Spec.Image),
		RuntimeID:        strings.TrimSpace(app.Spec.RuntimeID),
		Status:           status,
		ReleaseMessage:   "safe rollout canonical stable baseline",
		SpecSnapshot:     spec,
		ReadyAt:          &now,
	}
	return s.safeRolloutApplyCanonicalStableFields(ctx, app, release, release.ReleaseMessage)
}

func (s *Service) safeRolloutApplyCanonicalStableFields(ctx context.Context, app model.App, release model.AppRelease, message string) model.AppRelease {
	now := time.Now().UTC()
	prepared := s.Renderer.PrepareApp(app)
	originalRole := release.Role
	if release.RevisionWorkload == nil {
		release.TenantID = app.TenantID
		release.AppID = app.ID
		release.SourceRef = releaseflow.AppReleaseSourceRef(app)
		release.ResolvedImageRef = strings.TrimSpace(app.Spec.Image)
		release.RuntimeID = strings.TrimSpace(app.Spec.RuntimeID)
		release.SpecSnapshot = cloneControllerAppSpec(&app.Spec)
	}
	release.Role = model.AppReleaseRoleStable
	if release.Status == "" ||
		release.Status == model.AppReleaseStatusFailed ||
		release.Status == model.AppReleaseStatusRetired ||
		release.Status == model.AppReleaseStatusDraining ||
		originalRole != model.AppReleaseRoleStable {
		release.Status = model.AppReleaseStatusReady
	}
	release.UpstreamURL = s.controllerServiceURLForApp(ctx, app)
	release.DeploymentName = runtime.RuntimeAppResourceNameWithOptions(prepared, runtime.RenderOptions{StrictDrain: s.Renderer.StrictDrain})
	release.ServiceName = runtime.RuntimeAppServiceNameWithOptions(prepared, runtime.RenderOptions{StrictDrain: s.Renderer.StrictDrain})
	release.StatusReason = ""
	if strings.TrimSpace(message) != "" {
		release.ReleaseMessage = strings.TrimSpace(message)
	}
	release.ReadyAt = releaseflow.FirstNonNilTime(release.ReadyAt, &now)
	return release
}

func (s *Service) safeRolloutBoundReleaseMatchesApp(app model.App, release model.AppRelease) bool {
	if release.RevisionWorkload == nil {
		return true
	}
	if release.SpecSnapshot == nil || release.AppID != app.ID || release.TenantID != app.TenantID ||
		release.RuntimeID != strings.TrimSpace(app.Spec.RuntimeID) {
		return false
	}
	original := app
	original.Spec = *cloneControllerAppSpec(release.SpecSnapshot)
	return !s.safeRolloutCandidateChangesPodTemplate(original, app, runtime.SchedulingConstraints{})
}

func (s *Service) waitSafeRolloutCanaryEdgeRouteBundleApplied(ctx context.Context, op model.Operation, state *safeRolloutState, weight int, since time.Time) bool {
	if state == nil || !state.Enabled {
		return true
	}
	observer := s.edgeBundleObserverForSafeRollout()
	observation, err := observer.WaitForSafeRolloutEdgeRouteBundle(ctx, state.CandidateApp, state.Candidate, weight, since)
	payload := map[string]any{
		"candidate_weight": weight,
		"observation":      observation.Summary,
	}
	if err != nil {
		payload["error"] = err.Error()
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "canary_edge_bundle_wait", model.ReleaseStepStatusRunning, fmt.Sprintf("traffic publication pending: canary edge confirmation observation did not complete at %d%%", weight), state.Candidate.ID, payload)
		s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.canary.blocked", state.Candidate.ID, map[string]string{
			"operation_id":     op.ID,
			"phase":            "canary_edge_bundle_wait",
			"candidate_weight": fmt.Sprintf("%d", weight),
			"reason":           err.Error(),
			"waiting_nodes":    strings.Join(observation.WaitingNodes, ","),
		})
		return false
	}
	status := model.ReleaseStepStatusCompleted
	summary := fmt.Sprintf("edge route bundle applied for candidate canary at %d%%", weight)
	if !observation.Ready {
		status = model.ReleaseStepStatusRunning
		summary = fmt.Sprintf("traffic publication pending: canary edge route bundle not applied at %d%%", weight)
		if observation.HasCapabilityMismatch() {
			summary = fmt.Sprintf("traffic publication blocked: origin VIP worker capability mismatch (%s)", strings.Join(observation.WaitingNodes, ", "))
		}
	}
	s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "canary_edge_bundle_wait", status, summary, state.Candidate.ID, payload)
	if !observation.Ready {
		s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.canary.blocked", state.Candidate.ID, map[string]string{
			"operation_id":     op.ID,
			"phase":            "canary_edge_bundle_wait",
			"candidate_weight": fmt.Sprintf("%d", weight),
			"required_nodes":   fmt.Sprintf("%d", observation.RequiredNodes),
			"ready_nodes":      fmt.Sprintf("%d", observation.ReadyNodes),
			"waiting_nodes":    strings.Join(observation.WaitingNodes, ","),
		})
	}
	return observation.Ready
}

func (s *Service) waitSafeRolloutEdgeRouteBundleApplied(ctx context.Context, op model.Operation, state *safeRolloutState) bool {
	if state == nil || !state.Enabled {
		return true
	}
	since := time.Now().UTC()
	if state.Candidate.PromotedAt != nil {
		since = state.Candidate.PromotedAt.UTC()
	}
	policyStamp := s.safeRolloutObservedTrafficPolicy(state.Candidate, op)
	observation, err := s.observeSafeRolloutRetirementTraffic(ctx, state.CandidateApp, state.Candidate, since)
	payload := map[string]any{
		"observation": observation.Summary,
	}
	if err != nil {
		payload["error"] = err.Error()
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "edge_bundle_wait", model.ReleaseStepStatusRunning, "traffic publication pending: edge confirmation observation did not complete", state.Candidate.ID, payload)
		s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.previous_retire.paused", state.Candidate.ID, map[string]string{
			"operation_id": op.ID,
			"phase":        "edge_bundle_wait",
			"reason":       err.Error(),
		})
		return false
	}
	status := model.ReleaseStepStatusCompleted
	summary := "edge route bundle applied before previous retire"
	s.safeRolloutAttachVerifiedTrafficPolicy(payload, state.Candidate, op, policyStamp, observation)
	if !observation.Ready {
		status = model.ReleaseStepStatusRunning
		summary = "traffic publication pending: waiting for edge route bundle application"
		if observation.HasCapabilityMismatch() {
			summary = fmt.Sprintf("traffic publication blocked: origin VIP worker capability mismatch (%s)", strings.Join(observation.WaitingNodes, ", "))
		}
	}
	s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "edge_bundle_wait", status, summary, state.Candidate.ID, payload)
	if !observation.Ready {
		s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.previous_retire.paused", state.Candidate.ID, map[string]string{
			"operation_id":   op.ID,
			"phase":          "edge_bundle_wait",
			"required_nodes": fmt.Sprintf("%d", observation.RequiredNodes),
			"ready_nodes":    fmt.Sprintf("%d", observation.ReadyNodes),
			"waiting_nodes":  strings.Join(observation.WaitingNodes, ","),
		})
	}
	return observation.Ready
}

// The durable status is an internal lifecycle required by older Controllers.
// A separately recorded positive observation must match the exact traffic
// revision read before and after the independent Edge proof.
func (s *Service) safeRolloutObservedTrafficPolicy(release model.AppRelease, op model.Operation) string {
	if release.PromotedAt == nil || release.RevisionWorkload == nil || release.RevisionWorkload.OperationID != op.ID {
		return ""
	}
	policy, err := s.Store.GetAppTrafficPolicy(release.TenantID, false, release.AppID)
	if err != nil || policy.Mode != model.AppTrafficModeSingle || policy.StableReleaseID != release.ID ||
		policy.StableWeight != 100 || policy.CandidateReleaseID != "" || policy.CandidateWeight != 0 {
		return ""
	}
	return policy.UpdatedAt.UTC().Format(time.RFC3339Nano)
}

func (s *Service) safeRolloutAttachVerifiedTrafficPolicy(payload map[string]any, release model.AppRelease, op model.Operation, stamp string, observation safeRolloutEdgeBundleObservation) {
	digest, _ := observation.Summary["expected_app_traffic_digest"].(string)
	if observation.Ready && observation.RequiredNodes > 0 && observation.ReadyNodes == observation.RequiredNodes &&
		digest != "" && stamp != "" && stamp == s.safeRolloutObservedTrafficPolicy(release, op) {
		payload["verified_traffic_policy_updated_at"] = stamp
	}
}

func (s *Service) waitSafeRolloutStableReleaseEdgeRouteBundleApplied(ctx context.Context, op model.Operation, state *safeRolloutState, since time.Time) bool {
	if state == nil || !state.Enabled {
		return true
	}
	observer := s.edgeBundleObserverForSafeRollout()
	policyStamp := s.safeRolloutObservedTrafficPolicy(state.Candidate, op)
	observation, err := observer.WaitForSafeRolloutEdgeRouteBundle(ctx, state.CandidateApp, state.Candidate, 0, since)
	payload := map[string]any{
		"observation": observation.Summary,
	}
	if err != nil {
		payload["error"] = err.Error()
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "stable_release_edge_bundle_wait", model.ReleaseStepStatusRunning, "traffic publication pending: canonical edge confirmation observation did not complete", state.Candidate.ID, payload)
		s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.previous_retire.paused", state.Candidate.ID, map[string]string{
			"operation_id": op.ID,
			"phase":        "stable_release_edge_bundle_wait",
			"reason":       err.Error(),
		})
		return false
	}
	status := model.ReleaseStepStatusCompleted
	summary := "edge route bundle applied for canonical stable release"
	s.safeRolloutAttachVerifiedTrafficPolicy(payload, state.Candidate, op, policyStamp, observation)
	if !observation.Ready {
		status = model.ReleaseStepStatusRunning
		summary = "traffic publication pending: waiting for canonical edge route bundle application"
		if observation.HasCapabilityMismatch() {
			summary = fmt.Sprintf("traffic publication blocked: origin VIP worker capability mismatch (%s)", strings.Join(observation.WaitingNodes, ", "))
		}
	}
	s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "stable_release_edge_bundle_wait", status, summary, state.Candidate.ID, payload)
	if !observation.Ready {
		s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.previous_retire.paused", state.Candidate.ID, map[string]string{
			"operation_id":   op.ID,
			"phase":          "stable_release_edge_bundle_wait",
			"required_nodes": fmt.Sprintf("%d", observation.RequiredNodes),
			"ready_nodes":    fmt.Sprintf("%d", observation.ReadyNodes),
			"waiting_nodes":  strings.Join(observation.WaitingNodes, ","),
		})
	}
	return observation.Ready
}

func (s *Service) edgeBundleObserverForSafeRollout() safeRolloutEdgeBundleObserver {
	if s != nil && s.safeRolloutEdgeBundleObserver != nil {
		return s.safeRolloutEdgeBundleObserver
	}
	var sleep func(context.Context, time.Duration) error
	if s != nil {
		sleep = s.safeRolloutSleep
	}
	return edgeevidence.Observer{
		Nodes: s.Store, Traffic: s.Store, Membership: s.Store, ServingEdges: s.Store, Sleep: sleep,
		AcquireRead: acquireReleaseRetirementRead, PublicationPending: store.ErrSafeRolloutServingPublicationPending,
		OriginDirectTargets: s.Config.OriginDirectTargets, OriginDispatchProofKey: s.Config.OriginDispatchProofKey,
		ExpectedOriginDispatch: s.Store.ExpectedSafeRolloutOriginDispatch,
	}
}

func (s *Service) recheckSafeRolloutCandidateBeforeRetire(ctx context.Context, op model.Operation, state *safeRolloutState, phase string, includeTrafficMetrics bool) bool {
	if state == nil || !state.Enabled {
		return true
	}
	gate := s.evaluateSafeRolloutHandoffGate(ctx, state.CandidateApp, state.Candidate, s.safeRolloutPlanForApp(state.CandidateApp).Gate, includeTrafficMetrics)
	status := model.ReleaseStepStatusCompleted
	summary := "candidate retire gate passed"
	if gate.Status == model.AppReleaseGateStatusFail {
		status = model.ReleaseStepStatusSkipped
		summary = "previous retire paused: candidate retire gate failed"
	}
	s.recordSafeRolloutReleaseStep(op, state.CandidateApp, phase, status, summary, state.Candidate.ID, map[string]any{
		"gate": gate,
	})
	if gate.Status == model.AppReleaseGateStatusFail {
		s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.previous_retire.paused", state.Candidate.ID, map[string]string{
			"operation_id": op.ID,
			"phase":        phase,
			"reason":       strings.Join(gate.Failures, "; "),
		})
		return false
	}
	return true
}

// Traffic quality gates promotion. After publication, handoff and retirement
// still require active probes and their own traffic, readiness and drain proofs.
func (s *Service) evaluateSafeRolloutHandoffGate(ctx context.Context, app model.App, release model.AppRelease, policy model.AppReleaseGatePolicy, includeTrafficMetrics bool) model.AppReleaseGateResult {
	evaluator := s.releaseGateEvaluator()
	window := time.Duration(policy.WindowSeconds) * time.Second
	if window <= 0 || window > time.Minute {
		window = time.Minute
	}
	gate := model.AppReleaseGateResult{
		Status:      model.AppReleaseGateStatusPass,
		ReleaseID:   release.ID,
		Role:        release.Role,
		Window:      window.String(),
		Evidence:    []string{},
		Warnings:    []string{},
		Failures:    []string{},
		Metrics:     map[string]any{},
		EvaluatedAt: time.Now().UTC(),
	}
	if len(policy.Probes) > 0 {
		gate.ProbeResults = evaluator.RunProbes(ctx, release, policy.Probes)
		for _, result := range gate.ProbeResults {
			if result.Status == model.AppReleaseGateStatusFail {
				gate.Failures = append(gate.Failures, fmt.Sprintf("probe %s failed: %s", firstNonEmptyString(result.Name, result.Path), result.Error))
			}
		}
	}
	if includeTrafficMetrics && s.releaseGateMetricsQuerier != nil {
		if metrics, err := s.releaseGateMetricsQuerier.QueryReleaseGateMetrics(ctx, app.ID, release.ID, release.Role, window); err == nil {
			passivePolicy := policy
			passivePolicy.MinCandidateRequests = 0
			gate.Metrics = metrics
			gate.Evidence = append(gate.Evidence, releaseflow.ReleaseGateMetricEvidence(metrics)...)
			gate.Failures = append(gate.Failures, releaseflow.ReleaseGateMetricFailures(metrics, passivePolicy)...)
		} else {
			gate.Warnings = append(gate.Warnings, "short-window passive release metrics unavailable: "+err.Error())
		}
	} else if includeTrafficMetrics {
		gate.Warnings = append(gate.Warnings, "short-window passive release metrics unavailable: metrics querier is not configured")
	}
	if len(gate.Failures) > 0 {
		gate.Status = model.AppReleaseGateStatusFail
	}
	return gate
}

func (s *Service) evaluateSafeRolloutCandidateCanaryGate(ctx context.Context, state *safeRolloutState, policy model.AppReleaseGatePolicy) model.AppReleaseGateResult {
	window := time.Duration(policy.WindowSeconds) * time.Second
	if window <= 0 {
		window = releaseflow.DefaultAppReleaseGateWindow
	}

	evaluator := s.releaseGateEvaluator()
	gate := model.AppReleaseGateResult{
		Status:      model.AppReleaseGateStatusPass,
		ReleaseID:   state.Candidate.ID,
		Role:        state.Candidate.Role,
		Window:      window.String(),
		Evidence:    []string{},
		Warnings:    []string{},
		Failures:    []string{},
		Metrics:     map[string]any{},
		EvaluatedAt: time.Now().UTC(),
	}
	if len(policy.Probes) > 0 {
		gate.ProbeResults = evaluator.RunProbes(ctx, state.Candidate, policy.Probes)
		for _, result := range gate.ProbeResults {
			if result.Status == model.AppReleaseGateStatusFail {
				gate.Failures = append(gate.Failures, fmt.Sprintf("probe %s failed: %s", firstNonEmptyString(result.Name, result.Path), result.Error))
			}
		}
	}
	if s.releaseGateMetricsQuerier == nil {
		gate.Warnings = append(gate.Warnings, "comparative release metrics unavailable: metrics querier is not configured")
		gate.Failures = append(gate.Failures, "comparative release metrics unavailable: metrics querier is not configured")
		gate.Status = model.AppReleaseGateStatusFail
		return gate
	}

	candidateMetrics, err := s.querySafeRolloutReleaseComparisonMetrics(ctx, state.CandidateApp.ID, state.Candidate.ID, state.Candidate.Role, window)
	if err != nil {
		gate.Warnings = append(gate.Warnings, "comparative candidate release metrics unavailable: "+err.Error())
		gate.Failures = append(gate.Failures, "comparative candidate release metrics unavailable: "+err.Error())
		gate.Status = model.AppReleaseGateStatusFail
		return gate
	}
	gate.Metrics = candidateMetrics
	gate.Evidence = append(gate.Evidence, releaseflow.ReleaseGateMetricEvidence(candidateMetrics)...)
	gate.Failures = append(gate.Failures, releaseflow.ReleaseGateMetricFailures(candidateMetrics, policy)...)

	stableMetrics, err := s.querySafeRolloutStableComparisonMetrics(ctx, state, window)
	if err != nil {
		gate.Warnings = append(gate.Warnings, "comparative stable release metrics unavailable: "+err.Error())
		gate.Failures = append(gate.Failures, "comparative stable release metrics unavailable: "+err.Error())
		gate.Status = model.AppReleaseGateStatusFail
		return gate
	}
	comparison := releaseflow.BuildReleaseGateComparisonMetrics(candidateMetrics, stableMetrics)
	if querier, ok := s.releaseGateMetricsQuerier.(releaseflow.ReleaseGateLatencyCohortsQuerier); ok {
		cohortMetrics, failures, warnings, err := safeRolloutLatencyComparison(ctx, querier, state, policy, window)
		if err != nil {
			gate.Failures = append(gate.Failures, "comparative latency cohorts unavailable: "+err.Error())
			gate.Status = model.AppReleaseGateStatusFail
			return gate
		}
		comparison["latency_comparison"] = cohortMetrics
		comparison["latency_cohorts_evaluated"] = true
		gate.Failures = append(gate.Failures, failures...)
		gate.Warnings = append(gate.Warnings, warnings...)
		gate.Evidence = append(gate.Evidence, fmt.Sprintf("matched latency cohorts=%d candidate_requests=%.0f", len(cohortMetrics["cohorts"].([]map[string]any)), releaseflow.FloatMetric(cohortMetrics, "matched_candidate_requests")))
	} else if policy.LatencyCohortModel {
		gate.Failures = append(gate.Failures, "model latency cohort correlation is unavailable")
	}
	if gate.Metrics == nil {
		gate.Metrics = map[string]any{}
	}
	gate.Metrics["stable_request_count"] = releaseflow.FloatMetric(stableMetrics, "request_count")
	gate.Metrics["stable_error_5xx_rate"] = releaseflow.FloatMetric(stableMetrics, "error_5xx_rate")
	gate.Metrics["stable_edge_upstream_error_rate"] = releaseflow.FloatMetric(stableMetrics, "edge_upstream_error_rate")
	gate.Metrics["stable_status_2xx_rate"] = releaseflow.FloatMetric(stableMetrics, "status_2xx_rate")
	gate.Metrics["stable_status_4xx_rate"] = releaseflow.FloatMetric(stableMetrics, "status_4xx_rate")
	gate.Metrics["stable_p95_ttfb_ms"] = releaseflow.FloatMetric(stableMetrics, "p95_ttfb_ms")
	gate.Metrics["stable_p99_duration_ms"] = releaseflow.FloatMetric(stableMetrics, "p99_duration_ms")
	gate.Metrics["comparison"] = comparison
	gate.Evidence = append(gate.Evidence, releaseflow.ReleaseGateComparisonEvidence(comparison)...)
	gate.Failures = append(gate.Failures, releaseflow.ReleaseGateComparisonFailures(comparison, policy)...)
	if len(gate.Failures) > 0 {
		gate.Status = model.AppReleaseGateStatusFail
	}
	return gate
}

func (s *Service) querySafeRolloutStableComparisonMetrics(ctx context.Context, state *safeRolloutState, window time.Duration) (map[string]any, error) {
	return s.querySafeRolloutReleaseComparisonMetrics(ctx, state.CandidateApp.ID, state.StableRelease.ID, model.AppReleaseRoleStable, window)
}

func (s *Service) querySafeRolloutReleaseComparisonMetrics(ctx context.Context, appID, releaseID, releaseRole string, window time.Duration) (map[string]any, error) {
	if rawQuerier, ok := s.releaseGateMetricsQuerier.(releaseflow.ReleaseGateRawMetricsQuerier); ok {
		if metrics, err := rawQuerier.QueryReleaseGateRawMetrics(ctx, appID, releaseID, releaseRole, window); err == nil {
			return metrics, nil
		} else {
			return nil, err
		}
	}
	return s.releaseGateMetricsQuerier.QueryReleaseGateMetrics(ctx, appID, releaseID, releaseRole, window)
}

func (s *Service) finalizeSafeZeroDowntimePreviousRetire(ctx context.Context, op model.Operation, state *safeRolloutState) {
	if state == nil || !state.Enabled || !state.StableAlignmentAllowed {
		return
	}
	if !s.recheckSafeRolloutCandidateBeforeRetire(ctx, op, state, "pre_previous_retire_gate", false) {
		return
	}
	s.retireWithdrawnSafeRolloutRelease(ctx, op, state)
}

// Background retirement does not promote or replace a serving workload. Once
// retention expires, a business health regression must not retain withdrawn
// revisions indefinitely. Traffic withdrawal, workload identity, drain and CAS
// proofs below remain mandatory, independently of the foreground health gate.
func (s *Service) retireWithdrawnSafeRolloutRelease(ctx context.Context, op model.Operation, state *safeRolloutState) {
	if state == nil || !state.Enabled || !state.StableAlignmentAllowed {
		return
	}
	policy, err := s.Store.GetAppTrafficPolicy(state.CandidateApp.TenantID, true, state.CandidateApp.ID)
	if err != nil {
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "previous_retire", model.ReleaseStepStatusSkipped, "previous retire paused: traffic policy unavailable", state.Candidate.ID, map[string]any{"error": err.Error()})
		return
	}
	if strings.TrimSpace(policy.StableReleaseID) != strings.TrimSpace(state.Candidate.ID) ||
		strings.TrimSpace(policy.CandidateReleaseID) != "" ||
		policy.StableWeight != 100 ||
		policy.CandidateWeight != 0 {
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "previous_retire", model.ReleaseStepStatusSkipped, "previous retire paused: previous release may still receive traffic", state.Candidate.ID, map[string]any{
			"traffic_policy": policy,
		})
		s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.previous_retire.paused", state.Candidate.ID, map[string]string{
			"operation_id": op.ID,
			"phase":        "previous_retire",
			"reason":       "traffic policy still references non-stable traffic",
		})
		return
	}
	previous, err := s.Store.GetAppRelease(state.CandidateApp.TenantID, true, state.StableRelease.ID)
	if err != nil {
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "previous_retire", model.ReleaseStepStatusSkipped, "previous retire paused: previous release unavailable", state.Candidate.ID, map[string]any{"error": err.Error()})
		return
	}
	if previous.RetentionUntil != nil && time.Now().UTC().Before(*previous.RetentionUntil) {
		return
	}
	if continuity := state.CandidateApp.Spec.Continuity; continuity != nil && continuity.ZeroDowntime != nil {
		graceSince := policy.UpdatedAt
		if state.Candidate.PromotedAt != nil && state.Candidate.PromotedAt.After(graceSince) {
			graceSince = *state.Candidate.PromotedAt
		}
		if previous.UpdatedAt.After(graceSince) {
			graceSince = previous.UpdatedAt
		}
		if time.Now().Before(graceSince.Add(time.Duration(continuity.ZeroDowntime.RetireGraceSeconds) * time.Second)) {
			return
		}
	}
	if s.Config.KubectlApply && previous.RevisionWorkload == nil {
		return
	}
	if s.Config.KubectlApply {
		client, err := s.kubeClient()
		if err != nil {
			return
		}
		referenced, err := s.canonicalServicesReferenceRelease(ctx, client, state.CandidateApp, previous)
		if err != nil || referenced {
			return
		}
	}
	metrics, ok := s.querySafeRolloutDrainMetrics(ctx, op, state.CandidateApp, previous, state.Candidate.PromotedAt)
	if !ok {
		return
	}
	// Drain observation can outlive the proof used for stable alignment. Confirm
	// the current target again before retiring any previous release resources.
	if !s.waitSafeRolloutEdgeRouteBundleApplied(ctx, op, state) {
		return
	}
	if s.Config.KubectlApply {
		if metrics.Workload == nil || metrics.ObservedAt.IsZero() || time.Since(metrics.ObservedAt) > 15*time.Second {
			return
		}
		client, err := s.kubeClient()
		if err != nil {
			return
		}
		target := previous
		target.DeploymentName = previous.RevisionWorkload.DeploymentName
		target.ServiceName = previous.RevisionWorkload.ServiceName
		fresh, err := s.recaptureReleaseDrainWorkload(ctx, client, state.CandidateApp, target, *metrics.Workload)
		if err != nil || !reflect.DeepEqual(metrics.Workload, &fresh) {
			return
		}
		if referenced, err := s.canonicalServicesReferenceRelease(ctx, client, state.CandidateApp, previous); err != nil || referenced {
			return
		}
	}
	if err := ctx.Err(); err != nil {
		return
	}
	retired, err := s.Store.AppReleaseRetirement(state.CandidateApp.TenantID, state.CandidateApp.ID).RetireDrained(ctx, previous, state.Candidate, policy)
	if err != nil {
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "previous_retire", model.ReleaseStepStatusSkipped, "previous retire paused: release record update failed", state.Candidate.ID, map[string]any{"error": err.Error(), "drain_metrics": metrics.Summary})
		return
	}
	s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "previous_retire", model.ReleaseStepStatusCompleted, "previous stable retired after drain metrics reached zero", retired.ID, map[string]any{
		"drain_metrics": metrics.Summary,
	})
	if err := s.cleanupSafeRolloutRetiredResources(ctx, state.CandidateApp, retired); err != nil {
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "previous_resource_cleanup", model.ReleaseStepStatusSkipped, "retired release resource cleanup failed", retired.ID, map[string]any{"error": err.Error()})
	} else if s.Config.KubectlApply {
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "previous_resource_cleanup", model.ReleaseStepStatusCompleted, "retired release resources removed", retired.ID, nil)
	}
	drainEvidence, _ := json.Marshal(metrics.Summary)
	action := "app.release.previous_retired"
	if previous.Status == model.AppReleaseStatusFailed {
		action = "app.release.failed_retired"
	}
	s.appendSafeRolloutAuditEvent(state.CandidateApp, action, retired.ID, map[string]string{
		"source_role":         previous.Role,
		"source_status":       previous.Status,
		"source_reason":       previous.StatusReason,
		"drain_evidence":      string(drainEvidence),
		"observed_at":         metrics.ObservedAt.UTC().Format(time.RFC3339Nano),
		"operation_id":        op.ID,
		"candidate_release":   state.Candidate.ID,
		"active_connections":  fmt.Sprintf("%d", metrics.ActiveConnections),
		"max_active_requests": fmt.Sprintf("%d", metrics.MaxActiveConnections),
	})
}

func (s *Service) cleanupSafeRolloutRetiredResources(ctx context.Context, app model.App, retired model.AppRelease) error {
	if s == nil || !s.Config.KubectlApply {
		return nil
	}
	prepared := s.Renderer.PrepareApp(app)
	canonicalDeployment := runtime.RuntimeAppResourceNameWithOptions(prepared, runtime.RenderOptions{StrictDrain: s.Renderer.StrictDrain})
	canonicalService := runtime.RuntimeAppServiceNameWithOptions(prepared, runtime.RenderOptions{StrictDrain: s.Renderer.StrictDrain})
	if retired.RevisionWorkload == nil {
		return fmt.Errorf("retired release has no immutable workload binding; retain resources until migration")
	}
	if retired.ID == "" || retired.AppID != app.ID || retired.TenantID != app.TenantID || retired.Role != model.AppReleaseRoleRetired || retired.Status != model.AppReleaseStatusRetired || retired.RevisionWorkload.Namespace != runtime.NamespaceForTenant(app.TenantID) {
		return fmt.Errorf("cleanup requires an owned retired release and namespace")
	}
	deploymentName := strings.TrimSpace(retired.RevisionWorkload.DeploymentName)
	serviceName := strings.TrimSpace(retired.RevisionWorkload.ServiceName)
	if deploymentName == "" || strings.EqualFold(deploymentName, canonicalDeployment) || serviceName == "" || strings.EqualFold(serviceName, canonicalService) || retired.RevisionWorkload.DeploymentUID == "" || retired.RevisionWorkload.ServiceUID == "" {
		return fmt.Errorf("cleanup requires complete independent revision identities")
	}
	client, err := s.kubeClient()
	if err != nil {
		return fmt.Errorf("initialize retired release cleanup client: %w", err)
	}
	if referenced, err := s.canonicalServicesReferenceRelease(ctx, client, app, retired); err != nil || referenced {
		return fmt.Errorf("retired release still has a canonical Service reference or its absence is unconfirmed")
	}
	namespace := runtime.NamespaceForTenant(app.TenantID)
	for _, target := range []struct{ path, uid, kind string }{
		{deploymentAPIPath(namespace, deploymentName), retired.RevisionWorkload.DeploymentUID, "Deployment"},
		{"/api/v1/namespaces/" + url.PathEscape(namespace) + "/services/" + url.PathEscape(serviceName), retired.RevisionWorkload.ServiceUID, "Service"},
	} {
		object, found, err := client.getRawObject(ctx, target.path)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		meta := objectMapField(object, "metadata")
		if objectStringField(meta, "uid") != target.uid || !appWorkloadOwnerMatches(meta, map[string]string{runtime.FugueLabelAppID: app.ID, runtime.FugueLabelTenantID: app.TenantID}) || objectStringMapValue(meta["labels"])[runtime.FugueLabelAppReleaseID] != retired.ID {
			return fmt.Errorf("retired %s identity changed before cleanup", target.kind)
		}
		if target.kind == "Deployment" && objectStringMapValue(nestedObjectValue(object, "spec", "template", "metadata", "annotations"))[runtime.FugueAnnotationReleaseKey] != retired.RevisionWorkload.ReleaseKey {
			return fmt.Errorf("retired Deployment executable revision changed")
		}
		if target.kind == "Service" {
			selector := objectStringMapValue(nestedObjectValue(object, "spec", "selector"))
			legacyStopped := retired.StatusReason == "historical runtime verified stopped; original intent retained for audit" && selector[runtime.FugueLabelAppWorkload] == ""
			if selector[runtime.FugueLabelAppReleaseID] != retired.ID || (!legacyStopped && selector[runtime.FugueLabelAppWorkload] != deploymentName) {
				return fmt.Errorf("retired Service selects another revision")
			}
		}
		version := objectStringField(meta, "resourceVersion")
		if version == "" {
			return fmt.Errorf("retired resource has no version")
		}
		if err = client.deleteObjectWithUID(ctx, target.path, target.uid, version); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) reconcileServingReleaseCanonicalTargetIfReady(ctx context.Context, client *kubeClient, namespace string, app model.App) error {
	if s == nil || s.Store == nil || client == nil || app.Spec.Replicas <= 0 {
		return nil
	}
	policy, err := s.Store.GetAppTrafficPolicy(app.TenantID, true, app.ID)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !strings.EqualFold(strings.TrimSpace(policy.Mode), model.AppTrafficModeSingle) ||
		policy.StableWeight != 100 || policy.CandidateWeight != 0 || strings.TrimSpace(policy.StableReleaseID) == "" {
		return nil
	}
	release, err := s.Store.GetAppRelease(app.TenantID, true, policy.StableReleaseID)
	if err != nil {
		return err
	}
	if !strings.EqualFold(strings.TrimSpace(release.Role), model.AppReleaseRoleStable) ||
		!strings.EqualFold(strings.TrimSpace(release.Status), model.AppReleaseStatusServing) ||
		!s.migrationImageRefsEquivalent(app, release.ResolvedImageRef, app.Spec.Image) ||
		!s.safeRolloutBoundReleaseMatchesApp(app, release) {
		return nil
	}
	prepared := s.Renderer.PrepareApp(app)
	canonicalDeployment := runtime.RuntimeAppResourceNameWithOptions(prepared, runtime.RenderOptions{StrictDrain: s.Renderer.StrictDrain})
	canonicalService := runtime.RuntimeAppServiceNameWithOptions(prepared, runtime.RenderOptions{StrictDrain: s.Renderer.StrictDrain})
	if strings.EqualFold(strings.TrimSpace(release.DeploymentName), canonicalDeployment) &&
		strings.EqualFold(strings.TrimSpace(release.ServiceName), canonicalService) {
		return nil
	}

	// A canonical handoff keeps the Service on its immutable candidate until
	// the new canonical template has converged. Rebinding the release here
	// would hide that independent destination from the recovery reconciler.
	liveCanonical, exists, readErr := client.getRawObject(ctx, deploymentAPIPath(namespace, canonicalDeployment))
	if readErr != nil {
		return readErr
	}
	if exists && objectStringMapValue(nestedObjectValue(liveCanonical, "metadata", "annotations"))[safeCanonicalHandoffAnnotation] != "" {
		return nil
	}
	deployment, found, err := client.getDeployment(ctx, namespace, canonicalDeployment)
	if err != nil || !found {
		return err
	}
	if !managedDeploymentStatusReady(deployment, app.Spec.Replicas) ||
		!s.migrationImageRefsEquivalent(app, deploymentPrimaryContainerImage(deployment), app.Spec.Image) {
		return nil
	}
	if model.AppHasClusterService(app.Spec) || model.AppSSHEnabled(app.Spec) {
		serviceFound, err := client.getService(ctx, namespace, canonicalService)
		if err != nil || !serviceFound {
			return err
		}
		endpointReady, err := migrationEndpointReady(ctx, client, namespace, canonicalService)
		if err != nil || !endpointReady {
			return err
		}
	}
	aligned := s.safeRolloutApplyCanonicalStableFields(ctx, app, release, "promoted stable release aligned to canonical workload by reconciler")
	aligned.Role = model.AppReleaseRoleStable
	aligned.Status = model.AppReleaseStatusServing
	if _, err := s.Store.UpdateAppRelease(aligned); err != nil {
		return err
	}
	if s.Logger != nil {
		s.Logger.Printf("aligned serving release %s to canonical workload %s/%s", aligned.ID, namespace, canonicalDeployment)
	}
	return nil
}

func (s *Service) querySafeRolloutDrainMetrics(ctx context.Context, op model.Operation, app model.App, previous model.AppRelease, promotedAt *time.Time) (safeRolloutDrainMetrics, bool) {
	if s == nil || s.safeRolloutDrainMetricsQuerier == nil {
		s.recordSafeRolloutReleaseStep(op, app, "previous_retire", model.ReleaseStepStatusSkipped, "previous retire paused: drain metrics querier is not configured", previous.ID, nil)
		s.appendSafeRolloutAuditEvent(app, "app.release.previous_retire.paused", previous.ID, map[string]string{
			"operation_id": op.ID,
			"phase":        "previous_retire",
			"reason":       "drain metrics querier is not configured",
		})
		return safeRolloutDrainMetrics{}, false
	}
	since := time.Now().UTC().Add(-safeRolloutDrainMetricsLookback)
	if promotedAt != nil {
		since = promotedAt.UTC()
	}
	metrics, err := s.safeRolloutDrainMetricsQuerier.QuerySafeRolloutDrainMetrics(ctx, app, previous, since)
	if err != nil {
		s.recordSafeRolloutReleaseStep(op, app, "previous_retire", model.ReleaseStepStatusSkipped, "previous retire paused: drain metrics unavailable", previous.ID, map[string]any{"error": err.Error()})
		s.appendSafeRolloutAuditEvent(app, "app.release.previous_retire.paused", previous.ID, map[string]string{
			"operation_id":   op.ID,
			"phase":          "previous_retire",
			"reason":         "drain metrics unavailable",
			"observer_error": err.Error(),
		})
		return safeRolloutDrainMetrics{}, false
	}
	if !metrics.Ready || metrics.ActiveConnections > 0 {
		s.recordSafeRolloutReleaseStep(op, app, "previous_retire", model.ReleaseStepStatusSkipped, "previous retire paused: active connections have not drained to zero", previous.ID, map[string]any{
			"drain_metrics": metrics.Summary,
		})
		s.appendSafeRolloutAuditEvent(app, "app.release.previous_retire.paused", previous.ID, map[string]string{
			"operation_id":       op.ID,
			"phase":              "previous_retire",
			"reason":             "active connections have not drained to zero",
			"active_connections": fmt.Sprintf("%d", metrics.ActiveConnections),
		})
		return metrics, false
	}
	return metrics, true
}

func (s *Service) abortSafeZeroDowntimeRollout(ctx context.Context, op model.Operation, state *safeRolloutState, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if state == nil || !state.Enabled {
		return nil
	}
	principal := model.Principal{TenantID: state.CandidateApp.TenantID, ActorType: model.ActorTypeSystem, ActorID: "safe-rollout-controller"}
	service := s.appReleaseService()
	if _, err := service.AbortRelease(ctx, principal, state.CandidateApp, state.Candidate, true, reason); err != nil {
		return err
	}
	stable, err := s.ensureSafeRolloutCanonicalStableBaseline(ctx, op, state.PreviousApp, principal)
	if err != nil {
		return fmt.Errorf("restore canonical stable traffic after safe rollout abort: %w", err)
	}
	state.StableRelease = stable
	s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "abort", model.ReleaseStepStatusCompleted, reason, state.Candidate.ID, nil)
	s.appendSafeRolloutAuditEvent(state.CandidateApp, "app.release.abort.auto", state.Candidate.ID, map[string]string{
		"operation_id": op.ID,
		"reason":       reason,
	})
	if s.restoreSafeRolloutPreviousSpec != nil {
		return s.restoreSafeRolloutPreviousSpec(ctx, op, state, reason)
	}
	return s.restoreSafeZeroDowntimePreviousSpec(ctx, op, state, reason)
}

func (s *Service) restoreSafeZeroDowntimePreviousSpec(ctx context.Context, op model.Operation, state *safeRolloutState, reason string) error {
	if state == nil || !state.Enabled || !s.Config.KubectlApply {
		return nil
	}
	if state.Candidate.RevisionWorkload != nil && !state.AlreadyPromoted && !state.PromotionPending && !state.StableAlignmentAllowed {
		// Applying an independent candidate never writes the canonical desired
		// state. Reapplying an older stored spec here can replace an unrelated
		// retained canonical cohort, or fail on its legitimate older release key.
		// Verify the durable abort and original source before leaving it intact.
		failed, err := s.Store.GetAppRelease(state.CandidateApp.TenantID, true, state.Candidate.ID)
		if err != nil || failed.AppID != op.AppID || failed.TenantID != op.TenantID || failed.Role != model.AppReleaseRoleCandidate || failed.Status != model.AppReleaseStatusFailed || failed.PromotedAt != nil || failed.RevisionWorkload == nil || failed.RevisionWorkload.OperationID != op.ID {
			return fmt.Errorf("independent rollback has no matching failed revision")
		}
		policy, err := s.Store.GetAppTrafficPolicy(op.TenantID, true, op.AppID)
		if err != nil || policy.Mode != model.AppTrafficModeSingle || policy.StableReleaseID != state.StableRelease.ID || policy.CandidateReleaseID != "" || policy.StableWeight != 100 || policy.CandidateWeight != 0 {
			return fmt.Errorf("independent rollback stable traffic is not restored")
		}
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "restore_previous", model.ReleaseStepStatusCompleted, "independent candidate aborted; canonical desired state retained", failed.ID, map[string]any{"reason": reason})
		return nil
	}
	previous := state.PreviousApp
	scheduling, err := s.managedSchedulingConstraintsForApp(ctx, previous)
	if err != nil {
		return fmt.Errorf("resolve previous scheduling for safe rollout restore: %w", err)
	}
	applyCtx := withManagedAppApplySource(ctx, managedAppApplySourceOperation, op.ID)
	appliedPrevious, err := s.applyManagedAppDesiredStateResult(applyCtx, previous, scheduling)
	if err != nil {
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "restore_previous", model.ReleaseStepStatusFailed, "restore previous spec failed: "+err.Error(), state.Candidate.ID, nil)
		return fmt.Errorf("restore previous desired state after safe rollout failure: %w", err)
	}
	result := s.waitForManagedAppRolloutResultWithScheduling(ctx, appliedPrevious, op.ID, scheduling)
	if err := result.Error(); err != nil {
		s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "restore_previous", model.ReleaseStepStatusFailed, "restore previous rollout failed: "+err.Error(), state.Candidate.ID, map[string]any{
			"rollout_result": result,
		})
		return fmt.Errorf("wait previous desired state after safe rollout restore: %w", err)
	}
	s.recordSafeRolloutReleaseStep(op, state.CandidateApp, "restore_previous", model.ReleaseStepStatusCompleted, "previous stable desired state restored", state.Candidate.ID, map[string]any{
		"reason": reason,
	})
	return nil
}

func (s *Service) appReleaseService() releaseflow.AppReleaseService {
	return releaseflow.AppReleaseService{
		Store:            s.Store,
		ServiceURLForApp: s.controllerServiceURLForApp,
	}
}

func safeRolloutCandidateRevision(releaseID string) runtime.AppRevisionRenderOptions {
	releaseID = strings.TrimSpace(releaseID)
	revision := runtime.AppRevisionRenderOptions{Role: runtime.AppRevisionRoleCandidate, ReleaseID: releaseID}
	if releaseID != "" {
		digest := sha256.Sum256([]byte(releaseID))
		revision.Suffix = fmt.Sprintf("candidate-%x", digest[:6])
	}
	return revision
}

func (s *Service) applySafeZeroDowntimeCandidateRevision(ctx context.Context, op model.Operation, state *safeRolloutState, scheduling runtime.SchedulingConstraints, postgresPlacements map[string][]runtime.SchedulingConstraints) error {
	if state == nil || !state.Enabled {
		return nil
	}
	client, err := s.kubeClient()
	if err != nil {
		return fmt.Errorf("initialize kubernetes candidate revision client: %w", err)
	}
	app := state.CandidateApp
	if normalizedApp, changed := s.normalizeManagedAppRuntimeImageRefs(app); changed {
		app = normalizedApp
		state.CandidateApp = normalizedApp
	}
	if err := validateManagedAppDeployableImage(app); err != nil {
		return err
	}
	app = s.appWithResolvedLaunchOverride(ctx, app)
	app = s.Renderer.PrepareApp(app)
	state.CandidateApp = app
	revision := safeRolloutCandidateRevision(state.Candidate.ID)
	objects := s.Renderer.BuildManagedAppRevisionChildObjects(app, scheduling, postgresPlacements, nil, revision)
	objects = filterSafeRolloutCandidateRevisionObjects(objects, revision)
	if state.Resumed && state.Candidate.RevisionWorkload != nil {
		return s.verifyResumedSafeRolloutWorkload(ctx, client, op, state, objects)
	}
	if err := s.checkSafeRolloutCandidateAdmission(ctx, app, state.Candidate.ID); err != nil {
		return err
	}
	// Persist the independent identity before creating Kubernetes objects so a
	// concurrent ordinary reconciliation cannot mistake a starting revision for
	// stale state. This does not claim that the release is ready or serving.
	candidate := state.Candidate
	candidate.DeploymentName = runtime.RuntimeAppResourceNameWithOptions(app, runtime.RenderOptions{StrictDrain: s.Renderer.StrictDrain, Revision: revision})
	candidate.ServiceName = runtime.RuntimeAppServiceNameWithOptions(app, runtime.RenderOptions{StrictDrain: s.Renderer.StrictDrain, Revision: revision})
	candidate.UpstreamURL = s.controllerRevisionServiceURLForApp(ctx, app, revision)
	stored, err := s.Store.UpdateAppRelease(candidate)
	if err != nil {
		return fmt.Errorf("persist candidate resource identity before apply: %w", err)
	}
	state.Candidate = stored
	if err := s.validateAppStoragePlacement(ctx, client, app, scheduling, objects); err != nil {
		return fmt.Errorf("candidate storage placement: %w", err)
	}
	if err := client.applyObjects(ctx, objects); err != nil {
		return fmt.Errorf("apply candidate revision objects: %w", err)
	}
	if err := client.replaceObjectSpecsByKind(ctx, objects, "apps/v1", "Deployment"); err != nil {
		return fmt.Errorf("replace candidate revision deployment spec: %w", err)
	}
	if err := s.bindSafeRolloutWorkload(ctx, client, op, state, objects); err != nil {
		return fmt.Errorf("bind candidate revision workload: %w", err)
	}
	s.recordSafeRolloutReleaseStep(op, app, "candidate_apply", model.ReleaseStepStatusCompleted, "candidate revision desired state applied", state.Candidate.ID, map[string]any{
		"deployment_name": runtime.RuntimeAppResourceNameWithOptions(app, runtime.RenderOptions{StrictDrain: s.Renderer.StrictDrain, Revision: revision}),
		"service_name":    runtime.RuntimeAppServiceNameWithOptions(app, runtime.RenderOptions{StrictDrain: s.Renderer.StrictDrain, Revision: revision}),
	})
	return nil
}

func filterSafeRolloutCandidateRevisionObjects(objects []map[string]any, revision runtime.AppRevisionRenderOptions) []map[string]any {
	revision = runtime.NormalizeAppRevisionRenderOptions(revision)
	filtered := make([]map[string]any, 0, len(objects))
	for _, object := range objects {
		metadata := objectMapField(object, "metadata")
		labels := normalizeKubeStringMap(metadata["labels"])
		if labels[runtime.FugueLabelAppReleaseRole] != runtime.AppRevisionRoleCandidate {
			continue
		}
		if revision.ReleaseID != "" && labels[runtime.FugueLabelAppReleaseID] != revision.ReleaseID {
			continue
		}
		filtered = append(filtered, object)
	}
	return filtered
}

func (s *Service) releaseGateEvaluator() releaseflow.ReleaseGateEvaluator {
	return releaseflow.ReleaseGateEvaluator{
		MetricsQuerier: s.releaseGateMetricsQuerier,
		HTTPClient:     s.releaseGateHTTPClient,
	}
}

func (s *Service) controllerServiceURLForApp(ctx context.Context, app model.App) string {
	if s != nil && s.serviceURLForApp != nil {
		if url := strings.TrimSpace(s.serviceURLForApp(ctx, app)); url != "" {
			return url
		}
	}
	return controllerServiceURLForApp(app)
}

func (s *Service) controllerRevisionServiceURLForApp(ctx context.Context, app model.App, revision runtime.AppRevisionRenderOptions) string {
	if s != nil && s.serviceURLForApp != nil {
		if url := strings.TrimSpace(s.serviceURLForApp(ctx, app)); url != "" {
			return url
		}
	}
	return s.Renderer.AppRevisionServiceURL(app, revision)
}

func controllerServiceURLForApp(app model.App) string {
	port := 80
	if app.Route != nil && app.Route.ServicePort > 0 {
		port = app.Route.ServicePort
	} else if len(app.Spec.Ports) > 0 && app.Spec.Ports[0] > 0 {
		port = app.Spec.Ports[0]
	}
	return "http://" + runtime.RuntimeAppServiceName(app) + "." + runtime.NamespaceForTenant(app.TenantID) + ".svc.cluster.local:" + strconv.Itoa(port)
}

func controllerReleaseGateMetricsQuerier(cfg config.ControllerConfig) releaseflow.ReleaseGateMetricsQuerier {
	cfg.Observability = cfg.Observability.Normalize()
	if strings.TrimSpace(cfg.Observability.ClickHouseDSN) == "" {
		return nil
	}
	return releaseflow.ClickHouseReleaseGateMetricsQuerier{
		DSN:             cfg.Observability.ClickHouseDSN,
		MaxPayloadBytes: cfg.Observability.ClickHouseQueryMaxPayloadBytes,
	}
}

func (s *Service) safeRolloutPlanForApp(app model.App) safeRolloutPlan {
	policy := releaseflow.ReleaseGateEvaluator{}.NormalizePolicy(nil)
	canary := model.AppRolloutCanarySpec{Enabled: false, InitialWeight: 0, MaxWeight: 100}
	if continuity := model.NormalizeAppContinuityPolicy(app.Spec.Continuity); continuity != nil && continuity.ZeroDowntime != nil {
		if continuity.ZeroDowntime.Gate != nil {
			policy = releaseflow.ReleaseGateEvaluator{}.NormalizePolicy(continuity.ZeroDowntime.Gate)
		}
		if continuity.ZeroDowntime.Canary != nil {
			canary = *continuity.ZeroDowntime.Canary
		}
	}
	return safeRolloutPlan{Gate: policy, Canary: canary, CanarySteps: safeRolloutCanarySteps(canary)}
}

func safeRolloutCanarySteps(canary model.AppRolloutCanarySpec) []int {
	if !canary.Enabled {
		return nil
	}
	seen := map[int]struct{}{}
	steps := []int{}
	add := func(weight int) {
		if weight < 0 {
			weight = 0
		}
		if canary.MaxWeight > 0 && weight > canary.MaxWeight {
			weight = canary.MaxWeight
		}
		if weight > 100 {
			weight = 100
		}
		if _, ok := seen[weight]; ok {
			return
		}
		seen[weight] = struct{}{}
		steps = append(steps, weight)
	}
	add(canary.InitialWeight)
	for _, weight := range canary.StepWeights {
		add(weight)
	}
	sort.Ints(steps)
	return steps
}

func safeRolloutHasLaterCanaryStep(steps []int, index int) bool {
	for nextIndex, weight := range steps {
		if nextIndex <= index {
			continue
		}
		if weight > 0 && weight < 100 {
			return true
		}
	}
	return false
}

func safeRolloutCanaryGateOnlySampleDeficit(gate model.AppReleaseGateResult, policy model.AppReleaseGatePolicy) bool {
	if policy.MinCandidateRequests <= 0 {
		return false
	}
	minimum := float64(policy.MinCandidateRequests)
	sampleDeficit := releaseflow.FloatMetric(gate.Metrics, "request_count") < minimum
	if comparison, ok := gate.Metrics["comparison"].(map[string]any); ok && releaseflow.BoolMetric(comparison, "latency_cohorts_evaluated") {
		if cohorts, ok := comparison["latency_comparison"].(map[string]any); ok && cohorts["mode"] == "matched_latency_cohorts" {
			// Splitting requests into comparable operations can leave too few
			// matched samples even when the total count meets the minimum. It
			// remains inconclusive, subject to the same later-canary-step guard;
			// it cannot authorize the final transition to 100%.
			sampleDeficit = sampleDeficit || releaseflow.FloatMetric(cohorts, "matched_candidate_requests") < minimum
		}
	}
	if !sampleDeficit {
		return false
	}
	if len(gate.Failures) == 0 {
		return false
	}
	for _, failure := range gate.Failures {
		if (strings.HasPrefix(failure, "release request count ") || strings.HasPrefix(failure, "matched latency cohort request count ")) && strings.Contains(failure, "below minimum") {
			continue
		}
		return false
	}
	return true
}

func (s *Service) sleepSafeRolloutObservation(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	if s != nil && s.safeRolloutSleep != nil {
		return s.safeRolloutSleep(ctx, delay)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (s *Service) recordSafeRolloutGateFailureEvidence(op model.Operation, app model.App, release model.AppRelease, gate model.AppReleaseGateResult, summary string) string {
	message := strings.Join(gate.Failures, "; ")
	if message == "" {
		message = "release gate failed"
	}
	return s.recordOperationEvidenceBestEffort(model.OperationEvidence{
		TenantID:        app.TenantID,
		ProjectID:       app.ProjectID,
		AppID:           app.ID,
		OperationID:     op.ID,
		Type:            model.OperationEvidenceTypeAppReleaseGateFailure,
		Source:          model.OperationEvidenceSourceController,
		Severity:        model.OperationEvidenceSeverityError,
		Confidence:      model.OperationEvidenceConfidenceEvidenceBacked,
		SubjectKind:     "app_release",
		SubjectName:     release.ID,
		Summary:         strings.TrimSpace(summary),
		Message:         message,
		RedactionStatus: model.OperationEvidenceRedactionRedacted,
		Payload: map[string]any{
			"release_id":   release.ID,
			"release_role": release.Role,
			"gate":         gate,
		},
	})
}

func (s *Service) appendSafeRolloutAuditEvent(app model.App, action, releaseID string, metadata map[string]string) {
	if s == nil || s.Store == nil {
		return
	}
	if metadata == nil {
		metadata = map[string]string{}
	}
	metadata["app_id"] = app.ID
	if releaseID != "" {
		metadata["app_release_id"] = releaseID
	}
	if err := s.Store.AppendAuditEvent(model.AuditEvent{
		TenantID:   app.TenantID,
		ActorType:  model.ActorTypeSystem,
		ActorID:    "safe-rollout-controller",
		Action:     strings.TrimSpace(action),
		TargetType: "app_release",
		TargetID:   releaseID,
		Metadata:   metadata,
	}); err != nil && s.Logger != nil {
		s.Logger.Printf("append safe rollout audit event failed app=%s release=%s action=%s: %v", app.ID, releaseID, action, err)
	}
}

func (s *Service) recordSafeRolloutReleaseStep(op model.Operation, app model.App, phase, status, summary, releaseID string, payload map[string]any) {
	if s == nil || s.Store == nil {
		return
	}
	attempt, found, err := s.Store.FindReleaseAttemptForOperation(op.ID)
	if err != nil || !found {
		return
	}
	if payload == nil {
		payload = map[string]any{}
	}
	payload["phase"] = phase
	if strings.TrimSpace(releaseID) != "" {
		payload["app_release_id"] = releaseID
	}
	s.recordReleaseStepBestEffort(model.ReleaseStep{
		TenantID:         app.TenantID,
		ReleaseAttemptID: attempt.ID,
		OperationID:      op.ID,
		Type:             model.ReleaseStepTypeHealthCheck,
		Status:           status,
		Summary:          strings.TrimSpace(summary),
		Payload:          payload,
	})
}
