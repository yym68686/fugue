package controller

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	releasevalues "fugue/internal/releaseflow/contract"
	"fugue/internal/store/storetest"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"
)

type resumeEdgeObserver struct {
	weights []int
	cancel  context.CancelFunc
}

func (o *resumeEdgeObserver) WaitForSafeRolloutEdgeRouteBundle(ctx context.Context, _ model.App, _ model.AppRelease, weight int, _ time.Time) (safeRolloutEdgeBundleObservation, error) {
	o.weights = append(o.weights, weight)
	if o.cancel != nil {
		o.cancel()
		return safeRolloutEdgeBundleObservation{}, ctx.Err()
	}
	return safeRolloutEdgeBundleObservation{Ready: true}, nil
}

func TestSafeRolloutResumeKeepsCandidateAndPublishedProgress(t *testing.T) {
	for _, phase := range []string{"created", "receipt_missing", "canary", "promotion_pending", "promoted", "canonical"} {
		t.Run(phase, func(t *testing.T) {
			st, previous, candidate, op := newRunningSafeRolloutTestState(t)
			candidate.Spec.Continuity.ZeroDowntime.Canary = &model.AppRolloutCanarySpec{Enabled: true, InitialWeight: 10, MaxWeight: 100, StepWeights: []int{10, 50, 100}}
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))
			defer upstream.Close()
			s := newSafeRolloutIntegrationService(st, upstream.URL, safeRolloutDrainMetrics{})
			state := testkit.Must(s.prepareSafeZeroDowntimeRollout(context.Background(), op, previous, candidate))(t)
			if phase == "receipt_missing" { // Simulate crash before the best-effort creation receipt.
				// A fresh operation has no receipt, but its deterministic release is durable.
				other := op
				other.ID += "-crash"
				r := testkit.Must(s.createSafeRolloutCandidate(other, candidate, state.StableRelease))(t)
				op = other
				state.Candidate = r
			}
			if phase == "canary" || phase == "promotion_pending" || phase == "promoted" || phase == "canonical" {
				r := state.Candidate
				r.Status = model.AppReleaseStatusReady
				r.UpstreamURL = upstream.URL
				r = testkit.Must(st.UpdateAppRelease(r))(t)
				state.Candidate = r
				principal := model.Principal{TenantID: candidate.TenantID, ActorType: model.ActorTypeSystem}
				testkit.NoErr(t, testkit.Err(s.appReleaseService().PromoteRelease(context.Background(), principal, candidate, r, 50)))
				if phase == "promotion_pending" {
					r.Role = model.AppReleaseRoleStable
					r.Status = model.AppReleaseStatusServing
					r.PromotedAt = &r.CreatedAt
					testkit.NoErr(t, testkit.Err(st.UpdateAppRelease(r)))
				}
				if phase == "promoted" || phase == "canonical" {
					testkit.NoErr(t, testkit.Err(s.appReleaseService().PromoteRelease(context.Background(), principal, candidate, r, 100)))
				}
				if phase == "canonical" {
					r, _ = st.GetAppRelease(candidate.TenantID, true, r.ID)
					r = s.safeRolloutApplyCanonicalStableFields(context.Background(), candidate, r, "aligned")
					testkit.NoErr(t, testkit.Err(st.UpdateAppRelease(r)))
				}
			}
			policy, _ := st.GetAppTrafficPolicy(candidate.TenantID, true, candidate.ID)
			releases, _ := st.ListAppReleases(model.AppReleaseFilter{AppID: candidate.ID, PlatformAdmin: true})
			// New Service instance models a new controller process with no state.
			restarted := newSafeRolloutIntegrationService(st, upstream.URL, safeRolloutDrainMetrics{})
			restarted.releaseGateMetricsQuerier = releaseMetricsByIDQuerier{metrics: map[string]map[string]any{model.AppReleaseRoleStable: {"request_count": 100, "http_5xx_rate": 0.0}, model.AppReleaseRoleCandidate: {"request_count": 100, "http_5xx_rate": 0.0}}}
			observer := &resumeEdgeObserver{}
			restarted.safeRolloutEdgeBundleObserver = observer
			resumed := testkit.Must(restarted.prepareSafeZeroDowntimeRollout(context.Background(), op, previous, candidate))(t)
			testkit.Requiref(t, !(resumed == nil || !resumed.Resumed || resumed.Candidate.ID != state.Candidate.ID || resumed.StableRelease.ID != state.StableRelease.ID), "identity lost: %+v", resumed)
			after, _ := st.GetAppTrafficPolicy(candidate.TenantID, true, candidate.ID)
			afterReleases, _ := st.ListAppReleases(model.AppReleaseFilter{AppID: candidate.ID, PlatformAdmin: true})
			testkit.Require(t, !(!reflect.DeepEqual(after, policy) || !reflect.DeepEqual(afterReleases, releases)), "resume preparation mutated traffic or releases")
			if phase == "created" || phase == "receipt_missing" {
				return
			}
			mustNoErr(t, restarted.completeSafeZeroDowntimeRollout(context.Background(), op, resumed))
			for _, w := range observer.weights {
				testkit.Require(t, !(w > 0 && w < 50), "canary weight reset", observer.weights)
			}
			testkit.Require(t, !((phase == "promoted" || phase == "canonical" || phase == "promotion_pending") && !reflect.DeepEqual(observer.weights, []int{0})), "promoted release reentered canary", observer.weights)
			final, _ := st.GetAppTrafficPolicy(candidate.TenantID, true, candidate.ID)
			testkit.Require(t, !(final.StableReleaseID != state.Candidate.ID || final.StableWeight != 100 || !resumed.StableAlignmentAllowed), "resume did not reach alignment", final)
			if phase == "canonical" {
				r, _ := st.GetAppRelease(candidate.TenantID, true, state.Candidate.ID)
				testkit.Require(t, r.DeploymentName == resumed.Candidate.DeploymentName, "canonical target rewritten")
			}
		})
	}
}

func TestSafeRolloutResumeRejectsChangedIntentWithoutMutation(t *testing.T) {
	for _, change := range []string{"env", "restart", "image", "owner", "failed", "policy", "duplicate"} {
		t.Run(change, func(t *testing.T) {
			st, previous, candidate, op := newRunningSafeRolloutTestState(t)
			s := &Service{Store: st}
			state, err := s.prepareSafeZeroDowntimeRollout(context.Background(), op, previous, candidate)
			mustNoErr(t, err)
			switch change {
			case "env":
				candidate.Spec.Env = map[string]string{"KEY": "changed"}
			case "restart":
				candidate.Spec.RestartToken = "new"
			case "image":
				candidate.Spec.Image = "registry.example/other:v3"
			case "owner":
				other, createErr := st.CreateTenant("Different owner")
				testkit.Require(t, createErr == nil, createErr)
				r := state.Candidate
				r.TenantID = other.ID
				_, err = st.UpdateAppRelease(r)
			case "failed":
				r := state.Candidate
				r.Status = model.AppReleaseStatusFailed
				_, err = st.UpdateAppRelease(r)
			case "policy":
				p, _ := st.GetAppTrafficPolicy(candidate.TenantID, true, candidate.ID)
				p.Mode = model.AppTrafficModePaused
				_, err = storetest.SetTraffic(st, p)
			case "duplicate":
				_, err = st.RecordReleaseStep(model.ReleaseStep{TenantID: candidate.TenantID, ReleaseAttemptID: "attempt_safe", OperationID: op.ID, Type: model.ReleaseStepTypeHealthCheck, Status: model.ReleaseStepStatusCompleted, Payload: map[string]any{"phase": "candidate_create", "candidate_release_id": "other", "stable_release_id": state.StableRelease.ID}})
			}
			mustNoErr(t, err)
			before, _ := st.ListAppReleases(model.AppReleaseFilter{PlatformAdmin: true, IncludeRetired: true})
			policy, _ := st.GetAppTrafficPolicy(candidate.TenantID, true, candidate.ID)
			testkit.WantErr(t, testkit.Err(s.prepareSafeZeroDowntimeRollout(context.Background(), op, previous, candidate)), "changed recovery accepted")
			after, _ := st.ListAppReleases(model.AppReleaseFilter{PlatformAdmin: true, IncludeRetired: true})
			next, _ := st.GetAppTrafficPolicy(candidate.TenantID, true, candidate.ID)
			testkit.Require(t, !(!reflect.DeepEqual(before, after) || !reflect.DeepEqual(policy, next)), "rejected recovery changed state")
		})
	}
}

func TestSafeRolloutControllerCancellationPreservesCanary(t *testing.T) {
	st, previous, candidate, op := newRunningSafeRolloutTestState(t)
	candidate.Spec.Continuity.ZeroDowntime.Canary = &model.AppRolloutCanarySpec{Enabled: true, InitialWeight: 50, MaxWeight: 100, StepWeights: []int{50, 100}}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer upstream.Close()
	s := newSafeRolloutIntegrationService(st, upstream.URL, safeRolloutDrainMetrics{})
	state := testkit.Must(s.prepareSafeZeroDowntimeRollout(context.Background(), op, previous, candidate))(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.safeRolloutEdgeBundleObserver = &resumeEdgeObserver{cancel: cancel}
	if err := s.completeSafeZeroDowntimeRollout(ctx, op, state); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation lost", err)
	}
	p, _ := st.GetAppTrafficPolicy(candidate.TenantID, true, candidate.ID)
	r, _ := st.GetAppRelease(candidate.TenantID, true, state.Candidate.ID)
	testkit.Require(t, !(p.CandidateReleaseID != r.ID || p.CandidateWeight != 50 || r.Status == model.AppReleaseStatusFailed), "shutdown aborted canary", p, r)
	testkit.ErrIs(t, s.abortSafeZeroDowntimeRollout(ctx, op, state, "stopping"), context.Canceled)
	after, _ := st.GetAppTrafficPolicy(candidate.TenantID, true, candidate.ID)
	testkit.Require(t, reflect.DeepEqual(p, after), "cancelled abort mutated traffic")
}

func TestSafeRolloutOperationReleaseIDIsLabelSafeAndScoped(t *testing.T) {
	op := model.Operation{ID: "operation", TenantID: "tenant", AppID: "app"}
	id := releasevalues.CandidateID(op)
	testkit.Require(t, !(len(id) > 63 || id != releasevalues.CandidateID(op)), "invalid deterministic release id", id)
	for _, changed := range []model.Operation{{ID: "other", TenantID: op.TenantID, AppID: op.AppID}, {ID: op.ID, TenantID: "other", AppID: op.AppID}, {ID: op.ID, TenantID: op.TenantID, AppID: "other"}} {
		testkit.Require(t, releasevalues.CandidateID(changed) != id, "release identity is not scoped")
	}
}

func TestSafeRolloutRequeuedOperationKeepsOriginalCandidate(t *testing.T) {
	st, previous, candidate, op := newQueuedSafeRolloutTestState(t)
	op, claimed, err := queuetest.Start(st.OperationQueue(), op)
	testkit.Require(t, !(err != nil || !claimed), "claim", err)
	s := &Service{Store: st}
	first, err := s.prepareSafeZeroDowntimeRollout(context.Background(), op, previous, candidate)
	mustNoErr(t, err)
	testkit.NoErr(t, testkit.Err(st.RequeueManagedOperationGuarded(op, "controller stopped")))
	op, claimed, err = queuetest.Start(st.OperationQueue(), op)
	testkit.Require(t, !(err != nil || !claimed), "reclaim", err)
	restarted := &Service{Store: st}
	second, err := restarted.prepareSafeZeroDowntimeRollout(context.Background(), op, previous, candidate)
	mustNoErr(t, err)
	testkit.Require(t, !(first.Candidate.ID != second.Candidate.ID || !second.Resumed), "requeued operation created another revision")
	releases, err := st.ListAppReleases(model.AppReleaseFilter{AppID: candidate.ID, PlatformAdmin: true, IncludeRetired: true})
	testkit.Requiref(t, !(err != nil || len(releases) != 2), "duplicate release: count=%d err=%v", len(releases), err)
}

// An operator promotion can arrive while the controller waits for the former
// canary route to appear. The superseded observation must not fail the release.
type manualPromotionObserver struct {
	s        *Service
	app      model.App
	promoted bool
	weights  []int
}

func (o *manualPromotionObserver) WaitForSafeRolloutEdgeRouteBundle(ctx context.Context, app model.App, release model.AppRelease, weight int, _ time.Time) (safeRolloutEdgeBundleObservation, error) {
	o.weights = append(o.weights, weight)
	if weight > 0 && !o.promoted {
		o.promoted = true
		_, err := o.s.appReleaseService().PromoteRelease(ctx, model.Principal{TenantID: app.TenantID, ActorType: model.ActorTypeSystem, ActorID: "operator"}, app, release, 100)
		if err != nil {
			return safeRolloutEdgeBundleObservation{}, err
		}
		return safeRolloutEdgeBundleObservation{}, errors.New("superseded canary target")
	}
	return safeRolloutEdgeBundleObservation{Ready: true}, nil
}
func TestSafeRolloutManualPromotionDuringCanaryWait(t *testing.T) {
	st, previous, candidate, op := newRunningSafeRolloutTestState(t)
	candidate.Spec.Continuity.ZeroDowntime.Canary = &model.AppRolloutCanarySpec{Enabled: true, InitialWeight: 10, MaxWeight: 100, StepWeights: []int{10, 50, 100}}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer upstream.Close()
	s := newSafeRolloutIntegrationService(st, upstream.URL, safeRolloutDrainMetrics{})
	observer := &manualPromotionObserver{s: s, app: candidate}
	s.safeRolloutEdgeBundleObserver = observer
	state, err := s.prepareSafeZeroDowntimeRollout(context.Background(), op, previous, candidate)
	mustNoErr(t, err)
	testkit.NoErr(t, s.completeSafeZeroDowntimeRollout(context.Background(), op, state))
	current, err := st.GetAppRelease(candidate.TenantID, true, state.Candidate.ID)
	testkit.Require(t, !(err != nil || current.Status != model.AppReleaseStatusServing || current.RollbackTargetID != state.StableRelease.ID), "manual promotion lost verified lineage", err)
	policy, err := st.GetAppTrafficPolicy(candidate.TenantID, true, candidate.ID)
	testkit.Require(t, !(err != nil || policy.StableReleaseID != current.ID || policy.StableWeight != 100 || policy.CandidateWeight != 0), "manual promotion overwritten", err)
	for _, weight := range observer.weights {
		testkit.Require(t, weight != 50, "continued obsolete canary steps")
	}
	testkit.Require(t, state.StableAlignmentAllowed, "did not continue through normal canonical readiness gates")
}
