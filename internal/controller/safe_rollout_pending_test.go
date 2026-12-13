package controller

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/operationqueue/policy"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type deadlineEdgeObserver struct{}

func (deadlineEdgeObserver) WaitForSafeRolloutEdgeRouteBundle(context.Context, model.App, model.AppRelease, int, time.Time) (safeRolloutEdgeBundleObservation, error) {
	return safeRolloutEdgeBundleObservation{Ready: false, Summary: map[string]any{"waiting_nodes": []string{"edge-a:app_traffic_proof_mismatch"}}}, context.DeadlineExceeded
}

type canonicalAlignmentRetryObserver struct {
	starts []time.Time
}

func (o *canonicalAlignmentRetryObserver) WaitForSafeRolloutEdgeRouteBundle(_ context.Context, _ model.App, _ model.AppRelease, _ int, since time.Time) (safeRolloutEdgeBundleObservation, error) {
	o.starts = append(o.starts, since)
	if len(o.starts) == 1 {
		return safeRolloutEdgeBundleObservation{}, context.DeadlineExceeded
	}
	return safeRolloutEdgeBundleObservation{Ready: true}, nil
}

func TestCanonicalAlignmentRetryKeepsPublicationTimestamp(t *testing.T) {
	st, previous, candidate, op := newSafeRolloutTestState(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer upstream.Close()
	s := newSafeRolloutIntegrationService(st, upstream.URL, safeRolloutDrainMetrics{})
	ctx := context.Background()
	state := testkit.Must(s.prepareSafeZeroDowntimeRollout(ctx, op, previous, candidate))(t)
	mustNoErr(t, s.completeSafeZeroDowntimeRollout(ctx, op, state))
	o := &canonicalAlignmentRetryObserver{}
	s.safeRolloutEdgeBundleObserver = o
	if ready, err := s.alignSafeRolloutPromotedStableRelease(ctx, op, state); err != nil || ready {
		t.Fatalf("canonical timeout must not confirm handoff: ready=%v err=%v", ready, err)
	}
	if ready, err := s.alignSafeRolloutPromotedStableRelease(ctx, op, state); err != nil || !ready {
		t.Fatalf("retry did not accept fresh proof: ready=%v err=%v", ready, err)
	}
	testkit.Requiref(t, !(len(o.starts) != 2 || o.starts[0].IsZero() || !o.starts[0].Equal(o.starts[1])), "retry moved the publication timestamp: %v", o.starts)
}

func TestSafeRolloutChildDeadlineRemainsPendingAndResumesSameRelease(t *testing.T) {
	st, previous, candidate, op := newSafeRolloutTestState(t)
	op, claimed, err := st.TryClaimPendingOperation(op.ID)
	testkit.Require(t, !(err != nil || !claimed), "claim", err)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer upstream.Close()
	s := newSafeRolloutIntegrationService(st, upstream.URL, safeRolloutDrainMetrics{})
	s.safeRolloutEdgeBundleObserver = deadlineEdgeObserver{}
	state, err := s.prepareSafeZeroDowntimeRollout(context.Background(), op, previous, candidate)
	mustNoErr(t, err)
	if err = s.completeSafeZeroDowntimeRollout(context.Background(), op, state); !errors.Is(err, errSafeRolloutTrafficPending) || state.ServingVerified || state.StableAlignmentAllowed {
		t.Fatal("child timeout claimed success", err, state)
	}
	testkit.NoErr(t, s.deferSafeRolloutPending(context.Background(), op, safeRolloutPendingResult(err)))
	pending, _ := st.GetOperation(op.ID)
	assertRolloutWait(t, pending, model.WaitTrafficConfirmation)
	attempt, _, _ := st.FindReleaseAttemptForOperation(op.ID)
	testkit.Require(t, !(attempt.Status != model.ReleaseAttemptStatusRollingOut || attempt.FinishedAt != nil || attempt.Confidence == model.OperationEvidenceConfidenceConfirmed), "pending attempt became terminal", attempt)
	steps, _ := st.ListReleaseSteps(candidate.TenantID, true, attempt.ID)
	for _, step := range steps {
		testkit.Require(t, !(step.Type == model.ReleaseStepTypeMarkDeployedDigest || step.Type == model.ReleaseStepTypeFinalize), "unconfirmed release marked deployed", step)
	}
	policy, _ := st.GetAppTrafficPolicy(candidate.TenantID, true, candidate.ID)
	testkit.Require(t, !(policy.StableReleaseID != state.Candidate.ID || policy.StableWeight != 100), "timeout reset promoted traffic", policy)
	op, claimed, err = st.TryClaimPendingOperation(op.ID)
	testkit.Require(t, !(err != nil || !claimed), "reclaim", err)
	restarted := newSafeRolloutIntegrationService(st, upstream.URL, safeRolloutDrainMetrics{})
	restarted.releaseGateMetricsQuerier = releaseMetricsByIDQuerier{metrics: map[string]map[string]any{state.Candidate.ID: {"request_count": 100, "error_5xx_rate": 0.5, "p95_ttfb_ms": 120000, "p99_duration_ms": 120000}}}
	resumed, err := restarted.prepareSafeZeroDowntimeRollout(context.Background(), op, previous, candidate)
	testkit.Require(t, !(err != nil || resumed == nil || !resumed.AlreadyPromoted || resumed.Candidate.ID != state.Candidate.ID), "retry did not preserve identity and phase", resumed, err)
	if err = restarted.completeSafeZeroDowntimeRollout(context.Background(), op, resumed); err != nil || !resumed.ServingVerified || !resumed.StableAlignmentAllowed {
		t.Fatal("confirmed serving revision could not resume handoff during slow or failing business traffic", err)
	}
	releases, _ := st.ListAppReleases(model.AppReleaseFilter{AppID: candidate.ID, PlatformAdmin: true, IncludeRetired: true})
	testkit.Require(t, len(releases) == 2, "retry created a different candidate", len(releases))
}

func TestSafeRolloutCanonicalWaitRemainsNonterminal(t *testing.T) {
	st, previous, candidate, op := newSafeRolloutTestState(t)
	op, claimed, err := st.TryClaimPendingOperation(op.ID)
	testkit.Require(t, !(err != nil || !claimed), "claim", err)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer upstream.Close()
	s := newSafeRolloutIntegrationService(st, upstream.URL, safeRolloutDrainMetrics{})
	ctx := context.Background()
	state, err := s.prepareSafeZeroDowntimeRollout(ctx, op, previous, candidate)
	mustNoErr(t, err)
	mustNoErr(t, s.completeSafeZeroDowntimeRollout(ctx, op, state))
	wait := s.waitForSafeRolloutCanonicalHandoff(ctx, op, candidate, state.Candidate.ID, errSafeCanonicalHandoffPending)
	testkit.Requiref(t, errors.Is(wait, errSafeRolloutCanonicalPending), "missing canonical wait: %v", wait)
	mustNoErr(t, s.deferSafeRolloutPending(ctx, op, safeRolloutPendingResult(wait)))
	pending, err := st.GetOperation(op.ID)
	mustNoErr(t, err)
	assertRolloutWait(t, pending, model.WaitCanonicalHandoff)
	attempt, _, _ := st.FindReleaseAttemptForOperation(op.ID)
	steps, _ := st.ListReleaseSteps(candidate.TenantID, true, attempt.ID)
	waitRecorded := false
	for _, step := range steps {
		testkit.Require(t, !(step.Type == model.ReleaseStepTypeMarkDeployedDigest || step.Type == model.ReleaseStepTypeFinalize), "unconfirmed handoff finalized", step)
		waitRecorded = waitRecorded || (step.Payload["phase"] == "stable_alignment" && step.Status == model.ReleaseStepStatusRunning)
	}
	testkit.Require(t, !(!waitRecorded || attempt.FinishedAt != nil), "nonterminal handoff absent from release history", steps)
	reclaimed, claimed, err := st.TryClaimPendingOperation(op.ID)
	testkit.Require(t, !(err != nil || !claimed), "reclaim", err)
	resumed, err := s.prepareSafeZeroDowntimeRollout(ctx, reclaimed, previous, candidate)
	testkit.Require(t, !(err != nil || resumed == nil || !resumed.AlreadyPromoted || resumed.Candidate.ID != state.Candidate.ID), "handoff retry did not recover the serving revision", resumed, err)
}

func assertRolloutWait(t *testing.T, op model.Operation, reason model.OperationWaitReason) {
	t.Helper()
	if op.Status != model.OperationStatusPending || op.CompletedAt != nil {
		t.Fatalf("expected nonterminal pending operation, status=%q completed=%v", op.Status, op.CompletedAt)
	}
	if op.WaitReason != reason {
		t.Fatalf("wait reason=%q, want %q", op.WaitReason, reason)
	}
	if policy.RetryReady(op, op.UpdatedAt.Add(29*time.Second)) {
		t.Fatal("retried before 30 seconds")
	}
	if !policy.RetryReady(op, op.UpdatedAt.Add(30*time.Second)) {
		t.Fatal("retry did not become eligible after 30 seconds")
	}
}

func TestSafeRolloutPendingDoesNotOverrideCancellation(t *testing.T) {
	st, _, _, op := newSafeRolloutTestState(t)
	op, _, _ = st.TryClaimPendingOperation(op.ID)
	testkit.NoErr(t, testkit.Err(cancelFixtureOperation(st, op, "operator canceled")))
	s := &Service{Store: st}
	mustNoErr(t, s.deferSafeRolloutPending(context.Background(), op, safeRolloutPendingResult(errSafeRolloutCanonicalPending)))
	after, _ := st.GetOperation(op.ID)
	testkit.Require(t, after.Status == model.OperationStatusCanceled, "concurrent cancellation overwritten", after)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	testkit.Require(t, errors.Is(safeRolloutTrafficPending(ctx), context.Canceled), "parent cancellation swallowed")
}

func TestSafeRolloutCanaryChildDeadlineResumesBeforeHealthGate(t *testing.T) {
	for _, unhealthy := range []bool{false, true} {
		name := "healthy"
		if unhealthy {
			name = "unhealthy"
		}
		t.Run(name, func(t *testing.T) {
			st, previous, candidate, op := newSafeRolloutTestState(t)
			candidate.Spec.Continuity.ZeroDowntime.Canary = &model.AppRolloutCanarySpec{Enabled: true, InitialWeight: 50, MaxWeight: 100, StepWeights: []int{50, 100}}
			candidate.Spec.Continuity.ZeroDowntime.Gate = &model.AppReleaseGatePolicy{WindowSeconds: 60, MinCandidateRequests: 10, Max5xxRate: 0.1}
			op, claimed, err := st.TryClaimPendingOperation(op.ID)
			testkit.Require(t, !(err != nil || !claimed), "claim", err)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))
			defer upstream.Close()
			newService := func() *Service {
				s := newSafeRolloutIntegrationService(st, upstream.URL, safeRolloutDrainMetrics{})
				s.safeRolloutSleep = func(context.Context, time.Duration) error { return nil }
				s.releaseGateMetricsQuerier = releaseMetricsByIDQuerier{metrics: map[string]map[string]any{model.AppReleaseRoleCandidate: {"request_count": 20, "error_5xx_rate": 0.0, "edge_upstream_error_rate": 0.0}, model.AppReleaseRoleStable: {"request_count": 200, "error_5xx_rate": 0.0, "edge_upstream_error_rate": 0.0}}}
				return s
			}
			s := newService()
			s.safeRolloutEdgeBundleObserver = deadlineEdgeObserver{}
			state, err := s.prepareSafeZeroDowntimeRollout(context.Background(), op, previous, candidate)
			mustNoErr(t, err)
			if err := s.completeSafeZeroDowntimeRollout(context.Background(), op, state); !errors.Is(err, errSafeRolloutTrafficPending) {
				t.Fatal("canary timeout must remain pending", err)
			}
			mustNoErr(t, s.deferSafeRolloutPending(context.Background(), op, safeRolloutPendingResult(errSafeRolloutTrafficPending)))
			op, claimed, err = st.TryClaimPendingOperation(op.ID)
			testkit.Require(t, !(err != nil || !claimed), "reclaim", err)
			restarted := newService()
			resumed, err := restarted.prepareSafeZeroDowntimeRollout(context.Background(), op, previous, candidate)
			testkit.Require(t, !(err != nil || resumed == nil || resumed.ResumeWeight != 50 || resumed.Candidate.ID != state.Candidate.ID), "same canary phase not resumed", resumed, err)
			if unhealthy {
				// The active preflight remains healthy. Only the post-confirmation
				// canary observation fails, and must still roll traffic back.
				restarted.releaseGateMetricsQuerier = &sequencedReleaseGateMetricsQuerier{metrics: []map[string]any{{"request_count": 20, "error_5xx_rate": 0.0}, {"request_count": 20, "error_5xx_rate": 0.5}, {"request_count": 200, "error_5xx_rate": 0.0}}}
			}
			err = restarted.completeSafeZeroDowntimeRollout(context.Background(), op, resumed)
			policy, _ := st.GetAppTrafficPolicy(candidate.TenantID, true, candidate.ID)
			if unhealthy {
				testkit.Require(t, !(err == nil || errors.Is(err, errSafeRolloutTrafficPending) || resumed.ServingVerified || policy.StableReleaseID != state.StableRelease.ID || policy.CandidateWeight != 0), "real canary failure did not roll back", err, policy)
				steps, _ := st.ListReleaseSteps(candidate.TenantID, true, "attempt_safe")
				testkit.Require(t, releaseStepsContainPhase(steps, "canary_gate", model.ReleaseStepStatusFailed), "failure was not the post-confirmation canary gate", steps)
			} else if err != nil || !resumed.ServingVerified || policy.StableReleaseID != state.Candidate.ID || policy.StableWeight != 100 {
				t.Fatal("confirmed canary did not progress", err, policy)
			}
			releases, _ := st.ListAppReleases(model.AppReleaseFilter{AppID: candidate.ID, PlatformAdmin: true, IncludeRetired: true})
			testkit.Require(t, len(releases) == 2, "canary retry created a new release", len(releases))
		})
	}
}
