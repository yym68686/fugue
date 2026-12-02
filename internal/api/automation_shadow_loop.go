package api

import (
	"context"
	"io"
	"strconv"
	"sync"
	"time"

	"fugue/internal/automationshadow"
	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/store"
)

const (
	defaultAutomationShadowLoopInterval = automationshadow.DefaultInterval
	minAutomationShadowLoopInterval     = time.Second
	maxAutomationShadowLoopInterval     = 15 * time.Minute
	automationShadowLoopSettleDelay     = automationshadow.SettleDelay
	automationShadowLoopActorID         = store.AutomationShadowActorID
)

// AutomationShadowLoopConfig controls only observe-only evaluation and durable
// dispatch preparation. It cannot authorize an application mutation.
type AutomationShadowLoopConfig struct {
	Enabled  bool
	Interval time.Duration
}

type automationRequestOutcomeQueryFunc func(
	context.Context,
	string,
	[]int,
	time.Time,
	time.Time,
) ([]model.AutomationRequestOutcomeAggregate, string, error)

type automationShadowLoopRuntime struct {
	mu sync.Mutex

	leader       bool
	lastRun      time.Time
	lastSuccess  time.Time
	lastDuration time.Duration
	lastSummary  automationShadowLoopRunSummary
	lastError    string

	runCount                    int64
	errorCount                  int64
	leadershipContentionCount   int64
	policiesScannedCount        int64
	evaluationCount             int64
	matchCount                  int64
	intentCreatedCount          int64
	intentReusedCount           int64
	dispatchCreatedCount        int64
	dispatchReusedCount         int64
	ineligiblePolicyCount       int64
	policyLimitDeferredCount    int64
	catchupWindowSkippedCount   int64
	evaluationLimitSkippedCount int64
}

type automationShadowLoopRunSummary = automationshadow.RunSummary
type automationShadowLoopCursor = automationshadow.Cursor

func normalizeAutomationShadowLoopConfig(cfg AutomationShadowLoopConfig) AutomationShadowLoopConfig {
	if cfg.Interval < minAutomationShadowLoopInterval ||
		cfg.Interval > maxAutomationShadowLoopInterval {
		cfg.Interval = defaultAutomationShadowLoopInterval
	}
	return cfg
}

func (s *Server) automationShadowLoopActive() bool {
	if s == nil || !s.automationShadowLoopConfig.Enabled {
		return false
	}
	status := s.observabilityConfig.Normalize().Status()
	return status.Enabled && status.AnalyticsConfigured
}

// StartBackgroundAutomationShadowLoop elects one API replica with a
// PostgreSQL advisory lock and keeps that lock for the leader lifetime. The
// loop creates observe-only intents and inert durable dispatch records; it has
// no execution path.
func (s *Server) StartBackgroundAutomationShadowLoop(ctx context.Context) {
	if s == nil || s.store == nil || !s.automationShadowLoopActive() {
		return
	}
	runner := automationshadow.Runner{
		Store:            s.store,
		Evaluator:        s.automationShadowEvaluator(),
		OwnsWriter:       s.store.APIOwnsAutomationShadow,
		SetLeader:        s.setAutomationShadowLoopLeader,
		RecordContention: s.recordAutomationShadowLoopContention,
		RecordLeadershipError: func(err error) {
			s.recordAutomationShadowLoopLeadershipError(err)
			if s.log != nil {
				s.log.Printf("automation shadow loop leader election failed: %v", err)
			}
		},
		RecordRun: s.recordAndLogAutomationShadowLoopRun,
	}
	runner.Run(ctx)
}

func (s *Server) recordAndLogAutomationShadowLoopRun(started time.Time, duration time.Duration, summary automationShadowLoopRunSummary, err error) {
	s.recordAutomationShadowLoopRun(started, duration, summary, err)
	if err != nil && s.log != nil {
		s.log.Printf(
			"automation shadow loop completed with errors: policies=%d shadow_policies=%d selected=%d deferred=%d evaluations=%d matches=%d intents_created=%d dispatches_created=%d duration=%s err=%v",
			summary.PoliciesScanned,
			summary.ShadowPolicies,
			summary.PoliciesSelected,
			summary.PolicyLimitDeferred,
			summary.Evaluations,
			summary.Matches,
			summary.IntentsCreated,
			summary.DispatchesCreated,
			duration,
			err,
		)
	} else if s.log != nil {
		s.log.Printf(
			"automation shadow loop complete: policies=%d shadow_policies=%d selected=%d deferred=%d evaluations=%d matches=%d intents_created=%d intents_reused=%d dispatches_created=%d dispatches_reused=%d duration=%s",
			summary.PoliciesScanned,
			summary.ShadowPolicies,
			summary.PoliciesSelected,
			summary.PolicyLimitDeferred,
			summary.Evaluations,
			summary.Matches,
			summary.IntentsCreated,
			summary.IntentsReused,
			summary.DispatchesCreated,
			summary.DispatchesReused,
			duration,
		)
	}
}

func (s *Server) automationShadowEvaluator() automationshadow.Evaluator {
	return automationshadow.Evaluator{
		Policies: s.store,
		Interval: s.automationShadowLoopConfig.Interval,
		ReadApp: func(_ context.Context, id string) (automationshadow.AppObservation, error) {
			app, err := s.store.GetApp(id)
			if err != nil {
				return automationshadow.AppObservation{}, err
			}
			return automationshadow.ObserveApp(app)
		},
		QueryOutcomes:   s.automationShadowRequestOutcomes,
		PersistIntent:   s.persistAutomationControlLoopIntent,
		PrepareDispatch: s.prepareAutomationActionDispatch,
	}
}

func (s *Server) runAutomationShadowLoopOnce(
	ctx context.Context,
	now time.Time,
	cursor automationShadowLoopCursor,
) (automationShadowLoopRunSummary, time.Duration, error) {
	return s.automationShadowEvaluator().RunOnce(ctx, now, cursor)
}

func (s *Server) automationShadowRequestOutcomes(
	ctx context.Context,
	appID string,
	statusCodes []int,
	windowStartedAt time.Time,
	windowEndedAt time.Time,
) ([]model.AutomationRequestOutcomeAggregate, string, error) {
	if s.automationRequestOutcomeQuery != nil {
		return s.automationRequestOutcomeQuery(
			ctx,
			appID,
			append([]int(nil), statusCodes...),
			windowStartedAt,
			windowEndedAt,
		)
	}
	return automationshadow.RequestOutcomes(ctx, s.queryAppObservabilityClickHouse, appID, statusCodes, windowStartedAt, windowEndedAt)
}

func (s *Server) persistAutomationControlLoopIntent(
	_ context.Context,
	policy model.AutomationPolicy,
	intent model.AutomationActionIntent,
	observationLayer string,
) (model.AutomationActionIntent, bool, error) {
	stored, created, err := s.store.CreateAutomationActionIntent(intent)
	if err == nil && created {
		s.appendAutomationControlLoopAudit(policy, stored, observationLayer)
	}
	return stored, created, err
}

func (s *Server) appendAutomationControlLoopAudit(
	policy model.AutomationPolicy,
	intent model.AutomationActionIntent,
	observationLayer string,
) {
	s.appendAudit(
		model.Principal{
			ActorType: model.ActorTypeSystem,
			ActorID:   automationShadowLoopActorID,
			TenantID:  policy.TenantID,
			ProjectID: policy.ProjectID,
			AppID:     policy.Scope.ID,
		},
		"automation.policy.evaluate_control_loop",
		"automation_policy",
		policy.ID,
		policy.TenantID,
		map[string]string{
			"app_id":                      policy.Scope.ID,
			"project_id":                  policy.ProjectID,
			"policy_generation":           strconv.FormatInt(policy.Generation, 10),
			"rule_id":                     intent.RuleID,
			"mode":                        intent.Mode,
			"matched":                     "true",
			"would_action":                "true",
			"production_mutation_allowed": "false",
			"matching_samples":            strconv.FormatInt(intent.Decision.MatchingSamples, 10),
			"failure_domains":             strconv.Itoa(len(intent.Decision.FailureDomains)),
			"evidence_hash":               intent.EvidenceHash,
			"source":                      model.AutomationIntentSourceControlLoop,
			"observation_layer":           observationLayer,
			"window_started_at":           intent.Evidence.WindowStartedAt.UTC().Format(time.RFC3339Nano),
			"window_ended_at":             intent.Evidence.WindowEndedAt.UTC().Format(time.RFC3339Nano),
			"intent_id":                   intent.ID,
			"idempotency_key":             intent.IdempotencyKey,
			"intent_created":              "true",
		},
	)
}

func (s *Server) setAutomationShadowLoopLeader(leader bool) {
	s.automationShadowLoop.mu.Lock()
	s.automationShadowLoop.leader = leader
	s.automationShadowLoop.mu.Unlock()
}

func (s *Server) recordAutomationShadowLoopContention() {
	s.automationShadowLoop.mu.Lock()
	s.automationShadowLoop.leadershipContentionCount++
	s.automationShadowLoop.mu.Unlock()
}

func (s *Server) recordAutomationShadowLoopLeadershipError(err error) {
	if err == nil {
		return
	}
	s.automationShadowLoop.mu.Lock()
	s.automationShadowLoop.errorCount++
	s.automationShadowLoop.lastError = err.Error()
	s.automationShadowLoop.mu.Unlock()
}

func (s *Server) recordAutomationShadowLoopRun(
	started time.Time,
	duration time.Duration,
	summary automationShadowLoopRunSummary,
	err error,
) {
	s.automationShadowLoop.mu.Lock()
	defer s.automationShadowLoop.mu.Unlock()
	s.automationShadowLoop.lastRun = started.UTC()
	s.automationShadowLoop.lastDuration = duration
	s.automationShadowLoop.lastSummary = summary
	s.automationShadowLoop.runCount++
	s.automationShadowLoop.policiesScannedCount += int64(summary.PoliciesScanned)
	s.automationShadowLoop.evaluationCount += int64(summary.Evaluations)
	s.automationShadowLoop.matchCount += int64(summary.Matches)
	s.automationShadowLoop.intentCreatedCount += int64(summary.IntentsCreated)
	s.automationShadowLoop.intentReusedCount += int64(summary.IntentsReused)
	s.automationShadowLoop.dispatchCreatedCount += int64(summary.DispatchesCreated)
	s.automationShadowLoop.dispatchReusedCount += int64(summary.DispatchesReused)
	s.automationShadowLoop.ineligiblePolicyCount += int64(summary.IneligiblePolicies)
	s.automationShadowLoop.policyLimitDeferredCount += int64(summary.PolicyLimitDeferred)
	s.automationShadowLoop.catchupWindowSkippedCount += int64(summary.CatchupWindowsSkipped)
	s.automationShadowLoop.evaluationLimitSkippedCount += int64(summary.EvaluationLimitSkipped)
	if err != nil {
		s.automationShadowLoop.errorCount++
		s.automationShadowLoop.lastError = err.Error()
		return
	}
	s.automationShadowLoop.lastSuccess = time.Now().UTC()
	s.automationShadowLoop.lastError = ""
}

func (s *Server) writeAutomationShadowLoopMetrics(w io.Writer) {
	s.automationShadowLoop.mu.Lock()
	leader := s.automationShadowLoop.leader
	lastRun := s.automationShadowLoop.lastRun
	lastSuccess := s.automationShadowLoop.lastSuccess
	lastDuration := s.automationShadowLoop.lastDuration
	lastSummary := s.automationShadowLoop.lastSummary
	lastError := s.automationShadowLoop.lastError
	runCount := s.automationShadowLoop.runCount
	errorCount := s.automationShadowLoop.errorCount
	leadershipContentionCount := s.automationShadowLoop.leadershipContentionCount
	policiesScannedCount := s.automationShadowLoop.policiesScannedCount
	evaluationCount := s.automationShadowLoop.evaluationCount
	matchCount := s.automationShadowLoop.matchCount
	intentCreatedCount := s.automationShadowLoop.intentCreatedCount
	intentReusedCount := s.automationShadowLoop.intentReusedCount
	dispatchCreatedCount := s.automationShadowLoop.dispatchCreatedCount
	dispatchReusedCount := s.automationShadowLoop.dispatchReusedCount
	ineligiblePolicyCount := s.automationShadowLoop.ineligiblePolicyCount
	policyLimitDeferredCount := s.automationShadowLoop.policyLimitDeferredCount
	catchupWindowSkippedCount := s.automationShadowLoop.catchupWindowSkippedCount
	evaluationLimitSkippedCount := s.automationShadowLoop.evaluationLimitSkippedCount
	s.automationShadowLoop.mu.Unlock()

	observability.WriteGaugeMetric(w, "fugue_automation_shadow_loop_enabled", "Whether the observe-only automation loop is configured.", nil, boolMetric(s.automationShadowLoopConfig.Enabled))
	observability.WriteGaugeMetric(w, "fugue_automation_shadow_loop_active", "Whether the observe-only automation loop has its required analytics backend.", nil, boolMetric(s.automationShadowLoopActive()))
	observability.WriteGaugeMetric(w, "fugue_automation_shadow_loop_leader", "Whether this API replica currently leads the observe-only automation loop.", nil, boolMetric(leader))
	observability.WriteCounterMetric(w, "fugue_automation_shadow_loop_runs_total", "Total observe-only automation loop runs.", nil, float64(runCount))
	observability.WriteCounterMetric(w, "fugue_automation_shadow_loop_errors_total", "Total observe-only automation loop or leader-election errors.", nil, float64(errorCount))
	observability.WriteCounterMetric(w, "fugue_automation_shadow_loop_leadership_contention_total", "Total failed attempts to acquire observe-only automation loop leadership.", nil, float64(leadershipContentionCount))
	observability.WriteCounterMetric(w, "fugue_automation_shadow_loop_policies_scanned_total", "Total policies scanned by the observe-only automation loop.", nil, float64(policiesScannedCount))
	observability.WriteCounterMetric(w, "fugue_automation_shadow_loop_evaluations_total", "Total trusted policy-window evaluations.", nil, float64(evaluationCount))
	observability.WriteCounterMetric(w, "fugue_automation_shadow_loop_matches_total", "Total trusted policy-window matches.", nil, float64(matchCount))
	observability.WriteCounterMetric(w, "fugue_automation_shadow_loop_intents_created_total", "Total append-only observe intents created by the control loop.", nil, float64(intentCreatedCount))
	observability.WriteCounterMetric(w, "fugue_automation_shadow_loop_intents_reused_total", "Total idempotent observe intents reused by the control loop.", nil, float64(intentReusedCount))
	observability.WriteCounterMetric(w, "fugue_automation_shadow_loop_dispatches_created_total", "Total durable action WAL entries created by the control loop.", nil, float64(dispatchCreatedCount))
	observability.WriteCounterMetric(w, "fugue_automation_shadow_loop_dispatches_reused_total", "Total durable action WAL entries reused by the control loop.", nil, float64(dispatchReusedCount))
	observability.WriteCounterMetric(w, "fugue_automation_shadow_loop_ineligible_policies_total", "Total disabled-app policy windows skipped without querying telemetry.", nil, float64(ineligiblePolicyCount))
	observability.WriteCounterMetric(w, "fugue_automation_shadow_loop_policy_limit_deferred_total", "Total shadow policies deferred to a later rotating batch by the per-run inventory bound.", nil, float64(policyLimitDeferredCount))
	observability.WriteCounterMetric(w, "fugue_automation_shadow_loop_catchup_windows_skipped_total", "Total old shadow windows skipped by the bounded catch-up policy.", nil, float64(catchupWindowSkippedCount))
	observability.WriteCounterMetric(w, "fugue_automation_shadow_loop_evaluation_limit_skipped_total", "Total evaluations skipped by the per-run safety bound.", nil, float64(evaluationLimitSkippedCount))
	observability.WriteGaugeMetric(w, "fugue_automation_shadow_loop_last_duration_seconds", "Duration of the last observe-only automation loop run.", nil, lastDuration.Seconds())
	observability.WriteGaugeMetric(w, "fugue_automation_shadow_loop_last_policies", "Policies scanned by the last observe-only automation loop run.", nil, float64(lastSummary.PoliciesScanned))
	observability.WriteGaugeMetric(w, "fugue_automation_shadow_loop_last_policies_selected", "Shadow policies selected by the rotating per-run batch.", nil, float64(lastSummary.PoliciesSelected))
	observability.WriteGaugeMetric(w, "fugue_automation_shadow_loop_last_evaluations", "Policy windows evaluated by the last observe-only automation loop run.", nil, float64(lastSummary.Evaluations))
	observability.WriteGaugeMetric(w, "fugue_automation_shadow_loop_last_matches", "Policy windows matched by the last observe-only automation loop run.", nil, float64(lastSummary.Matches))
	observability.WriteGaugeMetric(w, "fugue_automation_shadow_loop_last_intents_created", "Observe intents created by the last automation loop run.", nil, float64(lastSummary.IntentsCreated))
	if !lastRun.IsZero() {
		observability.WriteGaugeMetric(w, "fugue_automation_shadow_loop_last_run_timestamp_seconds", "Unix timestamp of the last observe-only automation loop run.", nil, float64(lastRun.Unix()))
	}
	if !lastSuccess.IsZero() {
		observability.WriteGaugeMetric(w, "fugue_automation_shadow_loop_last_success_timestamp_seconds", "Unix timestamp of the last fully successful observe-only automation loop run.", nil, float64(lastSuccess.Unix()))
	}
	observability.WriteGaugeMetric(w, "fugue_automation_shadow_loop_last_error", "Whether the last observe-only automation loop run failed.", map[string]string{"error": truncateMetricLabel(lastError, 160)}, boolMetric(lastError != ""))
}
