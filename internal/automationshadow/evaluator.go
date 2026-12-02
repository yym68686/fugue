// Package automationshadow evaluates completed request windows and prepares observe-only records.
package automationshadow

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"fugue/internal/automation"
	"fugue/internal/model"
	"fugue/internal/store/contract"
)

const (
	DefaultInterval                      = 30 * time.Second
	SettleDelay                          = 5 * time.Second
	maxAutomationShadowPoliciesPerRun    = 2_000
	maxAutomationShadowEvaluationsPerRun = 4_096
	maxAutomationShadowCatchupWindows    = 16
)

type EvaluationStore interface {
	ListAutomationShadowPolicies(context.Context) ([]model.AutomationPolicy, error)
	CreateAutomationActionIntent(model.AutomationActionIntent) (model.AutomationActionIntent, bool, error)
}

type AppObservation = automation.AppObservation

// ObserveApp adapts the embedded API's full app read without passing its spec
// to the evaluator. A dedicated worker can supply the same narrow projection.
func ObserveApp(app model.App) (AppObservation, error) {
	return automation.ObserveApp(app)
}

type OutcomeQuery func(context.Context, string, []int, time.Time, time.Time) ([]model.AutomationRequestOutcomeAggregate, string, error)

type Evaluator struct {
	Store           EvaluationStore
	Interval        time.Duration
	ReadApp         func(context.Context, string) (AppObservation, error)
	QueryOutcomes   OutcomeQuery
	AppendAudit     func(model.AutomationPolicy, model.AutomationActionIntent, string)
	PrepareDispatch func(model.AutomationActionIntent, string) (model.AutomationActionDispatch, bool, error)
}

type RunSummary struct {
	PoliciesScanned        int
	ShadowPolicies         int
	PoliciesSelected       int
	IneligiblePolicies     int
	PolicyLimitDeferred    int
	Evaluations            int
	Matches                int
	IntentsCreated         int
	IntentsReused          int
	DispatchesCreated      int
	DispatchesReused       int
	CatchupWindowsSkipped  int
	EvaluationLimitSkipped int
	Errors                 int
}

type Cursor map[string]time.Time

type automationShadowLoopErrorAccumulator struct {
	count int
	first error
}

func (a *automationShadowLoopErrorAccumulator) add(err error) {
	if err == nil {
		return
	}
	a.count++
	if a.first == nil {
		a.first = err
	}
}

func (a automationShadowLoopErrorAccumulator) err() error {
	if a.first == nil {
		return nil
	}
	return fmt.Errorf("%d automation shadow evaluation error(s); first: %w", a.count, a.first)
}

// RunOnce advances each cursor only after it durably prepares the corresponding records.
func (e Evaluator) RunOnce(
	ctx context.Context,
	now time.Time,
	cursor Cursor,
) (RunSummary, time.Duration, error) {
	summary := RunSummary{}
	nextInterval := e.Interval
	if nextInterval <= 0 {
		nextInterval = DefaultInterval
	}
	if cursor == nil {
		cursor = Cursor{}
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC().Truncate(time.Microsecond)

	policies, err := e.Store.ListAutomationShadowPolicies(ctx)
	if err != nil {
		return summary, nextInterval, fmt.Errorf("list automation policies: %w", err)
	}
	summary.PoliciesScanned = len(policies)
	errorsSeen := automationShadowLoopErrorAccumulator{}

	activeCursorKeys := make(map[string]struct{})
	shadowPolicies := make([]model.AutomationPolicy, 0, len(policies))
	for _, policy := range policies {
		if policy.Mode != model.GatePolicyModeShadow {
			continue
		}
		summary.ShadowPolicies++
		shadowPolicies = append(shadowPolicies, policy)
		for _, rule := range policy.Rules {
			activeCursorKeys[automationShadowCursorKey(policy, rule)] = struct{}{}
			window, err := automationShadowRuleWindow(rule)
			if err == nil && window < nextInterval {
				nextInterval = window
			}
		}
	}
	policies, summary.PolicyLimitDeferred = automationShadowPolicyBatch(
		shadowPolicies,
		now,
		nextInterval,
	)
	summary.PoliciesSelected = len(policies)

	evaluationLimitReached := false
	evaluationLimitErrorRecorded := false
	for _, policy := range policies {
		if err := ctx.Err(); err != nil {
			return summary, nextInterval, err
		}
		app, err := e.ReadApp(ctx, policy.Scope.ID)
		if err != nil {
			errorsSeen.add(fmt.Errorf("policy %s app lookup: %w", policy.ID, err))
			continue
		}
		if app.TenantID != policy.TenantID || app.ProjectID != policy.ProjectID {
			errorsSeen.add(fmt.Errorf("policy %s app ownership changed", policy.ID))
			continue
		}

		if app.Eligible && (app.Revision == "" || app.Readiness == "" || app.ReadinessObservedAt.IsZero()) {
			errorsSeen.add(fmt.Errorf("policy %s app readiness or revision is unavailable", policy.ID))
			continue
		}

		ineligiblePolicyRecorded := false
		for _, rule := range policy.Rules {
			window, err := automationShadowRuleWindow(rule)
			if err != nil {
				errorsSeen.add(fmt.Errorf("policy %s rule %s: %w", policy.ID, rule.ID, err))
				continue
			}
			if window < nextInterval {
				nextInterval = window
			}
			cursorKey := automationShadowCursorKey(policy, rule)
			windowEnds, skipped := automationShadowDueWindowEnds(
				cursor[cursorKey],
				now,
				window,
			)
			summary.CatchupWindowsSkipped += skipped
			if len(windowEnds) == 0 {
				continue
			}
			if !app.Eligible {
				cursor[cursorKey] = windowEnds[len(windowEnds)-1]
				if !ineligiblePolicyRecorded {
					summary.IneligiblePolicies++
					ineligiblePolicyRecorded = true
				}
				continue
			}

			if evaluationLimitReached {
				summary.EvaluationLimitSkipped += len(windowEnds)
				continue
			}
			for windowIndex, windowEnd := range windowEnds {
				if summary.Evaluations >= maxAutomationShadowEvaluationsPerRun {
					summary.EvaluationLimitSkipped += len(windowEnds) - windowIndex
					evaluationLimitReached = true
					if !evaluationLimitErrorRecorded {
						evaluationLimitErrorRecorded = true
						errorsSeen.add(fmt.Errorf(
							"automation evaluation inventory exceeds the per-run bound of %d",
							maxAutomationShadowEvaluationsPerRun,
						))
					}
					break
				}
				outcomes, observationLayer, err := e.QueryOutcomes(
					ctx,
					policy.Scope.ID,
					rule.Trigger.RequestMetric.StatusCodes,
					windowEnd.Add(-window),
					windowEnd,
				)
				if err != nil {
					errorsSeen.add(fmt.Errorf(
						"policy %s rule %s evidence query: %w",
						policy.ID,
						rule.ID,
						err,
					))
					break
				}
				result, err := automation.EvaluatePolicy(automation.EvaluationInput{
					Policy: policy,
					RuleID: rule.ID,
					Evidence: model.AutomationEvaluationEvidence{
						CollectedBy:            model.AutomationIntentSourceControlLoop,
						Trusted:                true,
						WindowStartedAt:        windowEnd.Add(-window),
						WindowEndedAt:          windowEnd,
						RequestOutcomes:        outcomes,
						AppRevision:            app.Revision,
						AppReadiness:           app.Readiness,
						AppReadinessObservedAt: app.ReadinessObservedAt,
					},
					// A completed window has a stable evaluation time. This
					// makes failover/restart replays deterministic.
					Now: windowEnd,
				})
				if err != nil {
					errorsSeen.add(fmt.Errorf(
						"policy %s rule %s evaluation: %w",
						policy.ID,
						rule.ID,
						err,
					))
					break
				}
				summary.Evaluations++
				if result.Decision.Matched {
					summary.Matches++
				}
				if result.Decision.WouldAction {
					intent, err := automation.NewObservedActionIntent(policy, result)
					if err != nil {
						errorsSeen.add(fmt.Errorf(
							"policy %s rule %s observed intent: %w",
							policy.ID,
							rule.ID,
							err,
						))
						break
					}
					stored, created, err := e.Store.CreateAutomationActionIntent(intent)
					if errors.Is(err, contract.ErrAutomationObservationExpired) {
						// An existing intent can still be recovered after expiry.
						// A window without one must not block newer work.
						summary.CatchupWindowsSkipped++
						cursor[cursorKey] = windowEnd
						continue
					}
					if err != nil {
						errorsSeen.add(fmt.Errorf(
							"policy %s rule %s persist observed intent: %w",
							policy.ID,
							rule.ID,
							err,
						))
						break
					}
					if created {
						summary.IntentsCreated++
						e.AppendAudit(
							policy,
							stored,
							observationLayer,
						)
					} else {
						summary.IntentsReused++
					}
					_, dispatchCreated, err := e.PrepareDispatch(
						stored,
						observationLayer,
					)
					if err != nil {
						errorsSeen.add(fmt.Errorf(
							"policy %s rule %s prepare action dispatch: %w",
							policy.ID,
							rule.ID,
							err,
						))
						break
					}
					if dispatchCreated {
						summary.DispatchesCreated++
					} else {
						summary.DispatchesReused++
					}
				}
				cursor[cursorKey] = windowEnd
			}
		}
	}
	for key := range cursor {
		if _, active := activeCursorKeys[key]; !active {
			delete(cursor, key)
		}
	}
	summary.Errors = errorsSeen.count
	return summary, nextInterval, errorsSeen.err()
}

func automationShadowPolicyBatch(
	policies []model.AutomationPolicy,
	now time.Time,
	interval time.Duration,
) ([]model.AutomationPolicy, int) {
	if len(policies) <= maxAutomationShadowPoliciesPerRun {
		return policies, 0
	}
	if interval < time.Second {
		interval = time.Second
	}
	slotWidthSeconds := int64(interval / time.Second)
	if slotWidthSeconds < 1 {
		slotWidthSeconds = 1
	}
	slot := now.UTC().Unix() / slotWidthSeconds
	count := int64(len(policies))
	step := int64(maxAutomationShadowPoliciesPerRun) % count
	start := ((slot % count) * step) % count
	if start < 0 {
		start += count
	}

	selected := make([]model.AutomationPolicy, 0, maxAutomationShadowPoliciesPerRun)
	for index := 0; index < maxAutomationShadowPoliciesPerRun; index++ {
		selected = append(selected, policies[(int(start)+index)%len(policies)])
	}
	return selected, len(policies) - len(selected)
}

func automationShadowRuleWindow(rule model.AutomationRule) (time.Duration, error) {
	if rule.Trigger.Type != model.AutomationTriggerRequestMetric ||
		rule.Trigger.Source != "app_request_outcomes" ||
		rule.Trigger.RequestMetric == nil ||
		strings.TrimSpace(strings.ToLower(rule.Trigger.RequestMetric.Metric)) != "http_status" {
		return 0, errors.New("rule is outside the supported app request-outcome contract")
	}
	window, err := time.ParseDuration(strings.TrimSpace(rule.Trigger.RequestMetric.Window))
	if err != nil || window < time.Second || window > 15*time.Minute {
		return 0, errors.New("request outcome window must be between 1s and 15m")
	}
	return window, nil
}

func automationShadowCursorKey(
	policy model.AutomationPolicy,
	rule model.AutomationRule,
) string {
	return strings.Join([]string{
		strings.TrimSpace(policy.ID),
		strconv.FormatInt(policy.Generation, 10),
		strings.TrimSpace(rule.ID),
	}, "\n")
}

func automationShadowDueWindowEnds(
	last time.Time,
	now time.Time,
	window time.Duration,
) ([]time.Time, int) {
	if window <= 0 {
		return nil, 0
	}
	latest := now.UTC().Add(-SettleDelay).Truncate(window)
	if latest.IsZero() || !latest.After(time.Time{}) {
		return nil, 0
	}
	if last.IsZero() {
		return []time.Time{latest}, 0
	}
	last = last.UTC()
	if !latest.After(last) {
		return nil, 0
	}
	due := int(latest.Sub(last) / window)
	if due <= 0 {
		return nil, 0
	}
	skipped := 0
	if due > maxAutomationShadowCatchupWindows {
		skipped = due - maxAutomationShadowCatchupWindows
		due = maxAutomationShadowCatchupWindows
		last = latest.Add(-time.Duration(due) * window)
	}
	out := make([]time.Time, 0, due)
	for index := 1; index <= due; index++ {
		out = append(out, last.Add(time.Duration(index)*window))
	}
	return out, skipped
}
