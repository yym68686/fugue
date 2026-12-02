package automationshadow

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
)

type runnerFixture struct {
	checkpoint   []byte
	checkpointAt time.Time
	writes       int
	reads        int
	policy       model.AutomationPolicy
}

func (f *runnerFixture) ReadAutomationShadowCursor(_ context.Context) ([]byte, error) {
	f.reads++
	return bytes.Clone(f.checkpoint), nil
}

func (f *runnerFixture) CompareAndSwapAutomationShadowCursor(_ context.Context, previous, next []byte) (bool, error) {
	if !bytes.Equal(previous, f.checkpoint) {
		return false, nil
	}
	f.checkpoint = bytes.Clone(next)
	f.writes++
	return true, nil
}

func (*runnerFixture) WithAdvisoryLock(_ context.Context, _ string, fn func() error) (bool, error) {
	return true, fn()
}

func (f *runnerFixture) ListAutomationShadowPolicies(context.Context) ([]model.AutomationPolicy, error) {
	return []model.AutomationPolicy{f.policy}, nil
}

func (f *runnerFixture) readApp(context.Context, string) (AppObservation, error) {
	return AppObservation{TenantID: f.policy.TenantID, ProjectID: f.policy.ProjectID}, nil
}

func (*runnerFixture) persistIntent(context.Context, model.AutomationPolicy, model.AutomationActionIntent, string) (model.AutomationActionIntent, bool, error) {
	return model.AutomationActionIntent{}, false, errors.New("ineligible app must not produce an intent")
}

func TestReplacementRunnerResumesCommittedCursor(t *testing.T) {
	ctx := t.Context()
	f := &runnerFixture{policy: model.AutomationPolicy{
		ID: "policy", TenantID: "tenant", ProjectID: "project", Mode: model.GatePolicyModeShadow, Generation: 1,
		Rules: []model.AutomationRule{{ID: "rule", Trigger: model.AutomationTrigger{
			Type: model.AutomationTriggerRequestMetric, Source: "app_request_outcomes",
			RequestMetric: &model.AutomationRequestMetricSelector{Metric: "http_status", Window: "15m"},
		}}},
	}}
	start := func(owned bool, record func(time.Time, time.Duration, RunSummary, error)) {
		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		checks := 0
		r := Runner{Store: f, Evaluator: Evaluator{Policies: f, ReadApp: f.readApp, PersistIntent: f.persistIntent}, OwnsWriter: func(context.Context) (bool, error) {
			checks++
			if !owned || checks > 1 {
				cancel()
				return false, nil
			}
			return true, nil
		}, RecordRun: func(started time.Time, duration time.Duration, summary RunSummary, err error) {
			record(started, duration, summary, err)
			cancel()
		}}
		if err := r.runLeader(runCtx, DefaultInterval); err != nil {
			t.Fatal(err)
		}
	}
	start(true, func(started time.Time, _ time.Duration, summary RunSummary, err error) {
		if err != nil || summary.IneligiblePolicies != 1 || f.writes != 1 {
			t.Fatalf("starting process did not persist progress: summary=%+v writes=%d err=%v", summary, f.writes, err)
		}
		f.checkpointAt = started
	})
	committed := bytes.Clone(f.checkpoint)
	start(false, func(time.Time, time.Duration, RunSummary, error) {
		t.Fatal("obsolete process ran an evaluation after losing ownership")
	})
	start(true, func(started time.Time, _ time.Duration, summary RunSummary, err error) {
		if err != nil {
			t.Fatal(err)
		}
		window := 15 * time.Minute
		// A scheduled boundary may pass between the two runs. In that case the
		// replacement can advance exactly once; it must not repeat the old window.
		if f.checkpointAt.Add(-SettleDelay).Truncate(window).Equal(started.Add(-SettleDelay).Truncate(window)) {
			if f.writes != 1 || !bytes.Equal(committed, f.checkpoint) || summary.IneligiblePolicies != 0 {
				t.Fatalf("replacement repeated a committed window: summary=%+v writes=%d", summary, f.writes)
			}
		} else if f.writes != 2 || summary.IneligiblePolicies != 1 {
			t.Fatalf("replacement did not advance the next window: summary=%+v writes=%d", summary, f.writes)
		}
	})
	if f.reads != 3 {
		t.Fatalf("leaders did not reload durable state: reads=%d", f.reads)
	}
}
