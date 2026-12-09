package automationshadow

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAutomationShadowDueWindowsAreStableAndBounded(t *testing.T) {
	t.Parallel()

	window := 2 * time.Minute
	now := time.Date(2026, 7, 29, 4, 0, 7, 0, time.UTC)
	first, skipped := automationShadowDueWindowEnds(time.Time{}, now, window)
	testkit.Requiref(t, !(skipped != 0 || len(first) != 1), "unexpected initial due windows=%v skipped=%d", first, skipped)
	if repeated, skipped := automationShadowDueWindowEnds(first[0], now, window); len(repeated) != 0 || skipped != 0 {
		t.Fatalf("same completed window repeated: windows=%v skipped=%d", repeated, skipped)
	}

	last := first[0].Add(-time.Duration(maxAutomationShadowCatchupWindows+3) * window)
	catchup, skipped := automationShadowDueWindowEnds(last, now, window)
	if len(catchup) != maxAutomationShadowCatchupWindows || skipped != 3 {
		t.Fatalf("catch-up bound drifted: windows=%d skipped=%d", len(catchup), skipped)
	}
	if !catchup[len(catchup)-1].Equal(first[0]) {
		t.Fatalf("catch-up did not end at the latest complete window: got=%s want=%s", catchup[len(catchup)-1], first[0])
	}
}

func TestAutomationShadowPolicyBatchRotatesWithoutStarvation(t *testing.T) {
	t.Parallel()

	policies := make([]model.AutomationPolicy, maxAutomationShadowPoliciesPerRun+3)
	for index := range policies {
		policies[index].ID = fmt.Sprintf("policy-%04d", index)
	}
	interval := 30 * time.Second
	firstSlot := time.Unix(30, 0).UTC()
	first, deferred := automationShadowPolicyBatch(policies, firstSlot, interval)
	second, secondDeferred := automationShadowPolicyBatch(
		policies,
		firstSlot.Add(interval),
		interval,
	)
	if len(first) != maxAutomationShadowPoliciesPerRun ||
		len(second) != maxAutomationShadowPoliciesPerRun ||
		deferred != 3 ||
		secondDeferred != 3 {
		t.Fatalf(
			"unexpected rotating batch sizes: first=%d second=%d deferred=%d/%d",
			len(first),
			len(second),
			deferred,
			secondDeferred,
		)
	}
	seen := make(map[string]struct{}, len(policies))
	for _, batch := range [][]model.AutomationPolicy{first, second} {
		for _, policy := range batch {
			seen[policy.ID] = struct{}{}
		}
	}
	if len(seen) != len(policies) {
		t.Fatalf("rotating policy batches starved inventory: seen=%d want=%d", len(seen), len(policies))
	}
	testkit.Require(t, !reflect.DeepEqual(first, second), "consecutive policy batches did not rotate")
}
