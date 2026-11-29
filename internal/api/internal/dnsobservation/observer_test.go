package dnsobservation

import (
	"context"
	"errors"
	"strings"
	"testing"

	"fugue/internal/model"
)

func TestDNSObservationRecordsLockAndVerifiedPolicyOutcomes(t *testing.T) {
	ctx := t.Context()
	var observer Observer
	readCount := 0
	policy := model.PlatformArtifact{
		Generation: "policy-generation",
		ScopeKey:   "global",
		Content: map[string]any{
			"generation": "policy-generation",
			"scope":      "global",
			"dns_query_policy": map[string]any{
				"ranking_mode":            "disabled",
				"preference_mode":         "runtime_locality",
				"ecs_enabled":             false,
				"exploration_percent":     0,
				"switch_cooldown_seconds": 0,
				"minimum_ttl_seconds":     60,
				"maximum_ttl_seconds":     120,
			},
		},
	}
	read := func() (model.PlatformArtifact, bool, error) {
		readCount++
		return policy, true, nil
	}
	busy := func(context.Context, func() error) (bool, error) { return false, nil }
	acquired := func(_ context.Context, run func() error) (bool, error) { return true, run() }
	if err := observer.poll(ctx, busy, read); err != nil || readCount != 0 {
		t.Fatalf("busy observer read policy or returned an error: reads=%d err=%v", readCount, err)
	}
	if err := observer.poll(ctx, acquired, read); err != nil {
		t.Fatal(err)
	}
	success := observer.lastSuccess
	if success.IsZero() {
		t.Fatal("successful poll did not record its timestamp")
	}
	policy.Content["new_unrecognized_policy_field"] = true
	if err := observer.poll(ctx, acquired, read); err == nil || err.Error() != "verified DNS observation policy invalid" {
		t.Fatalf("unknown signed policy field accepted: %v", err)
	}
	if observer.lastSuccess != success {
		t.Fatal("failed poll replaced the last success")
	}
	var output strings.Builder
	observer.WriteMetrics(&output)
	for _, line := range []string{
		"fugue_dns_observation_runs_total 2.000000",
		"fugue_dns_observation_errors_total 1.000000",
		"fugue_dns_observation_skipped_total 1.000000",
		`fugue_dns_observation_policy_mode{mode="retired"} 1.000000`,
	} {
		if !strings.Contains(output.String(), line+"\n") {
			t.Errorf("missing metric %q", line)
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := observer.Observe(ctx, read); !errors.Is(err, context.Canceled) || readCount != 2 {
		t.Fatalf("canceled observation consulted policy: reads=%d err=%v", readCount, err)
	}
}
