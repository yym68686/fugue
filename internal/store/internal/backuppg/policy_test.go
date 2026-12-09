package backuppg

import (
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestRepairBackupPolicySchedule(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.July, 12, 13, 30, 0, 0, time.UTC)
	lastRunAt := time.Date(2026, time.July, 12, 7, 15, 0, 0, time.UTC)
	policy := model.BackupPolicy{Enabled: true, Status: model.BackupPolicyStatusActive, Schedule: "0 */6 * * *"}
	policy.CreatedAt = now.Add(-48 * time.Hour)
	policy.LastRunAt = &lastRunAt
	policy.NextRunAt = nil

	repaired, changed := RepairPolicySchedule(policy, now)
	testkit.Require(t, changed, "expected missing next_run_at to be repaired")
	wantNext := time.Date(2026, time.July, 12, 12, 0, 0, 0, time.UTC)
	if repaired.NextRunAt == nil || !repaired.NextRunAt.Equal(wantNext) {
		t.Fatalf("expected repair to anchor after last run at %s, got %+v", wantNext, repaired.NextRunAt)
	}
	testkit.Requiref(t, repaired.UpdatedAt.Equal(now), "expected repair timestamp %s, got %s", now, repaired.UpdatedAt)

	alreadyScheduled := policy
	alreadyScheduled.NextRunAt = &wantNext
	repaired, changed = RepairPolicySchedule(alreadyScheduled, now)
	testkit.Requiref(t, !(changed || repaired.NextRunAt == nil || !repaired.NextRunAt.Equal(wantNext)), "expected repair to be idempotent for an already scheduled policy, got changed=%t policy=%+v", changed, repaired)

	invalid := policy
	invalid.ID = "policy_invalid"
	invalid.Schedule = "not cron"
	invalid.NextRunAt = nil
	repaired, changed = RepairPolicySchedule(invalid, now)
	testkit.Requiref(t, !(!changed || repaired.Status != model.BackupPolicyStatusError || repaired.NextRunAt != nil || !strings.Contains(repaired.DisabledReason, "invalid backup schedule")), "expected invalid active policy to fail closed, got %+v", repaired)

	disabled := invalid
	disabled.Enabled = false
	disabled.Status = model.BackupPolicyStatusDisabled
	repaired, changed = RepairPolicySchedule(disabled, now)
	testkit.Requiref(t, !(changed || repaired.Status != model.BackupPolicyStatusDisabled), "expected disabled invalid policy to remain available for kill-switch operations, got changed=%t policy=%+v", changed, repaired)
}

func TestBackupScheduleDueCalculation(t *testing.T) {
	after := time.Date(2026, 6, 13, 10, 17, 30, 0, time.UTC)
	tests := []struct {
		name     string
		schedule string
		want     time.Time
	}{
		{name: "default hourly", schedule: model.BackupDefaultSchedule, want: time.Date(2026, 6, 13, 11, 0, 0, 0, time.UTC)},
		{name: "hourly shortcut", schedule: "@hourly", want: time.Date(2026, 6, 13, 11, 0, 0, 0, time.UTC)},
		{name: "every fifteen", schedule: "*/15 * * * *", want: time.Date(2026, 6, 13, 10, 30, 0, 0, time.UTC)},
		{name: "fixed minute", schedule: "20 * * * *", want: time.Date(2026, 6, 13, 10, 20, 0, 0, time.UTC)},
		{name: "every six hours", schedule: "0 */6 * * *", want: time.Date(2026, 6, 13, 12, 0, 0, 0, time.UTC)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NextRunAfter(tt.schedule, after)
			if err != nil {
				t.Fatalf("expected next run for %q: %v", tt.schedule, err)
			}
			if !got.Equal(tt.want) {
				t.Fatalf("expected %s, got %s", tt.want, *got)
			}
		})
	}
	if got, err := NextRunAfter("bad schedule", after); err == nil || got != nil {
		t.Fatalf("expected invalid schedule to fail closed, got %v err=%v", got, err)
	}
}
