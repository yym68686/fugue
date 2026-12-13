package api

import (
	"bytes"
	"strconv"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestPolicyFreshnessSurvivesFailedRunsAndExcludesDisabled(t *testing.T) {
	now := time.Date(2026, 2, 2, 13, 30, 0, 0, time.UTC)
	success := now.Add(-3 * time.Hour)
	next := now.Add(30 * time.Minute)
	p := model.BackupPolicy{ID: "one", Enabled: true, Status: model.BackupPolicyStatusActive, Schedule: "@hourly", LastSuccessfulAt: &success, NextRunAt: &next, CreatedAt: success.Add(-time.Hour)}
	disabled := p
	disabled.ID = "disabled"
	disabled.Enabled = false
	var buf bytes.Buffer
	writePolicyFreshness(&buf, []model.BackupPolicy{p, disabled}, now)
	check := func(name string, expected float64) {
		t.Helper()
		for _, line := range strings.Split(buf.String(), "\n") {
			if strings.HasPrefix(line, name+`{policy_id="one"} `) {
				v, err := strconv.ParseFloat(strings.Fields(line)[1], 64)
				if err == nil && v == expected {
					return
				}
			}
		}
		t.Fatalf("missing %s=%g in %s", name, expected, buf.String())
	}
	if strings.Contains(buf.String(), "disabled") {
		t.Fatal(buf.String())
	}
	check("fugue_backup_last_success_timestamp_seconds", float64(success.Unix()))
	check("fugue_backup_schedule_overdue_seconds", 0)
	check("fugue_backup_success_overdue_seconds", 9000)
	p.LastSuccessfulAt = nil
	p.NextRunAt = &success
	buf.Reset()
	writePolicyFreshness(&buf, []model.BackupPolicy{p}, now)
	check("fugue_backup_last_success_timestamp_seconds", 0)
	check("fugue_backup_schedule_overdue_seconds", 10800)
	check("fugue_backup_success_overdue_seconds", 12600)
}
