package cli

import (
	"fugue/internal/testkit"
	"testing"
)

func TestBackupPolicyRequestMapValidatesSchedule(t *testing.T) {
	t.Parallel()
	req := testkit.Must(backupPolicyRequestMap(backupPolicyOptions{Schedule: "0 */6 * * *"}, true))(t)
	if got := req["schedule"]; got != "0 */6 * * *" {
		t.Fatalf("expected schedule to be preserved, got %v", got)
	}
	testkit.ErrContains(t, testkit.Err(backupPolicyRequestMap(backupPolicyOptions{Schedule: "not cron"}, true)), "invalid backup schedule", "expected invalid schedule error")
}

func TestBackupRunRequestMapOmitsDefaultTargetWhenPolicyIsSet(t *testing.T) {
	t.Parallel()
	req := backupRunRequestMap(backupRunOptions{PolicyID: "tenant-policy", TargetType: "control-plane-db"})
	if _, ok := req["target"]; ok {
		t.Fatalf("policy-backed run must not send an ignored default target: %+v", req)
	}
	direct := backupRunRequestMap(backupRunOptions{TargetType: "app-database"})
	if _, ok := direct["target"]; !ok {
		t.Fatalf("direct run must send its target: %+v", direct)
	}
}
