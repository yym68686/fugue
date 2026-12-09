package backupworker

import (
	"context"
	"fugue/internal/testkit"
	"strings"
	"testing"
)

type completedLonghornBackup struct {
	LonghornClient
}

func (completedLonghornBackup) GetJSON(_ context.Context, _ string, out any) error {
	result := out.(*map[string]any)
	*result = map[string]any{
		"status": map[string]any{"state": "Completed", "backupTargetName": "other"},
	}
	return nil
}

func TestLonghornBackupStatusRejectsWrongTarget(t *testing.T) {
	_, err := waitForLonghornBackup(t.Context(), completedLonghornBackup{}, "storage", "backup", "default")
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "Longhorn backup target mismatch")), "completed backup from wrong target: %v", err)
}
