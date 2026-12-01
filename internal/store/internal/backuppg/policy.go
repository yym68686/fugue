package backuppg

import (
	"strings"
	"time"

	"fugue/internal/backupschedule"
	"fugue/internal/model"
)

func RepairPolicySchedule(policy model.BackupPolicy, now time.Time) (model.BackupPolicy, bool) {
	policy = model.NormalizeBackupPolicy(policy)
	if !policy.Enabled || policy.Status != model.BackupPolicyStatusActive {
		return policy, false
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	changed := false
	if policy.Schedule == "" {
		policy.Schedule = model.BackupDefaultSchedule
		changed = true
	}
	anchor := now.UTC()
	if policy.LastRunAt != nil {
		anchor = policy.LastRunAt.UTC()
	} else if !policy.CreatedAt.IsZero() {
		anchor = policy.CreatedAt.UTC()
	}
	next, err := NextRunAfter(policy.Schedule, anchor)
	if err != nil {
		reason := "invalid backup schedule: " + err.Error()
		policy.Status = model.BackupPolicyStatusError
		policy.DisabledReason = reason
		policy.NextRunAt = nil
		changed = true
	} else {
		if policy.NextRunAt == nil {
			policy.NextRunAt = next
			changed = true
		}
		if policy.DisabledReason != "" {
			policy.DisabledReason = ""
			changed = true
		}
	}
	if changed {
		policy.UpdatedAt = now.UTC()
	}
	return model.NormalizeBackupPolicy(policy), changed
}

func NextRunAfter(schedule string, after time.Time) (*time.Time, error) {
	next, err := backupschedule.Next(schedule, after)
	if err != nil {
		return nil, err
	}
	return &next, nil
}

// TargetForPolicy permits fresh app database placement for the same authorized target.
func TargetForPolicy(policy model.BackupPolicy, run model.BackupRun) (model.BackupTarget, bool) {
	policy = model.NormalizeBackupPolicy(policy)
	run = model.NormalizeBackupRun(run)
	current := model.NormalizeBackupTarget(policy.Target)
	proposed := model.NormalizeBackupTarget(run.Target)
	if current.Type != model.BackupTargetAppDatabase || proposed.Type != model.BackupTargetAppDatabase {
		return current, false
	}

	current.TenantID = firstNonEmpty(current.TenantID, policy.TenantID)
	current.ProjectID = firstNonEmpty(current.ProjectID, policy.ProjectID)
	current.AppID = firstNonEmpty(current.AppID, policy.AppID)
	proposed.TenantID = firstNonEmpty(proposed.TenantID, run.TenantID)
	proposed.ProjectID = firstNonEmpty(proposed.ProjectID, run.ProjectID)
	proposed.AppID = firstNonEmpty(proposed.AppID, run.AppID)
	if current.TenantID != proposed.TenantID || current.ProjectID != proposed.ProjectID || current.AppID != proposed.AppID || proposed.RuntimeID == "" {
		return current, false
	}

	rebound := current
	rebound.RuntimeID = proposed.RuntimeID
	rebound.ServiceName = firstNonEmpty(proposed.ServiceName, current.ServiceName)
	rebound.Database = firstNonEmpty(proposed.Database, current.Database)
	rebound.Name = firstNonEmpty(current.Name, proposed.Name)
	rebound = model.NormalizeBackupTarget(rebound)
	return rebound, !TargetsEqual(current, rebound)
}

func TargetsEqual(left, right model.BackupTarget) bool {
	left = model.NormalizeBackupTarget(left)
	right = model.NormalizeBackupTarget(right)
	return left.Type == right.Type &&
		left.TenantID == right.TenantID &&
		left.ProjectID == right.ProjectID &&
		left.AppID == right.AppID &&
		left.WorkspaceID == right.WorkspaceID &&
		left.RuntimeID == right.RuntimeID &&
		left.ServiceName == right.ServiceName &&
		left.Database == right.Database &&
		left.Component == right.Component
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}
