package model

import (
	"errors"
	"strconv"
	"time"
)

// ResolveRetention owns policy writes. Old policies may combine both ceilings.
// An explicit unit replaces, rather than inherits, the other unit's value.
func ResolveRetention(current *BackupPolicy, count int, r BackupRetentionPolicy) (BackupRetentionPolicy, error) {
	if r.Mode == "" && current != nil && current.Retention.Mode != "" {
		if count != 0 || r != (BackupRetentionPolicy{}) {
			return r, errors.New("retention mode is required to change this policy")
		}
		return current.Retention, nil
	}
	if r.Mode == "" {
		if count <= 0 && current != nil {
			count = current.RetainCount
		}
		if count <= 0 {
			count = BackupDefaultRetainCount
		}
		if r == (BackupRetentionPolicy{}) && current != nil {
			r = current.Retention
		}
		r.RetainCount = count
		return r, nil
	}
	if count < 0 || r.RetainCount < 0 || r.RetainDays < 0 || r.RetainDays > 106751 || r.ProtectLatest < 0 || r.ProtectLatest > 2147483647 {
		return r, errors.New("invalid retention bounds")
	}
	if r.ProtectLatest == 0 {
		r.ProtectLatest = 1
	}
	switch r.Mode {
	case "days":
		if r.RetainDays == 0 || count != 0 || r.RetainCount != 0 {
			return r, errors.New("days requires retain_days without a count")
		}
	case "count":
		if r.RetainCount == 0 {
			r.RetainCount = count
		}
		if r.RetainCount <= 0 || r.RetainCount > 2147483647 || (count != 0 && count != r.RetainCount) || r.RetainDays != 0 || r.ProtectLatest > r.RetainCount {
			return r, errors.New("count requires a positive count without retain_days")
		}
	default:
		return r, errors.New("unknown retention mode")
	}
	return r, nil
}

func (a *BackupArtifact) readProtectionEvidence() {
	m := a.Manifest.Metadata
	if a.Kind != BackupArtifactKindLonghornSnapshot || m == nil {
		return
	}
	if n, err := strconv.ParseInt(m["uploaded_bytes"], 10, 64); err == nil && n >= 0 {
		a.UploadedBytes = &n
	}
	if t, err := time.Parse(time.RFC3339Nano, m["recovery_point_at"]); err == nil {
		a.RecoveryPointAt = &t
	}
	if t, err := time.Parse(time.RFC3339Nano, m["remote_verified_at"]); err == nil {
		a.RemoteVerifiedAt = &t
	}
	a.Consistency = m["consistency"]
}

// AuthorizesRun is checked before the queue can replace a proposed target
// with the current policy, and again after claim. Version identifies backup
// content and is controlled by the caller. It is not a policy revision.
func (p BackupPolicy) AuthorizesRun(run BackupRun) bool {
	if p.Target.PolicyRevision == "" && run.Target.PolicyRevision == "" && p.Target.ProtectionRequirement == "" && run.Target.ProtectionRequirement == "" {
		return true
	}
	return p.Enabled && p.Status == BackupPolicyStatusActive && p.ID == run.PolicyID &&
		p.Target.PolicyRevision != "" && p.Target.PolicyRevision == run.Target.PolicyRevision &&
		p.Target.ProtectionRequirement == run.Target.ProtectionRequirement && p.Target.Type == run.Target.Type &&
		p.Target.SourceRevision == run.Target.SourceRevision && p.Target.SourceID == run.Target.SourceID &&
		p.Engine == run.Target.Engine && p.BackendID == run.BackendID && p.TenantID == run.TenantID &&
		p.ProjectID == run.ProjectID && p.AppID == run.AppID
}

type BackupRetentionReview struct {
	PolicyID        string                `json:"policy_id"`
	Retention       BackupRetentionPolicy `json:"retention"`
	NewlyExpiring   int                   `json:"newly_expiring"`
	ArtifactIDs     []string              `json:"artifact_ids"`
	RetentionDigest string                `json:"retention_digest"`
	BillingEffect   string                `json:"billing_effect"`
}
