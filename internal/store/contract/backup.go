package contract

import "time"

// BackupPolicyFilter selects policies within the caller's scope.
type BackupPolicyFilter struct {
	TenantID        string
	ProjectID       string
	AppID           string
	TargetType      string
	IncludeDisabled bool
	PlatformAdmin   bool
	Limit           int
}

// BackupRunFinish describes the outcome written by the holder of a run lease.
type BackupRunFinish struct {
	Status        string
	BytesWritten  int64
	ArtifactCount int
	ErrorCode     string
	ErrorMessage  string
	FinishedAt    time.Time
}
