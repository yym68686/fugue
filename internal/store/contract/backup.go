package contract

import "time"

const (
	BackupArtifactGCLock        = "fugue-backup-artifact-physical-gc-v1"
	BackupFailedRunObjectGCLock = "fugue-backup-failed-run-object-gc-v1"
	BackupLonghornErrorGCLock   = "fugue-backup-longhorn-error-gc-v1"
	BackupOrphanManifestGCLock  = "fugue-backup-orphan-manifest-cleanup-v1"
)

// BackupArtifactCleanupFilter selects artifacts that are no longer restorable
// and whose physical objects may be collected.
type BackupArtifactCleanupFilter struct {
	Before time.Time
	Limit  int
	Kind   string
}

// BackupRunObjectCleanupFilter selects terminal runs whose upload objects may
// be orphaned because no artifact was committed.
type BackupRunObjectCleanupFilter struct {
	Before time.Time
	Limit  int
}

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
