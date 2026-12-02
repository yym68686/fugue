package productioncontrol

import (
	"errors"
	"time"
)

// backupMaintenanceShadow is a comparison of the old read-only handoff
// check and the native queue projection from one primary snapshot. It is not
// a credential revocation, a drainage receipt, or proof of source identity.
type backupMaintenanceShadow struct {
	Schema          string    `json:"schema"`
	Primary         bool      `json:"primary"`
	DatabaseSystem  string    `json:"databaseSystem"`
	Database        string    `json:"database"`
	ObservedAt      time.Time `json:"observedAt"`
	FreezeInstalled *bool     `json:"freezeInstalled"`
	Equal           bool      `json:"equal"`
	Legacy          struct {
		Owner          string    `json:"owner"`
		OwnerAt        time.Time `json:"owner_at"`
		ExecutionOwner string    `json:"execution_owner"`
		BoundPreview   bool      `json:"bound_preview"`
		Status         string    `json:"status"`
		Preview        bool      `json:"preview"`
		Attempts       int64     `json:"attempts"`
		JobUpdatedAt   time.Time `json:"job_updated_at"`
	} `json:"legacy"`
	Native struct {
		Owner              string                                 `json:"owner"`
		OwnerAt            time.Time                              `json:"owner_at"`
		ExecutionOwner     string                                 `json:"execution_owner"`
		ObservedAt         time.Time                              `json:"observed_at"`
		Queued             *int64                                 `json:"queued"`
		Running            *int64                                 `json:"running"`
		Retrying           *int64                                 `json:"retrying"`
		WorkerQueueCapable bool                                   `json:"worker_queue_capable"`
		Handoff            *BackupMaintenanceHandoffObservation   `json:"handoff"`
		LastRetention      *BackupMaintenanceRetentionObservation `json:"last_retention"`
	} `json:"native"`
}

func verifyBackupMaintenanceShadow(live BackupMaintenanceObservation, raw []byte) error {
	var s backupMaintenanceShadow
	invalid := errors.New("backup maintenance shadow does not match the live primary and verified Worker epoch")
	if len(raw) > MaxPayloadBytes || decodeControlJSON(raw, &s) != nil ||
		s.Schema != "fugue.backup-maintenance-shadow/v1" || !s.Equal || !s.Primary ||
		s.FreezeInstalled == nil || *s.FreezeInstalled ||
		live.Resource != BackupMaintenanceQueueResource || live.OwnerAt == nil ||
		s.DatabaseSystem != live.Provider.SystemID || s.Database != live.Provider.Database ||
		!s.ObservedAt.Equal(s.Native.ObservedAt) || s.ObservedAt.After(live.ObservedAt) ||
		!s.Native.OwnerAt.Equal(*live.OwnerAt) || !s.Legacy.OwnerAt.Equal(s.Native.OwnerAt) ||
		live.RequireRetentionAfter(*live.OwnerAt, *live.OwnerAt) != nil ||
		s.Native.Queued == nil || s.Native.Running == nil || s.Native.Retrying == nil {
		return invalid
	}
	native := BackupMaintenanceObservation{
		Owner: s.Native.Owner, OwnerAt: &s.Native.OwnerAt, ExecutionOwner: s.Native.ExecutionOwner,
		ObservedAt: s.Native.ObservedAt, Queued: *s.Native.Queued, Running: *s.Native.Running, Retrying: *s.Native.Retrying,
		WorkerQueueCapable: s.Native.WorkerQueueCapable, Handoff: s.Native.Handoff, LastRetention: s.Native.LastRetention,
	}
	if native.RequireRetentionAfter(s.Native.OwnerAt, s.Native.OwnerAt) != nil ||
		!s.Legacy.BoundPreview || s.Legacy.Owner != native.Owner || s.Legacy.ExecutionOwner != native.ExecutionOwner ||
		s.Legacy.Status != native.Handoff.Status || s.Legacy.Preview != native.Handoff.Preview ||
		s.Legacy.Attempts != native.Handoff.Attempts || !s.Legacy.JobUpdatedAt.Equal(*native.Handoff.UpdatedAt) ||
		native.Handoff.Attempts != live.Handoff.Attempts || !native.Handoff.UpdatedAt.Equal(*live.Handoff.UpdatedAt) ||
		live.LastRetention.CreatedAt.Before(native.LastRetention.CreatedAt) ||
		live.LastRetention.FinishedAt.Before(native.LastRetention.FinishedAt) {
		return invalid
	}
	return nil
}
