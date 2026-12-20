// Package backuprestore defines the narrow protocol for isolated drills.
// A clone never publishes a service, changes an active binding or writes
// to a customer volume. V1 restore records are deliberately outside it.
package backuprestore

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
)

const Version = 2

func EnabledBudget() int64 {
	if os.Getenv("FUGUE_BACKUP_ISOLATED_RESTORE") != "true" {
		return 0
	}
	n, err := strconv.ParseInt(os.Getenv("FUGUE_BACKUP_DRILL_BUDGET_BYTES"), 10, 64)
	if err != nil || n < 1 {
		return 0
	}
	return n
}

func digest(values ...any) string {
	data, _ := json.Marshal(values)
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}

func Revision(app model.App) string {
	return digest(app.TenantID, app.ProjectID, app.ID, app.Spec.RuntimeID, app.Spec.WorkloadGeneration, app.Spec.PersistentStorage)
}

// Eligible uses the recorded evidence only. Execution verifies the remote
// configuration and manifest again, without consulting the original disk.
func Eligible(a model.BackupArtifact, app model.App) bool {
	a = model.NormalizeBackupArtifact(a)
	m := a.Manifest
	_, err := hex.DecodeString(m.Metadata["config_sha256"])
	return a.Kind == model.BackupArtifactKindLonghornSnapshot && a.Status == model.BackupArtifactStatusActive &&
		a.AppID != "" && a.AppID == app.ID && a.TenantID != "" && a.TenantID == app.TenantID &&
		a.ProjectID != "" && a.ProjectID == app.ProjectID && a.Target.AppID == a.AppID &&
		a.Target.ProjectID == a.ProjectID && a.Target.TenantID == a.TenantID &&
		a.Target.Type == model.BackupTargetPersistentStorage && a.Target.Engine == model.BackupEngineLonghornSnapshot &&
		a.Target.SourceID != "" && a.Target.SourceRevision != "" && a.LogicalBytes > 0 && a.LogicalBytes == m.LogicalBytes &&
		a.ID != "" && a.ID == m.ArtifactID && a.Kind == m.Kind && a.PolicyID == m.PolicyID &&
		a.ManifestDigest != "" && (m.Metadata["repository_verification"] == "config_verified" || m.Metadata["repository_verification"] == "referenced_objects_present") &&
		a.RunID != "" && a.RunID == m.RunID && a.Target == m.Target && a.ManifestObjectKey != "" &&
		a.ManifestObjectKey == m.ManifestObjectKey && a.RemoteVerifiedAt != nil && a.RecoveryPointAt != nil &&
		m.Metadata["source_scope"] == "service_volume" && m.Metadata["manifest_version"] == "2" &&
		err == nil && len(m.Metadata["config_sha256"]) == 64 && strings.HasPrefix(m.Metadata["longhorn_backup_url"], "s3://")
}

func PlanDigest(p model.BackupRestorePlan, a model.BackupArtifact) string {
	return digest(p.ExecutionVersion, p.ID, p.CreatedByType, p.CreatedByID, p.TenantID, p.ProjectID, p.AppID,
		p.ArtifactID, p.Mode, p.Target, p.ExpectedRevision, p.TemporaryBytes, p.ExpiresAt, p.Executable, p.Blockers,
		p.Phases, p.Warnings, a.ManifestDigest, a.Manifest.Metadata["config_sha256"], a.BackendID, a.LogicalBytes)
}

func Preview(p *model.BackupRestorePlan, a model.BackupArtifact, app model.App, budget int64, now time.Time) {
	p.ID = model.NewID("backup_restore_plan")
	p.Mode = model.NormalizeBackupRestoreMode(p.Mode)
	p.ExecutionVersion = Version
	expires := now.UTC().Add(15 * time.Minute).Truncate(time.Microsecond)
	p.ExpiresAt = &expires
	p.ExpectedRevision = Revision(app)
	p.TemporaryBytes = strconv.FormatInt(max(a.LogicalBytes, 0), 10)
	p.Warnings = []string{"Read-only service volume drill in reserved test capacity. No traffic, downtime, replacement or new customer charges. The copy is removed after verification.", "Database and file recovery points are independent."}
	p.Phases = []model.BackupRestorePhase{
		{Name: "verify_remote", Status: "planned"}, {Name: "restore_volume", Status: "planned"},
		{Name: "verify_blocks", Status: "planned"}, {Name: "cleanup", Status: "planned"},
	}
	block := func(code, message, next string) {
		p.Blockers = append(p.Blockers, model.BackupBlocker{Code: code, Message: message, NextStep: next, ObservedAt: now.UTC()})
	}
	if p.Mode != model.BackupRestoreModeClone {
		block("restore_writer_unfenced", "Only isolated clone drills are supported.", "Preview an isolated clone.")
	}
	if p.Target != a.Target || !Eligible(a, app) {
		block("backup_source_unverified", "A verified service volume recovery point is required.", "Select a verified point for this service and project.")
	}
	if budget <= 0 {
		block("restore_isolation_unavailable", "No isolated recovery environment is enabled.", "Keep the original data and request a drill environment.")
	} else if a.LogicalBytes > budget {
		block("restore_overlap_capacity_required", "The isolated budget cannot hold a second copy.", "Reserve enough isolated capacity before execution.")
	}
	ok := len(p.Blockers) == 0
	p.Executable = &ok
	*p = model.NormalizeBackupRestorePlan(*p)
	p.PlanDigest = PlanDigest(*p, a)
}
