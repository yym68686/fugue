package backuppg

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

// PrepareArtifact binds the stored manifest to the artifact written in the same operation.
func PrepareArtifact(artifact model.BackupArtifact, now time.Time) model.BackupArtifact {
	if artifact.ID == "" {
		artifact.ID = model.NewID("backup_artifact")
	}
	if artifact.CreatedAt.IsZero() {
		artifact.CreatedAt = now
	}
	artifact.Manifest.ArtifactID = artifact.ID
	artifact.Manifest.RunID = artifact.RunID
	artifact.Manifest.PolicyID = artifact.PolicyID
	artifact.Manifest.Target = artifact.Target
	artifact.Manifest.Kind = artifact.Kind
	artifact.Manifest.Version = artifact.Version
	artifact.Manifest.ObjectKey = artifact.ObjectKey
	artifact.Manifest.ManifestObjectKey = artifact.ManifestObjectKey
	artifact.Manifest.SizeBytes = artifact.SizeBytes
	artifact.Manifest.LogicalBytes = artifact.LogicalBytes
	artifact.Manifest.SHA256 = artifact.SHA256
	if artifact.Manifest.CreatedAt.IsZero() {
		artifact.Manifest.CreatedAt = artifact.CreatedAt
	}
	artifact.Manifest = model.NormalizeBackupManifest(artifact.Manifest)
	artifact.ManifestDigest = manifestDigest(artifact.Manifest)
	return artifact
}

func manifestDigest(manifest model.BackupManifest) string {
	manifest = model.NormalizeBackupManifest(manifest)
	raw, _ := json.Marshal(manifest)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func ValidateRecoveredArtifact(a model.BackupArtifact, run model.BackupRun) error {
	if a.RunID != run.ID || a.BackendID != run.BackendID || a.PolicyID != run.PolicyID || a.Kind != model.BackupArtifactKindLonghornSnapshot || a.Status != model.BackupArtifactStatusActive || a.Manifest.Metadata["repository_verification"] != "referenced_objects_present" {
		return contract.ErrInvalidInput
	}
	if a.Target.Type != run.Target.Type || (a.Target.Type != model.BackupTargetControlPlaneDatabase && a.Target.Type != model.BackupTargetAppDatabase) {
		return contract.ErrInvalidInput
	}
	if a.Target.Type == model.BackupTargetAppDatabase && (a.AppID != run.AppID || a.TenantID != run.TenantID || a.ProjectID != run.ProjectID) {
		return contract.ErrInvalidInput
	}
	if a.Target.Type == model.BackupTargetControlPlaneDatabase && (a.AppID != "" || a.TenantID != "" || a.ProjectID != "") {
		return contract.ErrInvalidInput
	}
	return nil
}
