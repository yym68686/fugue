package backupworker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"strings"
	"time"

	"fugue/internal/model"
)

type ArtifactRecorder interface {
	CreateBackupArtifactForRun(model.BackupArtifact, string) (model.BackupArtifact, error)
}

type PostgresDump struct {
	SourceURL string
	Label     string
	Backend   model.BackupBackend
	Manifest  model.BackupManifest
	Describe  func(*model.BackupManifest)
}

// Run streams and verifies the dump before writing its manifest. The artifact
// commit uses the run's lease, including when the engine runs outside the API.
func (p PostgresDump) Run(ctx context.Context, run model.BackupRun, upload *Upload, recorder ArtifactRecorder) (artifacts []model.BackupArtifact, retErr error) {
	defer upload.CleanupOnError(ctx, &retErr)
	executable := strings.TrimSpace(os.Getenv("FUGUE_PG_DUMP_BIN"))
	if executable == "" {
		executable = "pg_dump"
	}
	version := strings.TrimSpace(run.Version)
	if version == "" {
		version = "v" + time.Now().UTC().Format("20060102-150405")
	}
	dumpKey, manifestKey := p.Manifest.ObjectKey, p.Manifest.ManifestObjectKey
	size, digest, err := upload.StreamPGDump(ctx, executable, p.SourceURL, dumpKey)
	if err != nil {
		return nil, fmt.Errorf("upload %s dump: %w", p.Label, err)
	}
	if err := upload.backend.VerifySHA256(ctx, dumpKey, size, digest); err != nil {
		return nil, fmt.Errorf("verify %s dump: %w", p.Label, err)
	}
	manifest := p.Manifest
	if p.Describe != nil {
		p.Describe(&manifest)
	}
	if manifest.Metadata == nil {
		manifest.Metadata = map[string]string{}
	} else {
		manifest.Metadata = maps.Clone(manifest.Metadata)
	}
	manifest.Metadata["pg_dump"] = executable
	manifest.RunID = run.ID
	manifest.PolicyID = run.PolicyID
	manifest.Target = run.Target
	manifest.Version = version
	manifest.Format = "pg_dump-custom"
	manifest.SizeBytes = size
	manifest.LogicalBytes = size
	manifest.SHA256 = digest
	manifest.CreatedAt = time.Now().UTC()
	manifest = model.NormalizeBackupManifest(manifest)
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := upload.Put(ctx, manifestKey, bytes.NewReader(manifestBytes), int64(len(manifestBytes))); err != nil {
		return nil, fmt.Errorf("upload %s manifest: %w", p.Label, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	artifact, err := recorder.CreateBackupArtifactForRun(model.BackupArtifact{
		RunID: run.ID, PolicyID: run.PolicyID, TenantID: run.TenantID, ProjectID: run.ProjectID,
		AppID: run.AppID, Target: run.Target, BackendID: p.Backend.ID, Kind: manifest.Kind, Version: version,
		ObjectKey: dumpKey, ManifestObjectKey: manifestKey, SHA256: digest, SizeBytes: size, LogicalBytes: size,
		Status: model.BackupArtifactStatusActive, Billable: p.Backend.Billable,
		BillingClass: BillingClass(p.Backend), Manifest: manifest,
	}, run.LeaseOwner)
	if err != nil {
		return nil, err
	}
	upload.Commit()
	return []model.BackupArtifact{artifact}, nil
}

func BillingClass(backend model.BackupBackend) string {
	if backend.Billable && model.NormalizeDataBackendProvider(backend.Provider) == model.DataBackendProviderCloudflareR2 {
		return "cloudflare-r2-standard-storage-plus-5pct"
	}
	return ""
}
