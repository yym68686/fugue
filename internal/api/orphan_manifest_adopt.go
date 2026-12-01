package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"fugue/internal/backupworker"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/store"
)

type orphanManifestAdoptRequest struct {
	RunID              string `json:"run_id"`
	ObjectKey          string `json:"object_key"`
	ExpectedETag       string `json:"expected_etag,omitempty"`
	ExpectedConfigETag string `json:"expected_config_etag,omitempty"`
	Execute            bool   `json:"execute,omitempty"`
}

type orphanManifestAdoptResult struct {
	RunID               string   `json:"run_id"`
	ObjectKey           string   `json:"object_key"`
	RunStatus           string   `json:"run_status"`
	ETag                string   `json:"etag,omitempty"`
	ConfigETag          string   `json:"config_etag,omitempty"`
	RemoteState         string   `json:"remote_state,omitempty"`
	CanAdopt            bool     `json:"can_adopt"`
	Executed            bool     `json:"executed"`
	ArtifactID          string   `json:"artifact_id,omitempty"`
	Protected           bool     `json:"protected"`
	RestoreVerification string   `json:"restore_verification"`
	BlockMappingCount   int      `json:"block_mapping_count,omitempty"`
	Blockers            []string `json:"blockers"`
	Message             string   `json:"message,omitempty"`
	run                 model.BackupRun
	artifact            model.BackupArtifact
	configKey           string
}

func (s *Server) handleAdoptOrphanManifest(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() {
		httpx.WriteError(w, http.StatusForbidden, "platform administrator required")
		return
	}
	var req orphanManifestAdoptRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.RunID) == "" || strings.TrimSpace(req.ObjectKey) == "" || (req.Execute && (req.ExpectedETag == "" || req.ExpectedConfigETag == "")) {
		httpx.WriteError(w, http.StatusBadRequest, "run_id and object_key are required; execution also requires both preview ETags")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 45*time.Second)
	defer cancel()
	var result orphanManifestAdoptResult
	inspect := func() error {
		var err error
		result, err = s.inspectOrphanManifestAdoption(ctx, req)
		if err != nil || !result.CanAdopt || !req.Execute {
			return err
		}
		// Recheck both source versions immediately before the atomic DB write.
		backend, err := s.store.GetBackupBackendForUse(result.run.BackendID, "", true)
		if err != nil {
			return err
		}
		objects, err := newDataObjectBackend(model.BackupBackendAsDataBackend(backend))
		if err != nil {
			return err
		}
		for key, etag := range map[string]string{result.artifact.ManifestObjectKey: result.ETag, result.configKey: result.ConfigETag} {
			info, exists, err := objects.HeadObjectInfo(ctx, key)
			if err != nil || !exists || info.ETag != etag {
				return errors.New("remote source changed before registration; preview again")
			}
		}
		artifact, err := s.store.AdoptBackupArtifact(result.artifact, result.run)
		if err != nil {
			return fmt.Errorf("register protected artifact: %w", err)
		}
		result.ArtifactID, result.Executed = artifact.ID, true
		result.Message = "protected artifact registered; original run failure preserved; restore verification not performed"
		return nil
	}
	var err error
	if req.Execute {
		// Serialize against exact-manifest deletion and failed-run object GC.
		acquired, lockErr := s.store.WithAdvisoryLock(ctx, orphanManifestCleanupLock, func() error {
			gcAcquired, gcErr := s.store.WithAdvisoryLock(ctx, store.BackupFailedRunObjectGCLock, inspect)
			if gcErr != nil {
				return gcErr
			}
			if !gcAcquired {
				return errors.New("failed-run cleanup is in progress; retry reconciliation")
			}
			return nil
		})
		err = lockErr
		if err == nil && !acquired {
			err = errors.New("another manifest reconciliation is in progress")
		}
	} else {
		err = inspect()
	}
	if err != nil {
		httpx.WriteError(w, http.StatusConflict, err.Error())
		return
	}
	s.appendAudit(principal, "backup.orphan_manifest.adopt", "backup_run", result.RunID, "", map[string]string{
		"object_key": result.ObjectKey, "artifact_id": result.ArtifactID, "executed": fmt.Sprint(result.Executed),
		"restore_verification": result.RestoreVerification, "blockers": strings.Join(result.Blockers, "; "),
	})
	code := http.StatusOK
	if req.Execute && !result.CanAdopt {
		code = http.StatusConflict
	}
	httpx.WriteJSON(w, code, map[string]any{"adoption": result})
}

func (s *Server) inspectOrphanManifestAdoption(ctx context.Context, req orphanManifestAdoptRequest) (orphanManifestAdoptResult, error) {
	base, err := s.inspectUnregisteredManifest(ctx, orphanManifestCleanupRequest{
		RunID: req.RunID, ObjectKey: req.ObjectKey, Execute: req.Execute, ExpectedETag: req.ExpectedETag,
	}, true)
	result := orphanManifestAdoptResult{RunID: base.RunID, ObjectKey: base.ObjectKey, RunStatus: base.RunStatus, ETag: base.ETag, Protected: true, RestoreVerification: "not_run", Blockers: base.Blockers, run: base.run}
	if err != nil {
		return result, err
	}
	m, run := base.manifest, base.run
	if run.Target.Type != model.BackupTargetControlPlaneDatabase || run.Target.Engine != model.BackupEngineLonghornSnapshot || m.Kind != model.BackupArtifactKindLonghornSnapshot || m.Format != "longhorn-remote-backup" || (m.PolicyID != "" && m.PolicyID != run.PolicyID) || m.ObjectKey != "" || len(m.Files) != 0 || m.LogicalBytes <= 0 || m.SizeBytes <= 0 || m.CreatedAt.IsZero() {
		result.Blockers = append(result.Blockers, "only completed unregistered control-plane Longhorn manifests are eligible")
	}
	if len(result.Blockers) != 0 {
		return result, nil
	}
	if err := s.verifyAdoptionLonghornRemote(ctx, run.ID, m); err != nil {
		result.Blockers = append(result.Blockers, err.Error())
		return result, nil
	}
	result.RemoteState = "Completed"
	backend, err := s.store.GetBackupBackendForUse(run.BackendID, "", true)
	if err != nil {
		return result, err
	}
	objects, err := newDataObjectBackend(model.BackupBackendAsDataBackend(backend))
	if err != nil {
		return result, err
	}
	configKey, err := adoptionLonghornConfigKey(objects, m)
	if err != nil {
		result.Blockers = append(result.Blockers, err.Error())
		return result, nil
	}
	result.configKey = configKey
	info, exists, err := objects.HeadObjectInfo(ctx, configKey)
	if err != nil || !exists || info.ETag == "" || info.Size <= 0 || info.Size > 16*1024*1024 {
		result.Blockers = append(result.Blockers, "Longhorn repository config is absent or cannot be verified")
		return result, nil
	}
	result.ConfigETag = info.ETag
	if req.Execute && req.ExpectedConfigETag != info.ETag {
		result.Blockers = append(result.Blockers, "repository config ETag changed since preview")
		return result, nil
	}
	body, err := objects.ReadPhysicalObjectVersion(ctx, objects.ObjectKey(configKey), `"`+info.ETag+`"`)
	if err != nil {
		return result, fmt.Errorf("read Longhorn repository config: %w", err)
	}
	data, readErr := io.ReadAll(io.LimitReader(body, 16*1024*1024+1))
	closeErr := body.Close()
	if readErr != nil || closeErr != nil || len(data) > 16*1024*1024 {
		return result, errors.New("cannot read bounded Longhorn repository config")
	}
	count, err := validateAdoptionLonghornConfig(data, m)
	if err != nil {
		result.Blockers = append(result.Blockers, err.Error())
		return result, nil
	}
	result.BlockMappingCount = count
	referenced, err := s.store.BackupArtifactExistsForLonghornURL(m.Metadata["longhorn_backup_url"])
	if err != nil {
		return result, err
	}
	if referenced {
		result.Blockers = append(result.Blockers, "Longhorn remote backup already has an artifact record")
		return result, nil
	}
	if m.Metadata == nil {
		m.Metadata = map[string]string{}
	}
	// Historical manifests omitted policy and namespace. Ownership comes from
	// the terminal run and its exact labeled remote snapshot, never user input.
	m.Metadata["longhorn_namespace"] = adoptionLonghornNamespace(m)
	sum := sha256.Sum256(data)
	m.Metadata["reconciliation_source"] = "completed-longhorn-orphan-manifest"
	m.Metadata["reconciled_at"] = time.Now().UTC().Format(time.RFC3339Nano)
	m.Metadata["source_manifest_etag"] = result.ETag
	m.Metadata["source_config_etag"] = result.ConfigETag
	m.Metadata["source_config_sha256"] = hex.EncodeToString(sum[:])
	m.Metadata["restore_verification"] = "not_run"
	m.Metadata["repository_verification"] = "config_identity_only"
	// Platform resources have no tenant application FK, including manifests
	// produced by the historical synthetic-app implementation.
	target := model.NormalizeBackupTarget(run.Target)
	target.TenantID, target.ProjectID, target.AppID = "", "", ""
	result.artifact = model.BackupArtifact{
		RunID: run.ID, PolicyID: run.PolicyID, BackendID: run.BackendID, Target: target, Kind: m.Kind,
		Version: m.Version, ManifestObjectKey: base.logicalKey, SizeBytes: m.SizeBytes, LogicalBytes: m.LogicalBytes,
		Status: model.BackupArtifactStatusActive, Protected: true, Billable: backend.Billable, BillingClass: backupBillingClass(backend),
		Manifest: m, CreatedAt: m.CreatedAt,
	}
	result.CanAdopt = true
	result.Message = "repository identity verified; can register protected artifact; block contents and database restore are not certified"
	return result, nil
}

func (s *Server) verifyAdoptionLonghornRemote(ctx context.Context, runID string, m model.BackupManifest) error {
	return backupworker.VerifyLonghornRemote(ctx, s.openBackupLonghornRecoveryClient, adoptionLonghornNamespace(m), runID, m)
}

func (s *Server) openBackupLonghornRecoveryClient() (backupworker.LonghornClient, error) {
	client, err := s.newBackupLonghornClient("")
	if err != nil {
		return nil, err
	}
	return backupLonghornClient{client}, nil
}

func adoptionLonghornNamespace(m model.BackupManifest) string {
	return firstNonEmptyString(m.Metadata["longhorn_namespace"], getenv(longhornBackupNamespaceEnv), "longhorn-system")
}

func adoptionLonghornConfigKey(objects *dataObjectBackend, m model.BackupManifest) (string, error) {
	return backupworker.LonghornConfigKey(objects, m)
}

func validateAdoptionLonghornConfig(data []byte, m model.BackupManifest) (int, error) {
	return backupworker.ValidateLonghornConfig(data, m)
}
