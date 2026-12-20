package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"fugue/internal/backuprestore"
	"fugue/internal/backupschedule"
	"fugue/internal/backupusage"
	"fugue/internal/backupworker"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/store"
)

const (
	backupRunTimeout             = 30 * time.Minute
	backupRunLeaseTTL            = backupworker.LeaseTTL
	backupBackendProbeTTL        = 30 * time.Second
	backupArtifactGCGrace        = time.Hour
	backupArtifactGCLimit        = 20
	backupArtifactGCTimeout      = 45 * time.Second
	backupFailedRunGCGrace       = backupworker.FailedRunCleanupGrace
	backupLonghornErrorGCGrace   = 24 * time.Hour
	backupLonghornErrorGCLimit   = 50
	backupLonghornErrorGCTimeout = 45 * time.Second
)

type backupBackendRequest struct {
	TenantID     string                       `json:"tenant_id,omitempty"`
	Name         string                       `json:"name"`
	Provider     string                       `json:"provider"`
	Bucket       string                       `json:"bucket,omitempty"`
	Region       string                       `json:"region,omitempty"`
	Endpoint     string                       `json:"endpoint,omitempty"`
	BaseURL      string                       `json:"base_url,omitempty"`
	Prefix       string                       `json:"prefix,omitempty"`
	Credentials  model.DataBackendCredentials `json:"credentials,omitempty"`
	FugueManaged bool                         `json:"fugue_managed,omitempty"`
	Billable     *bool                        `json:"billable,omitempty"`
	RotateOnly   bool                         `json:"rotate_only,omitempty"`
}

type backupPolicyRequest struct {
	RetentionDigest        string                      `json:"retention_digest,omitempty"`
	ProtectionRequirement  string                      `json:"protection_requirement,omitempty"`
	ID                     string                      `json:"id,omitempty"`
	TenantID               string                      `json:"tenant_id,omitempty"`
	ProjectID              string                      `json:"project_id,omitempty"`
	AppID                  string                      `json:"app_id,omitempty"`
	Name                   string                      `json:"name,omitempty"`
	Target                 model.BackupTarget          `json:"target"`
	BackendID              string                      `json:"backend_id,omitempty"`
	Engine                 string                      `json:"engine,omitempty"`
	RemoteSnapshotRequired bool                        `json:"remote_snapshot_required,omitempty"`
	Enabled                *bool                       `json:"enabled,omitempty"`
	Schedule               string                      `json:"schedule,omitempty"`
	RetainCount            int                         `json:"retain_count,omitempty"`
	Retention              model.BackupRetentionPolicy `json:"retention,omitempty"`
	Version                string                      `json:"version,omitempty"`
}

type backupRunRequest struct {
	PolicyID  string             `json:"policy_id,omitempty"`
	Target    model.BackupTarget `json:"target,omitempty"`
	BackendID string             `json:"backend_id,omitempty"`
	Trigger   string             `json:"trigger,omitempty"`
	Version   string             `json:"version,omitempty"`
	Wait      bool               `json:"wait,omitempty"`
}

type backupRestorePlanRequest struct {
	AppID            string             `json:"app_id,omitempty"`
	ExecutionVersion int                `json:"execution_version,omitempty"`
	ArtifactID       string             `json:"artifact_id"`
	Target           model.BackupTarget `json:"target,omitempty"`
	Mode             string             `json:"mode,omitempty"`
}

type backupRestoreRunRequest struct {
	AppID            string `json:"app_id,omitempty"`
	ExecutionVersion int    `json:"execution_version,omitempty"`
	PlanDigest       string `json:"plan_digest,omitempty"`
	ConfirmReplace   bool   `json:"confirm_replace,omitempty"`
	PlanID           string `json:"plan_id"`
	Mode             string `json:"mode,omitempty"`
}

func (s *Server) sweepDeletedBackupArtifacts(parent context.Context) {
	if s == nil || s.store == nil {
		return
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, backupArtifactGCTimeout)
	defer cancel()
	_, err := s.store.WithAPIBackupCleanup(ctx, store.BackupArtifactGCLock, func() error {
		artifacts, err := s.store.ListBackupArtifactCleanupCandidates(store.BackupArtifactCleanupFilter{
			Before: time.Now().UTC().Add(-backupArtifactGCGrace),
			Limit:  backupArtifactGCLimit,
		})
		if err != nil {
			return err
		}
		deletedCount := 0
		var deletedBytes int64
		for _, artifact := range artifacts {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := s.deleteBackupArtifactObjects(ctx, artifact); err != nil {
				if s.log != nil {
					s.log.Printf("backup artifact physical cleanup failed artifact=%s backend=%s: %v", artifact.ID, artifact.BackendID, err)
				}
				if recordErr := s.store.RecordBackupArtifactPhysicalCleanupFailure(artifact.ID, time.Now().UTC(), err.Error()); recordErr != nil && s.log != nil {
					s.log.Printf("backup artifact physical cleanup failure marker failed artifact=%s: %v", artifact.ID, recordErr)
				}
				continue
			}
			if err := s.store.MarkBackupArtifactPhysicalDeleted(artifact.ID, time.Now().UTC()); err != nil {
				if s.log != nil {
					s.log.Printf("backup artifact physical cleanup marker failed artifact=%s: %v", artifact.ID, err)
				}
				continue
			}
			deletedCount++
			deletedBytes += artifact.SizeBytes
		}
		if deletedCount > 0 && s.log != nil {
			s.log.Printf("backup artifact physical cleanup completed artifacts=%d recorded_bytes=%d", deletedCount, deletedBytes)
		}
		return nil
	})
	if err != nil && s.log != nil && !errors.Is(err, context.Canceled) {
		s.log.Printf("backup artifact physical cleanup sweep failed: %v", err)
	}
}

// The embedded executor uses the same bounded sweep and object ownership
// checks as the worker. The store still fences it by the active API owner.
type embeddedBackupCleanup struct{ *store.Store }

func (db embeddedBackupCleanup) BackendForRunCleanup(_ context.Context, run model.BackupRun) (model.BackupBackend, error) {
	return db.GetBackupBackendForUse(run.BackendID, "", true)
}

func (db embeddedBackupCleanup) BackendForArtifactCleanup(_ context.Context, a model.BackupArtifact) (model.BackupBackend, error) {
	return db.GetBackupBackendForUse(a.BackendID, a.TenantID, a.TenantID == "")
}

func (s *Server) sweepFailedBackupRunObjects(parent context.Context) {
	if s == nil || s.store == nil {
		return
	}
	cleanup := backupworker.Cleanup{
		Store: embeddedBackupCleanup{s.store}, Log: s.log,
		WithLock: func(ctx context.Context, lock string, fn func(context.Context) error) (bool, error) {
			return s.store.WithAPIBackupCleanup(ctx, lock, func() error { return fn(ctx) })
		},
	}
	cleanup.SweepFailedRunObjects(parent)
}

func newBackupObjectUploadTransaction(server *Server, run model.BackupRun, backend *dataObjectBackend) *backupworker.Upload {
	var uploadBackend backupworker.UploadBackend
	if backend != nil {
		uploadBackend = backend
	}
	if server == nil || server.store == nil {
		return backupworker.NewUpload(run, uploadBackend, nil, nil)
	}
	return backupworker.NewUpload(run, uploadBackend, server.store, server.log)
}

func (s *Server) deleteBackupArtifactObjects(ctx context.Context, artifact model.BackupArtifact) error {
	artifact = model.NormalizeBackupArtifact(artifact)
	if artifact.Status != model.BackupArtifactStatusDeleted && artifact.Status != model.BackupArtifactStatusExpired {
		return fmt.Errorf("artifact is not terminal")
	}
	if artifact.Protected {
		return fmt.Errorf("artifact is protected")
	}
	if artifact.Kind == model.BackupArtifactKindLonghornSnapshot {
		referenced, err := s.store.LonghornBackupHasOtherReferences(artifact)
		if err != nil {
			return fmt.Errorf("verify Longhorn backup references: %w", err)
		}
		if referenced {
			return fmt.Errorf("Longhorn backup still referenced by a live artifact or restore")
		}
		backend, err := s.store.GetBackupBackendForUse(artifact.BackendID, artifact.TenantID, artifact.TenantID == "")
		if err != nil {
			return fmt.Errorf("resolve Longhorn backend: %w", err)
		}
		client, err := newKubeLogsClient("")
		if err != nil {
			return err
		}
		defer client.closeIdleConnections()
		if err := cleanupLonghornBackup(ctx, client, artifact, model.BackupBackendAsDataBackend(backend)); err != nil {
			return err
		}
	}
	logicalKeys, err := backupusage.OwnedObjectKeys(artifact)
	if err != nil {
		return err
	}
	if len(logicalKeys) == 0 {
		return nil
	}
	platformAdmin := artifact.TenantID == ""
	backend, err := s.store.GetBackupBackendForUse(artifact.BackendID, artifact.TenantID, platformAdmin)
	if err != nil {
		return fmt.Errorf("resolve backup backend: %w", err)
	}
	dataBackend := model.BackupBackendAsDataBackend(backend)
	if !dataBackendSupportsDirectObjectStorage(dataBackend) {
		return fmt.Errorf("backup backend does not support direct object deletion")
	}
	objectBackend, err := newDataObjectBackend(dataBackend)
	if err != nil {
		return fmt.Errorf("open backup backend: %w", err)
	}
	if err := objectBackend.DeleteLogicalObjects(ctx, logicalKeys); err != nil {
		return fmt.Errorf("delete backup objects: %w", err)
	}
	return nil
}

func backupRunIsStale(run model.BackupRun, now time.Time) bool {
	return store.BackupRunIsStale(run, now, backupRunLeaseTTL)
}

func (s *Server) handleListBackupBackends(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !authorizeBackupWorkspace(w, principal) {
		return
	}
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.read") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.read scope")
		return
	}
	backends, err := s.store.ListBackupBackends(principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"backends": backends})
}

func (s *Server) handleCreateBackupBackend(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !authorizeBackupWorkspace(w, principal) {
		return
	}
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.write scope")
		return
	}
	var req backupBackendRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	tenantID := req.TenantID
	if !principal.IsPlatformAdmin() {
		tenantID = principal.TenantID
	}
	billable := false
	if req.Billable != nil {
		billable = *req.Billable
	}
	if req.FugueManaged && model.NormalizeDataBackendProvider(req.Provider) == model.DataBackendProviderCloudflareR2 && req.Billable == nil {
		billable = true
	}
	if req.RotateOnly {
		if !s.authorizeBackupBackendMutation(w, principal, req.Name) {
			return
		}
		backend, err := s.store.RotateBackupBackendCredentials(req.Name, tenantID, principal.IsPlatformAdmin(), req.Credentials)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		s.appendAudit(principal, "backup.backend.rotate", "backup_backend", backend.ID, backend.TenantID, map[string]string{"name": backend.Name})
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"backend": backend})
		return
	}
	backend, err := s.store.CreateBackupBackend(model.BackupBackend{
		TenantID:     tenantID,
		Name:         req.Name,
		Provider:     req.Provider,
		Bucket:       req.Bucket,
		Region:       req.Region,
		Endpoint:     req.Endpoint,
		BaseURL:      req.BaseURL,
		Prefix:       req.Prefix,
		Credentials:  req.Credentials,
		FugueManaged: req.FugueManaged,
		Billable:     billable,
	})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(principal, "backup.backend.create", "backup_backend", backend.ID, backend.TenantID, map[string]string{
		"name":     backend.Name,
		"provider": backend.Provider,
	})
	httpx.WriteJSON(w, http.StatusCreated, map[string]any{"backend": backend})
}

func (s *Server) handleGetBackupBackend(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !authorizeBackupWorkspace(w, principal) {
		return
	}
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.read") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.read scope")
		return
	}
	backend, err := s.store.GetBackupBackend(r.PathValue("id"), principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"backend": backend})
}

func (s *Server) handleDeleteBackupBackend(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !authorizeBackupWorkspace(w, principal) {
		return
	}
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.write scope")
		return
	}
	backendID := r.PathValue("id")
	if !s.authorizeBackupBackendMutation(w, principal, backendID) {
		return
	}
	backend, err := s.store.DeleteBackupBackend(backendID, principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(principal, "backup.backend.delete", "backup_backend", backend.ID, backend.TenantID, map[string]string{"name": backend.Name})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"backend": backend})
}

func (s *Server) handleTestBackupBackend(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !authorizeBackupWorkspace(w, principal) {
		return
	}
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.write scope")
		return
	}
	backendID := r.PathValue("id")
	if !s.authorizeBackupBackendMutation(w, principal, backendID) {
		return
	}
	pass, message := s.testBackupBackend(r.Context(), backendID, principal)
	backend, err := s.store.RecordBackupBackendTest(backendID, principal.TenantID, principal.IsPlatformAdmin(), pass, message)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	status := "failed"
	if pass {
		status = "ok"
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"status": status, "message": message, "backend": backend})
}

func (s *Server) authorizeBackupBackendMutation(w http.ResponseWriter, principal model.Principal, idOrName string) bool {
	backend, err := s.store.GetBackupBackend(idOrName, principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return false
	}
	if !principal.IsPlatformAdmin() && (principal.TenantID == "" || backend.TenantID != principal.TenantID) {
		httpx.WriteError(w, http.StatusForbidden, "platform backup backends require platform administrator access for mutation")
		return false
	}
	return true
}

func (s *Server) handleListBackupPolicies(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.read") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.read scope")
		return
	}
	policies, err := s.store.ListBackupPolicies(store.BackupPolicyFilter{
		TenantID:        principal.TenantID,
		ProjectID:       backupProjectFilter(principal, r.URL.Query().Get("project_id")),
		AppID:           strings.TrimSpace(r.URL.Query().Get("app_id")),
		TargetType:      strings.TrimSpace(r.URL.Query().Get("target_type")),
		IncludeDisabled: parseBackupBoolQuery(r, "include_disabled"),
		PlatformAdmin:   principal.IsPlatformAdmin(),
		Limit:           parseLimitQuery(r, 100),
	})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"policies": policies})
}

func (s *Server) handleUpsertBackupPolicy(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.write scope")
		return
	}
	var req backupPolicyRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	policy, ok := s.backupPolicyUpsertFromRequest(w, principal, req)
	if !ok {
		return
	}
	saved, err := s.store.UpsertBackupPolicy(policy)
	if err != nil {
		s.writeBackupError(w, err)
		return
	}
	s.appendAudit(principal, "backup.policy.upsert", "backup_policy", saved.ID, saved.TenantID, map[string]string{
		"name":        saved.Name,
		"target_type": saved.Target.Type,
	})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"policy": saved})
}

func (s *Server) handleGetBackupPolicy(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.read") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.read scope")
		return
	}
	policy, err := s.store.GetBackupPolicy(r.PathValue("id"), principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if !backupProjectVisible(principal, policy.ProjectID) {
		s.writeStoreError(w, store.ErrNotFound)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"policy": policy})
}

func (s *Server) handlePatchBackupPolicy(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.write scope")
		return
	}
	current, err := s.store.GetBackupPolicy(r.PathValue("id"), principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	storedTarget := model.NormalizeBackupTarget(current.Target)
	current, err = s.rebindAppDatabaseBackupPolicyTarget(current)
	if err != nil {
		s.writeBackupTargetAuthorizationError(w, err, "backup policy is not available to this tenant")
		return
	}
	if err := s.authorizeTenantBackupPolicy(principal, current); err != nil {
		s.writeBackupTargetAuthorizationError(w, err, "backup policy is not available to this tenant")
		return
	}
	var req backupPolicyRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.ID) != "" {
		httpx.WriteError(w, http.StatusBadRequest, "id is read-only; use the policy PATCH endpoint to update an existing policy")
		return
	}
	// Enabling a protected volume and recording the verified source are a single write.
	if backupPolicyRequestOnlyEnabled(req) && !(*req.Enabled && current.Target.Type == model.BackupTargetPersistentStorage && current.Target.ProtectionRequirement != "") {
		if storedTarget != current.Target {
			current, err = s.store.UpsertBackupPolicy(current)
			if err != nil {
				s.writeStoreError(w, err)
				return
			}
		}
		if *req.Enabled && strings.TrimSpace(current.BackendID) != "" {
			if _, ok := s.backupBackendIDForScope(w, principal, current.TenantID, current.BackendID); !ok {
				return
			}
		}
		policy, err := s.store.SetBackupPolicyEnabled(current.ID, principal.TenantID, principal.IsPlatformAdmin(), *req.Enabled, "disabled by user")
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"policy": policy})
		return
	}
	policy, ok := s.backupPolicyFromRequest(w, principal, req, &current)
	if !ok {
		return
	}
	policy.ID = current.ID
	policy.CreatedAt = current.CreatedAt
	saved, err := s.store.UpsertBackupPolicy(policy)
	if err != nil {
		s.writeBackupError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"policy": saved})
}

func backupPolicyRequestOnlyEnabled(req backupPolicyRequest) bool {
	return req.Enabled != nil && req.RetentionDigest == "" && req.Retention.Mode == "" && req.ProtectionRequirement == "" && req.Engine == "" && !req.RemoteSnapshotRequired &&
		strings.TrimSpace(req.ID) == "" &&
		strings.TrimSpace(req.TenantID) == "" &&
		strings.TrimSpace(req.ProjectID) == "" &&
		strings.TrimSpace(req.AppID) == "" &&
		strings.TrimSpace(req.Name) == "" &&
		backupTargetRequestIsEmpty(req.Target) &&
		strings.TrimSpace(req.BackendID) == "" &&
		strings.TrimSpace(req.Schedule) == "" &&
		req.RetainCount == 0 &&
		req.Retention.RetainCount == 0 &&
		req.Retention.RetainDays == 0 &&
		req.Retention.ProtectLatest == 0 &&
		strings.TrimSpace(req.Version) == ""
}

func (s *Server) handleListBackupRuns(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.read") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.read scope")
		return
	}
	filter := store.BackupRunFilter{
		TenantID:      principal.TenantID,
		ProjectID:     backupProjectFilter(principal, r.URL.Query().Get("project_id")),
		AppID:         strings.TrimSpace(r.URL.Query().Get("app_id")),
		PolicyID:      strings.TrimSpace(r.URL.Query().Get("policy_id")),
		TargetType:    strings.TrimSpace(r.URL.Query().Get("target_type")),
		Status:        strings.TrimSpace(r.URL.Query().Get("status")),
		PlatformAdmin: principal.IsPlatformAdmin(),
	}
	pagination, err := readBackupListPagination(r, principal, "backup-runs", map[string]string{
		"app_id":      filter.AppID,
		"policy_id":   filter.PolicyID,
		"project_id":  filter.ProjectID,
		"status":      filter.Status,
		"target_type": filter.TargetType,
	})
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	filter.Cursor = pagination.Cursor
	filter.Limit = pagination.Limit + 1
	runs, err := s.store.ListBackupRuns(filter)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	hasNext := len(runs) > pagination.Limit
	if hasNext {
		runs = runs[:pagination.Limit]
	}
	pageInfo := buildBackupListPageInfo(pagination, hasNext, time.Time{}, "")
	if hasNext {
		last := runs[len(runs)-1]
		pageInfo = buildBackupListPageInfo(pagination, true, last.CreatedAt, last.ID)
	}
	for i := range runs {
		runs[i] = visibleBackupRun(principal, runs[i])
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"runs": runs, "page_info": pageInfo})
}

func (s *Server) handleCreateBackupRun(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.write scope")
		return
	}
	var req backupRunRequest
	if r.Body != nil {
		if err := httpx.DecodeJSON(r, &req); err != nil && !errors.Is(err, io.EOF) {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	run := model.BackupRun{
		PolicyID:        strings.TrimSpace(req.PolicyID),
		Target:          model.NormalizeBackupTarget(req.Target),
		BackendID:       strings.TrimSpace(req.BackendID),
		Trigger:         firstNonEmptyString(req.Trigger, model.BackupRunTriggerManual),
		Version:         strings.TrimSpace(req.Version),
		Status:          model.BackupRunStatusPending,
		RequestedByType: principal.ActorType,
		RequestedByID:   principal.ActorID,
	}
	if !principal.IsPlatformAdmin() {
		run.TenantID = principal.TenantID
		run.Target.TenantID = principal.TenantID
		requestedTargetType := strings.TrimSpace(req.Target.Type)
		if run.PolicyID == "" && requestedTargetType == "" {
			httpx.WriteError(w, http.StatusBadRequest, "policy_id or target.type is required")
			return
		}
		if run.PolicyID == "" && requestedTargetType != "" && backupworker.TargetRequiresPlatformAdmin(run.Target.Type) {
			httpx.WriteError(w, http.StatusForbidden, "platform backup targets require platform administrator access")
			return
		}
		if run.PolicyID == "" && requestedTargetType != "" {
			var err error
			run, err = s.rebindAppDatabaseBackupTarget(run)
			if err != nil {
				s.writeBackupTargetAuthorizationError(w, err, "backup target is not available to this tenant")
				return
			}
			if err := s.validateTenantBackupTarget(principal.TenantID, "", "", run.Target); err != nil {
				s.writeBackupTargetAuthorizationError(w, err, "backup target is not available to this tenant")
				return
			}
		}
		if run.PolicyID != "" {
			policy, err := s.store.GetBackupPolicy(run.PolicyID, principal.TenantID, false)
			if err != nil {
				s.writeStoreError(w, err)
				return
			}
			if run.BackendID == "" && policy.BackendID != "" {
				run.BackendID = policy.BackendID
			}
			run.PolicyID = policy.ID
			run.ProjectID = policy.ProjectID
			run.AppID = policy.AppID
			run.Target = policy.Target
			run, err = s.rebindAppDatabaseBackupTarget(run)
			if err != nil {
				s.writeBackupTargetAuthorizationError(w, err, "backup policy is not available to this tenant")
				return
			}
			policy.Target = run.Target
			if err := s.authorizeTenantBackupPolicy(principal, policy); err != nil {
				s.writeBackupTargetAuthorizationError(w, err, "backup policy is not available to this tenant")
				return
			}
		}
	}
	if principal.IsPlatformAdmin() && run.PolicyID != "" {
		policy, err := s.store.GetBackupPolicy(run.PolicyID, "", true)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		if run.BackendID == "" && policy.BackendID != "" {
			run.BackendID = policy.BackendID
		}
		run.PolicyID = policy.ID
		run.TenantID = policy.TenantID
		run.ProjectID = policy.ProjectID
		run.AppID = policy.AppID
		run.Target = policy.Target
	}
	if principal.IsPlatformAdmin() {
		var err error
		run, err = s.applyDefaultControlPlaneBackupPolicy(run)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		run, err = s.rebindAppDatabaseBackupTarget(run)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
	}
	if suspended, err := s.backupClaimChecks().TargetDatabaseSuspended(run); err == nil && suspended {
		httpx.WriteError(w, http.StatusConflict, backupworker.ManagedPostgresSuspendedMessage)
		return
	}
	if run.BackendID != "" {
		backendID, ok := s.backupBackendIDForScope(w, principal, firstNonEmptyString(run.TenantID, run.Target.TenantID), run.BackendID)
		if !ok {
			return
		}
		run.BackendID = backendID
	}
	created, err := s.enqueueBackup(r, run)
	if err != nil {
		if errors.Is(err, store.ErrManagedPostgresSuspendBackupConflict) {
			httpx.WriteError(w, http.StatusConflict, store.ManagedPostgresSuspendBackupConflictMessage)
			return
		}
		s.writeBackupError(w, err)
		return
	}
	if model.BackupRunTerminalStatus(created.Status) {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"run": visibleBackupRun(principal, created)})
		return
	}
	if req.Wait {
		deadline := time.Now().Add(configuredBackupRunTimeout())
		watch, cancel := context.WithDeadline(r.Context(), deadline)
		defer cancel()
		if s.embeddedBackupExecution {
			created = s.executeAndObserveEmbeddedBackup(r.Context(), watch, principal, created)
		} else {
			created = s.waitForBackup(watch, principal, created)
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"run": visibleBackupRun(principal, created)})
		return
	}
	s.dispatchEmbeddedBackup(r.Context(), created.ID)
	httpx.WriteJSON(w, http.StatusAccepted, map[string]any{"run": visibleBackupRun(principal, created)})
}

func (s *Server) waitForBackup(ctx context.Context, principal model.Principal, run model.BackupRun) model.BackupRun {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for run.Status == model.BackupRunStatusRunning || run.Status == model.BackupRunStatusPending {
		select {
		case <-ctx.Done():
			return run
		case <-ticker.C:
		}
		current, err := s.store.GetBackupRunContext(ctx, run.ID, principal.TenantID, principal.IsPlatformAdmin())
		if err == nil {
			run = current
		} else if errors.Is(err, store.ErrNotFound) {
			return run
		}
	}
	return run
}

func (s *Server) applyDefaultControlPlaneBackupPolicy(run model.BackupRun) (model.BackupRun, error) {
	run = model.NormalizeBackupRun(run)
	if run.PolicyID != "" || run.BackendID != "" || run.Target.Type != model.BackupTargetControlPlaneDatabase {
		return run, nil
	}
	if run.Target.TenantID != "" || run.Target.ProjectID != "" || run.Target.AppID != "" {
		return run, nil
	}
	policy, err := s.store.GetBackupPolicy(s.store.DefaultControlPlaneBackupPolicyID(), "", true)
	if errors.Is(err, store.ErrNotFound) {
		return run, nil
	}
	if err != nil {
		return run, err
	}
	policy = model.NormalizeBackupPolicy(policy)
	if !policy.Enabled || policy.Status != model.BackupPolicyStatusActive || policy.BackendID == "" {
		return run, nil
	}
	run.PolicyID = policy.ID
	return run, nil
}

func (s *Server) handleGetBackupRun(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.read") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.read scope")
		return
	}
	run, err := s.store.GetBackupRun(r.PathValue("id"), principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if !backupProjectVisible(principal, run.ProjectID) {
		s.writeStoreError(w, store.ErrNotFound)
		return
	}
	artifacts, err := s.store.ListBackupArtifacts(store.BackupArtifactFilter{
		TenantID: principal.TenantID,
		RunID:    run.ID, ProjectID: backupProjectFilter(principal, run.ProjectID),
		PlatformAdmin: principal.IsPlatformAdmin(),
	})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"run": visibleBackupRun(principal, run), "artifacts": visibleArtifacts(principal, artifacts)})
}

func (s *Server) handleListBackupArtifacts(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.read") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.read scope")
		return
	}
	filter := store.BackupArtifactFilter{
		TenantID:      principal.TenantID,
		ProjectID:     backupProjectFilter(principal, r.URL.Query().Get("project_id")),
		AppID:         strings.TrimSpace(r.URL.Query().Get("app_id")),
		PolicyID:      strings.TrimSpace(r.URL.Query().Get("policy_id")),
		RunID:         strings.TrimSpace(r.URL.Query().Get("run_id")),
		TargetType:    strings.TrimSpace(r.URL.Query().Get("target_type")),
		ActiveOnly:    !parseBackupBoolQuery(r, "include_deleted"),
		PlatformAdmin: principal.IsPlatformAdmin(),
	}
	pagination, err := readBackupListPagination(r, principal, "backup-artifacts", map[string]string{
		"active_only": fmt.Sprintf("%t", filter.ActiveOnly),
		"app_id":      filter.AppID,
		"policy_id":   filter.PolicyID,
		"project_id":  filter.ProjectID,
		"run_id":      filter.RunID,
		"target_type": filter.TargetType,
	})
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	filter.Cursor = pagination.Cursor
	filter.Limit = pagination.Limit + 1
	artifacts, err := s.store.ListBackupArtifacts(filter)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	hasNext := len(artifacts) > pagination.Limit
	if hasNext {
		artifacts = artifacts[:pagination.Limit]
	}
	pageInfo := buildBackupListPageInfo(pagination, hasNext, time.Time{}, "")
	if hasNext {
		last := artifacts[len(artifacts)-1]
		pageInfo = buildBackupListPageInfo(pagination, true, last.CreatedAt, last.ID)
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"artifacts": visibleArtifacts(principal, artifacts), "page_info": pageInfo})
}

func (s *Server) handleGetBackupArtifact(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.read") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.read scope")
		return
	}
	artifact, err := s.store.GetBackupArtifact(r.PathValue("id"), principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if !backupProjectVisible(principal, artifact.ProjectID) {
		s.writeStoreError(w, store.ErrNotFound)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"artifact": visibleArtifact(principal, artifact)})
}

func (s *Server) handleDeleteBackupArtifact(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.write scope")
		return
	}
	if !principal.IsPlatformAdmin() && principal.ProjectID != "" {
		a, err := s.store.GetBackupArtifact(r.PathValue("id"), principal.TenantID, false)
		if err != nil || !backupProjectVisible(principal, a.ProjectID) {
			s.writeStoreError(w, store.ErrNotFound)
			return
		}
	}
	artifact, err := s.store.MarkBackupArtifactDeleted(r.PathValue("id"), principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(principal, "backup.artifact.delete", "backup_artifact", artifact.ID, artifact.TenantID, map[string]string{
		"target_type": artifact.Target.Type,
	})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"artifact": visibleArtifact(principal, artifact)})
}

func (s *Server) handleCreateBackupRestorePlan(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.restore") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.restore scope")
		return
	}
	var req backupRestorePlanRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	artifact, err := s.store.GetBackupArtifact(req.ArtifactID, principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if req.AppID != "" && req.AppID != artifact.AppID || !backupProjectVisible(principal, artifact.ProjectID) {
		s.writeStoreError(w, store.ErrNotFound)
		return
	}
	if artifact.Status != model.BackupArtifactStatusActive {
		httpx.WriteError(w, http.StatusConflict, "backup artifact is not active")
		return
	}
	if !principal.IsPlatformAdmin() && (artifact.TenantID == "" || artifact.TenantID != principal.TenantID) {
		httpx.WriteError(w, http.StatusForbidden, "backup artifact is not available to this tenant")
		return
	}
	target := req.Target
	if backupTargetRequestIsEmpty(target) {
		target = artifact.Target
	}
	target = model.NormalizeBackupTarget(target)
	if !principal.IsPlatformAdmin() {
		if err := s.validateTenantBackupTarget(principal.TenantID, target.ProjectID, target.AppID, target); err != nil {
			httpx.WriteError(w, http.StatusForbidden, "backup restore target is not available to this tenant")
			return
		}
		target.TenantID = principal.TenantID
	}
	if !backupProjectVisible(principal, target.ProjectID) {
		s.writeStoreError(w, store.ErrNotFound)
		return
	}
	if target.Type != model.NormalizeBackupTarget(artifact.Target).Type {
		httpx.WriteError(w, http.StatusBadRequest, "backup artifact target type is not compatible with the restore target")
		return
	}
	planTenantID := firstNonEmptyString(target.TenantID, artifact.TenantID)
	planProjectID := firstNonEmptyString(target.ProjectID, artifact.ProjectID)
	planAppID := firstNonEmptyString(target.AppID, artifact.AppID)
	plan := model.BackupRestorePlan{
		ArtifactID:    req.ArtifactID,
		TenantID:      planTenantID,
		ProjectID:     planProjectID,
		AppID:         planAppID,
		Target:        target,
		Mode:          req.Mode,
		Status:        model.BackupRestoreStatusPlanned,
		CreatedByType: principal.ActorType,
		CreatedByID:   principal.ActorID,
	}
	if req.ExecutionVersion != 0 {
		if req.ExecutionVersion != backuprestore.Version {
			httpx.WriteError(w, http.StatusBadRequest, "unknown restore protocol")
			return
		}
		if target != artifact.Target || planAppID == "" || planTenantID != artifact.TenantID || planProjectID != artifact.ProjectID || planAppID != artifact.AppID {
			httpx.WriteError(w, http.StatusForbidden, "isolated restore requires the authorized original service")
			return
		}
		app, appErr := s.store.GetApp(planAppID)
		if appErr != nil || app.TenantID != planTenantID || app.ProjectID != planProjectID {
			s.writeStoreError(w, store.ErrNotFound)
			return
		}
		backuprestore.Preview(&plan, artifact, app, backuprestore.EnabledBudget(), time.Now().UTC())
	}
	plan, err = s.store.CreateBackupRestorePlan(plan)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(principal, "backup.restore.plan", "backup_restore_plan", plan.ID, plan.TenantID, map[string]string{
		"artifact_id": plan.ArtifactID,
		"mode":        plan.Mode,
	})
	httpx.WriteJSON(w, http.StatusCreated, map[string]any{"plan": plan})
}

func backupTargetRequestIsEmpty(target model.BackupTarget) bool {
	return target.Engine == "" && !target.RemoteSnapshotRequired && target.SourceID == "" && target.SourceRevision == "" && target.PolicyRevision == "" && target.ProtectionRequirement == "" && strings.TrimSpace(target.Type) == "" &&
		strings.TrimSpace(target.TenantID) == "" &&
		strings.TrimSpace(target.ProjectID) == "" &&
		strings.TrimSpace(target.AppID) == "" &&
		strings.TrimSpace(target.WorkspaceID) == "" &&
		strings.TrimSpace(target.RuntimeID) == "" &&
		strings.TrimSpace(target.Name) == "" &&
		strings.TrimSpace(target.ServiceName) == "" &&
		strings.TrimSpace(target.Database) == "" &&
		strings.TrimSpace(target.Component) == ""
}

func (s *Server) handleListBackupRestorePlans(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.restore") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.restore scope")
		return
	}
	plans, err := s.store.ListBackupRestorePlansForProject(principal.TenantID, backupProjectFilter(principal, ""), principal.IsPlatformAdmin(), parseLimitQuery(r, 100))
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"plans": plans})
}

func (s *Server) handleCreateBackupRestoreRun(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.restore") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.restore scope")
		return
	}
	var req backupRestoreRunRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	plan, err := s.store.GetBackupRestorePlan(req.PlanID, principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if req.AppID != "" && req.AppID != plan.AppID || !backupProjectVisible(principal, plan.ProjectID) {
		s.writeStoreError(w, store.ErrNotFound)
		return
	}
	mode := model.NormalizeBackupRestoreMode(firstNonEmptyString(req.Mode, plan.Mode))
	if mode != model.NormalizeBackupRestoreMode(plan.Mode) {
		httpx.WriteError(w, http.StatusConflict, "restore_plan_stale: preview the requested mode first")
		return
	}
	if plan.ExecutionVersion != 0 || req.ExecutionVersion != 0 || req.PlanDigest != "" {
		s.submitIsolatedRestore(w, r, principal, plan, req)
		return
	}
	phases := append([]model.BackupRestorePhase(nil), plan.Phases...)
	if mode == model.BackupRestoreModeReplace {
		protectiveRun, err := s.createProtectiveBackupRunForRestore(principal, plan)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		if protectiveRun.Status == model.BackupRunStatusBlocked {
			httpx.WriteError(w, http.StatusConflict, protectiveRun.ErrorMessage)
			return
		}
		phases = annotateProtectiveBackupPhase(phases, protectiveRun.ID)
		s.dispatchEmbeddedBackup(r.Context(), protectiveRun.ID)
	}
	run, err := s.store.CreateBackupRestoreRun(model.BackupRestoreRun{
		PlanID:          req.PlanID,
		Mode:            mode,
		Status:          model.BackupRestoreStatusPlanned,
		Phases:          phases,
		RequestedByType: principal.ActorType,
		RequestedByID:   principal.ActorID,
	})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(principal, "backup.restore.run", "backup_restore_run", run.ID, run.TenantID, map[string]string{
		"plan_id": run.PlanID,
		"mode":    run.Mode,
	})
	httpx.WriteJSON(w, http.StatusAccepted, map[string]any{"run": run})
}

func (s *Server) handleListBackupRestoreRuns(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.restore") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.restore scope")
		return
	}
	runs, err := s.store.ListBackupRestoreRunsForProject(principal.TenantID, backupProjectFilter(principal, ""), principal.IsPlatformAdmin(), parseLimitQuery(r, 100))
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"runs": runs})
}

func (s *Server) handleGetBackupUsage(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !authorizeBackupWorkspace(w, principal) {
		return
	}
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.read") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.read scope")
		return
	}
	usage, err := s.loadBackupUsage(r.Context(), principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"usage": usage})
}

func (s *Server) handleGetAdminBackupStatus(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.admin") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.admin scope")
		return
	}
	policies, err := s.store.ListBackupPolicies(store.BackupPolicyFilter{IncludeDisabled: true, PlatformAdmin: true})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	runs, err := s.store.ListBackupRuns(store.BackupRunFilter{PlatformAdmin: true, Limit: 10})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	usage, err := s.loadBackupUsage(r.Context(), "", true)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	posture := s.platformBackupPosture(policies, usage)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"policies": policies,
		"runs":     runs,
		"usage":    usage,
		"posture":  posture,
	})
}

func (s *Server) handleGetAppBackupStatus(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.read") && !principal.HasScope("app.read") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.read or app.read scope")
		return
	}
	app, allowed := s.loadAuthorizedApp(w, r, principal)
	if !allowed {
		return
	}
	policies, err := s.store.ListBackupPolicies(store.BackupPolicyFilter{
		TenantID: app.TenantID, ProjectID: app.ProjectID,
		AppID:           app.ID,
		IncludeDisabled: true,
		PlatformAdmin:   principal.IsPlatformAdmin(),
	})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	artifacts, err := s.store.ListBackupArtifacts(store.BackupArtifactFilter{
		TenantID: app.TenantID, ProjectID: app.ProjectID,
		AppID:         app.ID,
		ActiveOnly:    true,
		PlatformAdmin: principal.IsPlatformAdmin(),
		Limit:         10,
	})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	selected := backupPostureTargets(policies)
	evidence, err := s.store.AppBackupEvidence(r.Context(), app, selected)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	posture := s.appBackupPosture(app, selected, evidence)
	for i := range posture {
		addBackupActions(principal, &posture[i])
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		// Backup status is diagnostic output. Unlike the regular app view, it
		// must never return raw application configuration values because the
		// CLI promises to redact diagnostic output by default and JSON output is
		// commonly persisted in logs or evidence files.
		"app":       redactAppForDebugBundle(app),
		"policies":  policies,
		"artifacts": visibleArtifacts(principal, artifacts),
		"posture":   posture,
	})
}

func (s *Server) handleCreateAppBackupPolicy(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.write scope")
		return
	}
	app, allowed := s.loadAuthorizedApp(w, r, principal)
	if !allowed {
		return
	}
	var req backupPolicyRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Target.Type == "" {
		req.Target.Type = model.BackupTargetAppDatabase
	}
	req.TenantID = app.TenantID
	req.ProjectID = app.ProjectID
	req.AppID = app.ID
	req.Target.TenantID = app.TenantID
	req.Target.ProjectID = app.ProjectID
	req.Target.AppID = app.ID
	req.Target.Name = app.Name
	target, ok := resolveAppBackupTarget(w, app, req.Target)
	if !ok {
		return
	}
	req.Target = target
	if strings.TrimSpace(req.ID) != "" {
		current, err := s.store.GetBackupPolicy(req.ID, app.TenantID, principal.IsPlatformAdmin())
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		if !backupPolicyTargetsApp(current, app) {
			httpx.WriteError(w, http.StatusForbidden, "backup policy is not available for this app")
			return
		}
	}
	policy, ok := s.backupPolicyUpsertFromRequest(w, principal, req)
	if !ok {
		return
	}
	saved, err := s.store.UpsertBackupPolicy(policy)
	if err != nil {
		s.writeBackupError(w, err)
		return
	}
	s.appendAudit(principal, "app.backup.policy.upsert", "backup_policy", saved.ID, app.TenantID, map[string]string{
		"app_id":      app.ID,
		"target_type": saved.Target.Type,
	})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"policy": saved})
}

func resolveAppBackupTarget(w http.ResponseWriter, app model.App, target model.BackupTarget) (model.BackupTarget, bool) {
	target = model.NormalizeBackupTarget(target)
	target.TenantID = app.TenantID
	target.ProjectID = app.ProjectID
	target.AppID = app.ID
	target.Name = firstNonEmptyString(target.Name, app.Name)
	if target.Type == model.BackupTargetPersistentStorage {
		storage, _ := backupworker.PersistentStorageSpec(app)
		if storage == nil {
			httpx.WriteError(w, http.StatusBadRequest, "app has no persistent storage backup target")
			return model.BackupTarget{}, false
		}
		target.RuntimeID = firstNonEmptyString(target.RuntimeID, app.Spec.RuntimeID)
		return target, true
	}
	if target.Type != model.BackupTargetAppDatabase {
		return target, true
	}
	postgres := app.Spec.Postgres
	if postgres == nil {
		for idx := range app.BackingServices {
			service := app.BackingServices[idx]
			if service.Type != model.BackingServiceTypePostgres || service.Provisioner != model.BackingServiceProvisionerManaged || service.Status == model.BackingServiceStatusDeleted || service.Spec.Postgres == nil {
				continue
			}
			postgres = service.Spec.Postgres
			break
		}
	}
	if postgres == nil {
		httpx.WriteError(w, http.StatusBadRequest, "app has no managed postgres backup target")
		return model.BackupTarget{}, false
	}
	// Managed database placement is Fugue-owned execution state. Never retain a
	// caller's stale runtime/service/database over the app's current placement.
	target.Database = firstNonEmptyString(postgres.Database, target.Database)
	target.RuntimeID = firstNonEmptyString(postgres.RuntimeID, app.Spec.RuntimeID, target.RuntimeID)
	target.ServiceName = firstNonEmptyString(postgres.ServiceName, target.ServiceName)
	return target, true
}

func (s *Server) handleCreateAppBackupRun(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.write scope")
		return
	}
	app, allowed := s.loadAuthorizedApp(w, r, principal)
	if !allowed {
		return
	}
	var req backupRunRequest
	if r.Body != nil {
		if err := httpx.DecodeJSON(r, &req); err != nil && !errors.Is(err, io.EOF) {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	if req.PolicyID == "" {
		requestedTargetType := model.BackupTargetAppDatabase
		if strings.TrimSpace(req.Target.Type) != "" {
			requestedTargetType = model.NormalizeBackupTargetType(req.Target.Type)
		}
		policies, err := s.store.ListBackupPolicies(store.BackupPolicyFilter{
			TenantID:        app.TenantID,
			AppID:           app.ID,
			TargetType:      requestedTargetType,
			IncludeDisabled: false,
			PlatformAdmin:   principal.IsPlatformAdmin(),
			Limit:           100,
		})
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		policy, found := preferredBackupPolicy(policies)
		if !found {
			httpx.WriteError(w, http.StatusConflict, "app backup is disabled")
			return
		}
		req.PolicyID = policy.ID
	}
	policy, err := s.store.GetBackupPolicy(req.PolicyID, app.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if !backupPolicyTargetsApp(policy, app) {
		httpx.WriteError(w, http.StatusForbidden, "backup policy is not available for this app")
		return
	}
	rebound, err := s.rebindAppDatabaseBackupTarget(model.BackupRun{
		PolicyID:  policy.ID,
		TenantID:  policy.TenantID,
		ProjectID: policy.ProjectID,
		AppID:     policy.AppID,
		Target:    policy.Target,
	})
	if err != nil {
		s.writeBackupTargetAuthorizationError(w, err, "backup policy is not available to this tenant")
		return
	}
	policy.Target = rebound.Target
	if err := s.authorizeTenantBackupPolicy(principal, policy); err != nil {
		s.writeBackupTargetAuthorizationError(w, err, "backup policy is not available to this tenant")
		return
	}
	if backupworker.ManagedPostgresTargetSuspended(app, policy.Target) {
		httpx.WriteError(w, http.StatusConflict, backupworker.ManagedPostgresSuspendedMessage)
		return
	}
	backendID := strings.TrimSpace(req.BackendID)
	if backendID == "" {
		backendID = policy.BackendID
	}
	if backendID != "" {
		var ok bool
		backendID, ok = s.backupBackendIDForScope(w, principal, app.TenantID, backendID)
		if !ok {
			return
		}
	}
	run, err := s.enqueueBackup(r, model.BackupRun{
		PolicyID:        policy.ID,
		TenantID:        app.TenantID,
		ProjectID:       app.ProjectID,
		AppID:           app.ID,
		Target:          policy.Target,
		BackendID:       backendID,
		Trigger:         firstNonEmptyString(req.Trigger, model.BackupRunTriggerManual),
		Version:         req.Version,
		Status:          model.BackupRunStatusPending,
		RequestedByType: principal.ActorType,
		RequestedByID:   principal.ActorID,
	})
	if err != nil {
		if errors.Is(err, store.ErrManagedPostgresSuspendBackupConflict) {
			httpx.WriteError(w, http.StatusConflict, store.ManagedPostgresSuspendBackupConflictMessage)
			return
		}
		s.writeBackupError(w, err)
		return
	}
	s.dispatchEmbeddedBackup(r.Context(), run.ID)
	httpx.WriteJSON(w, http.StatusAccepted, map[string]any{"run": visibleBackupRun(principal, run)})
}

func (s *Server) backupPolicyUpsertFromRequest(w http.ResponseWriter, principal model.Principal, req backupPolicyRequest) (model.BackupPolicy, bool) {
	var current *model.BackupPolicy
	if id := strings.TrimSpace(req.ID); id != "" {
		policy, err := s.store.GetBackupPolicy(id, principal.TenantID, principal.IsPlatformAdmin())
		if err != nil {
			s.writeStoreError(w, err)
			return model.BackupPolicy{}, false
		}
		policy, err = s.rebindAppDatabaseBackupPolicyTarget(policy)
		if err != nil {
			s.writeBackupTargetAuthorizationError(w, err, "backup policy is not available to this tenant")
			return model.BackupPolicy{}, false
		}
		if err := s.authorizeTenantBackupPolicy(principal, policy); err != nil {
			s.writeBackupTargetAuthorizationError(w, err, "backup policy is not available to this tenant")
			return model.BackupPolicy{}, false
		}
		current = &policy
	} else if principal.IsPlatformAdmin() && req.Name == "" &&
		model.NormalizeBackupTargetType(req.Target.Type) == model.BackupTargetControlPlaneDatabase &&
		strings.TrimSpace(req.TenantID) == "" && strings.TrimSpace(req.ProjectID) == "" && strings.TrimSpace(req.AppID) == "" &&
		strings.TrimSpace(req.Target.TenantID) == "" && strings.TrimSpace(req.Target.ProjectID) == "" && strings.TrimSpace(req.Target.AppID) == "" {
		policy, err := s.store.GetBackupPolicy(s.store.DefaultControlPlaneBackupPolicyID(), "", true)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			s.writeStoreError(w, err)
			return model.BackupPolicy{}, false
		}
		if err == nil {
			current = &policy
		}
	}

	policy, ok := s.backupPolicyFromRequest(w, principal, req, current)
	if !ok {
		return model.BackupPolicy{}, false
	}
	if current == nil {
		policies, err := s.store.ListBackupPolicies(store.BackupPolicyFilter{
			TenantID:        policy.TenantID,
			IncludeDisabled: true,
			PlatformAdmin:   principal.IsPlatformAdmin(),
		})
		if err != nil {
			s.writeStoreError(w, err)
			return model.BackupPolicy{}, false
		}
		for idx := range policies {
			candidate := model.NormalizeBackupPolicy(policies[idx])
			if candidate.TenantID != policy.TenantID || candidate.ProjectID != policy.ProjectID || candidate.AppID != policy.AppID || candidate.Slug != policy.Slug {
				continue
			}
			candidate, err = s.rebindAppDatabaseBackupPolicyTarget(candidate)
			if err != nil {
				s.writeBackupTargetAuthorizationError(w, err, "backup policy is not available to this tenant")
				return model.BackupPolicy{}, false
			}
			if err := s.authorizeTenantBackupPolicy(principal, candidate); err != nil {
				s.writeBackupTargetAuthorizationError(w, err, "backup policy is not available to this tenant")
				return model.BackupPolicy{}, false
			}
			current = &candidate
			policy, ok = s.backupPolicyFromRequest(w, principal, req, current)
			if !ok {
				return model.BackupPolicy{}, false
			}
			break
		}
	}
	if current != nil {
		policy.ID = current.ID
		policy.CreatedAt = current.CreatedAt
	}
	return policy, true
}

func mergeBackupTargetDefaults(target, defaults model.BackupTarget) model.BackupTarget {
	target = model.NormalizeBackupTarget(target)
	defaults = model.NormalizeBackupTarget(defaults)
	target.TenantID = firstNonEmptyString(target.TenantID, defaults.TenantID)
	target.ProjectID = firstNonEmptyString(target.ProjectID, defaults.ProjectID)
	target.AppID = firstNonEmptyString(target.AppID, defaults.AppID)
	target.WorkspaceID = firstNonEmptyString(target.WorkspaceID, defaults.WorkspaceID)
	target.RuntimeID = firstNonEmptyString(target.RuntimeID, defaults.RuntimeID)
	target.Name = firstNonEmptyString(target.Name, defaults.Name)
	target.ServiceName = firstNonEmptyString(target.ServiceName, defaults.ServiceName)
	target.Database = firstNonEmptyString(target.Database, defaults.Database)
	target.Component = firstNonEmptyString(target.Component, defaults.Component)
	return model.NormalizeBackupTarget(target)
}

func (s *Server) backupPolicyFromRequest(w http.ResponseWriter, principal model.Principal, req backupPolicyRequest, current *model.BackupPolicy) (model.BackupPolicy, bool) {
	policy := model.BackupPolicy{}
	if current != nil {
		policy = *current
	}
	if req.Name != "" {
		policy.Name = strings.TrimSpace(req.Name)
	}
	if policy.Name == "" {
		policy.Name = defaultBackupPolicyName(req.Target)
	}
	if req.Target.Type != "" {
		requestedTarget := model.NormalizeBackupTarget(req.Target)
		if current != nil && requestedTarget.Type == model.NormalizeBackupTarget(current.Target).Type {
			requestedTarget = mergeBackupTargetDefaults(requestedTarget, current.Target)
		}
		policy.Target = requestedTarget
	}
	if policy.Target.Type == "" {
		httpx.WriteError(w, http.StatusBadRequest, "target.type is required")
		return model.BackupPolicy{}, false
	}
	if !principal.IsPlatformAdmin() && backupworker.TargetRequiresPlatformAdmin(policy.Target.Type) {
		httpx.WriteError(w, http.StatusForbidden, "platform backup targets require platform administrator access")
		return model.BackupPolicy{}, false
	}
	if req.TenantID != "" || current == nil {
		policy.TenantID = strings.TrimSpace(req.TenantID)
	}
	if !principal.IsPlatformAdmin() {
		policy.TenantID = principal.TenantID
		policy.Target.TenantID = principal.TenantID
	}
	if req.ProjectID != "" || current == nil {
		policy.ProjectID = strings.TrimSpace(req.ProjectID)
	}
	if req.AppID != "" || current == nil {
		policy.AppID = strings.TrimSpace(req.AppID)
	}
	if req.BackendID != "" || current == nil {
		policy.BackendID = strings.TrimSpace(req.BackendID)
	}
	if req.Target.SourceID != "" || req.Target.SourceRevision != "" || req.Target.PolicyRevision != "" {
		httpx.WriteError(w, http.StatusBadRequest, "backup source identity is set by the server")
		return model.BackupPolicy{}, false
	}
	if req.Engine != "" && req.Target.Engine != "" && req.Engine != req.Target.Engine || req.ProtectionRequirement != "" && req.Target.ProtectionRequirement != "" && req.ProtectionRequirement != req.Target.ProtectionRequirement {
		httpx.WriteError(w, http.StatusBadRequest, "conflicting backup settings")
		return model.BackupPolicy{}, false
	}
	requirement := firstNonEmptyString(req.ProtectionRequirement, req.Target.ProtectionRequirement)
	if current != nil && current.Target.ProtectionRequirement != "" && req.Target.Type != "" && requirement == "" {
		httpx.WriteError(w, http.StatusConflict, "preserve the current protection requirement")
		return model.BackupPolicy{}, false
	}
	if current != nil {
		// Carry the server-read revision across a target replacement. The store
		// compares it again after locking the row and before assigning a new one.
		policy.Target.PolicyRevision = current.Target.PolicyRevision
	}
	if current != nil && current.Target.SourceID != "" {
		policy.Target.SourceID, policy.Target.SourceRevision = current.Target.SourceID, current.Target.SourceRevision
		if current.Target.Type != policy.Target.Type || current.BackendID != policy.BackendID || current.AppID != policy.AppID {
			httpx.WriteError(w, http.StatusConflict, "create a separate policy for a different protected source")
			return model.BackupPolicy{}, false
		}
	}
	policy.Target.ProtectionRequirement = firstNonEmptyString(requirement, policy.ProtectionRequirement)
	engine := firstNonEmptyString(req.Engine, req.Target.Engine, policy.Engine)
	if req.Target.Type == model.BackupTargetPersistentStorage && (req.Engine == model.BackupEngineLogicalPGDump || req.Target.Engine == model.BackupEngineLogicalPGDump) && (current == nil || current.Engine != model.BackupEngineFileArchive) {
		httpx.WriteError(w, http.StatusBadRequest, "a database dump cannot protect an application volume")
		return model.BackupPolicy{}, false
	}
	resolved, engine, err := backupworker.ResolveEngine(policy.Target, engine, req.RemoteSnapshotRequired || req.Target.RemoteSnapshotRequired || policy.RemoteSnapshotRequired)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return model.BackupPolicy{}, false
	}
	policy.Target, policy.Engine = resolved, engine
	policy.ProtectionRequirement = resolved.ProtectionRequirement
	policy.RemoteSnapshotRequired = resolved.RemoteSnapshotRequired
	if req.Enabled != nil {
		policy.Enabled = *req.Enabled
	} else if current == nil {
		policy.Enabled = true
	}
	if req.Schedule != "" || current == nil {
		policy.Schedule = strings.TrimSpace(req.Schedule)
	}
	if policy.Schedule == "" {
		policy.Schedule = model.BackupDefaultSchedule
	}
	if policy.Enabled {
		if err := backupschedule.Validate(policy.Schedule); err != nil {
			httpx.WriteError(w, http.StatusBadRequest, "invalid backup schedule: "+err.Error())
			return model.BackupPolicy{}, false
		}
	}
	if policy.Target.Type == model.BackupTargetControlPlaneDatabase && req.Retention.Mode != "" {
		httpx.WriteError(w, http.StatusBadRequest, "control plane retention is managed separately")
		return model.BackupPolicy{}, false
	}
	retention, err := model.ResolveRetention(current, req.RetainCount, req.Retention)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return model.BackupPolicy{}, false
	}
	policy.Retention, policy.RetainCount, policy.RetentionDigest = retention, retention.RetainCount, req.RetentionDigest
	if req.Version != "" || current == nil {
		policy.Version = strings.TrimSpace(req.Version)
	}
	if policy.Target.Type == model.BackupTargetAppDatabase && firstNonEmptyString(policy.AppID, policy.Target.AppID) != "" {
		requestedRuntimeID := ""
		if model.NormalizeBackupTargetType(req.Target.Type) == model.BackupTargetAppDatabase {
			requestedRuntimeID = strings.TrimSpace(req.Target.RuntimeID)
		}
		rebound, err := s.rebindAppDatabaseBackupPolicyTarget(policy)
		if err != nil {
			s.writeBackupTargetAuthorizationError(w, err, "backup target is not available to this tenant")
			return model.BackupPolicy{}, false
		}
		currentRuntimeID := strings.TrimSpace(rebound.Target.RuntimeID)
		if requestedRuntimeID != "" && currentRuntimeID != "" && requestedRuntimeID != currentRuntimeID {
			s.writeBackupTargetAuthorizationError(w, backupworker.TargetRuntimeMismatchError(requestedRuntimeID, currentRuntimeID), "backup target is not available to this tenant")
			return model.BackupPolicy{}, false
		}
		policy = rebound
	}
	if policy.Target.Type == model.BackupTargetPersistentStorage && policy.Target.ProtectionRequirement != "" {
		policy.AppID = firstNonEmptyString(policy.AppID, policy.Target.AppID)
		policy.ProjectID = firstNonEmptyString(policy.ProjectID, policy.Target.ProjectID)
	}
	if err := s.authorizeTenantBackupPolicy(principal, policy); err != nil {
		s.writeBackupTargetAuthorizationError(w, err, "backup target is not available to this tenant")
		return model.BackupPolicy{}, false
	}
	if policy.BackendID != "" {
		backendID, ok := s.backupBackendIDForScope(w, principal, policy.TenantID, policy.BackendID)
		if !ok {
			return model.BackupPolicy{}, false
		}
		policy.BackendID = backendID
	}
	if policy.BackendID == "" {
		policy.Status = model.BackupPolicyStatusBlockedNoBackend
		policy.DisabledReason = "backup backend is not configured"
	} else if policy.Enabled {
		policy.Status = model.BackupPolicyStatusActive
		policy.DisabledReason = ""
	} else {
		policy.Status = model.BackupPolicyStatusDisabled
	}
	if policy.Enabled && policy.Target.Type == model.BackupTargetPersistentStorage && policy.Target.ProtectionRequirement != "" {
		policy.Target, err = s.protectedVolume(policy.Target, policy.TenantID, policy.ProjectID, policy.AppID, policy.BackendID)
		if err != nil {
			s.writeBackupError(w, err)
			return model.BackupPolicy{}, false
		}
	}
	policy.Scope = model.NormalizeBackupScope(policy.Scope, policy.Target)
	policy.CreatedBy = firstNonEmptyString(policy.CreatedBy, principal.ActorID)
	return model.NormalizeBackupPolicy(policy), true
}

func defaultBackupPolicyName(target model.BackupTarget) string {
	target = model.NormalizeBackupTarget(target)
	switch target.Type {
	case model.BackupTargetControlPlaneDatabase:
		return "control-plane-database"
	case model.BackupTargetAppDatabase:
		return "app-database"
	case model.BackupTargetPersistentStorage:
		return "persistent-storage"
	case model.BackupTargetDataWorkspace:
		return "data-workspace"
	default:
		return "backup-policy"
	}
}

func (s *Server) authorizeTenantBackupPolicy(principal model.Principal, policy model.BackupPolicy) error {
	if principal.IsPlatformAdmin() {
		return nil
	}
	tenantID := strings.TrimSpace(principal.TenantID)
	if tenantID == "" || strings.TrimSpace(policy.TenantID) != tenantID || !backupProjectVisible(principal, firstNonEmptyString(policy.ProjectID, policy.Target.ProjectID)) {
		return backupworker.ErrTargetNotAuthorized
	}
	return s.validateTenantBackupTarget(tenantID, policy.ProjectID, policy.AppID, policy.Target)
}

func (s *Server) writeBackupTargetAuthorizationError(w http.ResponseWriter, err error, forbiddenMessage string) {
	switch {
	case errors.Is(err, backupworker.ErrTargetRuntimeMismatch):
		httpx.WriteError(w, http.StatusConflict, err.Error())
	case errors.Is(err, backupworker.ErrTargetNotAuthorized), errors.Is(err, store.ErrNotFound):
		httpx.WriteError(w, http.StatusForbidden, forbiddenMessage)
	default:
		s.writeStoreError(w, err)
	}
}

func backupPolicyTargetsApp(policy model.BackupPolicy, app model.App) bool {
	policy = model.NormalizeBackupPolicy(policy)
	if strings.TrimSpace(policy.TenantID) != strings.TrimSpace(app.TenantID) {
		return false
	}
	if policy.ProjectID != "" && policy.ProjectID != app.ProjectID {
		return false
	}
	if policy.Target.TenantID != "" && policy.Target.TenantID != app.TenantID {
		return false
	}
	if policy.Target.ProjectID != "" && policy.Target.ProjectID != app.ProjectID {
		return false
	}
	if policy.AppID != "" && policy.AppID != app.ID {
		return false
	}
	if policy.Target.AppID != "" && policy.Target.AppID != app.ID {
		return false
	}
	return policy.AppID != "" || policy.Target.AppID != ""
}

func (s *Server) backupBackendIDForScope(w http.ResponseWriter, principal model.Principal, tenantID, idOrName string) (string, bool) {
	tenantID = strings.TrimSpace(tenantID)
	idOrName = strings.TrimSpace(idOrName)
	if idOrName == "" {
		return "", true
	}
	backend, err := s.store.GetBackupBackend(idOrName, tenantID, false)
	if err != nil {
		if !principal.IsPlatformAdmin() && errors.Is(err, store.ErrNotFound) {
			httpx.WriteError(w, http.StatusForbidden, "backup backend is not available to this tenant")
		} else {
			s.writeStoreError(w, err)
		}
		return "", false
	}
	if backend.TenantID != "" && backend.TenantID != tenantID {
		httpx.WriteError(w, http.StatusForbidden, "backup backend is not available to this tenant")
		return "", false
	}
	return backend.ID, true
}

func (s *Server) validateTenantBackupTarget(tenantID, projectID, appID string, target model.BackupTarget) error {
	return (backupworker.Targets{Store: s.store}).ValidateTarget(tenantID, projectID, appID, target)
}

func (s *Server) backupClaimChecks() backupworker.ClaimChecks {
	return backupworker.ClaimChecks{GetApp: s.store.GetApp, GetBackupPolicy: s.store.GetBackupPolicy}
}

func timePtrPtr(value *time.Time) **time.Time {
	return &value
}

func (s *Server) backupDatabaseEngines() backupworker.DatabaseEngines {
	return backupworker.DatabaseEngines{
		Store: s.store, Log: s.log, ControlPlaneSource: s.controlPlaneBackupDatabaseURL,
		DescribeControlPlane: s.describeControlPlaneBackup, AppSnapshot: s.runAppDatabaseLonghornBackup,
	}
}

func (s *Server) runBackup(ctx context.Context, run model.BackupRun) ([]model.BackupArtifact, error) {
	database := s.backupDatabaseEngines()
	return (backupworker.Engines{
		Targets:              backupworker.Targets{Store: s.store},
		ControlPlaneDatabase: database.RunControlPlane,
		ControlPlaneSnapshot: s.runControlPlaneLonghornBackup,
		AppDatabase:          database.RunApp,
		PersistentStorage:    s.runPersistentStorageBackup,
		DataWorkspace:        s.runDataWorkspaceBackup,
		Registry:             s.runRegistryBackup,
	}).Run(ctx, run)
}

func (s *Server) rebindAppDatabaseBackupTarget(run model.BackupRun) (model.BackupRun, error) {
	return (backupworker.Targets{Store: s.store}).RebindAppDatabaseTarget(run)
}

func (s *Server) rebindAppDatabaseBackupPolicyTarget(policy model.BackupPolicy) (model.BackupPolicy, error) {
	policy = model.NormalizeBackupPolicy(policy)
	run, err := s.rebindAppDatabaseBackupTarget(model.BackupRun{
		PolicyID:  policy.ID,
		TenantID:  policy.TenantID,
		ProjectID: policy.ProjectID,
		AppID:     policy.AppID,
		Target:    policy.Target,
	})
	if err != nil {
		return policy, err
	}
	policy.Target = run.Target
	return model.NormalizeBackupPolicy(policy), nil
}

func (s *Server) describeControlPlaneBackup(manifest *model.BackupManifest) {
	storeStatus, statusErr := s.controlPlaneStoreStatus()
	manifest.StoreFingerprint = storeStatus.SourceFingerprint
	if statusErr == nil {
		manifest.Invariants = map[string]string{
			"store_generation":               storeStatus.StoreGeneration,
			"restore_readiness":              storeStatus.RestoreReadiness,
			"permission_verification_status": storeStatus.PermissionVerificationStatus,
		}
	}
	manifest.Metadata = map[string]string{
		"backend_kind":      s.store.BackendKind(),
		"status_error":      errorString(statusErr),
		"cnpg_integration":  s.controlPlaneCNPGBackupIntegrationLabel(),
		"cnpg_backup_name":  s.controlPlaneCNPGBackupName,
		"restore_drill":     "plan-available",
		"offline_restore":   "supported",
		"online_restore":    "plan-only",
		"retention_default": strconv.Itoa(model.BackupDefaultRetainCount),
	}
}

func (s *Server) runPersistentStorageBackup(ctx context.Context, run model.BackupRun) ([]model.BackupArtifact, error) {
	return (backupworker.FileEngines{Store: s.store, Log: s.log, ServiceSnapshot: s.backupLonghornEngine().RunService}).RunPersistentStorage(ctx, run)
}

func (s *Server) runDataWorkspaceBackup(ctx context.Context, run model.BackupRun) ([]model.BackupArtifact, error) {
	return (backupworker.WorkspaceEngine{
		Store: s.store, Log: s.log,
		Snapshot: func(_ context.Context, workspace model.DataWorkspace, run model.BackupRun) (model.DataSnapshot, error) {
			return backupworker.ResolveWorkspaceSnapshot(s.store, workspace, run)
		},
	}).Run(ctx, run)
}

func (s *Server) runRegistryBackup(ctx context.Context, run model.BackupRun) ([]model.BackupArtifact, error) {
	return (backupworker.FileEngines{Store: s.store, Log: s.log, Registry: s.backupRegistryConfig()}).RunRegistry(ctx, run)
}

func (s *Server) backupRegistryConfig() backupworker.RegistryConfig {
	return backupworker.RegistryConfig{
		PushBase: s.registryPushBase, PullBase: s.registryPullBase,
		Mirror: s.clusterJoinRegistryEndpoint, GCLeaseName: s.registryGCLeaseName,
	}
}

func (s *Server) testBackupBackend(ctx context.Context, backendID string, principal model.Principal) (bool, string) {
	ctx, cancel := context.WithTimeout(ctx, backupBackendProbeTTL)
	defer cancel()
	backend, err := s.store.GetBackupBackendForUse(backendID, principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		return false, err.Error()
	}
	objectBackend, err := newDataObjectBackend(model.BackupBackendAsDataBackend(backend))
	if err != nil {
		return false, err.Error()
	}
	key := path.Join(".fugue-backup-probe", model.NewID("probe")+".txt")
	payload := []byte("fugue backup backend probe\n")
	if err := objectBackend.PutObject(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
		return false, "write probe failed: " + err.Error()
	}
	if exists, err := objectBackend.HeadObject(ctx, key); err != nil {
		return false, "head probe failed: " + err.Error()
	} else if !exists {
		return false, "head probe did not find written object"
	}
	objects, err := objectBackend.ListObjects(ctx, ".fugue-backup-probe")
	if err != nil {
		return false, "list probe failed: " + err.Error()
	}
	found := false
	for _, object := range objects {
		if strings.HasSuffix(object.Key, path.Base(key)) {
			found = true
			break
		}
	}
	if !found {
		return false, "list probe did not include written object"
	}
	body, _, err := objectBackend.GetObject(ctx, key)
	if err != nil {
		return false, "read probe failed: " + err.Error()
	}
	readPayload, readErr := io.ReadAll(io.LimitReader(body, 1024))
	_ = body.Close()
	if readErr != nil {
		return false, "read probe failed: " + readErr.Error()
	}
	if string(readPayload) != string(payload) {
		return false, "read probe returned different payload"
	}
	if err := objectBackend.DeleteLogicalObjects(ctx, []string{key}); err != nil {
		return false, "delete probe failed: " + err.Error()
	}
	return true, "write/read/list/head/delete probe succeeded"
}

func (s *Server) controlPlaneBackupDatabaseURL() string {
	if strings.TrimSpace(s.controlPlaneDatabaseURL) != "" {
		return strings.TrimSpace(s.controlPlaneDatabaseURL)
	}
	if value := strings.TrimSpace(os.Getenv("FUGUE_DATABASE_URL")); value != "" {
		return value
	}
	return strings.TrimSpace(os.Getenv("DATABASE_URL"))
}

func backupBillingClass(backend model.BackupBackend) string {
	return backupworker.BillingClass(backend)
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func parseBackupBoolQuery(r *http.Request, key string) bool {
	value := strings.TrimSpace(strings.ToLower(r.URL.Query().Get(key)))
	return value == "1" || value == "true" || value == "yes"
}

func parseLimitQuery(r *http.Request, fallback int) int {
	value := strings.TrimSpace(r.URL.Query().Get("limit"))
	if value == "" {
		return fallback
	}
	limit, err := strconv.Atoi(value)
	if err != nil || limit <= 0 {
		return fallback
	}
	if limit > 500 {
		return 500
	}
	return limit
}

func (s *Server) platformBackupPosture(policies []model.BackupPolicy, usage backupusage.Usage) []model.BackupPosture {
	var out []model.BackupPosture
	for _, policy := range policies {
		if policy.Target.Type != model.BackupTargetControlPlaneDatabase {
			continue
		}
		status := "ready"
		message := ""
		if policy.Status == model.BackupPolicyStatusBlockedNoBackend {
			status = "blocked"
			message = policy.DisabledReason
		}
		out = append(out, model.BackupPosture{
			Target:               policy.Target,
			Status:               status,
			Message:              message,
			PolicyID:             policy.ID,
			LastSuccessfulRunID:  policy.LastSuccessfulRunID,
			LastSuccessfulAt:     policy.LastSuccessfulAt,
			BillableBytes:        usage.BillableBytes,
			CNPGBackupIntegrated: s.controlPlaneCNPGBackupIntegrated(),
			RestoreDrillStatus:   "plan-available",
		})
	}
	out = append(out, s.registryBackupPosture())
	out = append(out, s.platformComponentBackupPosture("headscale"))
	out = append(out, s.platformComponentBackupPosture("dns"))
	out = append(out, s.platformComponentBackupPosture("edge"))
	return out
}

func (s *Server) createProtectiveBackupRunForRestore(principal model.Principal, plan model.BackupRestorePlan) (model.BackupRun, error) {
	artifact, err := s.store.GetBackupArtifact(plan.ArtifactID, principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		return model.BackupRun{}, err
	}
	return s.store.CreateBackupRun(model.BackupRun{
		TenantID:        plan.TenantID,
		ProjectID:       plan.ProjectID,
		AppID:           plan.AppID,
		Target:          plan.Target,
		BackendID:       artifact.BackendID,
		Trigger:         "pre-restore-protective",
		Version:         "protective-" + time.Now().UTC().Format("20060102-150405"),
		Status:          model.BackupRunStatusPending,
		RequestedByType: principal.ActorType,
		RequestedByID:   principal.ActorID,
	})
}

func annotateProtectiveBackupPhase(phases []model.BackupRestorePhase, runID string) []model.BackupRestorePhase {
	if len(phases) == 0 {
		phases = []model.BackupRestorePhase{{Name: "protective-backup", Status: model.BackupRestoreStatusPlanned}}
	}
	found := false
	for idx := range phases {
		if phases[idx].Name == "protective-backup" {
			phases[idx].Message = strings.TrimSpace(phases[idx].Message + " queued protective backup run " + runID)
			found = true
			break
		}
	}
	if !found {
		phases = append([]model.BackupRestorePhase{{
			Name:    "protective-backup",
			Status:  model.BackupRestoreStatusPlanned,
			Message: "queued protective backup run " + runID,
		}}, phases...)
	}
	return phases
}

func (s *Server) controlPlaneCNPGBackupIntegrated() bool {
	return s.controlPlaneCNPGBackupEnabled || strings.TrimSpace(s.controlPlaneCNPGBackupName) != ""
}

func (s *Server) controlPlaneCNPGBackupIntegrationLabel() string {
	if s.controlPlaneCNPGBackupIntegrated() {
		return "cnpg-scheduled-backup:" + strings.TrimSpace(s.controlPlaneCNPGBackupName)
	}
	return "logical-pg-dump"
}

func (s *Server) registryBackupPosture() model.BackupPosture {
	externalized := s.backupRegistryConfig().Externalized()
	status := "blocked"
	message := "registry endpoint is not configured"
	if strings.TrimSpace(s.registryPushBase) != "" || strings.TrimSpace(s.registryPullBase) != "" || strings.TrimSpace(s.clusterJoinRegistryEndpoint) != "" {
		if externalized {
			status = "externalized"
			message = "registry endpoints are externalized; Fugue records endpoint health and relies on provider registry backup"
		} else {
			status = "needs-backup"
			message = "bundled registry requires PVC/object backup coordinated with registry GC"
		}
	}
	return model.BackupPosture{
		Target: model.BackupTarget{
			Type:      model.BackupTargetRegistry,
			Component: "registry",
			Name:      firstNonEmptyString(s.registryPullBase, s.registryPushBase, s.clusterJoinRegistryEndpoint),
		},
		Status:             status,
		Message:            message,
		Externalized:       externalized,
		ExternallyBackedUp: externalized,
	}
}

func (s *Server) platformComponentBackupPosture(component string) model.BackupPosture {
	component = strings.TrimSpace(strings.ToLower(component))
	posture := model.BackupPosture{
		Target: model.BackupTarget{
			Type:      model.BackupTargetPlatformComponent,
			Component: component,
			Name:      component,
		},
		Status:  "recorded-in-control-plane",
		Message: "authoritative state is backed up with the control-plane database",
	}
	switch component {
	case "headscale":
		provider := strings.TrimSpace(strings.ToLower(s.clusterJoinMeshProvider))
		loginServer := strings.TrimSpace(s.clusterJoinMeshLoginServer)
		if provider == "" {
			posture.Status = "disabled"
			posture.Message = "mesh provider is not configured"
			return posture
		}
		posture.Target.Name = firstNonEmptyString(loginServer, provider)
		posture.Externalized = provider != "headscale" || looksExternalPlatformEndpoint(loginServer)
		posture.ExternallyBackedUp = posture.Externalized
		if posture.Externalized {
			posture.Status = "externalized"
			posture.Message = "mesh control state is externalized; provider backup is authoritative"
		} else {
			posture.Status = "needs-backup"
			posture.Message = "bundled headscale uses persistent state; back up the headscale PVC or externalize it"
		}
	case "dns":
		nodes, err := s.store.ListDNSNodes("")
		if err != nil {
			posture.Status = "unknown"
			posture.Message = "dns inventory unavailable: " + err.Error()
			return posture
		}
		posture.Message = fmt.Sprintf("control-plane DNS records and ACME challenges are backed up; %d DNS node caches are reconstructable from signed bundles", len(nodes))
	case "edge":
		nodes, _, err := s.store.ListEdgeNodes("")
		if err != nil {
			posture.Status = "unknown"
			posture.Message = "edge inventory unavailable: " + err.Error()
			return posture
		}
		posture.Message = fmt.Sprintf("route policy and node inventory are backed up; %d edge node caches are reconstructable, but node-local Caddy data should be externalized or backed up", len(nodes))
	}
	return posture
}

func looksExternalPlatformEndpoint(raw string) bool {
	value := strings.TrimSpace(strings.ToLower(raw))
	if value == "" {
		return false
	}
	return !strings.Contains(value, "svc.cluster.local") &&
		!strings.Contains(value, ".svc") &&
		!strings.Contains(value, "localhost") &&
		!strings.HasPrefix(value, "127.") &&
		!strings.HasPrefix(value, "10.") &&
		!strings.HasPrefix(value, "100.64.")
}

func writePolicyFreshness(w io.Writer, policies []model.BackupPolicy, now time.Time) {
	observability.WriteMetricHeader(w, "fugue_backup_last_success_timestamp_seconds", "Last successful backup in UTC, zero before first success.", "gauge")
	observability.WriteMetricHeader(w, "fugue_backup_schedule_overdue_seconds", "Seconds since the oldest unstarted scheduled backup.", "gauge")
	observability.WriteMetricHeader(w, "fugue_backup_success_overdue_seconds", "Seconds past the first scheduled backup after the last success or creation.", "gauge")
	for _, p := range policies {
		if !p.Enabled || p.Status != model.BackupPolicyStatusActive || p.Schedule == "" {
			continue
		}
		labels := map[string]string{"policy_id": p.ID, "target_type": p.Target.Type}
		anchor, success := p.CreatedAt, int64(0)
		if p.LastSuccessfulAt != nil && !p.LastSuccessfulAt.IsZero() {
			anchor, success = *p.LastSuccessfulAt, p.LastSuccessfulAt.Unix()
		}
		observability.WriteMetricSample(w, "fugue_backup_last_success_timestamp_seconds", labels, float64(success))
		if p.NextRunAt != nil {
			observability.WriteMetricSample(w, "fugue_backup_schedule_overdue_seconds", labels, max(0, now.Sub(*p.NextRunAt).Seconds()))
		}
		if due, err := backupschedule.Next(p.Schedule, anchor); err == nil && !anchor.IsZero() {
			observability.WriteMetricSample(w, "fugue_backup_success_overdue_seconds", labels, max(0, now.Sub(due).Seconds()))
		}
	}
}

func (s *Server) writeBackupMetrics(ctx context.Context, w io.Writer) error {
	policies, err := s.store.ListBackupPolicies(store.BackupPolicyFilter{IncludeDisabled: true, PlatformAdmin: true, Limit: 500})
	if err != nil {
		return err
	}
	{
		writePolicyFreshness(w, policies, time.Now().UTC())
		policyCounts := map[string]float64{}
		for _, policy := range policies {
			key := strings.Join([]string{policy.Status, policy.Scope, policy.Target.Type}, "\x00")
			policyCounts[key]++
		}
		observability.WriteMetricHeader(w, "fugue_backup_policies", "Backup policies by status, scope, and target type.", "gauge")
		for key, count := range policyCounts {
			parts := strings.Split(key, "\x00")
			observability.WriteMetricSample(w, "fugue_backup_policies", map[string]string{
				"status":      parts[0],
				"scope":       parts[1],
				"target_type": parts[2],
			}, count)
		}
	}
	runs, err := s.store.ListBackupRuns(store.BackupRunFilter{PlatformAdmin: true, Limit: 500})
	if err != nil {
		return err
	}
	{
		runCounts := map[string]float64{}
		for _, run := range runs {
			key := strings.Join([]string{run.Status, run.Target.Type}, "\x00")
			runCounts[key]++
		}
		observability.WriteMetricHeader(w, "fugue_backup_runs", "Backup runs by status and target type.", "gauge")
		for key, count := range runCounts {
			parts := strings.Split(key, "\x00")
			observability.WriteMetricSample(w, "fugue_backup_runs", map[string]string{
				"status":      parts[0],
				"target_type": parts[1],
			}, count)
		}
	}
	artifacts, err := s.store.ListBackupArtifacts(store.BackupArtifactFilter{PlatformAdmin: true, Limit: 500})
	if err != nil {
		return err
	}
	{
		artifactCounts := map[string]float64{}
		artifactBytes := map[string]float64{}
		for _, artifact := range artifacts {
			key := strings.Join([]string{artifact.Status, boolLabel(artifact.Billable), artifact.Target.Type}, "\x00")
			artifactCounts[key]++
			artifactBytes[key] += float64(artifact.SizeBytes)
		}
		observability.WriteMetricHeader(w, "fugue_backup_artifacts", "Backup artifacts by status, billing flag, and target type.", "gauge")
		observability.WriteMetricHeader(w, "fugue_backup_artifact_bytes", "Backup artifact bytes by status, billing flag, and target type.", "gauge")
		for key, count := range artifactCounts {
			parts := strings.Split(key, "\x00")
			labels := map[string]string{"status": parts[0], "billable": parts[1], "target_type": parts[2]}
			observability.WriteMetricSample(w, "fugue_backup_artifacts", labels, count)
			observability.WriteMetricSample(w, "fugue_backup_artifact_bytes", labels, artifactBytes[key])
		}
	}
	restoreRuns, err := s.store.ListBackupRestoreRuns("", true, 500)
	if err != nil {
		return err
	}
	{
		restoreCounts := map[string]float64{}
		for _, run := range restoreRuns {
			key := strings.Join([]string{run.Status, run.Mode}, "\x00")
			restoreCounts[key]++
		}
		observability.WriteMetricHeader(w, "fugue_backup_restore_runs", "Backup restore runs by status and mode.", "gauge")
		for key, count := range restoreCounts {
			parts := strings.Split(key, "\x00")
			observability.WriteMetricSample(w, "fugue_backup_restore_runs", map[string]string{
				"status": parts[0],
				"mode":   parts[1],
			}, count)
		}
	}
	usage, err := s.loadBackupUsage(ctx, "", true)
	if err != nil {
		return err
	}
	{
		observability.WriteGaugeMetric(w, "fugue_backup_billable_bytes", "Billable backup storage bytes metered by Fugue.", map[string]string{
			"provider":       usage.Provider,
			"markup_percent": strconv.Itoa(usage.MarkupPercent),
		}, float64(usage.BillableBytes))
		if usage.PhysicalBytes != nil {
			observability.WriteGaugeMetric(w, "fugue_backup_physical_bytes", "Exact physical bytes observed in reconciled R2 backup object storage.", nil, float64(*usage.PhysicalBytes))
		}
		if usage.PhysicalObjectCount != nil {
			observability.WriteGaugeMetric(w, "fugue_backup_physical_objects", "Exact physical objects observed in reconciled R2 backup object storage.", nil, float64(*usage.PhysicalObjectCount))
		}
		if reconciliation := usage.Reconciliation; reconciliation != nil {
			observability.WriteGaugeMetric(w, "fugue_backup_inventory_refreshing", "Whether an inventory scan is in progress.", nil, boolMetric(reconciliation.Refreshing))
			observability.WriteGaugeMetric(w, "fugue_backup_inventory_stale", "Whether the last complete inventory is stale or refresh failed.", nil, boolMetric(reconciliation.Stale))
			observability.WriteGaugeMetric(w, "fugue_backup_inventory_scanned_pages", "Pages completed in the current or most recent scan.", nil, float64(reconciliation.ScannedPages))
			observability.WriteGaugeMetric(w, "fugue_backup_inventory_scanned_objects", "Objects examined in the current or most recent scan.", nil, float64(reconciliation.ScannedObjects))
			observability.WriteGaugeMetric(w, "fugue_backup_inventory_scan_error", "Whether the last scan failed, with bounded error classification.", map[string]string{"reason": reconciliation.ScanError}, boolMetric(reconciliation.ScanError != ""))
			if reconciliation.LastSuccessAt != nil {
				observability.WriteGaugeMetric(w, "fugue_backup_inventory_last_success_timestamp_seconds", "Finish time of the last complete inventory.", nil, float64(reconciliation.LastSuccessAt.Unix()))
			}
			if reconciliation.LastAttemptAt != nil {
				observability.WriteGaugeMetric(w, "fugue_backup_inventory_last_attempt_timestamp_seconds", "Start time of the last inventory page attempt.", nil, float64(reconciliation.LastAttemptAt.Unix()))
			}

			observability.WriteGaugeMetric(w, "fugue_backup_reconciliation_status", "Current backup object reconciliation status.", map[string]string{"status": reconciliation.Status}, 1)
			observability.WriteGaugeMetric(w, "fugue_backup_reconciliation_backends", "R2 backup backends included in reconciliation.", map[string]string{"state": "configured"}, float64(reconciliation.BackendCount))
			observability.WriteGaugeMetric(w, "fugue_backup_reconciliation_backends", "R2 backup backends included in reconciliation.", map[string]string{"state": "measured"}, float64(reconciliation.MeasuredBackendCount))
			if reconciliation.MeasuredBackendCount > 0 || reconciliation.BackendCount == 0 {
				observability.WriteGaugeMetric(w, "fugue_backup_repository_managed_objects", "Objects in a declared shared backup repository; internal block reachability is owned by the repository engine.", nil, float64(reconciliation.RepositoryManagedObjectCount))
				observability.WriteGaugeMetric(w, "fugue_backup_repository_managed_bytes", "Physical bytes in a declared shared backup repository.", nil, float64(reconciliation.RepositoryManagedBytes))
				observability.WriteGaugeMetric(w, "fugue_backup_unreferenced_bytes", "Physical R2 backup bytes without artifact metadata.", nil, float64(reconciliation.UnreferencedBytes))
				observability.WriteGaugeMetric(w, "fugue_backup_provisional_objects", "Unreferenced R2 backup objects still inside failed-upload cleanup grace.", nil, float64(reconciliation.ProvisionalObjectCount))
				observability.WriteGaugeMetric(w, "fugue_backup_provisional_bytes", "Unreferenced R2 backup bytes still inside failed-upload cleanup grace.", nil, float64(reconciliation.ProvisionalBytes))
				observability.WriteGaugeMetric(w, "fugue_backup_orphaned_bytes", "Physical R2 backup bytes without artifact metadata after cleanup grace.", nil, float64(reconciliation.OrphanedBytes))
				observability.WriteGaugeMetric(w, "fugue_backup_orphaned_objects", "Physical R2 backup objects without artifact metadata after cleanup grace.", nil, float64(reconciliation.OrphanedObjectCount))
				observability.WriteGaugeMetric(w, "fugue_backup_missing_active_objects", "Active artifact objects missing from physical R2 inventory.", nil, float64(reconciliation.MissingActiveObjectCount))
				observability.WriteGaugeMetric(w, "fugue_backup_overdue_deletion_objects", "Deleted artifact objects still present after physical cleanup grace.", nil, float64(reconciliation.OverdueDeletionObjectCount))
				observability.WriteGaugeMetric(w, "fugue_backup_lingering_deleted_objects", "R2 backup objects still observed after durable physical-deletion success.", nil, float64(reconciliation.LingeringDeletedObjectCount))
				observability.WriteGaugeMetric(w, "fugue_backup_duplicate_references", "Duplicate durable references to one physical R2 backup object.", nil, float64(reconciliation.DuplicateReferenceCount))
				observability.WriteGaugeMetric(w, "fugue_backup_invalid_references", "Durable backup object references that cannot be safely reconciled.", nil, float64(reconciliation.InvalidReferenceCount))
				observability.WriteGaugeMetric(w, "fugue_backup_size_mismatches", "R2 backup objects whose physical size differs from durable artifact metadata.", nil, float64(reconciliation.SizeMismatchCount))
			}
			observability.WriteGaugeMetric(w, "fugue_backup_unresolved_backends", "Backup backends required by durable metadata but unavailable to reconciliation.", nil, float64(reconciliation.UnresolvedBackendCount))
			observability.WriteGaugeMetric(w, "fugue_backup_reconciliation_drift", "Whether backup storage reconciliation found drift or incomplete measurement.", nil, boolMetric(reconciliation.Status == backupusage.ReconciliationStatusDrift || reconciliation.Status == backupusage.ReconciliationStatusPartial || reconciliation.Status == backupusage.ReconciliationStatusUnavailable || reconciliation.Stale))
		}
	}
	return nil
}

func boolLabel(value bool) string {
	if value {
		return "true"
	}
	return "false"
}

func (s *Server) persistentStoragePostureMessage(app model.App) (string, bool) {
	storage, kind := backupworker.PersistentStorageSpec(app)
	if storage == nil {
		return "persistent storage is not configured", true
	}
	runtimeID := strings.TrimSpace(app.Spec.RuntimeID)
	runtimeType := ""
	if runtimeID != "" {
		if runtime, err := s.store.GetRuntime(runtimeID); err == nil {
			runtimeType = runtime.Type
		}
	}
	if runtimeType != "" && !model.RuntimeSupportsPersistentWorkspace(runtimeType) {
		return fmt.Sprintf("%s backup blocked: runtime %s does not support persistent workspaces", kind, runtimeType), true
	}
	if storage.AccountStorage() || storage.UsesProjectQuota() {
		return "Shared directories require a verified offline copy.", true
	}
	root, ok := backupworker.PersistentStorageSourceRoot(app)
	if ok {
		stat, err := os.Lstat(root)
		if err == nil && stat.IsDir() {
			return fmt.Sprintf("%s file archive, consistency unknown", kind), false
		}
	}
	return "No verified file archive mount is available.", true
}

// Preserve the two original target positions for existing clients. A
// database can also have concurrent logical and physical policies.
func backupPostureTargets(policies []model.BackupPolicy) []model.BackupPolicy {
	selected := make([]model.BackupPolicy, 0, 2)
	for _, kind := range []string{model.BackupTargetAppDatabase, model.BackupTargetPersistentStorage} {
		p, _ := preferredBackupPolicyForTarget(policies, kind)
		p.Target.Type = kind
		selected = append(selected, p)
	}
	for _, p := range policies {
		if p.Target.Type == model.BackupTargetAppDatabase && p.Enabled && p.ID != "" && p.ID != selected[0].ID {
			selected = append(selected, p)
		}
	}
	return selected
}

func (s *Server) appBackupPosture(app model.App, targets []model.BackupPolicy, evidence map[string]model.BackupPosture) []model.BackupPosture {
	out := make([]model.BackupPosture, 0, len(targets))
	for i, policy := range targets {
		kind := policy.Target.Type
		p := evidence[firstNonEmptyString(policy.ID, kind)]
		if i >= 2 {
			p.MeteringScope, p.BillableBytes = "", 0
		}
		p.Target = model.BackupTarget{Type: kind, TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID, Name: app.Name}
		p.Status, p.ProtectionState, p.Message = "disabled", "disabled", "backup is disabled by default"
		p.SourceScope = "database"
		if kind == model.BackupTargetPersistentStorage {
			p.SourceScope = "service_volume"
		}
		ok := policy.ID != ""
		if ok {
			p.PolicyID = policy.ID
			p.LastSuccessfulRunID, p.LastSuccessfulAt = policy.LastSuccessfulRunID, policy.LastSuccessfulAt
			p.EffectiveEngine = policy.Engine
			p.Status, p.Message = policy.Status, policy.DisabledReason
			if !policy.Enabled {
				p.Status = "disabled"
			} else if policy.Status != model.BackupPolicyStatusActive {
				p.ProtectionState = "blocked"
			} else {
				p.ProtectionState, p.Message = "waiting", ""
				if p.LastSuccessfulAt != nil {
					p.ProtectionState = "unknown"
				}
				if p.RemoteVerifiedAt != nil && p.RecoveryPointAt != nil {
					p.ProtectionState = "stale"
					next, err := backupschedule.Next(policy.Schedule, *p.RecoveryPointAt)
					if err == nil && next.After(time.Now()) && !p.RemoteVerifiedAt.Before(*p.RecoveryPointAt) && !p.RemoteVerifiedAt.After(time.Now().Add(time.Minute)) && p.LatestErrorCode == "" {
						p.ProtectionState = "protected"
					}
				}
			}
		}
		if kind == model.BackupTargetPersistentStorage {
			var issue error
			switch {
			case policy.Engine == model.BackupEngineLonghornSnapshot || !ok && backupworker.ServiceSnapshotCandidate(app):
				t := policy.Target
				if !ok {
					t = p.Target
					t.Engine = model.BackupEngineLonghornSnapshot
					t.ProtectionRequirement = model.BackupOnlineSnapshot
				}
				backend := policy.BackendID
				if !ok && s.store != nil {
					backend = s.store.DefaultBackupBackendID()
				}
				_, issue = s.protectedVolume(t, app.TenantID, app.ProjectID, app.ID, backend)
				if issue == nil {
					p.Capabilities = append(p.Capabilities, model.BackupOnlineSnapshot)
					p.ApprovedBackendID = backend
				}
			default:
				message, blocked := s.persistentStoragePostureMessage(app)
				if blocked {
					issue = backupworker.Block("backup_source_unverified", message, "Verify an authorized file source or select a dedicated volume.")
				} else {
					p.Capabilities = append(p.Capabilities, model.BackupEngineFileArchive)
					if p.Status == model.BackupPolicyStatusActive {
						p.Message = message
					}
				}
			}
			var b *backupworker.ProtectionError
			if errors.As(issue, &b) {
				p.Blocker = &b.Reason
				if p.Status == model.BackupPolicyStatusActive {
					p.Status, p.ProtectionState, p.Message = "blocked", "blocked", b.Reason.Message
				}
			}
		} else if policy.Engine == model.BackupEngineLonghornSnapshot && !backupworker.LonghornBackupEnabled() && policy.Enabled {
			p.Status, p.ProtectionState, p.Message = "blocked", "blocked", "Database snapshots are unavailable."
		}
		out = append(out, p)
	}
	return out
}

func preferredBackupPolicyForTarget(policies []model.BackupPolicy, targetType string) (model.BackupPolicy, bool) {
	filtered := make([]model.BackupPolicy, 0, len(policies))
	for _, policy := range policies {
		if policy.Target.Type == targetType {
			filtered = append(filtered, policy)
		}
	}
	return preferredBackupPolicy(filtered)
}

func preferredBackupPolicy(policies []model.BackupPolicy) (model.BackupPolicy, bool) {
	var selected model.BackupPolicy
	selectedPriority := -1
	for _, policy := range policies {
		priority := backupPolicyPosturePriority(policy)
		if priority > selectedPriority || priority == selectedPriority && backupPolicyPreferredOnTie(policy, selected) {
			selected = policy
			selectedPriority = priority
		}
	}
	return selected, selectedPriority >= 0
}

func backupPolicyPreferredOnTie(candidate, current model.BackupPolicy) bool {
	if candidate.LastSuccessfulAt != nil || current.LastSuccessfulAt != nil {
		if candidate.LastSuccessfulAt == nil {
			return false
		}
		if current.LastSuccessfulAt == nil {
			return true
		}
		if !candidate.LastSuccessfulAt.Equal(*current.LastSuccessfulAt) {
			return candidate.LastSuccessfulAt.After(*current.LastSuccessfulAt)
		}
	}
	if !candidate.UpdatedAt.Equal(current.UpdatedAt) {
		return candidate.UpdatedAt.After(current.UpdatedAt)
	}
	return candidate.ID < current.ID
}

func backupPolicyPosturePriority(policy model.BackupPolicy) int {
	if !policy.Enabled || policy.Status == model.BackupPolicyStatusDisabled {
		return 0
	}
	switch policy.Status {
	case model.BackupPolicyStatusActive:
		return 3
	case model.BackupPolicyStatusBlockedNoBackend, model.BackupPolicyStatusError:
		return 2
	default:
		return 1
	}
}
