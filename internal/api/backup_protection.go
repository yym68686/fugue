package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"fugue/internal/backuprestore"
	"fugue/internal/backupworker"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/store"
)

func (s *Server) protectedVolume(t model.BackupTarget, tenant, project, appID, backendID string) (model.BackupTarget, error) {
	if t.ProtectionRequirement == model.BackupOfflineFiles {
		return t, backupworker.Block("backup_writer_unfenced", "No verified offline copy is available.", "Keep the current service running until offline copying is supported.")
	}
	if !backupworker.ServiceSnapshotsEnabled() {
		return t, backupworker.SnapshotUnsupported()
	}
	app, err := s.store.GetApp(appID)
	if err != nil || app.ID != appID || app.TenantID != tenant || app.ProjectID != project {
		return t, backupworker.SourceChanged()
	}
	backend, err := s.store.GetBackupBackend(backendID, tenant, false)
	if err != nil || backendID == "" || backend.ID != backendID || backend.TenantID != "" && backend.TenantID != tenant {
		return t, backupworker.RepositoryUnavailable()
	}
	t.RuntimeID = firstNonEmptyString(t.RuntimeID, app.Spec.RuntimeID)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	return s.backupLonghornEngine().EnrollService(ctx, app, t, backend)
}

func backupFingerprint(input any) string {
	data, _ := json.Marshal(input)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func requestKey(r *http.Request, kind string) (string, error) {
	raw := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if raw == "" {
		return "", nil
	}
	if len(raw) > 200 || len(r.Header.Values("Idempotency-Key")) != 1 {
		return "", store.ErrInvalidInput
	}
	p := mustPrincipal(r)
	return backupFingerprint([]string{kind, p.TenantID, p.ActorType, p.ActorID, raw}), nil
}

func (s *Server) enqueueBackup(r *http.Request, run model.BackupRun) (model.BackupRun, error) {
	var err error
	if !backupProjectVisible(mustPrincipal(r), firstNonEmptyString(run.ProjectID, run.Target.ProjectID)) {
		return run, store.ErrNotFound
	}
	if run.RequestKey, err = requestKey(r, "backup"); err != nil {
		return run, err
	}
	if run.RequestKey != "" {
		run.RequestHash = backupFingerprint(run)
	}
	if run.Target.Type == model.BackupTargetPersistentStorage {
		run.Target, _, err = backupworker.ResolveEngine(run.Target, run.Target.Engine, run.Target.RemoteSnapshotRequired)
		if err != nil {
			return run, store.ErrInvalidInput
		}
		if run.Target.ProtectionRequirement != "" {
			if run.PolicyID == "" || run.Target.SourceRevision == "" {
				return run, backupworker.SourceChanged()
			}
			if run.Target, err = s.protectedVolume(run.Target, run.TenantID, run.ProjectID, run.AppID, run.BackendID); err != nil {
				return run, err
			}
		}
	}
	return s.store.CreateBackupRun(run)
}

func (s *Server) writeBackupError(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrRetentionReview) {
		err = backupworker.Block("backup_retention_review_required", "The proposed retention change requires a new review.", "Preview the affected recovery points and submit the reviewed digest.")
	}
	var b *backupworker.ProtectionError
	if errors.As(err, &b) {
		httpx.WriteJSON(w, http.StatusConflict, map[string]any{"error": b.Error(), "code": b.Reason.Code, "blocker": b.Reason})
		return
	}
	s.writeStoreError(w, err)
}

func (s *Server) handleGetBackupRestoreRun(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.restore") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.restore scope")
		return
	}
	run, err := s.store.GetBackupRestoreRun(r.PathValue("id"), principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if !backupProjectVisible(principal, run.ProjectID) {
		s.writeStoreError(w, store.ErrNotFound)
		return
	}
	if run.AppID != "" && !principal.IsPlatformAdmin() {
		app, err := s.store.GetApp(run.AppID)
		if err != nil || app.TenantID != run.TenantID || app.ProjectID != run.ProjectID {
			s.writeStoreError(w, store.ErrNotFound)
			return
		}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"run": run})
}

func (s *Server) submitIsolatedRestore(w http.ResponseWriter, r *http.Request, p model.Principal, plan model.BackupRestorePlan, req backupRestoreRunRequest) {
	key, err := requestKey(r, "restore")
	if err != nil || key == "" {
		httpx.WriteError(w, http.StatusBadRequest, "a valid Idempotency-Key is required")
		return
	}
	if plan.ExecutionVersion != backuprestore.Version || req.ExecutionVersion != plan.ExecutionVersion ||
		plan.Mode != model.BackupRestoreModeClone || req.ConfirmReplace || req.PlanDigest == "" ||
		req.PlanDigest != plan.PlanDigest || plan.CreatedByID != p.ActorID || plan.CreatedByType != p.ActorType {
		s.writeBackupError(w, backupworker.Block("restore_plan_stale", "This request does not match an isolated preview.", "Request a new isolated preview."))
		return
	}
	run, err := s.store.CreateBackupRestoreRun(model.BackupRestoreRun{
		PlanID: plan.ID, Mode: plan.Mode, ExecutionVersion: plan.ExecutionVersion, PlanDigest: req.PlanDigest,
		RequestKey: key, BudgetBytes: backuprestore.EnabledBudget(), RequestedByType: p.ActorType, RequestedByID: p.ActorID,
	})
	if errors.Is(err, store.ErrRestorePlanStale) {
		err = backupworker.Block("restore_plan_stale", "The authorized recovery point or target changed.", "Request a new preview.")
	}
	if errors.Is(err, store.ErrRestoreOverlapCapacity) {
		err = backupworker.Block("restore_overlap_capacity_required", "Isolated capacity is unavailable.", "Wait for existing drills to finish.")
	}
	if err != nil {
		s.writeBackupError(w, err)
		return
	}
	s.appendAudit(p, "backup.restore.drill", "backup_restore_run", run.ID, run.TenantID, map[string]string{"plan_id": plan.ID, "artifact_id": run.ArtifactID})
	httpx.WriteJSON(w, http.StatusAccepted, map[string]any{"run": run})
}

func authorizeBackupWorkspace(w http.ResponseWriter, p model.Principal) bool {
	if p.IsPlatformAdmin() || p.ProjectID == "" {
		return true
	}
	httpx.WriteError(w, http.StatusForbidden, "workspace backup permission required")
	return false
}

func backupProjectVisible(p model.Principal, project string) bool {
	return p.IsPlatformAdmin() || p.ProjectID == "" || p.ProjectID == project
}
func backupProjectFilter(p model.Principal, project string) string {
	if !p.IsPlatformAdmin() && p.ProjectID != "" {
		return p.ProjectID
	}
	return strings.TrimSpace(project)
}
func visibleBackupRun(p model.Principal, run model.BackupRun) model.BackupRun {
	if !p.IsPlatformAdmin() {
		run.LeaseOwner, run.LockedUntil, run.HeartbeatAt = "", nil, nil
		if run.ErrorMessage != "" {
			run.ErrorMessage = "Backup did not complete. Check the target protection status."
		}
	}
	return run
}
func visibleArtifact(p model.Principal, a model.BackupArtifact) model.BackupArtifact {
	if !p.IsPlatformAdmin() {
		a.Manifest = model.BackupManifest{Kind: a.Manifest.Kind, Version: a.Manifest.Version, Format: a.Manifest.Format, Target: a.Target, RunID: a.RunID, CreatedAt: a.Manifest.CreatedAt}
		a.ObjectKey, a.ManifestObjectKey = "", ""
	}
	return a
}
func visibleArtifacts(p model.Principal, items []model.BackupArtifact) []model.BackupArtifact {
	for i := range items {
		items[i] = visibleArtifact(p, items[i])
	}
	return items
}
func addBackupActions(principal model.Principal, p *model.BackupPosture) {
	if principal.IsPlatformAdmin() || principal.HasScope("backup.write") {
		if p.Status == model.BackupPolicyStatusActive && p.PolicyID != "" {
			p.Actions = append(p.Actions, "backup")
		}
		for _, capability := range p.Capabilities {
			if capability == model.BackupOnlineSnapshot {
				p.Actions = append(p.Actions, "configure")
			}
		}
	}
	if !principal.IsPlatformAdmin() && !principal.HasScope("backup.write") {
		p.ApprovedBackendID = ""
	}
	if p.Target.Type == model.BackupTargetPersistentStorage && p.RecoveryArtifactID != "" && (principal.IsPlatformAdmin() || principal.HasScope("backup.restore")) {
		p.Actions = append(p.Actions, "preview_clone")
		if backuprestore.EnabledBudget() > 0 {
			p.Actions = append(p.Actions, "execute_clone")
		}
	}
}

func (s *Server) handlePreviewBackupRetention(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	if !p.IsPlatformAdmin() && !p.HasScope("backup.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing backup.write scope")
		return
	}
	current, err := s.store.GetBackupPolicy(r.PathValue("id"), p.TenantID, p.IsPlatformAdmin())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if !backupProjectVisible(p, current.ProjectID) || s.authorizeTenantBackupPolicy(p, current) != nil {
		s.writeStoreError(w, store.ErrNotFound)
		return
	}
	var proposed model.BackupRetentionPolicy
	if err = httpx.DecodeJSON(r, &proposed); err != nil || proposed.Mode == "" || current.Target.Type == model.BackupTargetControlPlaneDatabase {
		httpx.WriteError(w, http.StatusBadRequest, "explicit application retention mode required")
		return
	}
	proposed, err = model.ResolveRetention(&current, 0, proposed)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	review, err := s.store.ReviewBackupRetention(r.Context(), current, proposed)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, review)
}
