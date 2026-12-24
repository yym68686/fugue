package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationexecution"
	"fugue/internal/storagecapacity"
	"fugue/internal/store/internal/apprelease"
	"fugue/internal/store/internal/billingpausepg"
	"fugue/internal/store/internal/projectroutepg"
)

// ProjectTransferSnapshot is for the controller only. The API exposes Plan,
// never the material needed to render workloads.
type ProjectTransferSnapshot struct {
	Plan     model.ProjectTransferPlan
	Apps     []model.App
	Services []model.BackingService
	uploads  []string
}

func (x *ProjectTransferSnapshot) block(code, id, next string) {
	x.Plan.Blockers = append(x.Plan.Blockers, model.ProjectTransferBlocker{Code: code, ResourceID: id, NextStep: next})
}

func (s *Store) AdminProjectTransfer(ctx context.Context, actor model.Principal, id string, req model.ProjectTransferRequest) (model.ProjectTransferPlan, error) {
	var empty model.ProjectTransferPlan
	if !actor.IsPlatformAdmin() || strings.TrimSpace(actor.ActorID) == "" || id == "" || req.SourceTenantID == "" || req.TargetTenantID == "" || req.SourceTenantID == req.TargetTenantID || (req.Confirm && len(req.PlanDigest) != 64) || (!req.Confirm && req.PlanDigest != "") {
		return empty, ErrInvalidInput
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	x, err := s.projectTransferSnapshot(ctx, tx, id, req.SourceTenantID, req.TargetTenantID, "")
	if err != nil {
		return empty, err
	}
	p := x.Plan
	if !req.Confirm {
		return p, nil
	}
	if err := validateTransferPlan(p, req.PlanDigest); err != nil {
		return empty, err
	}
	// Check the actual post-transfer billing projection before pausing anything.
	// The savepoint is always rolled back. Cutover repeats this under fresh locks.
	if _, err := tx.ExecContext(ctx, "SAVEPOINT transfer_preview"); err != nil {
		return empty, err
	}
	if err := s.transferOwnershipTx(ctx, tx, x); err != nil {
		return empty, err
	}
	if _, err := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT transfer_preview"); err != nil {
		return empty, err
	}
	main := x.Apps[0]
	op, err := s.insertQueuedOperationTx(ctx, tx, main, model.Operation{
		Type: model.OperationTypeProjectTransfer, AppID: main.ID, TenantID: p.SourceTenantID, RequestedByType: actor.ActorType, RequestedByID: actor.ActorID,
		SourceRuntimeID: main.Spec.RuntimeID, TargetRuntimeID: main.Spec.RuntimeID, ProjectTransfer: &p,
	}, operationCreatePolicy{}, time.Now().UTC())
	if err != nil {
		return empty, err
	}
	p.OperationID = op.ID
	event := mutationEvent([]model.Principal{actor}, "project.transfer.requested", "project", id, p.SourceTenantID)
	event.Metadata["target_tenant_id"] = p.TargetTenantID
	event.Metadata["operation_id"] = op.ID
	if err := s.commitMutation(ctx, tx, event); err != nil {
		return empty, err
	}
	return p, nil
}

func validateTransferPlan(p model.ProjectTransferPlan, expected string) error {
	if len(p.Blockers) > 0 {
		b := p.Blockers[0]
		return fmt.Errorf("%w: %s on %s: %s", ErrConflict, b.Code, b.ResourceID, b.NextStep)
	}
	if expected == "" || expected != p.PlanDigest {
		return fmt.Errorf("%w: project changed since preview, review a new plan", ErrConflict)
	}
	return nil
}

// Read all IDs in a consistent lock order before loading bindings. App operations
// and project edits serialize on the same rows. A later cutover re-reads all facts.
func transferIDs(ctx context.Context, tx *sql.Tx, query, id string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, query, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := []string{}
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		ids = append(ids, v)
	}
	return ids, rows.Err()
}

func (s *Store) projectTransferSnapshot(ctx context.Context, tx *sql.Tx, id, source, target, ownOp string) (ProjectTransferSnapshot, error) {
	x := ProjectTransferSnapshot{}
	ids := []string{source, target}
	slices.Sort(ids)
	for _, tenant := range ids {
		var status string
		if err := tx.QueryRowContext(ctx, `SELECT status FROM fugue_tenants WHERE id=$1 FOR UPDATE`, tenant).Scan(&status); err != nil {
			return x, mapDBErr(err)
		}
		if status != "active" {
			x.block("inactive_workspace", tenant, "Restore workspace access before transferring.")
		}
	}
	project, deleting, err := scanProjectWithDeleteRequest(tx.QueryRowContext(ctx, `SELECT id,tenant_id,name,slug,description,default_runtime_id,created_at,updated_at,delete_requested_at FROM fugue_projects WHERE id=$1 AND tenant_id=$2 FOR UPDATE`, id, source))
	if err != nil {
		return x, mapDBErr(err)
	}
	p := &x.Plan
	p.ProjectID, p.ProjectName, p.SourceTenantID, p.TargetTenantID = id, project.Name, source, target
	if p.Blockers == nil {
		p.Blockers = []model.ProjectTransferBlocker{}
	}
	if deleting != nil {
		x.block("project_deleting", id, "Resolve the pending deletion.")
	}
	p.AppIDs, err = transferIDs(ctx, tx, `SELECT id FROM fugue_apps WHERE project_id=$1 ORDER BY id FOR UPDATE`, id)
	if err != nil {
		return x, err
	}
	p.ServiceIDs, err = transferIDs(ctx, tx, `SELECT id FROM fugue_backing_services WHERE project_id=$1 ORDER BY id FOR UPDATE`, id)
	if err != nil {
		return x, err
	}
	if len(p.AppIDs) == 0 {
		x.block("no_application", id, "Transfer a project containing a managed application.")
	}
	if _, err := transferIDs(ctx, tx, `SELECT id FROM fugue_service_bindings WHERE app_id IN (SELECT id FROM fugue_apps WHERE project_id=$1) OR service_id IN (SELECT id FROM fugue_backing_services WHERE project_id=$1) ORDER BY id FOR UPDATE`, id); err != nil {
		return x, err
	}
	// Bind the approval to desired state, never to changing metrics or status.
	h := sha256.New()
	enc := json.NewEncoder(h)
	if err := enc.Encode([]any{project, target, p.AppIDs, p.ServiceIDs}); err != nil {
		return x, err
	}
	runtimes := map[string]bool{}
	if project.DefaultRuntimeID != "" {
		runtimes[project.DefaultRuntimeID] = true
	}
	for _, appID := range p.AppIDs {
		app, err := s.pgGetAppTx(ctx, tx, appID, false)
		if err != nil {
			return x, err
		}
		if app.TenantID != source || isDeletedApp(app) {
			x.block("app_ownership", appID, "Resolve deleted or inconsistent application ownership.")
		}
		spec := app.Spec
		if spec.PersistentStorage != nil || spec.Data != nil || spec.Workspace != nil || spec.VolumeReplication != nil {
			x.block("app_storage", appID, "Move persistent application storage separately before transfer.")
		}
		if spec.SSH != nil || app.Route != nil && app.Route.Hostname != "" || spec.Failover != nil {
			x.block("external_endpoint", appID, "Detach public routes, SSH and failover settings before transfer.")
		}
		if spec.RuntimeID == "" || app.Status.CurrentRuntimeID != "" && app.Status.CurrentRuntimeID != spec.RuntimeID {
			x.block("runtime_transition", appID, "Wait until desired and observed managed placement agree.")
		}
		runtimes[spec.RuntimeID] = true
		if held, err := pgRecoveryHeld(ctx, tx, appID); err != nil {
			return x, err
		} else if held {
			x.block("recovery_hold", appID, "Resolve the active recovery first.")
		}
		if held, err := billingpausepg.Held(ctx, tx, source, appID); err != nil {
			return x, err
		} else if held {
			x.block("billing_hold", appID, "Resolve the billing pause.")
		}
		for _, b := range app.Bindings {
			if b.TenantID != source || !slices.Contains(p.ServiceIDs, b.ServiceID) {
				x.block("external_binding", b.ID, "Keep both ends of every binding in this project.")
			}
		}
		for _, src := range []*model.AppSource{app.Source, app.OriginSource, app.BuildSource} {
			if src != nil && src.UploadID != "" && !slices.Contains(x.uploads, src.UploadID) {
				x.uploads = append(x.uploads, src.UploadID)
			}
		}
		if err := enc.Encode([]any{app.ID, app.Name, spec, app.Route, app.OriginSource, app.BuildSource, app.Bindings}); err != nil {
			return x, err
		}
		x.Apps = append(x.Apps, app)
	}
	for _, sid := range p.ServiceIDs {
		db, err := s.pgGetBackingServiceTx(ctx, tx, sid, false)
		if err != nil {
			return x, err
		}
		pg := db.Spec.Postgres
		if db.TenantID != source || db.OwnerAppID != "" && !slices.Contains(p.AppIDs, db.OwnerAppID) || db.Type != model.BackingServiceTypePostgres || db.Provisioner != model.BackingServiceProvisionerManaged || db.Status != model.BackingServiceStatusActive || pg == nil || pg.Instances != 1 || pg.Suspended || pg.FailoverTargetRuntimeID != "" || pg.ServiceName == "" {
			x.block("unsupported_service", sid, "Use an active single-instance managed PostgreSQL service without failover.")
		} else if pg.RuntimeID != "" {
			runtimes[pg.RuntimeID] = true
		}
		if held, err := billingpausepg.Held(ctx, tx, source, sid); err != nil {
			return x, err
		} else if held {
			x.block("billing_hold", sid, "Resolve the database billing pause.")
		}
		if err := enc.Encode([]any{db.ID, db.OwnerAppID, db.Name, db.Spec}); err != nil {
			return x, err
		}
		x.Services = append(x.Services, db)
	}
	for rid := range runtimes {
		visible, err := s.pgRuntimeVisibleToTenantTx(ctx, tx, rid, target)
		if err != nil {
			return x, err
		}
		if !visible {
			x.block("runtime_unavailable", rid, "Select a runtime available to the destination workspace.")
			continue
		}
		rt, err := s.pgGetRuntimeTx(ctx, tx, rid, false)
		if err != nil {
			return x, err
		}
		if rt.Type != model.RuntimeTypeManagedShared && rt.Type != model.RuntimeTypeManagedOwned || rt.Status != model.RuntimeStatusActive {
			x.block("unmanaged_runtime", rid, "Move the project to an active managed runtime first.")
		}
	}
	if err := x.checkTransferDependencies(ctx, tx, project, ownOp); err != nil {
		return x, err
	}
	p.PlanDigest = fmt.Sprintf("%x", h.Sum(nil))
	return x, nil
}

// Outside references must never silently gain access to another workspace.
// Historical operations, logs, billing records and backups remain with the
// tenant that created them. Only the current deployable resources follow.
func (x *ProjectTransferSnapshot) checkTransferDependencies(ctx context.Context, tx *sql.Tx, project model.Project, ownOp string) error {
	p := x.Plan
	rows, err := tx.QueryContext(ctx, `
WITH apps AS (SELECT id FROM fugue_apps WHERE project_id=$1),
dbs AS (SELECT id FROM fugue_backing_services WHERE project_id=$1)
SELECT code,id,action FROM (
 SELECT 'project_exists' AS code,id,'Choose a distinct project name in the target workspace.' AS action FROM fugue_projects WHERE tenant_id=$2 AND (slug=$3 OR lower(name)=lower($4))
 UNION ALL SELECT 'job_active',id,'Wait for the project job to finish.' FROM fugue_compute_jobs WHERE app_id IN (SELECT id FROM apps) AND finished_at IS NULL
 UNION ALL SELECT 'operation_active',id,'Wait for the active operation to finish.' FROM fugue_operations WHERE (app_id IN (SELECT id FROM apps) OR service_id IN (SELECT id FROM dbs)) AND id<>$5 AND status IN ('pending','running','waiting-agent')
 UNION ALL SELECT 'unbound_service',id,'Bind this service to its project application before transfer.' FROM dbs WHERE NOT EXISTS (SELECT 1 FROM fugue_service_bindings b WHERE b.service_id=dbs.id AND b.app_id IN (SELECT id FROM apps))
 UNION ALL SELECT 'external_binding',id,'Move both ends of each binding into the project.' FROM fugue_service_bindings WHERE (service_id IN (SELECT id FROM dbs) OR app_id IN (SELECT id FROM apps)) AND (tenant_id<>$6 OR service_id NOT IN (SELECT id FROM dbs) OR app_id NOT IN (SELECT id FROM apps))
 UNION ALL SELECT 'database_import',id,'Wait for database imports to finish.' FROM fugue_app_database_import_jobs WHERE app_id IN (SELECT id FROM apps) AND status IN ('pending','running','queued')
 UNION ALL SELECT 'database_restore',id,'Wait for restore to finish.' FROM fugue_backup_restore_runs WHERE project_id=$1 AND status IN ('pending','running','queued')
 UNION ALL SELECT 'backup_policy',id,'Detach workspace backup policies before moving the project.' FROM fugue_backup_policies WHERE project_id=$1 OR target_project_id=$1 OR app_id IN (SELECT id FROM apps) OR target_app_id IN (SELECT id FROM apps)
 UNION ALL SELECT 'runtime_reservation',runtime_id,'Release the dedicated runtime reservation.' FROM fugue_project_runtime_reservations WHERE project_id=$1
 UNION ALL SELECT 'automation_policy',id,'Resolve workspace automation policies before transfer.' FROM fugue_automation_policies WHERE project_id=$1
 UNION ALL SELECT 'external_storage',id,'Separate the workspace data store.' FROM fugue_data_workspaces WHERE project_id=$1
 UNION ALL SELECT 'object_store',id,'Separate the project object store.' FROM fugue_object_stores WHERE project_id=$1
 UNION ALL SELECT 'external_domain',hostname,'Detach application domains.' FROM fugue_app_domains WHERE app_id IN (SELECT id FROM apps)
 UNION ALL SELECT 'external_dns',id,'Detach project DNS zones.' FROM fugue_dns_zones WHERE project_id=$1
 UNION ALL SELECT 'external_edge',id,'Detach static edge registrations.' FROM fugue_static_edge_registrations WHERE project_id=$1
 UNION ALL SELECT 'mail_binding',app_id,'Suspend or migrate the mail binding.' FROM fugue_app_mail_bindings WHERE app_id IN (SELECT id FROM apps)
 UNION ALL SELECT 'ssh_identity',app_id,'Retire managed SSH access before transfer.' FROM fugue_app_ssh_identities WHERE app_id IN (SELECT id FROM apps)
 UNION ALL SELECT 'shared_image',i.id,'Separate the image used by another app.' FROM fugue_images i WHERE i.app_id IN (SELECT id FROM apps) AND (EXISTS (SELECT 1 FROM fugue_images d WHERE d.tenant_id=$2 AND d.image_ref=i.image_ref AND d.canonical_digest=i.canonical_digest) OR EXISTS (SELECT 1 FROM fugue_apps a WHERE a.tenant_id=$6 AND a.project_id<>$1 AND a.spec_json->>'image'=i.image_ref))
) conflicts ORDER BY code,id`, project.ID, p.TargetTenantID, project.Slug, project.Name, ownOp, p.SourceTenantID)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var b model.ProjectTransferBlocker
		if err := rows.Scan(&b.Code, &b.ResourceID, &b.NextStep); err != nil {
			return err
		}
		x.Plan.Blockers = append(x.Plan.Blockers, b)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, upload := range x.uploads {
		var exclusive bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_source_uploads WHERE id=$1 AND tenant_id=$2)
        AND NOT EXISTS (SELECT 1 FROM fugue_apps WHERE project_id<>$3 AND (source_json->>'upload_id'=$1 OR source_json->'build_source'->>'upload_id'=$1 OR source_json->'origin_source'->>'upload_id'=$1))`, upload, p.SourceTenantID, p.ProjectID).Scan(&exclusive); err != nil {
			return err
		}
		if !exclusive {
			x.block("source_not_exclusive", upload, "Create an independent source upload for the project.")
		}
	}
	return nil
}

func (s *Store) transferAttempt(ctx context.Context, tx *sql.Tx, expected model.Operation) (ProjectTransferSnapshot, error) {
	var x ProjectTransferSnapshot
	op, err := s.pgGetOperationTx(ctx, tx, expected.ID, true)
	if err != nil {
		return x, err
	}
	p := op.ProjectTransfer
	if !operationexecution.OwnsAttempt(expected, op) || op.Type != model.OperationTypeProjectTransfer || p == nil || p.SourceTenantID != op.TenantID || p.TargetTenantID == p.SourceTenantID || len(p.AppIDs) == 0 || p.AppIDs[0] != op.AppID || expected.ProjectTransfer == nil || p.PlanDigest != expected.ProjectTransfer.PlanDigest {
		return x, ErrConflict
	}
	x, err = s.projectTransferSnapshot(ctx, tx, p.ProjectID, p.SourceTenantID, p.TargetTenantID, op.ID)
	if err != nil {
		return x, err
	}
	return x, validateTransferPlan(x.Plan, p.PlanDigest)
}

func (s *Store) LoadProjectTransfer(ctx context.Context, op model.Operation) (ProjectTransferSnapshot, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ProjectTransferSnapshot{}, err
	}
	defer tx.Rollback()
	return s.transferAttempt(ctx, tx, op)
}

// Ownership, recording the completed transfer and scheduling target deployments
// have a single commit point. There is no intermediate tenant with a partial app.
func (s *Store) CommitProjectTransfer(ctx context.Context, op model.Operation) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	x, err := s.transferAttempt(ctx, tx, op)
	if err != nil {
		return err
	}
	if err := s.transferOwnershipTx(ctx, tx, x); err != nil {
		return err
	}
	now := time.Now().UTC()
	p := x.Plan
	op.Status, op.TenantID, op.ResultMessage = model.OperationStatusCompleted, p.TargetTenantID, "Project ownership transferred and destination deployments scheduled"
	op.UpdatedAt, op.CompletedAt = now, &now
	op.OperationWait = model.OperationWait{}
	if err := s.pgUpdateOperationTx(ctx, tx, op); err != nil {
		return err
	}
	for _, a := range x.Apps {
		app, err := s.pgGetAppTx(ctx, tx, a.ID, false)
		if err != nil {
			return err
		}
		deploy := transferDeployment(app, op)
		// The source has been drained and the destination has no workload.
		// Preserve the requested replica count on the queued deploy, but do
		// not let source serving state make that deploy look like a no-op.
		app.Spec.Replicas = 0
		app.Status.CurrentReplicas = 0
		app.Status.CurrentRuntimeID = ""
		app.Status.CurrentReleaseStartedAt = nil
		app.Status.CurrentReleaseReadyAt = nil
		app.Status.ObservedAt = nil
		if _, err := s.insertQueuedOperationTx(ctx, tx, app, deploy, operationCreatePolicy{}, now); err != nil {
			return err
		}
	}
	actor := model.Principal{ActorType: op.RequestedByType, ActorID: op.RequestedByID}
	for _, tenant := range []string{p.SourceTenantID, p.TargetTenantID} {
		ev := mutationEvent([]model.Principal{actor}, "project.transferred", "project", p.ProjectID, tenant)
		ev.Metadata["source_tenant_id"] = p.SourceTenantID
		ev.Metadata["target_tenant_id"] = p.TargetTenantID
		ev.Metadata["operation_id"] = op.ID
		if err := s.pgAppendAuditEventTx(ctx, tx, *ev); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func transferDeployment(app model.App, op model.Operation) model.Operation {
	return model.Operation{
		Type: model.OperationTypeDeploy, TenantID: app.TenantID, AppID: app.ID,
		TargetRuntimeID: app.Spec.RuntimeID, RequestedByType: op.RequestedByType, RequestedByID: op.RequestedByID,
		DesiredSpec: &app.Spec, DesiredSource: app.BuildSource, DesiredOriginSource: app.OriginSource,
	}
}

func (s *Store) transferOwnershipTx(ctx context.Context, tx *sql.Tx, x ProjectTransferSnapshot) error {
	p := x.Plan
	now := time.Now().UTC()
	if _, _, _, err := s.pgAccrueTenantBillingTx(ctx, tx, p.SourceTenantID, now); err != nil {
		return err
	}
	billing, before, idx, err := s.pgAccrueTenantBillingTx(ctx, tx, p.TargetTenantID, now)
	if err != nil {
		return err
	}
	if before.ResourceLedger[p.TargetTenantID].Account {
		return storagecapacity.AccountUnavailable("a cross-workspace transfer needs a reviewed storage and image budget")
	}
	current := addResourceSpec(tenantManagedCommittedResourcesForBillingWithIndex(&before, idx, billing), tenantRecoveryReservedResources(&before, p.TargetTenantID))
	currentRate := tenantPublicRuntimeOutgoingHourlyRateMicroCentsWithIndex(&before, idx, p.TargetTenantID)
	const apps = `(SELECT id FROM fugue_apps WHERE project_id=$1)`
	const images = `(SELECT id FROM fugue_images WHERE app_id IN ` + apps + `)`
	if err := projectroutepg.TransferProjectTx(ctx, tx, p.ProjectID, p.SourceTenantID, p.TargetTenantID); err != nil {
		return err
	}
	if err := apprelease.TransferProjectTx(ctx, tx, p.ProjectID, p.SourceTenantID, p.TargetTenantID); err != nil {
		return err
	}
	updates := []string{
		`UPDATE fugue_projects SET tenant_id=$3,updated_at=now() WHERE id=$1 AND tenant_id=$2`,
		`UPDATE fugue_service_bindings SET tenant_id=$3,updated_at=now() WHERE app_id IN ` + apps + ` AND tenant_id=$2`,
		`UPDATE fugue_backing_services SET tenant_id=$3,updated_at=now() WHERE project_id=$1 AND tenant_id=$2`,
		`UPDATE fugue_apps SET tenant_id=$3,updated_at=now() WHERE project_id=$1 AND tenant_id=$2`,
	}
	for _, table := range []string{"fugue_app_image_trackings", "fugue_image_locations", "fugue_images"} {
		updates = append(updates, `UPDATE `+table+` SET tenant_id=$3 WHERE tenant_id=$2 AND app_id IN `+apps)
	}
	for _, table := range []string{"fugue_image_aliases", "fugue_image_pins", "fugue_image_replicas", "fugue_image_replication_tasks"} {
		updates = append(updates, `UPDATE `+table+` SET tenant_id=$3 WHERE tenant_id=$2 AND image_id IN `+images)
	}
	for _, query := range updates {
		if _, err := tx.ExecContext(ctx, query, p.ProjectID, p.SourceTenantID, p.TargetTenantID); err != nil {
			return mapDBErr(err)
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE fugue_app_database_access_grants SET status='revoked',revoked_at=now(),updated_at=now() WHERE app_id IN `+apps+` AND tenant_id=$2 AND status='active'`, p.ProjectID, p.SourceTenantID); err != nil {
		return err
	}
	for _, upload := range x.uploads {
		result, err := tx.ExecContext(ctx, `UPDATE fugue_source_uploads SET tenant_id=$3,download_token=$4,updated_at=now() WHERE id=$1 AND tenant_id=$2`, upload, p.SourceTenantID, p.TargetTenantID, rand.Text())
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return ErrConflict
		}
	}
	after, err := s.pgLoadTenantBillingStateTx(ctx, tx, p.TargetTenantID)
	if err != nil {
		return err
	}
	nextIdx := newBillingStateIndex(&after)
	next := addResourceSpec(tenantManagedCommittedResourcesForBillingWithIndex(&after, nextIdx, billing), tenantRecoveryReservedResources(&after, p.TargetTenantID))
	nextRate := tenantPublicRuntimeOutgoingHourlyRateMicroCentsWithIndex(&after, nextIdx, p.TargetTenantID)
	return validateTenantOperationBilling(billing, current, next, currentRate, nextRate)
}

// The queue has one anchor per transfer. Extend the existing in-flight gate
// to every participating app, including apps other than that anchor.
const transferCoversAppSQL = `type='project-transfer' AND desired_source_json->'project_transfer'->'app_ids' ? $1`
const projectTransferActiveSQL = `type='project-transfer' AND desired_source_json->'project_transfer'->>'project_id'=$1 AND status IN ('pending','running','waiting-agent')`

// Call after locking the parent in a separate statement. A concurrent admission
// takes FOR UPDATE and commits its operation before this read can proceed.
func rejectProjectTransferTx(ctx context.Context, tx *sql.Tx, projectID string) error {
	var active bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_operations WHERE `+projectTransferActiveSQL+`)`, projectID).Scan(&active)
	if err != nil {
		return err
	}
	if active {
		return ErrConflict
	}
	return nil
}

func appMutationHeldTx(ctx context.Context, tx *sql.Tx, appID string) (bool, error) {
	var active bool
	// A first deploy has an uncommitted binding before storage appears
	// in the app spec. All writers honor it through this same app gate.
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_app_recoveries WHERE app_id=$1 AND active)
 OR EXISTS(SELECT 1 FROM fugue_operations WHERE (`+transferCoversAppSQL+` OR (app_id=$1 AND type='`+model.OperationTypeAppStorageCapacity+`')) AND status IN ('pending','running','waiting-agent'))
 OR EXISTS(SELECT 1 FROM fugue_storage_bindings WHERE app_id=$1 AND state='preparing')`, appID).Scan(&active)
	return active, err
}
