package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationexecution"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

// The transfer operation owns the source workloads until the sole database
// commit. A controller restart resumes the same operation and physical receipts.
// A stale controller never clears another attempt's write fence.
func (s *Service) executeProjectTransfer(parent context.Context, op model.Operation) (result error) {
	ctx, cancel := context.WithTimeout(parent, 45*time.Minute)
	defer cancel()
	x, err := s.Store.LoadProjectTransfer(ctx, op)
	if err != nil {
		return err
	}
	c, err := s.kubeClient()
	if err != nil {
		return err
	}
	src, dst := runtime.NamespaceForTenant(x.Plan.SourceTenantID), runtime.NamespaceForTenant(x.Plan.TargetTenantID)
	if src == dst {
		return fmt.Errorf("source and destination share a namespace")
	}
	if len(x.Services) > 0 && (!s.Config.PostgresColdDirectEnabled || s.Config.ControlPlaneNamespace == "") {
		return fmt.Errorf("transfer requires authenticated PostgreSQL copy and managed database isolation")
	}
	if ok, err := c.getNamespace(ctx, dst); err != nil {
		return err
	} else if !ok {
		if _, err := c.doRequest(ctx, http.MethodPost, "/api/v1/namespaces", "application/json", map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]string{"name": dst}}, nil); err != nil {
			return err
		}
	}
	for _, app := range x.Apps {
		name := runtime.ManagedAppResourceName(app)
		live, found, err := c.getManagedApp(ctx, src, name)
		if err != nil {
			return err
		}
		if !found || live.Metadata.UID == "" || live.Metadata.DeletionTimestamp != "" || live.Spec.AppID != app.ID || live.Spec.TenantID != app.TenantID {
			return fmt.Errorf("source application identity changed for %s", app.ID)
		}
		if _, exists, err := c.getManagedApp(ctx, dst, name); err != nil {
			return err
		} else if exists {
			return fmt.Errorf("destination application %s already exists", name)
		}
		if _, exists, err := c.getRawDeployment(ctx, dst, name); err != nil {
			return err
		} else if exists {
			return fmt.Errorf("destination deployment %s already exists", name)
		}
	}
	databases := make([]*transferDatabase, 0, len(x.Services))
	for _, db := range x.Services {
		move, err := s.prepareTransferDatabase(ctx, c, op, x, db, src, dst)
		if err != nil {
			return fmt.Errorf("prepare transfer of database %s: %w", db.ID, err)
		}
		databases = append(databases, move)
	}
	// A successful scheduler decision and a mounted, empty primary must
	// precede the first source mutation, even for delayed-binding storage.
	if len(databases) > 0 {
		s.updateManagedPostgresTransitionProgress(op.ID, "Checking and reserving destination volumes before stopping source workloads")
		if err := s.reserveTransferStorage(ctx, c, op, databases); err != nil {
			return fmt.Errorf("prepare destination storage: %w", err)
		}
	}
	if _, err := s.Store.LoadProjectTransfer(ctx, op); err != nil {
		return err
	}
	defer func() {
		if result == nil || parent.Err() != nil {
			return
		}
		// The commit response can be lost. Prove that this attempt is still
		// the source owner before undoing any fence.
		cleanup, stop := context.WithTimeout(context.Background(), 2*time.Minute)
		defer stop()
		if err := s.checkTransferOwner(op); err != nil {
			result = errors.Join(result, fmt.Errorf("cannot establish source ownership for rollback: %w", err))
			return
		}
		var rollback error
		for _, move := range databases {
			rollback = errors.Join(rollback, move.releaseSource(cleanup, c, op))
		}
		if rollback != nil {
			result = errors.Join(result, rollback)
			return
		}
		controls, err := s.Store.AppRuntimeControlStates(cleanup, x.Apps)
		if err != nil {
			result = errors.Join(result, err)
			return
		}
		for _, app := range x.Apps {
			control, ok := controls[app.ID]
			if !ok || control.TenantAccessHeld || control.BillingPausePhase != "" {
				continue
			}
			if err := s.checkTransferOwner(op); err != nil {
				result = errors.Join(result, err)
				return
			}
			result = errors.Join(result, setTransferPause(cleanup, c, src, app, op.ID, false))
		}
	}()
	s.updateManagedPostgresTransitionProgress(op.ID, "Stopping source workloads before workspace transfer")
	for _, app := range x.Apps {
		if err := s.checkTransferOwner(op); err != nil {
			return err
		}
		if err := s.drainTransferApp(ctx, c, src, app, op.ID); err != nil {
			return fmt.Errorf("drain application %s: %w", app.ID, err)
		}
	}
	for _, move := range databases {
		if err := s.checkTransferOwner(op); err != nil {
			return err
		}
		if err := s.copyTransferDatabase(ctx, c, op, move); err != nil {
			return fmt.Errorf("verify transfer of database %s: %w", move.state.ServiceID, err)
		}
	}
	for _, app := range x.Apps {
		if err := verifyTransferStopped(ctx, c, src, app); err != nil {
			return err
		}
	}
	for _, move := range databases {
		// A fenced CNPG instance can no longer advertise its system ID.
		// Re-read the stopped writer before the single ownership commit.
		st := move.state
		if err := s.verifyColdSourceIdentity(ctx, c, move.src, st); err != nil {
			return err
		}
		ev, err := coldSourceEvidence(ctx, c, move.src, st.SourcePVC)
		if err != nil {
			return fmt.Errorf("verify stopped transfer source: %w", err)
		}
		if ev.SystemID != st.SystemID || ev.FileDigest != st.FileDigest || ev.ControlDigest != st.ControlDigest {
			return fmt.Errorf("source database changed during transfer")
		}
		if err := move.verifyCutover(ctx, c, op); err != nil {
			return err
		}
	}
	if err := s.Store.CommitProjectTransfer(ctx, op); err != nil {
		return fmt.Errorf("commit project transfer: %w", err)
	}
	// The regular watchers also converge these resources if interrupted here.
	// Never translate a post-commit cleanup error into a source rollback.
	for _, move := range databases {
		if err := s.finishDatabaseTransfer(ctx, c, move); err != nil && s.Logger != nil {
			s.Logger.Printf("project transfer %s awaiting database reconciliation for %s: %v", op.ID, move.state.ServiceID, err)
		}
	}
	for _, app := range x.Apps {
		live, found, err := c.getManagedApp(ctx, src, runtime.ManagedAppResourceName(app))
		if err == nil && found {
			moved := app
			moved.TenantID = x.Plan.TargetTenantID
			err = s.retireTransferredApp(ctx, c, src, live, app, moved)
		}
		if err != nil && s.Logger != nil {
			s.Logger.Printf("project transfer %s awaiting source retirement for %s: %v", op.ID, app.ID, err)
		}
	}
	return nil
}

func (s *Service) checkTransferOwner(op model.Operation) error {
	current, err := s.Store.GetOperation(op.ID)
	if err != nil {
		return err
	}
	if !operationexecution.OwnsAttempt(op, current) || current.ProjectTransfer == nil || current.ProjectTransfer.PlanDigest != op.ProjectTransfer.PlanDigest {
		return store.ErrConflict
	}
	project, err := s.Store.GetProject(op.ProjectTransfer.ProjectID)
	if err != nil {
		return err
	}
	if project.TenantID != op.TenantID {
		return store.ErrConflict
	}
	return nil
}

func (s *Service) drainTransferApp(ctx context.Context, c *kubeClient, ns string, app model.App, opID string) error {
	target := store.BillingPauseTarget{BillingWorkloadPause: model.BillingWorkloadPause{ID: app.ID}, TenantID: app.TenantID}
	pods, err := c.listPodsBySelector(ctx, ns, billingPauseAppSelector(target))
	if err != nil {
		return err
	}
	nodes := observeBillingPausePods(pods).Nodes
	if err := setTransferPause(ctx, c, ns, app, opID, true); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	for {
		err := verifyTransferStopped(ctx, c, ns, app)
		if err == nil {
			ready, err := billingPauseNodesReady(ctx, c, nodes)
			if err != nil {
				return err
			}
			if !ready {
				return fmt.Errorf("source worker node readiness is unproven")
			}
			return nil
		}
		if !errors.Is(err, errTransferDraining) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

var errTransferDraining = errors.New("source workloads are not stopped")

func verifyTransferStopped(ctx context.Context, c *kubeClient, ns string, app model.App) error {
	target := store.BillingPauseTarget{BillingWorkloadPause: model.BillingWorkloadPause{ID: app.ID}, TenantID: app.TenantID}
	stopped, err := billingPauseAppDeploymentsStopped(ctx, c, ns, target)
	if err != nil {
		return err
	}
	pods, err := c.listPodsBySelector(ctx, ns, billingPauseAppSelector(target))
	if err != nil {
		return err
	}
	if !stopped || observeBillingPausePods(pods).Running {
		return errTransferDraining
	}
	return nil
}

// Only the old ManagedApp is retired. Do not call deleteManagedAppResources:
// that path also tears down database resources and persistent volumes.
func (s *Service) retireTransferredApp(ctx context.Context, c *kubeClient, ns string, live runtime.ManagedAppObject, old, current model.App) error {
	if old.ID == "" || old.ID != current.ID || old.TenantID == "" || current.TenantID == "" || old.TenantID == current.TenantID ||
		live.Spec.AppID != old.ID || live.Spec.TenantID != old.TenantID || live.Metadata.UID == "" || live.Metadata.ResourceVersion == "" ||
		live.Metadata.Name != runtime.ManagedAppResourceName(old) || ns != runtime.NamespaceForTenant(old.TenantID) || ns == runtime.NamespaceForTenant(current.TenantID) {
		return fmt.Errorf("managed application ownership mismatch")
	}
	if live.Metadata.DeletionTimestamp != "" {
		return nil
	}
	if err := verifyTransferStopped(ctx, c, ns, old); err != nil {
		return err
	}
	return c.deleteObjectWithUID(ctx, managedAppAPIPath(url.PathEscape(ns), url.PathEscape(live.Metadata.Name)), live.Metadata.UID, live.Metadata.ResourceVersion)
}

// The previous count is kept on the exact object being stopped. This survives a
// controller restart, including an interrupted pause of a multi-workload app.
const transferPauseAnnotation = "fugue.pro/project-transfer-pause"

func setTransferPause(ctx context.Context, c *kubeClient, ns string, app model.App, opID string, pause bool) error {
	if opID == "" || app.ID == "" || app.TenantID == "" || ns != runtime.NamespaceForTenant(app.TenantID) {
		return fmt.Errorf("invalid source identity for transfer pause")
	}
	target := store.BillingPauseTarget{BillingWorkloadPause: model.BillingWorkloadPause{ID: app.ID}, TenantID: app.TenantID}
	names, err := c.listNamespacedResourceNames(ctx, "/apis/apps/v1/namespaces/"+url.PathEscape(ns)+"/deployments", billingPauseAppSelector(target))
	if err != nil {
		return err
	}
	for _, name := range names {
		dep, found, err := c.getDeployment(ctx, ns, name)
		if err != nil {
			return err
		}
		m := dep.Metadata
		if !found || m.UID == "" || m.ResourceVersion == "" || m.DeletionTimestamp != "" || m.Namespace != ns || m.Name != name ||
			m.Labels[runtime.FugueLabelAppID] != app.ID || m.Labels[runtime.FugueLabelTenantID] != app.TenantID ||
			m.Labels[runtime.FugueLabelBackingServiceID] != "" || dep.Spec.Replicas == nil {
			return fmt.Errorf("source deployment %s changed during transfer", name)
		}
		count := *dep.Spec.Replicas
		saved := m.Annotations[transferPauseAnnotation]
		prefix := opID + ":" + m.UID + ":"
		var mark any
		if saved != "" {
			old, err := strconv.Atoi(strings.TrimPrefix(saved, prefix))
			if !strings.HasPrefix(saved, prefix) || err != nil || old < 1 || old > app.Spec.Replicas || count != 0 {
				return fmt.Errorf("source deployment %s has a conflicting pause", name)
			}
			if pause {
				continue
			}
			count = old
		} else {
			if !pause || count == 0 {
				continue
			}
			if count < 0 || count > app.Spec.Replicas {
				return fmt.Errorf("source deployment %s replica count exceeds the approved application", name)
			}
			mark = prefix + strconv.Itoa(count)
			count = 0
		}
		body := map[string]any{
			"metadata": map[string]any{"uid": m.UID, "resourceVersion": m.ResourceVersion, "annotations": map[string]any{transferPauseAnnotation: mark}},
			"spec":     map[string]int{"replicas": count},
		}
		if _, err := c.doRequest(ctx, http.MethodPatch, deploymentAPIPath(ns, name), "application/merge-patch+json", body, nil); err != nil {
			return err
		}
	}
	return nil
}
