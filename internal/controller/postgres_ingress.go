package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"time"

	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"fugue/internal/appmanageddb"
	"fugue/internal/model"
	"fugue/internal/pgisolation"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

// Drain a bounded set of recent requests without listing other databases or
// touching their workloads. The same reconciler enforces ownership and holds.
func (s *Service) reconcilePostgresHandoffs(ctx context.Context) error {
	pending, err := s.Store.PendingPostgresHandoffs(ctx, time.Now())
	if err != nil || len(pending) == 0 {
		return err
	}
	client, err := s.kubeClient()
	if err != nil {
		return err
	}
	var failures []error
	for _, hint := range pending {
		if err := ctx.Err(); err != nil {
			return err
		}
		db, err := s.Store.GetBackingService(hint.ServiceID)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if db.TenantID != hint.TenantID || db.Spec.Postgres == nil || db.Spec.Postgres.ServiceName == "" {
			continue
		}
		if err := s.reconcileLivePostgresAuditItem(ctx, client, runtime.NamespaceForTenant(db.TenantID), db.Spec.Postgres.ServiceName, hint.ClusterUID, db.ID); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

// Reconcile actual CNPG clusters independently of the parent app. Standalone,
// restored and quarantined databases can all outlive an executable release.
func (s *Service) reconcileLivePostgres(ctx context.Context, client *kubeClient) error {
	work, err := s.loadLivePostgresAudit(ctx, client)
	if err != nil {
		return err
	}
	return runManagedAppAuditWork(ctx, work)
}

func (s *Service) loadLivePostgresAudit(ctx context.Context, client *kubeClient) ([]managedAppAuditTask, error) {
	var clusters struct {
		Items []struct{ Metadata metav1.ObjectMeta }
	}
	path := "/apis/postgresql.cnpg.io/v1/clusters?labelSelector=" + url.QueryEscape(runtime.FugueLabelManagedBy+"="+runtime.FugueLabelManagedByValue+","+runtime.FugueLabelBackingServiceID)
	if _, err := client.doMetadataList(ctx, path, &clusters); err != nil {
		return nil, fmt.Errorf("list live managed postgres clusters: %w", err)
	}
	work := make([]managedAppAuditTask, 0, len(clusters.Items))
	for _, item := range clusters.Items {
		meta := item.Metadata
		tenant := meta.Labels[runtime.FugueLabelTenantID]
		id := meta.Labels[runtime.FugueLabelBackingServiceID]
		if tenant == "" || id == "" || meta.UID == "" || meta.Name == "" ||
			meta.Namespace != runtime.NamespaceForTenant(tenant) || meta.DeletionTimestamp != nil {
			continue
		}
		ns, name, uid := meta.Namespace, meta.Name, string(meta.UID)
		work = append(work, func(ctx context.Context) error {
			if err := s.reconcileLivePostgresAuditItem(ctx, client, ns, name, uid, id); err != nil {
				return fmt.Errorf("managed postgres %s/%s: %w", ns, name, err)
			}
			return nil
		})
	}
	return work, nil
}

func (s *Service) reconcileLivePostgresAuditItem(ctx context.Context, client *kubeClient, ns, name, uid, serviceID string) error {
	var live struct {
		Metadata metav1.ObjectMeta
		Status   struct{ Phase string }
	}
	status, err := client.doJSON(ctx, http.MethodGet, cloudNativePGClusterAPIPath(ns, name), nil, &live)
	if status == http.StatusNotFound {
		return nil
	}
	if err != nil {
		return err
	}
	meta := live.Metadata
	if uid == "" || string(meta.UID) != uid || meta.DeletionTimestamp != nil ||
		meta.Labels[runtime.FugueLabelBackingServiceID] != serviceID {
		return nil
	}
	db, err := s.Store.GetBackingService(serviceID)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if db.Type != model.BackingServiceTypePostgres || db.Provisioner != model.BackingServiceProvisionerManaged || db.Spec.Postgres == nil ||
		meta.Namespace != runtime.NamespaceForTenant(db.TenantID) || db.TenantID != meta.Labels[runtime.FugueLabelTenantID] ||
		db.OwnerAppID != meta.Labels[runtime.FugueLabelOwnerAppID] {
		return nil
	}
	// A tenant might be held or released while this cluster waits behind
	// another one. Never base a fresh ingress decision on the old hold bit.
	tenant, err := s.Store.GetTenant(db.TenantID)
	if err != nil {
		return err
	}
	var failures []error
	if status := tenant.Status; status == model.TenantStatusAccessHeld || status == "active" && meta.Annotations[postgresTenantHold] != "" {
		if err := s.reconcilePostgresTenantHold(ctx, client, meta, live.Status.Phase, db); err != nil {
			failures = append(failures, fmt.Errorf("managed postgres tenant hold %s/%s: %w", meta.Namespace, meta.Name, err))
		}
	}
	billingHeld := false
	if tenant.Status == "active" && meta.Annotations[postgresTenantHold] == "" {
		held, err := s.Store.BillingWorkloadHeld(ctx, tenant.ID, db.ID)
		if err != nil {
			return fmt.Errorf("check postgres billing hold: %w", err)
		}
		billingHeld = held
		_, marked := meta.Annotations[billingPausePostgresAnnotation]
		if !held && marked {
			cluster, found, readErr := client.getCloudNativePGCluster(ctx, meta.Namespace, meta.Name)
			err = readErr
			if readErr == nil && found && cluster.Metadata.UID == string(meta.UID) {
				err = s.setBillingPostgresHibernation(ctx, client, cluster, db, false)
			}
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("managed postgres billing pause %s/%s: %w", meta.Namespace, meta.Name, err))
		}
	}
	if err := s.reconcilePostgresIngress(ctx, client, meta, db, tenant.Status == "active" && !billingHeld); err != nil {
		failures = append(failures, fmt.Errorf("managed postgres ingress %s/%s: %w", meta.Namespace, meta.Name, err))
	}
	return errors.Join(failures...)
}

// Reconcile before application release gates so an old or failed release does
// not leave a managed database exposed. The selector follows the CNPG instance pods.
func (s *Service) reconcilePostgresIngress(ctx context.Context, client *kubeClient, meta metav1.ObjectMeta, db model.BackingService, workspaceActive bool) error {
	ns, cluster := meta.Namespace, meta.Name
	controlNS := s.Config.ControlPlaneNamespace
	if controlNS == "" {
		return nil
	}
	if db.TenantID == "" || runtime.NamespaceForTenant(db.TenantID) != ns || db.ID == "" {
		return errors.New("invalid managed database ownership")
	}
	var consumers []string
	if workspaceActive && db.Spec.Postgres != nil && db.Spec.Postgres.ServiceName == "" {
		var err error
		consumers, err = s.Store.PostgresConsumerIDs(ctx, db.TenantID, db.ID)
		if err != nil {
			return err
		}
	}
	want := pgisolation.Desired(controlNS, ns, cluster, db, workspaceActive, consumers)
	collection := "/apis/networking.k8s.io/v1/namespaces/" + url.PathEscape(ns) + "/networkpolicies"
	path := collection + "/" + url.PathEscape(want.Name)
	// Both policies must come from a single snapshot. A stale reader must not
	// remove a replacement created after it observed the isolation rule.
	var list networkingv1.NetworkPolicyList
	if _, err := client.doJSON(ctx, http.MethodGet, collection, nil, &list); err != nil {
		return err
	}
	if list.Continue != "" {
		return errors.New("incomplete postgres isolation snapshot")
	}
	snapshot := pgisolation.Inspect(list.Items, want)
	current := snapshot.Managed
	if current != nil && (current.Labels[pgisolation.ServiceLabel] != db.ID || current.UID == "" || current.ResourceVersion == "" || current.DeletionTimestamp != nil || len(current.OwnerReferences) != 0) {
		return errors.New("managed database network policy ownership conflict")
	}
	if len(snapshot.External) > 0 {
		digest := snapshot.Confirmation(db, meta, want, workspaceActive)
		if digest != "" {
			allowed, err := s.postgresRestoreAuthorized(db, digest)
			if err != nil {
				return err
			}
			if allowed {
				return s.restorePostgresIngress(ctx, client, meta, db, collection, want, snapshot, digest)
			}
		}
		// Kubernetes unions ingress grants. Unapproved holds always take priority.
		if current != nil {
			return client.deleteObjectWithUID(ctx, path, string(current.UID), current.ResourceVersion)
		}
		return nil
	}
	if current == nil {
		_, err := client.doJSON(ctx, http.MethodPost, collection, want, nil)
		return err
	}
	if reflect.DeepEqual(current.Spec, want.Spec) {
		return nil
	}
	patch := []map[string]any{{"op": "test", "path": "/metadata/resourceVersion", "value": current.ResourceVersion}, {"op": "test", "path": "/metadata/uid", "value": current.UID}, {"op": "replace", "path": "/spec", "value": want.Spec}}
	_, err := client.doRequest(ctx, http.MethodPatch, path, "application/json-patch+json", patch, nil)
	return err
}

func (s *Service) postgresRestoreAuthorized(db model.BackingService, digest string) (bool, error) {
	events, err := s.Store.ListAuditEventsByRequest(db.TenantID, false, 5, "", digest)
	if err != nil || !pgisolation.Authorized(events, db, digest, time.Now()) {
		return false, err
	}
	app, err := s.Store.GetApp(db.OwnerAppID)
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	bound, ok := appmanageddb.FirstPostgresBinding(app)
	return ok && pgisolation.OwnedBinding(app, bound) && bound.Service.ID == db.ID && bound.Service.ProjectID == db.ProjectID && bound.Service.Spec.Postgres.ServiceName == db.Spec.Postgres.ServiceName && !bound.Service.Spec.Postgres.Suspended, nil
}

func (s *Service) restorePostgresIngress(ctx context.Context, c *kubeClient, meta metav1.ObjectMeta, db model.BackingService, collection string, want networkingv1.NetworkPolicy, snap pgisolation.Snapshot, digest string) error {
	if snap.Managed == nil {
		want.Annotations = map[string]string{pgisolation.Handoff: digest}
		if _, err := c.doJSON(ctx, http.MethodPost, collection, want, nil); err != nil {
			return err
		}
	} else if snap.Managed.Annotations[pgisolation.Handoff] != digest || !snap.Ready(want) {
		// Reject a different predecessor or a modified replacement. Leave the
		// standalone policy intact and withdraw our own overlapping grants.
		return c.deleteObjectWithUID(ctx, collection+"/"+url.PathEscape(want.Name), string(snap.Managed.UID), snap.Managed.ResourceVersion)
	}
	// Re-read both objects, the active database identity and all hold gates
	// after staging. A retry after a crash follows exactly the same path.
	var live struct{ Metadata metav1.ObjectMeta }
	if _, err := c.doJSON(ctx, http.MethodGet, cloudNativePGClusterAPIPath(meta.Namespace, meta.Name), nil, &live); err != nil {
		return err
	}
	fresh, err := s.Store.GetBackingService(db.ID)
	if err != nil {
		return err
	}
	tenant, err := s.Store.GetTenant(db.TenantID)
	if err != nil {
		return err
	}
	held, err := s.Store.BillingWorkloadHeld(ctx, db.TenantID, db.ID)
	if err != nil {
		return err
	}
	allowed, err := s.postgresRestoreAuthorized(db, digest)
	if err != nil {
		return err
	}
	var list networkingv1.NetworkPolicyList
	if _, err := c.doJSON(ctx, http.MethodGet, collection, nil, &list); err != nil {
		return err
	}
	after := pgisolation.Inspect(list.Items, want)
	if list.Continue != "" || after.Managed == nil || after.Managed.Annotations[pgisolation.Handoff] != digest || !after.Ready(want) {
		return errors.New("postgres replacement not verified")
	}
	if !allowed || after.Confirmation(fresh, live.Metadata, want, tenant.Status == "active" && !held) != digest {
		if len(after.External) > 0 {
			return c.deleteObjectWithUID(ctx, collection+"/"+url.PathEscape(want.Name), string(after.Managed.UID), after.Managed.ResourceVersion)
		}
		return nil
	}
	old := after.External[0]
	if err := c.deleteObjectWithUID(ctx, collection+"/"+url.PathEscape(old.Name), string(old.UID), old.ResourceVersion); err != nil {
		return err
	}
	return s.Store.AppendAuditEvent(model.AuditEvent{TenantID: db.TenantID, ActorType: model.ActorTypeSystem, ActorID: "controller", Action: pgisolation.Completed, TargetType: "backing_service", TargetID: db.ID, Metadata: map[string]string{"app_id": db.OwnerAppID, "request_id": digest, "policy": old.Name, "policy_uid": string(old.UID), "replacement_uid": string(after.Managed.UID)}})
}
