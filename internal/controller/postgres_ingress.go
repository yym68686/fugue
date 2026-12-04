package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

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
		db.ProjectID != meta.Labels[runtime.FugueLabelProjectID] || db.OwnerAppID != meta.Labels[runtime.FugueLabelOwnerAppID] {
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
		billingHeld = held
		_, marked := meta.Annotations[billingPausePostgresAnnotation]
		if err == nil && !held && marked {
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
	if err := s.reconcilePostgresIngress(ctx, client, meta.Namespace, meta.Name, db, tenant.Status == "active" && !billingHeld); err != nil {
		failures = append(failures, fmt.Errorf("managed postgres ingress %s/%s: %w", meta.Namespace, meta.Name, err))
	}
	return errors.Join(failures...)
}

// Reconcile before application release gates so an old or failed release does
// not leave a managed database exposed. The selector follows the CNPG instance pods.
func (s *Service) reconcilePostgresIngress(ctx context.Context, client *kubeClient, ns, cluster string, db model.BackingService, workspaceActive bool) error {
	controlNS := s.Config.ControlPlaneNamespace
	if controlNS == "" {
		return nil
	}
	if db.TenantID == "" || runtime.NamespaceForTenant(db.TenantID) != ns || db.ID == "" {
		return errors.New("invalid managed database ownership")
	}
	selector := func(labels map[string]string) map[string]any { return map[string]any{"matchLabels": labels} }
	instances := selector(map[string]string{"cnpg.io/cluster": cluster})
	peers := []map[string]any{{"podSelector": instances}}
	if workspaceActive && db.Spec.Postgres != nil {
		switch db.Spec.Postgres.ServiceName {
		case cluster:
			peers = append(peers, workspaceApplicationPeer(db.TenantID))
		case "":
			ids, err := s.Store.PostgresConsumerIDs(ctx, db.TenantID, db.ID)
			if err != nil {
				return err
			}
			for _, id := range ids {
				peers = append(peers, map[string]any{"podSelector": selector(map[string]string{runtime.FugueLabelAppID: id, runtime.FugueLabelTenantID: db.TenantID})})
			}
		}
	}
	system := func(labels map[string]string) map[string]any {
		return map[string]any{"namespaceSelector": selector(map[string]string{"kubernetes.io/metadata.name": controlNS}), "podSelector": selector(labels)}
	}
	for _, component := range []string{"api", "controller"} {
		peers = append(peers, system(map[string]string{"app.kubernetes.io/name": "fugue", "app.kubernetes.io/component": component}))
	}
	if workspaceActive && db.Spec.Postgres != nil && !db.Spec.Postgres.Suspended &&
		db.Spec.Postgres.ServiceName == cluster && db.Status != model.BackingServiceStatusDeleted {
		peers = append(peers, system(map[string]string{
			"app.kubernetes.io/name":      "fugue-database-import-worker",
			"app.kubernetes.io/component": "database-import-worker",
		}), system(map[string]string{
			"app.kubernetes.io/name":      "fugue-backup-execution-worker",
			"app.kubernetes.io/component": "backup-execution-worker",
		}))
	}
	rule := func(port int, from []map[string]any) map[string]any {
		return map[string]any{"ports": []map[string]any{{"protocol": "TCP", "port": port}}, "from": from}
	}
	name := "fugue-pg-ingress-" + cluster
	label := "network.fugue.dev/postgres-service-id"
	spec := map[string]any{"podSelector": instances, "policyTypes": []string{"Ingress"}, "ingress": []map[string]any{
		rule(5432, peers), rule(8000, []map[string]any{system(map[string]string{"app.kubernetes.io/name": "cloudnative-pg"})}),
		rule(9187, []map[string]any{system(map[string]string{"app.kubernetes.io/name": "fugue", "app.kubernetes.io/component": "observability-prometheus"})}),
	}}
	policy := map[string]any{"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy", "metadata": map[string]any{"name": name, "namespace": ns, "labels": map[string]string{label: db.ID}}, "spec": spec}
	collection := "/apis/networking.k8s.io/v1/namespaces/" + url.PathEscape(ns) + "/networkpolicies"
	path := collection + "/" + url.PathEscape(name)
	// Kubernetes adds together the allowances of overlapping policies. Yield to
	// an operator's cluster-specific isolation rule, including incident holds.
	var existing networkingv1.NetworkPolicyList
	if _, err := client.doJSON(ctx, http.MethodGet, collection, nil, &existing); err != nil {
		return err
	}
	externallyManaged := false
	for _, policy := range existing.Items {
		if policy.Name == name || policy.Spec.PodSelector.MatchLabels["cnpg.io/cluster"] != cluster {
			continue
		}
		if len(policy.Spec.PolicyTypes) == 0 {
			externallyManaged = true
		}
		for _, direction := range policy.Spec.PolicyTypes {
			if direction == networkingv1.PolicyTypeIngress {
				externallyManaged = true
			}
		}
	}
	current, found, err := client.getRawObject(ctx, path)
	if err != nil {
		return err
	}
	if externallyManaged {
		if found && objectLabels(current)[label] == db.ID {
			meta := objectMapField(current, "metadata")
			return client.deleteObjectWithUID(ctx, path, objectStringField(meta, "uid"), objectStringField(meta, "resourceVersion"))
		}
		return nil
	}
	if !found {
		_, err = client.doJSON(ctx, http.MethodPost, collection, policy, nil)
		return err
	}
	if objectLabels(current)[label] != db.ID {
		return errors.New("managed database network policy ownership conflict")
	}
	if publicIngressPolicySpecEqual(current, policy) {
		return nil
	}
	meta := objectMapField(current, "metadata")
	patch := []map[string]any{{"op": "test", "path": "/metadata/resourceVersion", "value": meta["resourceVersion"]}, {"op": "test", "path": "/metadata/uid", "value": meta["uid"]}, {"op": "replace", "path": "/spec", "value": spec}}
	_, err = client.doRequest(ctx, http.MethodPatch, path, "application/json-patch+json", patch, nil)
	return err
}
