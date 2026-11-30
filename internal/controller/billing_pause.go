package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

const billingPausePostgresAnnotation = "fugue.pro/billing-pause-previous-hibernation"

func billingPauseTenantPolicy(configured []string) (bool, map[string]bool) {
	selected := make(map[string]bool)
	for _, id := range configured {
		if trimmed := strings.TrimSpace(id); trimmed != "" {
			selected[trimmed] = true
		}
	}
	all := len(selected) == 1 && selected["*"]
	delete(selected, "*")
	return all, selected
}

func billingPauseSettlementTenants(targets []store.BillingPauseTarget, existing map[string]bool, all bool, selected map[string]bool) []string {
	var tenants []string
	seen := make(map[string]bool)
	for _, target := range targets {
		id := target.TenantID
		if existing[target.ID] || seen[id] || (!all && !selected[id]) {
			continue
		}
		seen[id] = true
		tenants = append(tenants, id)
	}
	return tenants
}

func (s *Service) reconcileBillingPausePolicy(ctx context.Context) error {
	client, err := s.kubeClient()
	if err != nil {
		return err
	}
	tenants, err := s.Store.ListTenants()
	if err != nil {
		return err
	}
	ids := make([]string, 0, len(tenants))
	enforceAll, enforce := billingPauseTenantPolicy(s.Config.BillingPauseTenantIDs)
	for _, tenant := range tenants {
		if tenant.Status == "active" {
			ids = append(ids, tenant.ID)
		}
	}
	slices.Sort(ids)
	var failures []error
	paused, err := s.Store.BillingPauseTargets(ctx)
	if err != nil {
		return err
	}
	existing := make(map[string]bool, len(paused))
	for _, target := range paused {
		existing[target.ID] = true
	}
	matched, ready, enforced, skipped := 0, 0, 0, 0
	for batch := range slices.Chunk(ids, 40) {
		preview, err := s.Store.PreviewTenantBillingSnapshot(ctx, batch)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		targets := preview.BillingPauseTargets()
		selected := billingPauseSettlementTenants(targets, existing, enforceAll, enforce)
		if len(selected) > 0 {
			settled, err := s.Store.GetTenantBillingSnapshot(ctx, selected)
			if err != nil {
				failures = append(failures, err)
				continue
			}
			for _, target := range settled.BillingPauseTargets() {
				if existing[target.ID] {
					continue
				}
				live, err := s.observeBillingPauseWorkload(ctx, client, target)
				if err != nil {
					failures = append(failures, fmt.Errorf("%s: %w", target.ID, err))
					continue
				}
				if !live.running {
					continue
				}
				if live.ambiguous {
					continue
				}
				created, err := s.Store.BeginBillingPause(ctx, target, live.nodes)
				if err != nil {
					failures = append(failures, err)
				} else if created {
					paused = append(paused, target)
					existing[target.ID] = true
					enforced++
					s.Logger.Printf("billing pause created tenant=%s project=%s workload=%s kind=%s", target.TenantID, target.ProjectID, target.ID, target.Kind)
				}
			}
		}
		for _, target := range targets {
			if existing[target.ID] {
				continue
			}
			live, err := s.observeBillingPauseWorkload(ctx, client, target)
			if err != nil {
				failures = append(failures, fmt.Errorf("%s: %w", target.ID, err))
				continue
			}
			if live.running {
				matched++
				if live.ambiguous {
					skipped++
				}
				if live.ready {
					ready++
				}
				s.Logger.Printf("billing pause preview tenant=%s project=%s workload=%s kind=%s ready=%t placement_check=%t", target.TenantID, target.ProjectID, target.ID, target.Kind, live.ready, !live.ambiguous)
			}
		}
	}
	for _, target := range paused {
		check, cancel := context.WithTimeout(ctx, 8*time.Second)
		var err error
		if target.Kind == model.BillingWorkloadApp {
			_, err = s.reconcileBillingAppPause(check, client, target)
		} else {
			err = s.reconcileBillingPostgresPause(check, client, target)
		}
		cancel()
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", target.ID, err))
		}
	}
	s.Logger.Printf("billing pause sweep candidates=%d ready=%d held=%d new_pauses=%d ambiguous=%d errors=%d", matched, ready, len(paused), enforced, skipped, len(failures))
	return errors.Join(failures...)
}

type billingPauseWorkloadObservation struct {
	nodes                     []string
	running, ready, ambiguous bool
}

func (s *Service) observeBillingPauseWorkload(ctx context.Context, client *kubeClient, target store.BillingPauseTarget) (billingPauseWorkloadObservation, error) {
	namespace := runtime.NamespaceForTenant(target.TenantID)
	if target.Kind == model.BillingWorkloadPostgres {
		return observeBillingPausePostgres(ctx, client, namespace, target)
	}
	pods, err := client.listPodsBySelector(ctx, namespace, billingPauseAppSelector(target))
	if err != nil {
		return billingPauseWorkloadObservation{}, err
	}
	observation := observeBillingPausePods(pods)
	if !observation.running {
		stopped, err := billingPauseAppDeploymentsStopped(ctx, client, namespace, target)
		if err != nil {
			return observation, err
		}
		observation.running = !stopped
		if !observation.running {
			return observation, nil
		}
	}
	app, err := s.Store.GetAppMetadata(target.ID)
	if err != nil {
		return observation, err
	}
	// Defer if desired and observed placements disagree or an in-flight
	// operation can move a release to a differently priced runtime.
	if app.Spec.RuntimeID != target.RuntimeID ||
		(app.Status.CurrentRuntimeID != "" && app.Status.CurrentRuntimeID != target.RuntimeID) {
		observation.ambiguous = true
		return observation, nil
	}
	active, err := s.appHasActiveOperation(app)
	observation.ambiguous = active
	return observation, err
}

func observeBillingPausePostgres(ctx context.Context, client *kubeClient, namespace string, target store.BillingPauseTarget) (billingPauseWorkloadObservation, error) {
	var observation billingPauseWorkloadObservation
	names, err := client.listCloudNativePGClusterNamesByLabel(ctx, namespace, runtime.FugueLabelBackingServiceID+"="+target.ID)
	if err != nil {
		return observation, err
	}
	for _, name := range names {
		cluster, found, err := client.getCloudNativePGCluster(ctx, namespace, name)
		if err != nil {
			return observation, err
		}
		if !found {
			continue
		}
		labels := cluster.Metadata.Labels
		if labels[runtime.FugueLabelTenantID] != target.TenantID ||
			labels[runtime.FugueLabelProjectID] != target.ProjectID ||
			labels[runtime.FugueLabelBackingServiceID] != target.ID {
			observation.ambiguous = true
			continue
		}
		// CNPG puts its cluster name on instance Pods. Fugue's backing service
		// label belongs to the Cluster and is not inherited by those Pods.
		pods, err := client.listPodsBySelector(ctx, namespace, "cnpg.io/cluster="+name)
		if err != nil {
			return observation, err
		}
		instances := observeBillingPausePods(pods)
		observation.running = observation.running || instances.running || cluster.Status.ReadyInstances > 0
		observation.ready = observation.ready || instances.ready
		observation.nodes = mergeBillingPauseNodes(observation.nodes, instances.nodes)
	}
	return observation, nil
}

func billingPauseAppSelector(target store.BillingPauseTarget) string {
	return runtime.FugueLabelAppID + "=" + target.ID + "," +
		runtime.FugueLabelTenantID + "=" + target.TenantID + "," +
		runtime.FugueLabelProjectID + "=" + target.ProjectID + ",!" + runtime.FugueLabelBackingServiceID
}

func billingPauseAppDeploymentsStopped(ctx context.Context, client *kubeClient, namespace string, target store.BillingPauseTarget) (bool, error) {
	names, err := client.listDeploymentNamesByLabel(ctx, namespace, billingPauseAppSelector(target))
	if err != nil {
		return false, err
	}
	for _, name := range names {
		deployment, found, err := client.getDeployment(ctx, namespace, name)
		if err != nil {
			return false, err
		}
		if !found || deployment.Spec.Replicas == nil || *deployment.Spec.Replicas != 0 ||
			deployment.Status.Replicas != 0 || deployment.Status.ObservedGeneration < deployment.Metadata.Generation {
			return false, nil
		}
	}
	return true, nil
}

func observeBillingPausePods(pods []kubePod) billingPauseWorkloadObservation {
	observation := billingPauseWorkloadObservation{nodes: []string{}}
	for _, pod := range pods {
		if pod.Status.Phase == "Succeeded" || pod.Status.Phase == "Failed" {
			continue
		}
		observation.running = true
		if pod.Spec.NodeName != "" {
			observation.nodes = append(observation.nodes, pod.Spec.NodeName)
		}
		if pod.Metadata.DeletionTimestamp == "" && podConditionTrue(pod, "Ready") {
			observation.ready = true
		}
	}
	slices.Sort(observation.nodes)
	observation.nodes = slices.Compact(observation.nodes)
	return observation
}

func billingOperationStartsWorkload(app model.App, op model.Operation) bool {
	switch op.Type {
	case model.OperationTypeDeploy, model.OperationTypeImport:
		return op.DesiredSpec != nil && op.DesiredSpec.Replicas > 0
	case model.OperationTypeScale:
		return op.DesiredReplicas != nil && *op.DesiredReplicas > 0
	case model.OperationTypeFailover, model.OperationTypeMigrate,
		model.OperationTypeAppCPUResize, model.OperationTypeAppMemoryResize:
		return app.Spec.Replicas > 0 || app.Status.CurrentReplicas > 0
	default:
		return false
	}
}

func (s *Service) reconcileBillingAppPause(ctx context.Context, client *kubeClient, target store.BillingPauseTarget) (bool, error) {
	return s.Store.RunBillingPause(ctx, target.TenantID, target.ID, func(evidence *store.BillingPauseEvidence) (bool, error) {
		namespace := runtime.NamespaceForTenant(target.TenantID)
		selector := billingPauseAppSelector(target)
		pods, err := client.listPodsBySelector(ctx, namespace, selector)
		if err != nil {
			return false, err
		}
		observation := observeBillingPausePods(pods)
		evidence.Nodes = mergeBillingPauseNodes(evidence.Nodes, observation.nodes)
		// Deployment scale-down uses the existing Pod termination lifecycle:
		// terminating endpoints stop accepting new traffic while preStop and
		// the configured termination grace let current connections drain.
		if err := s.pauseAppDeployments(ctx, client, namespace, target.ID, selector); err != nil {
			return false, err
		}
		if observation.running {
			return false, nil
		}
		stopped, err := billingPauseAppDeploymentsStopped(ctx, client, namespace, target)
		if err != nil || !stopped {
			return false, err
		}
		return billingPauseNodesReady(ctx, client, evidence.Nodes)
	})
}

func mergeBillingPauseNodes(previous, current []string) []string {
	combined := append(append([]string{}, previous...), current...)
	slices.Sort(combined)
	return slices.Compact(combined)
}

func billingPauseNodesReady(ctx context.Context, client *kubeClient, names []string) (bool, error) {
	if len(names) == 0 {
		return true, nil
	}
	ready, err := client.listNodeReadyStates(ctx)
	if err != nil {
		return false, err
	}
	for _, name := range names {
		if !ready[name] {
			return false, nil
		}
	}
	return true, nil
}

func (s *Service) reconcileBillingPostgresPause(ctx context.Context, client *kubeClient, target store.BillingPauseTarget) error {
	db, err := s.Store.GetBackingService(target.ID)
	if err != nil {
		return err
	}
	if db.TenantID != target.TenantID || db.Spec.Postgres == nil || db.Provisioner != model.BackingServiceProvisionerManaged {
		return errors.New("managed PostgreSQL pause ownership changed")
	}
	ns := runtime.NamespaceForTenant(target.TenantID)
	_, err = s.Store.RunBillingPause(ctx, target.TenantID, target.ID, func(evidence *store.BillingPauseEvidence) (bool, error) {
		names, err := client.listCloudNativePGClusterNamesByLabel(ctx, ns, runtime.FugueLabelBackingServiceID+"="+target.ID)
		if err != nil {
			return false, err
		}
		stopped := len(names) > 0
		for _, name := range names {
			cluster, found, err := client.getCloudNativePGCluster(ctx, ns, name)
			if err != nil {
				return false, err
			}
			if !found || cluster.Metadata.Labels[runtime.FugueLabelTenantID] != db.TenantID ||
				cluster.Metadata.Labels[runtime.FugueLabelProjectID] != db.ProjectID ||
				cluster.Metadata.Labels[runtime.FugueLabelBackingServiceID] != db.ID ||
				cluster.Metadata.Labels[runtime.FugueLabelOwnerAppID] != db.OwnerAppID {
				return false, errors.New("live PostgreSQL identity differs from billing pause target")
			}
			pods, err := client.listPodsBySelector(ctx, ns, "cnpg.io/cluster="+name)
			if err != nil {
				return false, err
			}
			observation := observeBillingPausePods(pods)
			evidence.Nodes = mergeBillingPauseNodes(evidence.Nodes, observation.nodes)
			if err := s.setBillingPostgresHibernation(ctx, client, cluster, db, true); err != nil {
				return false, err
			}
			stopped = stopped && !observation.running && cloudNativePGClusterHibernated(cluster)
		}
		if !stopped {
			return false, nil
		}
		return billingPauseNodesReady(ctx, client, evidence.Nodes)
	})
	return err
}

func (s *Service) authorizeBillingWorkloadStart(ctx context.Context, tenantID, id string) error {
	if id == "" {
		return nil
	}
	held, err := s.Store.BillingWorkloadHeld(ctx, tenantID, id)
	if err != nil {
		return err
	}
	if held {
		return store.ErrBillingWorkloadPaused
	}
	return nil
}

func (s *Service) setBillingPostgresHibernation(ctx context.Context, client *kubeClient, cluster kubeCloudNativePGCluster, db model.BackingService, held bool) error {
	meta := cluster.Metadata
	previous, marked := meta.Annotations[billingPausePostgresAnnotation]
	current := meta.Annotations[runtime.CloudNativePGHibernationAnno]
	on, off := runtime.CloudNativePGHibernationOn, runtime.CloudNativePGHibernationOff
	changes := make(map[string]any)
	if held {
		if !marked {
			// Existing holds may have switched hibernation on before this pause.
			previous = current
			if access := meta.Annotations[postgresTenantHold]; access != "" {
				previous = access
			}
			changes[billingPausePostgresAnnotation] = previous
		}
		if current != on {
			changes[runtime.CloudNativePGHibernationAnno] = on
		}
	} else {
		if !marked {
			return nil
		}
		changes[billingPausePostgresAnnotation] = nil
		if previous != on && !db.Spec.Postgres.Suspended &&
			meta.Name == model.NormalizePostgresServiceName(db.Spec.Postgres.ServiceName, db.Name+"-postgres") {
			changes[runtime.CloudNativePGHibernationAnno] = off
		}
	}
	if len(changes) == 0 {
		return nil
	}
	if meta.UID == "" || meta.ResourceVersion == "" {
		return errors.New("missing live postgres mutation identity")
	}
	patch := map[string]any{"metadata": map[string]any{"uid": meta.UID, "resourceVersion": meta.ResourceVersion, "annotations": changes}}
	_, err := client.doRequest(ctx, http.MethodPatch, cloudNativePGClusterAPIPath(meta.Namespace, meta.Name), "application/merge-patch+json", patch, nil)
	return err
}
