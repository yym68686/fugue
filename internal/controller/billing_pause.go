package controller

import (
	"context"
	"errors"
	"net/http"

	"fugue/internal/controller/internal/billingpause"
	"fugue/internal/model"
	"fugue/internal/pgisolation"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

const billingPausePostgresAnnotation = pgisolation.BillingHold

func (s *Service) reconcileBillingPausePolicy(ctx context.Context) error {
	client, err := s.kubeClient()
	if err != nil {
		return err
	}
	return billingpause.Sweep(ctx, s.Config.BillingPauseTenantIDs, billingpause.SweepPorts{
		ListTenants: s.Store.ListTenants,
		ListHeld:    s.Store.BillingPauseTargets,
		Preview: func(ctx context.Context, ids []string) ([]store.BillingPauseTarget, error) {
			snapshot, err := s.Store.PreviewTenantBillingSnapshot(ctx, ids)
			if err != nil {
				return nil, err
			}
			return snapshot.BillingPauseTargets(), nil
		},
		Settle: func(ctx context.Context, ids []string) ([]store.BillingPauseTarget, error) {
			snapshot, err := s.Store.GetTenantBillingSnapshot(ctx, ids)
			if err != nil {
				return nil, err
			}
			return snapshot.BillingPauseTargets(), nil
		},
		Observe: func(ctx context.Context, target store.BillingPauseTarget) (billingpause.Observation, error) {
			return s.observeBillingPauseWorkload(ctx, client, target)
		},
		Begin: s.Store.BeginBillingPause,
		Reconcile: func(ctx context.Context, target store.BillingPauseTarget) error {
			if target.Kind == model.BillingWorkloadApp {
				_, err := s.reconcileBillingAppPause(ctx, client, target)
				return err
			}
			return s.reconcileBillingPostgresPause(ctx, client, target)
		},
		Logf: s.Logger.Printf,
	})
}

func (s *Service) observeBillingPauseWorkload(ctx context.Context, client *kubeClient, target store.BillingPauseTarget) (billingpause.Observation, error) {
	namespace := runtime.NamespaceForTenant(target.TenantID)
	if target.Kind == model.BillingWorkloadPostgres {
		return observeBillingPausePostgres(ctx, client, namespace, target)
	}
	pods, err := client.listPodsBySelector(ctx, namespace, billingPauseAppSelector(target))
	if err != nil {
		return billingpause.Observation{}, err
	}
	observation := observeBillingPausePods(pods)
	if !observation.Running {
		stopped, err := billingPauseAppDeploymentsStopped(ctx, client, namespace, target)
		if err != nil {
			return observation, err
		}
		observation.Running = !stopped
		if !observation.Running {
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
		observation.Ambiguous = true
		return observation, nil
	}
	active, err := s.appHasActiveOperation(app)
	observation.Ambiguous = active
	return observation, err
}

func observeBillingPausePostgres(ctx context.Context, client *kubeClient, namespace string, target store.BillingPauseTarget) (billingpause.Observation, error) {
	var observation billingpause.Observation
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
			labels[runtime.FugueLabelBackingServiceID] != target.ID {
			observation.Ambiguous = true
			continue
		}
		// CNPG puts its cluster name on instance Pods. Fugue's backing service
		// label belongs to the Cluster and is not inherited by those Pods.
		pods, err := client.listPodsBySelector(ctx, namespace, "cnpg.io/cluster="+name)
		if err != nil {
			return observation, err
		}
		instances := observeBillingPausePods(pods)
		observation.Running = observation.Running || instances.Running || cluster.Status.ReadyInstances > 0
		observation.Ready = observation.Ready || instances.Ready
		observation.Nodes = billingpause.MergeNodes(observation.Nodes, instances.Nodes)
	}
	return observation, nil
}

func billingPauseAppSelector(target store.BillingPauseTarget) string {
	return runtime.FugueLabelAppID + "=" + target.ID + "," +
		runtime.FugueLabelTenantID + "=" + target.TenantID + ",!" + runtime.FugueLabelBackingServiceID
}

func billingPauseAppDeploymentsStopped(ctx context.Context, client *kubeClient, namespace string, target store.BillingPauseTarget) (bool, error) {
	_, stopped, err := observeAppPauseDeployments(ctx, client, namespace, target)
	return stopped, err
}

func observeAppPauseDeployments(ctx context.Context, client *kubeClient, namespace string, target store.BillingPauseTarget) (int, bool, error) {
	path := "/apis/apps/v1/namespaces/" + client.effectiveNamespace(namespace) + "/deployments"
	names, err := client.listNamespacedResourceNames(ctx, path, billingPauseAppSelector(target))
	if err != nil {
		return 0, false, err
	}
	readyReplicas := 0
	stopped := true
	for _, name := range names {
		deployment, found, err := client.getDeployment(ctx, namespace, name)
		if err != nil {
			return readyReplicas, false, err
		}
		if !found || deployment.Metadata.Labels[runtime.FugueLabelAppID] != target.ID ||
			deployment.Metadata.Labels[runtime.FugueLabelTenantID] != target.TenantID ||
			deployment.Metadata.Labels[runtime.FugueLabelBackingServiceID] != "" {
			stopped = false
			continue
		}
		readyReplicas += deployment.Status.ReadyReplicas
		if deployment.Spec.Replicas == nil || *deployment.Spec.Replicas != 0 ||
			deployment.Metadata.Generation <= 0 || !managedDeploymentStatusAtZero(deployment, found) {
			stopped = false
		}
	}
	return readyReplicas, stopped, nil
}

func observeBillingPausePods(pods []kubePod) billingpause.Observation {
	return billingpause.ObservePods(func(yield func(billingpause.PodEvidence) bool) {
		for _, pod := range pods {
			if !yield(billingpause.PodEvidence{Node: pod.Spec.NodeName, Phase: pod.Status.Phase,
				Terminating: pod.Metadata.DeletionTimestamp != "", Ready: podConditionTrue(pod, "Ready")}) {
				return
			}
		}
	})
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
		evidence.Nodes = billingpause.MergeNodes(evidence.Nodes, observation.Nodes)
		// Deployment scale-down uses the existing Pod termination lifecycle:
		// terminating endpoints stop accepting new traffic while preStop and
		// the configured termination grace let current connections drain.
		if err := s.pauseAppDeployments(ctx, client, namespace, target); err != nil {
			return false, err
		}
		if observation.Running {
			return false, nil
		}
		stopped, err := billingPauseAppDeploymentsStopped(ctx, client, namespace, target)
		if err != nil || !stopped {
			return false, err
		}
		return billingPauseNodesReady(ctx, client, evidence.Nodes)
	})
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
				cluster.Metadata.Labels[runtime.FugueLabelBackingServiceID] != db.ID ||
				cluster.Metadata.Labels[runtime.FugueLabelOwnerAppID] != db.OwnerAppID {
				return false, errors.New("live PostgreSQL identity differs from billing pause target")
			}
			pods, err := client.listPodsBySelector(ctx, ns, "cnpg.io/cluster="+name)
			if err != nil {
				return false, err
			}
			observation := observeBillingPausePods(pods)
			evidence.Nodes = billingpause.MergeNodes(evidence.Nodes, observation.Nodes)
			if err := s.setBillingPostgresHibernation(ctx, client, cluster, db, true); err != nil {
				return false, err
			}
			stopped = stopped && !observation.Running && cloudNativePGClusterHibernated(cluster)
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
