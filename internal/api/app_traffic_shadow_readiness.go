package api

import (
	"context"
	"errors"
	"net/url"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/releaseflow"
	"fugue/internal/runtime"

	"golang.org/x/sync/errgroup"
	"k8s.io/apimachinery/pkg/util/validation"
)

func (s *Server) observeAppTrafficReleases(ctx context.Context, app model.App, policy model.AppTrafficPolicy, releases []model.AppRelease) ([]platformconfig.ReleaseObservation, error) {
	return s.captureAppTrafficReleaseFacts(ctx, app, policy, releases, false)
}

func (s *Server) captureAppTrafficReleaseFacts(ctx context.Context, app model.App, policy model.AppTrafficPolicy, releases []model.AppRelease, issuer bool) ([]platformconfig.ReleaseObservation, error) {
	targets := appTrafficShadowReleaseTargets(policy, releases)
	client, err := s.managedAppStatusClient()
	if err != nil {
		return nil, err
	}
	defer client.closeIdleConnections()
	cluster, err := client.getClusterID(ctx)
	if err != nil {
		return nil, err
	}
	observedAt := time.Now().UTC()
	facts := make([]platformconfig.ReleaseObservation, len(targets))
	group, probeCtx := errgroup.WithContext(ctx)
	for i, release := range targets {
		group.Go(func() error {
			stable := release.ID == policy.StableReleaseID
			target := release
			if stable {
				target = releaseflow.CanonicalStableTarget(app, release)
			}
			snapshot, err := client.captureAppTrafficTarget(probeCtx, runtime.NamespaceForTenant(app.TenantID), target, app.ID)
			if err != nil {
				return err
			}
			fact, proof := s.observeReleaseRuntimeReadiness(app, release, stable, snapshot, observedAt)
			if issuer && originServiceIssuanceEnabled(app) {
				if err := client.reserveOriginServiceBinding(probeCtx, cluster, snapshot, proof, &fact); err != nil {
					return err
				}
			}
			facts[i] = fact
			return nil
		})
	}
	if err = group.Wait(); err != nil {
		return nil, err
	}
	if current, err := client.getClusterID(ctx); err != nil || current != cluster {
		return nil, errors.New("release readiness cluster changed or unavailable")
	}
	return facts, nil
}

// A zero-weight release need not exist or be ready, including an old stable
// workload after a 100% candidate selection. Use the compiler's weight rules.
func appTrafficShadowReleaseTargets(policy model.AppTrafficPolicy, releases []model.AppRelease) []model.AppRelease {
	stable, candidate := policy.StableWeight, policy.CandidateWeight
	if policy.Mode == model.AppTrafficModeSingle || policy.Mode == model.AppTrafficModePaused {
		stable, candidate = 100, 0
	}
	var targets []model.AppRelease
	for _, release := range releases {
		if stable > 0 && release.ID == policy.StableReleaseID || candidate > 0 && release.ID == policy.CandidateReleaseID {
			targets = append(targets, release)
		}
	}
	return targets
}

func (c *managedAppStatusClient) captureAppTrafficTarget(ctx context.Context, namespace string, target model.AppRelease, appID string) (managedAppKubeSnapshot, error) {
	var snapshot managedAppKubeSnapshot
	if len(validation.IsDNS1123Label(namespace)) != 0 || len(validation.IsDNS1123Subdomain(target.DeploymentName)) != 0 || len(validation.IsDNS1123Label(target.ServiceName)) != 0 || len(validation.IsValidLabelValue(appID)) != 0 {
		return snapshot, errors.New("release workload address is invalid")
	}
	core := "/api/v1/namespaces/" + namespace
	apps := "/apis/apps/v1/namespaces/" + namespace
	discovery := "/apis/discovery.k8s.io/v1/namespaces/" + namespace
	selector := func(label, name string) string {
		return "?" + url.Values{"labelSelector": {label + "=" + name}, "limit": {"100"}}.Encode()
	}
	var ns kubeNamespaceIdentity
	var deployment kubeDeploymentRuntimeEvidence
	var service kubeServiceRuntimeEvidence
	var slices []kubeEndpointSliceEvidence
	var pods []kubeReleasePodEvidence
	group, readCtx := errgroup.WithContext(ctx)
	group.Go(func() error { return c.doJSON(readCtx, core, &ns) })
	group.Go(func() error { return c.doJSON(readCtx, apps+"/deployments/"+target.DeploymentName, &deployment) })
	group.Go(func() error { return c.doJSON(readCtx, core+"/services/"+target.ServiceName, &service) })
	group.Go(func() error {
		var err error
		slices, err = listTypedKubeResources[kubeEndpointSliceEvidence](readCtx, c, discovery+"/endpointslices"+selector("kubernetes.io/service-name", target.ServiceName))
		return err
	})
	group.Go(func() error {
		var err error
		pods, err = listTypedKubeResources[kubeReleasePodEvidence](readCtx, c, core+"/pods"+selector(runtime.FugueLabelAppID, appID))
		return err
	})
	if err := group.Wait(); err != nil {
		return snapshot, err
	}
	if ns.Metadata.UID == "" || deployment.Metadata.Namespace != namespace || deployment.Metadata.Name != target.DeploymentName ||
		service.Metadata.Namespace != namespace || service.Metadata.Name != target.ServiceName {
		return snapshot, errors.New("release workload response identity differs")
	}
	for _, slice := range slices {
		if slice.Metadata.Namespace != namespace || slice.Metadata.Labels["kubernetes.io/service-name"] != target.ServiceName {
			return snapshot, errors.New("release endpoint response identity differs")
		}
	}
	snapshot.namespaces = map[string]struct{}{namespace: {}}
	snapshot.deployments = map[string]kubeDeploymentRuntimeEvidence{kubeNamespacedKey(namespace, target.DeploymentName): deployment}
	serviceKey := kubeNamespacedKey(namespace, target.ServiceName)
	snapshot.serviceDetails = map[string]kubeServiceRuntimeEvidence{serviceKey: service}
	snapshot.releaseEndpointSlices = map[string][]kubeEndpointSliceEvidence{serviceKey: slices}
	snapshot.endpointSlicesAvailable = true
	if err := c.indexReleaseEndpointOwners(ctx, &snapshot, pods); err != nil {
		return managedAppKubeSnapshot{}, err
	}
	return snapshot, nil
}
