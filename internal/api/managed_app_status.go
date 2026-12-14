package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/kubestatus"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"fugue/internal/api/internal/appobservation"
	"fugue/internal/api/internal/appproxy"
	"fugue/internal/appimages"
	"fugue/internal/model"
	"fugue/internal/releaseflow"
	"fugue/internal/releaseproof"
	"fugue/internal/runtime"
	"fugue/internal/store"

	"golang.org/x/sync/errgroup"
)

var (
	errManagedAppStatusClientUnavailable = errors.New("managed app status client unavailable")
)

type managedAppStatusClient struct {
	client      *http.Client
	baseURL     string
	bearerToken string
	shared      bool
}

type managedAppStatusCache = appobservation.Cache
type managedAppStatusCacheEntry = appobservation.AppEntry
type managedAppStatusListCacheEntry = appobservation.ListSnapshot
type managedAppStatusListData = appobservation.ListEntry
type managedAppObservationSequence = appobservation.Sequence
type managedAppRuntimeEvidence = appobservation.Evidence

func newManagedAppStatusCache(ttl, refreshTimeout time.Duration) managedAppStatusCache {
	return appobservation.New(ttl, refreshTimeout)
}

type managedAppKubeSnapshot struct {
	namespaces              map[string]struct{}
	deployments             map[string]kubeDeploymentRuntimeEvidence
	activeWorkloads         map[string]bool
	services                map[string]struct{}
	serviceDetails          map[string]kubeServiceRuntimeEvidence
	releaseEndpointSlices   map[string][]kubeEndpointSliceEvidence
	releasePods             map[string]kubeReleasePodEvidence
	releaseReplicaSets      map[string]kubeReleaseReplicaSetEvidence
	endpoints               map[string]kubeEndpointRuntimeEvidence
	endpointSlices          map[string]kubeEndpointRuntimeEvidence
	endpointsAvailable      bool
	endpointSlicesAvailable bool
}

type kubeTypedResourceList[T any] = appobservation.ResourceList[T]
type kubeMetadataEvidence = releaseproof.MetadataEvidence
type kubeServiceRuntimeEvidence = releaseproof.Service
type kubeEndpointsEvidence struct {
	kubeMetadataEvidence
	Subsets []struct {
		Addresses         []json.RawMessage `json:"addresses"`
		NotReadyAddresses []json.RawMessage `json:"notReadyAddresses"`
	} `json:"subsets"`
}
type kubeEndpointSliceEvidence = releaseproof.EndpointSlice
type kubeDeploymentRuntimeEvidence = releaseproof.Deployment

// Index all revisions once. A candidate can outlive the selected Deployment.
// Its presence vetoes a completed stop but never proves the selected image ready.
func (s *managedAppKubeSnapshot) recordDeployment(d kubeDeploymentRuntimeEvidence) {
	s.deployments[kubeNamespacedKey(d.Metadata.Namespace, d.Metadata.Name)] = d
	labels := d.Spec.Template.Metadata.Labels
	appID, tenantID := labels[runtime.FugueLabelAppID], labels[runtime.FugueLabelTenantID]
	if appID == "" || tenantID == "" || labels[runtime.FugueLabelAppWorkload] != d.Metadata.Name ||
		d.Metadata.Namespace != runtime.NamespaceForTenant(tenantID) {
		return
	}
	if deploymentStopped(d) {
		return
	}
	if s.activeWorkloads == nil {
		s.activeWorkloads = make(map[string]bool)
	}
	s.activeWorkloads[kubeNamespacedKey(tenantID, appID)] = true
}

func deploymentStopped(d kubeDeploymentRuntimeEvidence) bool {
	return d.Spec.Replicas != nil && *d.Spec.Replicas == 0 && d.Metadata.Generation > 0 &&
		d.Status.ObservedGeneration == d.Metadata.Generation && d.Status.Replicas == 0 &&
		d.Status.ReadyReplicas == 0 && d.Status.UpdatedReplicas == 0 && d.Status.AvailableReplicas == 0
}

type kubeEndpointRuntimeEvidence struct {
	Present           bool
	ReadyAddresses    int
	NotReadyAddresses int
}

type kubeNamespaceIdentity struct {
	Metadata struct {
		UID string `json:"uid"`
	} `json:"metadata"`
}

func newManagedAppStatusClient() (*managedAppStatusClient, error) {
	shared, err := newClusterNodeClient()
	if err != nil {
		return nil, err
	}
	return &managedAppStatusClient{
		client:      shared.client,
		baseURL:     shared.baseURL,
		bearerToken: shared.bearerToken,
		shared:      shared.shared,
	}, nil
}

func (c *managedAppStatusClient) closeIdleConnections() {
	if c == nil || c.client == nil || c.shared {
		return
	}
	c.client.CloseIdleConnections()
}

func (c *managedAppStatusClient) getClusterID(ctx context.Context) (string, error) {
	if c != nil && c.shared {
		if uid, ok := sharedAPIKubeReadInformer.getNamespaceUID("kube-system"); ok {
			return uid, nil
		}
	}
	var namespace kubeNamespaceIdentity
	if err := c.doJSON(ctx, "/api/v1/namespaces/kube-system", &namespace); err != nil {
		return "", err
	}
	clusterID := strings.TrimSpace(namespace.Metadata.UID)
	if clusterID == "" {
		return "", fmt.Errorf("kubernetes kube-system namespace has no uid")
	}
	return clusterID, nil
}

func (c *managedAppStatusClient) getManagedApp(ctx context.Context, app model.App) (runtime.ManagedAppObject, bool, error) {
	var raw map[string]any
	namespace := runtime.NamespaceForTenant(app.TenantID)
	name := runtime.ManagedAppResourceName(app)
	if err := c.doJSON(ctx, "/apis/"+runtime.ManagedAppAPIGroup+"/v1alpha1/namespaces/"+url.PathEscape(namespace)+"/"+runtime.ManagedAppPlural+"/"+url.PathEscape(name), &raw); err != nil {
		if isKubeNotFound(err) {
			return runtime.ManagedAppObject{}, false, nil
		}
		return runtime.ManagedAppObject{}, false, err
	}

	managed, err := runtime.ManagedAppObjectFromMap(raw)
	if err != nil {
		return runtime.ManagedAppObject{}, false, err
	}
	if err := appobservation.ValidateManagedApp(managed); err != nil {
		return runtime.ManagedAppObject{}, false, err
	}
	return managed, true, nil
}

func managedAppAPIPath(namespace, name string) string {
	return "/apis/" + runtime.ManagedAppAPIGroup + "/v1alpha1/namespaces/" + url.PathEscape(strings.TrimSpace(namespace)) + "/" + runtime.ManagedAppPlural + "/" + url.PathEscape(strings.TrimSpace(name))
}

func (c *managedAppStatusClient) patchManagedAppBackingServicesSuspended(ctx context.Context, managed runtime.ManagedAppObject, suspended bool) error {
	if strings.TrimSpace(managed.Metadata.UID) == "" || strings.TrimSpace(managed.Metadata.ResourceVersion) == "" {
		return errors.New("managed PostgreSQL orphan lifecycle update requires exact UID and resource version")
	}
	ops := []map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": strings.TrimSpace(managed.Metadata.UID)},
		{"op": "test", "path": "/metadata/resourceVersion", "value": strings.TrimSpace(managed.Metadata.ResourceVersion)},
	}
	for index := range managed.Spec.BackingServices {
		postgres := managed.Spec.BackingServices[index].Spec.Postgres
		if !strings.EqualFold(strings.TrimSpace(managed.Spec.BackingServices[index].Type), model.BackingServiceTypePostgres) ||
			!strings.EqualFold(strings.TrimSpace(managed.Spec.BackingServices[index].Provisioner), model.BackingServiceProvisionerManaged) || postgres == nil {
			continue
		}
		if postgres.Suspended == suspended {
			continue
		}
		ops = append(ops, map[string]any{
			"op":    "add",
			"path":  fmt.Sprintf("/spec/backingServices/%d/spec/postgres/suspended", index),
			"value": suspended,
		})
	}
	if managed.Metadata.Annotations[runtime.FugueAnnotationOrphanPostgresLifecycle] != runtime.OrphanPostgresLifecycleExplicit {
		annotations := make(map[string]string, len(managed.Metadata.Annotations)+1)
		for key, value := range managed.Metadata.Annotations {
			annotations[key] = value
		}
		annotations[runtime.FugueAnnotationOrphanPostgresLifecycle] = runtime.OrphanPostgresLifecycleExplicit
		ops = append(ops, map[string]any{"op": "add", "path": "/metadata/annotations", "value": annotations})
	}
	if len(ops) == 2 {
		return nil
	}
	return c.doRequest(ctx, http.MethodPatch, managedAppAPIPath(managed.Metadata.Namespace, managed.Metadata.Name), "application/json-patch+json", ops, nil)
}

func (c *managedAppStatusClient) deleteManagedApp(ctx context.Context, managed runtime.ManagedAppObject) error {
	request := map[string]any{
		"apiVersion":        "v1",
		"kind":              "DeleteOptions",
		"propagationPolicy": "Foreground",
		"preconditions": map[string]string{
			"uid":             strings.TrimSpace(managed.Metadata.UID),
			"resourceVersion": strings.TrimSpace(managed.Metadata.ResourceVersion),
		},
	}
	return c.doRequest(ctx, http.MethodDelete, managedAppAPIPath(managed.Metadata.Namespace, managed.Metadata.Name), "application/json", request, nil)
}

func (c *managedAppStatusClient) confirmManagedAppLookupAfterNotFound(ctx context.Context, app model.App) (runtime.ManagedAppObject, bool, error) {
	return appobservation.ConfirmManagedAppAfterNotFound(ctx, c.doJSON, app.ID)
}

func (c *managedAppStatusClient) listManagedAppsByAppID(ctx context.Context) (map[string]runtime.ManagedAppObject, error) {
	if c != nil && c.shared {
		if cached, ok, err := sharedAPIKubeReadInformer.readManagedAppsByAppID(false); err == nil && ok {
			return cached, nil
		}
	}
	return appobservation.ReadLegacyManagedApps(ctx, c.doJSON)
}

func (c *managedAppStatusClient) listObservedManagedAppsByAppID(ctx context.Context) (map[string]runtime.ManagedAppObject, error) {
	if c != nil && c.shared {
		if cached, ok, err := sharedAPIKubeReadInformer.readManagedAppsByAppID(true); err == nil && ok {
			return cached, nil
		}
	}
	return appobservation.ReadManagedApps(ctx, c.doJSON)
}

func listTypedKubeResources[T any](ctx context.Context, c *managedAppStatusClient, basePath string) ([]T, error) {
	return appobservation.ListResources[T](ctx, c.doJSON, basePath)
}

// listKubeResourcesOptional is used for EndpointSlice, which is not present
// on a few older/locked-down Kubernetes APIs. A 404/405 means the API group is
// unavailable and the legacy Endpoints snapshot remains the authoritative
// source; all other failures are incomplete evidence and must fail closed.
func listTypedKubeResourcesOptional[T any](ctx context.Context, c *managedAppStatusClient, basePath string) ([]T, bool, error) {
	items, err := listTypedKubeResources[T](ctx, c, basePath)
	if err == nil {
		return items, true, nil
	}
	if kubestatus.Code(err) == http.StatusNotFound || kubestatus.Code(err) == http.StatusMethodNotAllowed {
		return nil, false, nil
	}
	return nil, false, err
}

func (c *managedAppStatusClient) readRuntimeSnapshot(ctx context.Context) (managedAppKubeSnapshot, error) {
	if c != nil && c.shared {
		if snapshot, ok, err := sharedAPIKubeReadInformer.readManagedAppRuntimeSnapshot(); err == nil && ok {
			return snapshot, nil
		}
	}
	var namespaceItems []kubeMetadataEvidence
	var serviceItems []kubeServiceRuntimeEvidence
	var deploymentItems []kubeDeploymentRuntimeEvidence
	var endpointItems []kubeEndpointsEvidence
	var endpointSliceItems []kubeEndpointSliceEvidence
	endpointsAvailable := false
	endpointSlicesAvailable := false
	var endpointsErr, endpointSlicesErr error
	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(func() error {
		var err error
		namespaceItems, err = listTypedKubeResources[kubeMetadataEvidence](groupCtx, c, "/api/v1/namespaces")
		if err != nil {
			return fmt.Errorf("list kubernetes namespaces: %w", err)
		}
		return nil
	})
	group.Go(func() error {
		var err error
		deploymentItems, err = listTypedKubeResources[kubeDeploymentRuntimeEvidence](groupCtx, c, "/apis/apps/v1/deployments")
		if err != nil {
			return fmt.Errorf("list kubernetes deployments: %w", err)
		}
		return nil
	})
	group.Go(func() error {
		var err error
		serviceItems, err = listTypedKubeResources[kubeServiceRuntimeEvidence](groupCtx, c, "/api/v1/services")
		if err != nil {
			return fmt.Errorf("list kubernetes services: %w", err)
		}
		return nil
	})
	group.Go(func() error {
		endpointItems, endpointsAvailable, endpointsErr = listTypedKubeResourcesOptional[kubeEndpointsEvidence](groupCtx, c, "/api/v1/endpoints")
		return nil
	})
	group.Go(func() error {
		endpointSliceItems, endpointSlicesAvailable, endpointSlicesErr = listTypedKubeResourcesOptional[kubeEndpointSliceEvidence](groupCtx, c, "/apis/discovery.k8s.io/v1/endpointslices")
		return nil
	})
	if err := group.Wait(); err != nil {
		return managedAppKubeSnapshot{}, err
	}
	// An alternate endpoint API may be used only when the other API is
	// genuinely unsupported (404/405, which listKubeResourcesOptional maps to
	// a nil error). Any transport, auth, decode, or server failure means the
	// snapshot is incomplete and the shared calculator must publish unknown;
	// a successful alternate API cannot prove that the failed query was safe.
	if endpointsErr != nil {
		return managedAppKubeSnapshot{}, fmt.Errorf("list kubernetes endpoints: %w", endpointsErr)
	}
	if endpointSlicesErr != nil {
		return managedAppKubeSnapshot{}, fmt.Errorf("list kubernetes endpoint slices: %w", endpointSlicesErr)
	}
	if !endpointsAvailable && !endpointSlicesAvailable {
		return managedAppKubeSnapshot{}, fmt.Errorf("no kubernetes endpoint API is available")
	}

	snapshot := managedAppKubeSnapshot{
		namespaces:              make(map[string]struct{}, len(namespaceItems)),
		deployments:             make(map[string]kubeDeploymentRuntimeEvidence, len(deploymentItems)),
		services:                make(map[string]struct{}, len(serviceItems)),
		serviceDetails:          make(map[string]kubeServiceRuntimeEvidence, len(serviceItems)),
		releaseEndpointSlices:   make(map[string][]kubeEndpointSliceEvidence),
		endpoints:               make(map[string]kubeEndpointRuntimeEvidence, len(endpointItems)),
		endpointSlices:          make(map[string]kubeEndpointRuntimeEvidence, len(endpointSliceItems)),
		endpointsAvailable:      endpointsAvailable,
		endpointSlicesAvailable: endpointSlicesAvailable,
	}

	for _, item := range namespaceItems {
		name := strings.TrimSpace(item.Metadata.Name)
		if name == "" {
			return managedAppKubeSnapshot{}, fmt.Errorf("decode kubernetes namespace: metadata.name is missing")
		}
		snapshot.namespaces[name] = struct{}{}
	}
	for _, deployment := range deploymentItems {
		if strings.TrimSpace(deployment.Metadata.Name) == "" || strings.TrimSpace(deployment.Metadata.Namespace) == "" {
			return managedAppKubeSnapshot{}, fmt.Errorf("decode kubernetes deployment: metadata name/namespace is missing")
		}
		snapshot.recordDeployment(deployment)
	}
	for _, item := range serviceItems {
		if strings.TrimSpace(item.Metadata.Name) == "" || strings.TrimSpace(item.Metadata.Namespace) == "" {
			return managedAppKubeSnapshot{}, fmt.Errorf("decode kubernetes service: metadata name/namespace is missing")
		}
		snapshot.services[kubeNamespacedKey(item.Metadata.Namespace, item.Metadata.Name)] = struct{}{}
		snapshot.serviceDetails[kubeNamespacedKey(item.Metadata.Namespace, item.Metadata.Name)] = item
	}
	for _, item := range endpointItems {
		if strings.TrimSpace(item.Metadata.Name) == "" || strings.TrimSpace(item.Metadata.Namespace) == "" {
			return managedAppKubeSnapshot{}, fmt.Errorf("decode kubernetes endpoint: metadata name/namespace is missing")
		}
		evidence := kubeEndpointRuntimeEvidence{Present: true}
		for _, subset := range item.Subsets {
			evidence.ReadyAddresses += len(subset.Addresses)
			evidence.NotReadyAddresses += len(subset.NotReadyAddresses)
		}
		snapshot.endpoints[kubeNamespacedKey(item.Metadata.Namespace, item.Metadata.Name)] = evidence
	}
	for _, item := range endpointSliceItems {
		if strings.TrimSpace(item.Metadata.Name) == "" || strings.TrimSpace(item.Metadata.Namespace) == "" {
			return managedAppKubeSnapshot{}, fmt.Errorf("decode kubernetes endpoint slice: metadata name/namespace is missing")
		}
		serviceName := strings.TrimSpace(item.Metadata.Labels["kubernetes.io/service-name"])
		if serviceName == "" {
			continue
		}
		key := kubeNamespacedKey(item.Metadata.Namespace, serviceName)
		snapshot.releaseEndpointSlices[key] = append(snapshot.releaseEndpointSlices[key], item)
		evidence := snapshot.endpointSlices[key]
		evidence.Present = true
		for _, endpoint := range item.Endpoints {
			if endpoint.Conditions.Ready != nil && *endpoint.Conditions.Ready {
				evidence.ReadyAddresses += len(endpoint.Addresses)
			} else {
				evidence.NotReadyAddresses += len(endpoint.Addresses)
			}
		}
		snapshot.endpointSlices[key] = evidence
	}

	return snapshot, nil
}

func decodeKubeObject(raw map[string]any, out any) error {
	data, err := json.Marshal(raw)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}

func kubeNamespacedKey(namespace, name string) string {
	return strings.TrimSpace(namespace) + "/" + strings.TrimSpace(name)
}

func (c *managedAppStatusClient) doJSON(ctx context.Context, apiPath string, out any) error {
	return c.doRequest(ctx, http.MethodGet, apiPath, "", nil, out)
}

func (c *managedAppStatusClient) doRequest(ctx context.Context, method, apiPath, contentType string, body any, out any) error {
	var payload io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("marshal kubernetes request: %w", err)
		}
		payload = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+apiPath, payload)
	if err != nil {
		return fmt.Errorf("create kubernetes request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	req.Header.Set("Accept", "application/json")
	if strings.TrimSpace(contentType) != "" {
		req.Header.Set("Content-Type", contentType)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("kubernetes request %s %s: %w", method, apiPath, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		responseBody, readErr := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		if readErr != nil {
			return fmt.Errorf("read kubernetes error response: %w", readErr)
		}
		return kubestatus.Request(method, apiPath, resp.StatusCode, responseBody)
	}
	if out != nil {
		return appobservation.DecodeResponse(resp.Body, out)
	}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return fmt.Errorf("read kubernetes response: %w", err)
	}

	return nil
}

func (s *Server) overlayManagedAppStatuses(ctx context.Context, apps []model.App) []model.App {
	if len(apps) == 0 {
		return apps
	}
	started := time.Now()
	runtimeByID := s.observationRuntimeByID(apps)
	serverTimingFromContext(ctx).Add("observation_runtimes", time.Since(started))

	cached, ok, expired := s.managedAppStatusCache.GetObservedList()
	if ok && !expired {
		return s.applyManagedAppListObservation(apps, cached, runtimeByID, true, "")
	}

	fresh, err := s.refreshManagedAppStatuses(ctx)
	if err != nil {
		if s.shouldLogManagedAppStatusError(err) && s.log != nil {
			s.log.Printf("managed app status overlay list error: %v", err)
		}
		if ok {
			return s.applyManagedAppListObservation(apps, cached, runtimeByID, false, err.Error())
		}
		return s.applyUnknownManagedAppObservation(apps, runtimeByID, err.Error())
	}
	return s.applyManagedAppListObservation(apps, fresh, runtimeByID, true, "")
}

func (s *Server) overlayManagedAppStatus(ctx context.Context, app model.App) model.App {
	runtimeByID := s.observationRuntimeByID([]model.App{app})
	cached, ok, expired := s.managedAppStatusCache.GetObservedApp(managedAppStatusCacheKey(app))
	if ok && !expired {
		return s.applyManagedAppObservation(app, cached, runtimeByID, true, "")
	}

	fresh, err := s.refreshManagedAppStatus(ctx, app)
	if err != nil {
		if s.shouldLogManagedAppStatusError(err) && s.log != nil {
			s.log.Printf("managed app status overlay get error for app %s: %v", app.ID, err)
		}
		if ok {
			return s.applyManagedAppObservation(app, cached, runtimeByID, false, err.Error())
		}
		return s.applyUnknownManagedAppObservation([]model.App{app}, runtimeByID, err.Error())[0]
	}
	return s.applyManagedAppObservation(app, fresh, runtimeByID, true, "")
}

func (s *Server) overlayManagedAppStatusCached(app model.App) model.App {
	cached, ok, expired := s.managedAppStatusCache.GetObservedApp(managedAppStatusCacheKey(app))
	if ok {
		if expired {
			s.refreshManagedAppStatusesAsync()
		}
		return s.applyManagedAppObservation(app, cached, s.observationRuntimeByID([]model.App{app}), !expired, "")
	}

	list, listOK, listExpired := s.managedAppStatusCache.GetObservedList()
	if listOK {
		if listExpired {
			s.refreshManagedAppStatusesAsync()
		}
		entry := list.App(strings.TrimSpace(app.ID))
		return s.applyManagedAppObservation(app, entry, s.observationRuntimeByID([]model.App{app}), !listExpired, "")
	}

	s.refreshManagedAppStatusesAsync()
	return s.applyUnknownManagedAppObservation([]model.App{app}, s.observationRuntimeByID([]model.App{app}), "live runtime observation is pending")[0]
}

func (s *Server) overlayManagedAppStatusesCached(apps []model.App) []model.App {
	if len(apps) == 0 {
		return apps
	}
	cached, ok, expired := s.managedAppStatusCache.GetObservedList()
	if ok {
		if expired {
			s.refreshManagedAppStatusesAsync()
		}
		return s.applyManagedAppListObservation(apps, cached, s.observationRuntimeByID(apps), !expired, "")
	}
	s.refreshManagedAppStatusesAsync()
	return s.applyUnknownManagedAppObservation(apps, s.observationRuntimeByID(apps), "live runtime observation is pending")
}

func (s *Server) overlayManagedAppStatusesForEdgeRoutesCached(apps []model.App, runtimeByID map[string]model.Runtime) []model.App {
	overlaid, _ := s.overlayManagedAppStatusesForEdgeRoutesCachedWithProvenance(apps, runtimeByID)
	return overlaid
}

func (s *Server) overlayManagedAppStatusesForEdgeRoutesCachedWithProvenance(apps []model.App, runtimeByID map[string]model.Runtime) ([]model.App, map[string]managedAppObservationProvenance) {
	return s.overlayManagedAppStatusesForEdgeRoutesCachedWithProvenanceAt(apps, runtimeByID, time.Now().UTC())
}

func (s *Server) overlayManagedAppStatusesForEdgeRoutesCachedWithProvenanceAt(apps []model.App, runtimeByID map[string]model.Runtime, now time.Time) ([]model.App, map[string]managedAppObservationProvenance) {
	if len(apps) == 0 {
		return apps, nil
	}
	now = now.UTC()
	cached, ok, expired := s.managedAppStatusCache.GetObservedList()
	if ok {
		if expired {
			s.refreshManagedAppStatusesAsync()
		}
		// Cache expiry schedules a refresh; it does not invalidate a successful
		// runtime observation that is still inside the publication freshness SLA.
		// Marking that short refresh window stale makes edge routes flap on every
		// cache cycle even though the underlying evidence has not aged out.
		fresh := appobservation.TimestampFresh(cached.RefreshedAt, now)
		return s.applyManagedAppListObservation(apps, cached, runtimeByID, fresh, ""), managedAppListObservationProvenance(apps, cached, expired, fresh)
	}
	s.refreshManagedAppStatusesAsync()
	return s.applyUnknownManagedAppObservationAt(apps, runtimeByID, "live runtime observation is pending", now), managedAppUnknownObservationProvenance(apps)
}

type observedControls struct {
	states map[string]store.AppRuntimeControlState
	failed bool
}

func (s *Server) observedAppRuntimeControlStates(apps []model.App) observedControls {
	if s == nil || s.store == nil {
		return observedControls{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	states, err := s.store.AppRuntimeControlStates(ctx, apps)
	return observedControls{states: states, failed: err != nil}
}

func (s *Server) applyManagedAppObservation(app model.App, entry managedAppStatusCacheEntry, runtimeByID map[string]model.Runtime, fresh bool, errorMessage string) model.App {
	return s.applyManagedAppObservationWithControls(app, entry, runtimeByID, fresh, errorMessage, s.observedAppRuntimeControlStates([]model.App{app}))
}

func (s *Server) applyManagedAppObservationWithControls(app model.App, entry managedAppStatusCacheEntry, runtimeByID map[string]model.Runtime, fresh bool, errorMessage string, batch observedControls) model.App {
	controls, found := batch.states[app.ID]
	controlsReadFailed := batch.failed || (batch.states != nil && !found)
	if !entry.Found && !appMayUseManagedRuntime(app, runtimeByID) {
		return app
	}
	complete := entry.OK
	if complete && entry.Evidence.AppObservationKey != "" && entry.Evidence.AppObservationKey != managedAppRuntimeEvidenceObservationKey(app) {
		complete = false
		fresh = false
		errorMessage = "cached runtime observation belongs to a different app revision"
		s.refreshManagedAppStatusesAsync()
	}
	if !complete && strings.TrimSpace(errorMessage) == "" {
		errorMessage = "live runtime observation is unavailable"
	}
	managed := entry.Managed
	if complete && fresh && entry.Evidence.ServingReleaseReady && !controls.Held() && !controlsReadFailed {
		if managed.Metadata.Generation <= 0 {
			managed.Metadata.Generation = 1
		}
		managed.Status.ObservedGeneration = managed.Metadata.Generation
		managed.Status.Phase = runtime.ManagedAppPhaseReady
		managed.Status.DesiredReplicas = app.Spec.Replicas
		managed.Status.ReadyReplicas = app.Spec.Replicas
		managed.Status.Message = "stable release " + entry.Evidence.ServingReleaseID + " is serving the desired image"
	}
	observed := runtime.CalculateAppObservedStatus(app, runtime.AppRuntimeObservation{
		BillingPausePhase:        controls.BillingPausePhase,
		TenantAccessHeld:         controls.TenantAccessHeld,
		RuntimeControlReadFailed: controlsReadFailed,
		ManagedApp:               managed,
		Found:                    entry.Found,
		Complete:                 complete,
		Fresh:                    fresh && complete,
		ObservedAt:               entry.RefreshedAt,
		ClusterID:                entry.ClusterID,
		EvidenceSource:           runtime.AppObservationSourceKubernetesAPI,
		EvidenceSources:          entry.Evidence.EvidenceSources,
		NamespacePresent:         entry.Evidence.NamespacePresent,
		ServicePresent:           entry.Evidence.ServicePresent,
		EndpointPresent:          entry.Evidence.EndpointPresent,
		EndpointReady:            entry.Evidence.EndpointReady,
		PhysicalReplicas:         entry.Evidence.PhysicalReplicas,
		ServingReplicas:          entry.Evidence.ServingReplicas,
		PhysicalDesiredReplicas:  entry.Evidence.PhysicalDesiredReplicas,
		WorkloadStopPending:      entry.Evidence.WorkloadStopPending,
		ImagePresent:             entry.Evidence.ImagePresent,
		ImageRef:                 entry.Evidence.ImageRef,
		CurrentRuntimeID:         entry.Evidence.CurrentRuntimeID,
		ServingReleaseID:         entry.Evidence.ServingReleaseID,
		InvariantViolations:      entry.Evidence.InvariantViolations,
		ErrorMessage:             errorMessage,
	})
	out := runtime.ApplyAppObservedStatus(app, observed)
	if observed.ServingReleaseID != "" {
		// The effective status describes this specific observed release. The
		// ManagedApp can still carry readiness history from its old canonical pod.
		out.Status.CurrentReleaseStartedAt = nil
		if at := entry.Evidence.ServingReleaseCreatedAt; !at.IsZero() {
			started := at.UTC()
			out.Status.CurrentReleaseStartedAt = &started
		}
		out.Status.CurrentReleaseReadyAt = nil
		if at := entry.Evidence.ServingReleaseReadyAt; at != nil && !at.IsZero() {
			ready := at.UTC()
			out.Status.CurrentReleaseReadyAt = &ready
		}
	}
	return out
}

func (s *Server) applyManagedAppListObservation(apps []model.App, entry managedAppStatusListCacheEntry, runtimeByID map[string]model.Runtime, fresh bool, errorMessage string) []model.App {
	batch := s.observedAppRuntimeControlStates(apps)
	out := make([]model.App, 0, len(apps))
	for _, app := range apps {
		observation := entry.App(strings.TrimSpace(app.ID))
		out = append(out, s.applyManagedAppObservationWithControls(app, observation, runtimeByID, fresh, errorMessage, batch))
	}
	return out
}

func (s *Server) applyUnknownManagedAppObservation(apps []model.App, runtimeByID map[string]model.Runtime, errorMessage string) []model.App {
	return s.applyUnknownManagedAppObservationAt(apps, runtimeByID, errorMessage, time.Now().UTC())
}

func (s *Server) applyUnknownManagedAppObservationAt(apps []model.App, runtimeByID map[string]model.Runtime, errorMessage string, observedAt time.Time) []model.App {
	batch := s.observedAppRuntimeControlStates(apps)
	entry := managedAppStatusCacheEntry{OK: false, RefreshedAt: observedAt.UTC()}
	out := make([]model.App, 0, len(apps))
	for _, app := range apps {
		out = append(out, s.applyManagedAppObservationWithControls(app, entry, runtimeByID, false, errorMessage, batch))
	}
	return out
}

func (s *Server) observationRuntimeByID(apps []model.App) map[string]model.Runtime {
	runtimes := make(map[string]model.Runtime)
	if s != nil && s.store != nil {
		if values, err := s.store.ListRuntimes("", true); err == nil {
			for _, value := range values {
				runtimes[strings.TrimSpace(value.ID)] = value
			}
		}
	}
	for _, app := range apps {
		if strings.TrimSpace(app.Spec.RuntimeID) == model.DefaultManagedRuntimeID {
			runtimes[model.DefaultManagedRuntimeID] = model.Runtime{ID: model.DefaultManagedRuntimeID, Type: model.RuntimeTypeManagedShared}
		}
	}
	return runtimes
}

func appUsesManagedRuntime(app model.App, runtimeByID map[string]model.Runtime) bool {
	runtimeObj, ok := runtimeByID[strings.TrimSpace(appproxy.RuntimeID(app))]
	if !ok {
		return false
	}
	switch strings.TrimSpace(runtimeObj.Type) {
	case "", model.RuntimeTypeManagedShared, model.RuntimeTypeManagedOwned:
		return true
	default:
		return false
	}
}

func appMayUseManagedRuntime(app model.App, runtimeByID map[string]model.Runtime) bool {
	if strings.TrimSpace(app.Spec.RuntimeID) == model.DefaultManagedRuntimeID {
		return true
	}
	if appUsesManagedRuntime(app, runtimeByID) {
		return true
	}
	// During a migration the durable desired runtime can already be managed
	// while Status.CurrentRuntimeID still names the source runtime (or vice
	// versa). Inspect both identities; choosing only the current one would
	// skip the live observer and leave a stale deployed projection in place.
	for _, runtimeID := range []string{app.Status.CurrentRuntimeID, app.Spec.RuntimeID} {
		runtimeID = strings.TrimSpace(runtimeID)
		if runtimeID == "" || runtimeID == appproxy.RuntimeID(app) {
			continue
		}
		runtimeObj, ok := runtimeByID[runtimeID]
		if !ok {
			continue
		}
		switch strings.TrimSpace(runtimeObj.Type) {
		case "", model.RuntimeTypeManagedShared, model.RuntimeTypeManagedOwned:
			return true
		}
	}
	// A nil/empty runtime inventory is an observation failure, not evidence
	// that an app uses an external runtime. Treat a non-empty runtime id as
	// eligible so the caller reports unknown instead of reusing stale state.
	return len(runtimeByID) == 0 && strings.TrimSpace(appproxy.RuntimeID(app)) != ""
}

func managedAppStatusCacheKey(app model.App) string {
	if id := strings.TrimSpace(app.ID); id != "" {
		return id
	}
	tenantID := strings.TrimSpace(app.TenantID)
	name := strings.TrimSpace(app.Name)
	if tenantID == "" && name == "" {
		return ""
	}
	return tenantID + "/" + name
}

func managedAppRuntimeEvidenceObservationKey(app model.App) string {
	type imageSource struct {
		Type             string `json:"type,omitempty"`
		ImageRef         string `json:"image_ref,omitempty"`
		ResolvedImageRef string `json:"resolved_image_ref,omitempty"`
	}
	type observationInput struct {
		ID               string      `json:"id"`
		TenantID         string      `json:"tenant_id"`
		Name             string      `json:"name"`
		Image            string      `json:"image"`
		Ports            []int       `json:"ports,omitempty"`
		Replicas         int         `json:"replicas"`
		RuntimeID        string      `json:"runtime_id"`
		CurrentRuntimeID string      `json:"current_runtime_id"`
		NetworkMode      string      `json:"network_mode,omitempty"`
		SSHEnabled       bool        `json:"ssh_enabled"`
		StoredPhase      string      `json:"stored_phase,omitempty"`
		Source           imageSource `json:"source"`
		BuildSource      imageSource `json:"build_source"`
	}

	storedPhase := app.Status.Phase
	if app.StoredStatus != nil {
		storedPhase = app.StoredStatus.Phase
	}
	source := imageSource{}
	if app.Source != nil {
		source = imageSource{
			Type:             strings.TrimSpace(app.Source.Type),
			ImageRef:         strings.TrimSpace(app.Source.ImageRef),
			ResolvedImageRef: strings.TrimSpace(app.Source.ResolvedImageRef),
		}
	}
	buildSource := imageSource{}
	if build := model.AppBuildSource(app); build != nil {
		buildSource = imageSource{
			Type:             strings.TrimSpace(build.Type),
			ImageRef:         strings.TrimSpace(build.ImageRef),
			ResolvedImageRef: strings.TrimSpace(build.ResolvedImageRef),
		}
	}
	payload, _ := json.Marshal(observationInput{
		ID:               strings.TrimSpace(app.ID),
		TenantID:         strings.TrimSpace(app.TenantID),
		Name:             strings.TrimSpace(app.Name),
		Image:            strings.TrimSpace(app.Spec.Image),
		Ports:            append([]int(nil), app.Spec.Ports...),
		Replicas:         app.Spec.Replicas,
		RuntimeID:        strings.TrimSpace(app.Spec.RuntimeID),
		CurrentRuntimeID: strings.TrimSpace(app.Status.CurrentRuntimeID),
		NetworkMode:      model.NormalizeAppNetworkMode(app.Spec.NetworkMode),
		SSHEnabled:       model.AppSSHEnabled(app.Spec),
		StoredPhase:      strings.TrimSpace(storedPhase),
		Source:           source,
		BuildSource:      buildSource,
	})
	return string(payload)
}

func (s *Server) managedAppStatusClient() (*managedAppStatusClient, error) {
	clientFactory := s.newManagedAppStatusClient
	if clientFactory == nil {
		clientFactory = newManagedAppStatusClient
	}
	client, err := clientFactory()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errManagedAppStatusClientUnavailable, err)
	}
	return client, nil
}

func (s *Server) managedAppStatusRefreshContext(parent context.Context) (context.Context, context.CancelFunc) {
	timeout := s.managedAppStatusCache.RefreshTimeout()
	if parent == nil {
		return context.WithTimeout(context.Background(), timeout)
	}
	return context.WithTimeout(parent, timeout)
}

func (s *Server) shouldLogManagedAppStatusError(err error) bool {
	return err != nil && !errors.Is(err, errManagedAppStatusClientUnavailable) && !errors.Is(err, appobservation.ErrRefreshBackoff)
}

func (s *Server) buildManagedAppRuntimeEvidence(
	app model.App,
	managed runtime.ManagedAppObject,
	found bool,
	snapshot managedAppKubeSnapshot,
) (managedAppRuntimeEvidence, error) {
	return s.buildManagedAppRuntimeEvidenceWithStoreSnapshot(app, managed, found, snapshot, nil)
}

func (s *Server) buildManagedAppRuntimeEvidenceWithStoreSnapshot(
	app model.App,
	managed runtime.ManagedAppObject,
	found bool,
	snapshot managedAppKubeSnapshot,
	storeSnapshot *managedAppStoreSnapshot,
) (managedAppRuntimeEvidence, error) {
	evidence := managedAppRuntimeEvidence{
		AppObservationKey: managedAppRuntimeEvidenceObservationKey(app),
		EvidenceSources:   []string{runtime.AppObservationSourceKubernetesAPI},
	}
	if found {
		evidence.ManagedGeneration = managed.Metadata.Generation
		evidence.ManagedObservedGeneration = managed.Status.ObservedGeneration
		evidence.ManagedImageDigest = edgeObservationDigest(managed.Spec.AppSpec.Image)
		evidence.ManagedDesiredReplicas = managed.Status.DesiredReplicas
		evidence.ManagedReadyReplicas = managed.Status.ReadyReplicas
		expectedName := strings.TrimSpace(runtime.ManagedAppResourceName(app))
		expectedNamespace := strings.TrimSpace(runtime.NamespaceForTenant(app.TenantID))
		if observedName := strings.TrimSpace(managed.Metadata.Name); observedName != expectedName {
			evidence.InvariantViolations = append(evidence.InvariantViolations, "managed_app_name_mismatch")
		}
		if observedNamespace := strings.TrimSpace(managed.Metadata.Namespace); observedNamespace != expectedNamespace {
			evidence.InvariantViolations = append(evidence.InvariantViolations, "managed_app_namespace_mismatch")
		}
		if observedAppID := strings.TrimSpace(managed.Spec.AppID); observedAppID != "" && observedAppID != strings.TrimSpace(app.ID) {
			evidence.InvariantViolations = append(evidence.InvariantViolations, "managed_app_identity_mismatch")
		}
		if observedTenantID := strings.TrimSpace(managed.Spec.TenantID); observedTenantID != "" && observedTenantID != strings.TrimSpace(app.TenantID) {
			evidence.InvariantViolations = append(evidence.InvariantViolations, "managed_app_tenant_mismatch")
		}
		observedRuntimeID := strings.TrimSpace(managed.Spec.AppSpec.RuntimeID)
		evidence.CurrentRuntimeID = observedRuntimeID
		if observedRuntimeID != "" {
			expectedRuntimeIDs := map[string]struct{}{}
			for _, runtimeID := range []string{app.Spec.RuntimeID, app.Status.CurrentRuntimeID} {
				if runtimeID = strings.TrimSpace(runtimeID); runtimeID != "" {
					expectedRuntimeIDs[runtimeID] = struct{}{}
				}
			}
			if len(expectedRuntimeIDs) > 0 {
				if _, matches := expectedRuntimeIDs[observedRuntimeID]; !matches {
					evidence.InvariantViolations = append(evidence.InvariantViolations, "managed_app_runtime_mismatch")
				}
			}
		}
	}
	namespace := runtime.NamespaceForTenant(app.TenantID)
	_, namespaceExists := snapshot.namespaces[strings.TrimSpace(namespace)]
	namespacePresent := namespaceExists
	evidence.NamespacePresent = &namespacePresent

	// Use the durable spec as the identity source. A found ManagedApp can
	// carry a stale/foreign spec during a migration; its metadata identity is
	// still authoritative for generation, while child names must remain tied
	// to the app being observed.
	serviceRequired := model.AppHasClusterService(app.Spec) || model.AppSSHEnabled(app.Spec)
	canonicalServiceName := runtime.RuntimeAppServiceName(app)
	canonicalDeploymentName := runtime.RuntimeAppResourceName(app)
	serviceName := canonicalServiceName
	deploymentName := canonicalDeploymentName
	servingRelease, servingReleaseFound := s.servingReleaseTrafficTargetWithSnapshot(app, storeSnapshot)
	if servingReleaseFound {
		if name := strings.TrimSpace(servingRelease.ServiceName); name != "" {
			serviceName = name
		}
		if name := strings.TrimSpace(servingRelease.DeploymentName); name != "" {
			deploymentName = name
		}
		releaseDeployment, releaseDeploymentFound := snapshot.deployments[kubeNamespacedKey(namespace, deploymentName)]
		releaseDeploymentReady := releaseDeploymentFound && deploymentCurrentCohortComplete(releaseDeployment) &&
			s.observedRuntimeImageRefsEquivalent(app, servingRelease.ResolvedImageRef, firstDeploymentContainerImage(releaseDeployment))
		if !releaseDeploymentReady {
			canonicalDeployment, canonicalDeploymentFound := snapshot.deployments[kubeNamespacedKey(namespace, canonicalDeploymentName)]
			canonicalDeploymentReady := canonicalDeploymentFound && deploymentCurrentCohortComplete(canonicalDeployment) &&
				s.observedRuntimeImageRefsEquivalent(app, servingRelease.ResolvedImageRef, firstDeploymentContainerImage(canonicalDeployment))
			if canonicalDeploymentReady {
				deploymentName = canonicalDeploymentName
				serviceName = canonicalServiceName
			}
		}
	}
	serviceKey := kubeNamespacedKey(namespace, serviceName)
	deploymentKey := kubeNamespacedKey(namespace, deploymentName)

	if serviceRequired || snapshot.endpointSlices[serviceKey].Present || snapshot.endpoints[serviceKey].Present {
		_, serviceExists := snapshot.services[serviceKey]
		servicePresent := serviceExists
		evidence.ServicePresent = &servicePresent
		endpoint, endpointExists := snapshot.endpoints[serviceKey]
		slice := snapshot.endpointSlices[serviceKey]
		// Prefer EndpointSlice whenever that API is available, even when this
		// service has no slice. Falling back to legacy Endpoints merely because
		// the slice map lacks a key could advertise a stale endpoint from the
		// older API after the current slice inventory has gone empty.
		// Combining the two sources with OR could advertise a ready route from a
		// stale legacy Endpoints object while the current slices report zero
		// ready addresses. The fallback is used only when the EndpointSlice API
		// itself is unavailable.
		endpointPresent := endpointExists && endpoint.Present
		endpointReady := endpointPresent && endpoint.ReadyAddresses > 0
		if snapshot.endpointSlicesAvailable {
			endpointPresent = slice.Present
			endpointReady = slice.Present && slice.ReadyAddresses > 0
		}
		evidence.EndpointPresent = &endpointPresent
		evidence.EndpointReady = &endpointReady
	}
	deploymentImageMatches := false
	// A stopped spec may no longer carry an image. Still observe any
	// remaining Deployment from the same complete namespace snapshot.
	deployment, deploymentExists := snapshot.deployments[deploymentKey]
	evidence.WorkloadStopPending = snapshot.activeWorkloads[kubeNamespacedKey(app.TenantID, app.ID)] ||
		(deploymentExists && !deploymentStopped(deployment))
	if deploymentExists || app.Spec.Replicas > 0 || strings.TrimSpace(app.Spec.Image) != "" {
		physicalDesired := 0
		physicalReady := 0
		servingReady := 0
		if deploymentExists {
			servingReady = model.MinObservedReplicaCount(deployment.Status.ReadyReplicas, deployment.Status.AvailableReplicas)
			evidence.DeploymentUID = deployment.Metadata.UID
			evidence.DeploymentReleaseKey = deployment.Spec.Template.Metadata.Annotations.ReleaseKey
			evidence.DeploymentGeneration = deployment.Metadata.Generation
			evidence.DeploymentObservedGeneration = deployment.Status.ObservedGeneration
			evidence.DeploymentImageDigest = edgeObservationDigest(firstDeploymentContainerImage(deployment))
			evidence.DeploymentReplicas = deployment.Status.Replicas
			evidence.DeploymentUpdatedReplicas = deployment.Status.UpdatedReplicas
			evidence.DeploymentReadyReplicas = deployment.Status.ReadyReplicas
			evidence.DeploymentAvailableReplicas = deployment.Status.AvailableReplicas
			if deployment.Spec.Replicas != nil {
				physicalDesired = *deployment.Spec.Replicas
			}
			// Deployment readyReplicas can still belong to the previous
			// ReplicaSet after the template/generation changed. Only replicas
			// that are simultaneously updated, ready, and available are current
			// physical proof for this generation.
			physicalReady = model.MinObservedReplicaCount(
				deployment.Status.UpdatedReplicas,
				deployment.Status.ReadyReplicas,
				deployment.Status.AvailableReplicas,
			)
			if servingReleaseFound {
				deploymentImageMatches = deploymentCurrentCohortComplete(deployment) && s.observedRuntimeImageRefsEquivalent(app, servingRelease.ResolvedImageRef, firstDeploymentContainerImage(deployment))
			}
		}
		if !deploymentExists || !deploymentCurrentCohortComplete(deployment) {
			storedStatus := app.Status
			if app.StoredStatus != nil {
				storedStatus = *app.StoredStatus
			}
			if runtimeID := strings.TrimSpace(storedStatus.CurrentRuntimeID); runtimeID != "" {
				evidence.CurrentRuntimeID = runtimeID
			}
		}
		evidence.PhysicalDesiredReplicas = &physicalDesired
		evidence.PhysicalReplicas = &physicalReady
		evidence.ServingReplicas = &servingReady
		if deploymentExists && (deployment.Metadata.Generation <= 0 || deployment.Status.ObservedGeneration < deployment.Metadata.Generation) {
			evidence.InvariantViolations = append(evidence.InvariantViolations, "deployment_generation_unobserved")
		}
	}

	imageRef := strings.TrimSpace(app.Spec.Image)
	if found && !servingReleaseFound {
		imageRef = strings.TrimSpace(managed.Spec.AppSpec.Image)
	}
	if servingReleaseFound {
		imageRef = strings.TrimSpace(servingRelease.ResolvedImageRef)
	}
	if imageRef != "" {
		evidence.ImageRef = imageRef
		managedImage := strings.Contains(imageRef, "/fugue-apps/")
		if managedImage && s != nil && s.store != nil {
			observedRuntimeID := strings.TrimSpace(app.Spec.RuntimeID)
			if found {
				// Runtime identity from the object in this Kubernetes snapshot is
				// the only image-location scope that can be associated with the
				// current target during a migration. Do not use the durable source
				// runtime when the target object has already been created.
				if runtimeID := strings.TrimSpace(managed.Spec.AppSpec.RuntimeID); runtimeID != "" {
					observedRuntimeID = runtimeID
				}
			}
			present, locationObservation, err := s.currentManagedImagePresenceWithStoreSnapshot(app, imageRef, observedRuntimeID, storeSnapshot)
			if err != nil {
				return managedAppRuntimeEvidence{}, err
			}
			evidence.ImagePresent = present
			evidence.ImageLocationStatus = locationObservation.status
			evidence.ImageLocationSource = locationObservation.source
			evidence.ImageLocationObservedAt = locationObservation.observedAt
			evidence.EvidenceSources = append(evidence.EvidenceSources, "image_location_store")
		}
		if deployment, deploymentExists := snapshot.deployments[deploymentKey]; deploymentExists &&
			deploymentCurrentCohortComplete(deployment) {
			deployedImage := firstDeploymentContainerImage(deployment)
			if deployedImage != "" {
				matches := s.observedRuntimeImageRefsEquivalent(app, imageRef, deployedImage)
				if matches {
					if evidence.ImagePresent == nil {
						evidence.ImagePresent = &matches
					}
				} else {
					evidence.InvariantViolations = append(evidence.InvariantViolations, "current_image_mismatch")
				}
			}
		}
	}
	if servingReleaseFound && found && app.Spec.Replicas > 0 && namespacePresent && deploymentImageMatches &&
		evidence.PhysicalDesiredReplicas != nil && *evidence.PhysicalDesiredReplicas >= app.Spec.Replicas &&
		evidence.PhysicalReplicas != nil && *evidence.PhysicalReplicas >= app.Spec.Replicas &&
		(!serviceRequired || (boolPointerTrue(evidence.ServicePresent) && boolPointerTrue(evidence.EndpointReady))) {
		evidence.ServingReleaseReady = true
		evidence.ServingReleaseID = strings.TrimSpace(servingRelease.ID)
		evidence.ServingReleaseCreatedAt = servingRelease.CreatedAt
		evidence.ServingReleaseReadyAt = servingRelease.ReadyAt
		evidence.EvidenceSources = append(evidence.EvidenceSources, "app_release_traffic_policy")
	}

	// Record contradictions as explicit invariant evidence. The calculator
	// decides the observed phase; this list is never inferred from stored
	// replicas alone.
	if found && app.Spec.Replicas > 0 {
		storedPhase := app.Status.Phase
		if app.StoredStatus != nil {
			storedPhase = app.StoredStatus.Phase
		}
		if strings.EqualFold(strings.TrimSpace(storedPhase), "deployed") && managed.Status.ReadyReplicas == 0 {
			evidence.InvariantViolations = append(evidence.InvariantViolations, "stored_deployed_but_observed_ready_zero")
		}
	}
	return evidence, nil
}

func (s *Server) servingReleaseTrafficTarget(app model.App) (model.AppRelease, bool) {
	return s.servingReleaseTrafficTargetWithSnapshot(app, nil)
}

func (s *Server) servingReleaseTrafficTargetWithSnapshot(app model.App, snapshot *managedAppStoreSnapshot) (model.AppRelease, bool) {
	if s == nil || s.store == nil || strings.TrimSpace(app.ID) == "" {
		return model.AppRelease{}, false
	}
	var policy model.AppTrafficPolicy
	var err error
	if snapshot == nil {
		policy, err = s.store.GetAppTrafficPolicy(app.TenantID, true, app.ID)
	} else {
		policy = snapshot.policies[app.ID]
	}
	if err != nil || !strings.EqualFold(strings.TrimSpace(policy.Mode), model.AppTrafficModeSingle) ||
		policy.StableWeight != 100 || policy.CandidateWeight != 0 || strings.TrimSpace(policy.StableReleaseID) == "" {
		return model.AppRelease{}, false
	}
	var release model.AppRelease
	if snapshot == nil {
		release, err = s.store.GetAppRelease(app.TenantID, true, policy.StableReleaseID)
	} else {
		release = snapshot.releases[policy.StableReleaseID]
	}
	release = releaseflow.CanonicalStableTarget(app, release)
	if err != nil || strings.TrimSpace(release.AppID) != strings.TrimSpace(app.ID) ||
		!strings.EqualFold(strings.TrimSpace(release.Role), model.AppReleaseRoleStable) ||
		!(strings.EqualFold(strings.TrimSpace(release.Status), model.AppReleaseStatusServing) || strings.EqualFold(strings.TrimSpace(release.Status), model.AppReleaseStatusReady)) ||
		strings.TrimSpace(release.DeploymentName) == "" || strings.TrimSpace(release.ResolvedImageRef) == "" ||
		!s.observedRuntimeImageRefsEquivalent(app, app.Spec.Image, release.ResolvedImageRef) {
		return model.AppRelease{}, false
	}
	return release, true
}

func boolPointerTrue(value *bool) bool {
	return value != nil && *value
}

func deploymentCurrentCohortComplete(deployment kubeDeploymentRuntimeEvidence) bool {
	return releaseproof.DeploymentCurrentCohortComplete(deployment)
}

func (s *Server) observedRuntimeImageRefsEquivalent(app model.App, expected, actual string) bool {
	expected = strings.TrimSpace(expected)
	actual = strings.TrimSpace(actual)
	if expected == "" || actual == "" {
		return false
	}
	if expected == actual {
		return true
	}
	// A managed image has a registry push address and a runtime pull address.
	// They identify the same artifact when both normalize through the server's
	// configured mapping; raw string comparison would create a false mismatch.
	expected = appimages.NormalizeRuntimeImageRefForSource(
		expected,
		model.AppBuildSource(app),
		s.registryPushBase,
		s.registryPullBase,
	)
	actual = appimages.NormalizeRuntimeImageRefForSource(
		actual,
		model.AppBuildSource(app),
		s.registryPushBase,
		s.registryPullBase,
	)
	return expected != "" && expected == actual
}

func firstDeploymentContainerImage(deployment kubeDeploymentRuntimeEvidence) string {
	for _, container := range deployment.Spec.Template.Spec.Containers {
		if image := strings.TrimSpace(container.Image); image != "" {
			return image
		}
	}
	return ""
}

type managedImageLocationObservation struct {
	status     string
	source     string
	observedAt time.Time
}

func (s *Server) currentManagedImagePresence(app model.App, imageRef, runtimeID string) (*bool, error) {
	present, _, err := s.currentManagedImagePresenceWithObservation(app, imageRef, runtimeID)
	return present, err
}

func (s *Server) currentManagedImagePresenceWithObservation(app model.App, imageRef, runtimeID string) (*bool, managedImageLocationObservation, error) {
	return s.currentManagedImagePresenceWithStoreSnapshot(app, imageRef, runtimeID, nil)
}

func (s *Server) currentManagedImagePresenceWithStoreSnapshot(app model.App, imageRef, runtimeID string, snapshot *managedAppStoreSnapshot) (*bool, managedImageLocationObservation, error) {
	// Image-location rows without a runtime identity cannot be tied to the
	// current migration target (and may have been written by the source
	// cluster). They are diagnostic history, not observed runtime evidence.
	runtimeID = strings.TrimSpace(runtimeID)
	if runtimeID == "" {
		return nil, managedImageLocationObservation{}, nil
	}
	listLocations := s.store.ListImageLocations
	if snapshot != nil {
		listLocations = snapshot.imageLocations
	}
	refs := []string{strings.TrimSpace(imageRef)}
	if app.Source != nil {
		refs = append(refs, strings.TrimSpace(app.Source.ResolvedImageRef), strings.TrimSpace(app.Source.ImageRef))
	}
	seenRefs := make(map[string]struct{}, len(refs))
	cutoff := time.Now().UTC().Add(-defaultImageCacheInventoryTTL)
	hasFreshNegative := false
	hasFreshPending := false
	pendingObservation := managedImageLocationObservation{}
	negativeObservation := managedImageLocationObservation{}
	for _, ref := range refs {
		ref = strings.TrimSpace(ref)
		if ref == "" {
			continue
		}
		if _, exists := seenRefs[ref]; exists {
			continue
		}
		seenRefs[ref] = struct{}{}
		for _, status := range []string{
			model.ImageLocationStatusPresent,
			model.ImageLocationStatusPulling,
			model.ImageLocationStatusMissing,
			model.ImageLocationStatusFailed,
		} {
			locations, err := listLocations(model.ImageLocationFilter{
				TenantID:  strings.TrimSpace(app.TenantID),
				AppID:     strings.TrimSpace(app.ID),
				ImageRef:  ref,
				Status:    status,
				RuntimeID: runtimeID,
			})
			if err != nil {
				return nil, managedImageLocationObservation{}, fmt.Errorf("list current image locations: %w", err)
			}
			for _, location := range locations {
				observedAt := location.UpdatedAt.UTC()
				if location.LastSeenAt != nil && location.LastSeenAt.After(observedAt) {
					observedAt = location.LastSeenAt.UTC()
				}
				if observedAt.IsZero() || observedAt.Before(cutoff) {
					continue
				}
				switch status {
				case model.ImageLocationStatusPresent:
					present := true
					return &present, managedImageLocationObservation{status: status, source: "image_location_store", observedAt: observedAt}, nil
				case model.ImageLocationStatusPulling:
					hasFreshPending = true
					if pendingObservation.observedAt.IsZero() || observedAt.After(pendingObservation.observedAt) {
						pendingObservation = managedImageLocationObservation{status: status, source: "image_location_store", observedAt: observedAt}
					}
				case model.ImageLocationStatusMissing, model.ImageLocationStatusFailed:
					hasFreshNegative = true
					if negativeObservation.observedAt.IsZero() || observedAt.After(negativeObservation.observedAt) {
						negativeObservation = managedImageLocationObservation{status: status, source: "image_location_store", observedAt: observedAt}
					}
				}
			}
		}
	}
	if hasFreshPending {
		return nil, pendingObservation, nil
	}
	if hasFreshNegative {
		present := false
		return &present, negativeObservation, nil
	}
	// No current physical report is unknown evidence, not proof that an image
	// is missing.  This distinction keeps historical inventory gaps from
	// turning healthy apps red while still failing closed on a fresh explicit
	// missing/failed report.
	return nil, managedImageLocationObservation{source: "image_location_store"}, nil
}

func (s *Server) fetchManagedAppStatus(ctx context.Context, app model.App) (entry managedAppStatusCacheEntry, err error) {
	sequence := managedAppObservationSequence{RefreshStarted: s.managedAppStatusCache.NextSequence()}
	s.logManagedAppRefreshEvent("by_app", "start", "started", sequence.RefreshStarted, nil)
	defer func() {
		if sequence.RefreshCompleted == 0 {
			failedSequence := s.managedAppStatusCache.NextSequence()
			s.logManagedAppRefreshEvent("by_app", "end", "error", failedSequence, err)
		}
	}()
	sequence.DurableAppsRead = s.managedAppStatusCache.NextSequence()
	client, err := s.managedAppStatusClient()
	if err != nil {
		return managedAppStatusCacheEntry{}, err
	}
	defer client.closeIdleConnections()

	refreshCtx, cancel := s.managedAppStatusRefreshContext(ctx)
	defer cancel()

	clusterID, err := client.getClusterID(refreshCtx)
	if err != nil {
		return managedAppStatusCacheEntry{}, err
	}
	managed, found, err := client.getManagedApp(refreshCtx, app)
	if err != nil {
		return managedAppStatusCacheEntry{}, err
	}
	if !found {
		// A namespaced GET 404 is ambiguous (object missing vs. CRD/API group
		// unavailable). Only a successful complete inventory can authorize the
		// unavailable/ready=0 result.
		managed, found, err = client.confirmManagedAppLookupAfterNotFound(refreshCtx, app)
		if err != nil {
			return managedAppStatusCacheEntry{}, err
		}
	}
	sequence.ManagedAppsRead = s.managedAppStatusCache.NextSequence()
	confirmedClusterID, err := client.getClusterID(refreshCtx)
	if err != nil {
		return managedAppStatusCacheEntry{}, err
	}
	if confirmedClusterID != clusterID {
		return managedAppStatusCacheEntry{}, fmt.Errorf("kubernetes cluster identity changed during managed app observation")
	}
	var evidence managedAppRuntimeEvidence
	if s != nil && s.store != nil {
		snapshot, snapshotErr := client.readRuntimeSnapshot(refreshCtx)
		if snapshotErr != nil {
			return managedAppStatusCacheEntry{}, snapshotErr
		}
		sequence.KubeSnapshotRead = s.managedAppStatusCache.NextSequence()
		finalClusterID, finalErr := client.getClusterID(refreshCtx)
		if finalErr != nil {
			return managedAppStatusCacheEntry{}, finalErr
		}
		if finalClusterID != clusterID {
			return managedAppStatusCacheEntry{}, fmt.Errorf("kubernetes cluster identity changed during runtime evidence observation")
		}
		evidence, err = s.buildManagedAppRuntimeEvidence(app, managed, found, snapshot)
		if err != nil {
			return managedAppStatusCacheEntry{}, err
		}
	}

	now := time.Now().UTC()
	sequence.RefreshCompleted = s.managedAppStatusCache.NextSequence()
	entry = managedAppStatusCacheEntry{
		Managed:     managed,
		Found:       found,
		OK:          true,
		ClusterID:   clusterID,
		Evidence:    evidence,
		RefreshedAt: now,
		ExpiresAt:   now.Add(s.managedAppStatusCache.TTL()),
		Sequence:    sequence,
	}
	s.managedAppStatusCache.SetApp(managedAppStatusCacheKey(app), entry)
	s.logManagedAppRefreshEvent("by_app", "end", "success", sequence.RefreshCompleted, nil)
	return entry, nil
}

func (s *Server) refreshManagedAppStatus(ctx context.Context, app model.App) (managedAppStatusCacheEntry, error) {
	key := managedAppStatusCacheKey(app)
	if key == "" {
		return managedAppStatusCacheEntry{}, fmt.Errorf("managed app cache key is empty")
	}

	return s.managedAppStatusCache.RefreshApp(key, func() (managedAppStatusCacheEntry, error) {
		return s.fetchManagedAppStatus(ctx, app)
	})
}

func (s *Server) fetchManagedAppStatuses(ctx context.Context) (managedAppStatusListCacheEntry, error) {
	return s.fetchManagedAppInventoryWithClusterIdentity(ctx, true)
}

func (s *Server) fetchManagedAppInventory(ctx context.Context) (managedAppStatusListCacheEntry, error) {
	return s.fetchManagedAppInventoryWithClusterIdentity(ctx, false)
}

func (s *Server) fetchManagedAppInventoryWithClusterIdentity(ctx context.Context, requireClusterIdentity bool) (entry managedAppStatusListCacheEntry, err error) {
	started := time.Now()
	timings := serverTimingFromContext(ctx)
	mark := func(name string) {
		timings.Add(name, time.Since(started))
		started = time.Now()
	}
	cacheLayer := "inventory"
	if requireClusterIdentity {
		cacheLayer = "list"
	}
	sequence := managedAppObservationSequence{RefreshStarted: s.managedAppStatusCache.NextSequence()}
	s.logManagedAppRefreshEvent(cacheLayer, "start", "started", sequence.RefreshStarted, nil)
	defer func() {
		if sequence.RefreshCompleted == 0 {
			failedSequence := s.managedAppStatusCache.NextSequence()
			s.logManagedAppRefreshEvent(cacheLayer, "end", "error", failedSequence, err)
		}
	}()
	client, err := s.managedAppStatusClient()
	if err != nil {
		return managedAppStatusListCacheEntry{}, err
	}
	defer client.closeIdleConnections()

	refreshCtx, cancel := s.managedAppStatusRefreshContext(ctx)
	defer cancel()

	clusterID := ""
	if requireClusterIdentity {
		clusterID, err = client.getClusterID(refreshCtx)
		if err != nil {
			return managedAppStatusListCacheEntry{}, err
		}
	}
	mark("observation_cluster_identity")
	var items map[string]runtime.ManagedAppObject
	if requireClusterIdentity {
		items, err = client.listObservedManagedAppsByAppID(refreshCtx)
	} else {
		items, err = client.listManagedAppsByAppID(refreshCtx)
	}
	if err != nil {
		return managedAppStatusListCacheEntry{}, err
	}
	mark("observation_managed_objects")
	sequence.ManagedAppsRead = s.managedAppStatusCache.NextSequence()
	if requireClusterIdentity {
		confirmedClusterID, err := client.getClusterID(refreshCtx)
		if err != nil {
			return managedAppStatusListCacheEntry{}, err
		}
		if confirmedClusterID != clusterID {
			return managedAppStatusListCacheEntry{}, fmt.Errorf("kubernetes cluster identity changed during managed app inventory observation")
		}
	}
	mark("observation_identity_confirmation")
	evidenceByAppID := make(map[string]managedAppRuntimeEvidence)
	if requireClusterIdentity && s != nil && s.store != nil {
		snapshot, snapshotErr := client.readRuntimeSnapshot(refreshCtx)
		if snapshotErr != nil {
			return managedAppStatusListCacheEntry{}, snapshotErr
		}
		mark("observation_kubernetes_snapshot")
		sequence.KubeSnapshotRead = s.managedAppStatusCache.NextSequence()
		finalClusterID, finalErr := client.getClusterID(refreshCtx)
		if finalErr != nil {
			return managedAppStatusListCacheEntry{}, finalErr
		}
		if finalClusterID != clusterID {
			return managedAppStatusListCacheEntry{}, fmt.Errorf("kubernetes cluster identity changed during runtime evidence observation")
		}
		mark("observation_identity_final")
		var apps []model.App
		if s != nil && s.store != nil {
			apps, err = s.listAppSummariesWithTiming(refreshCtx, "", true, true)
			if err != nil {
				return managedAppStatusListCacheEntry{}, fmt.Errorf("list apps for runtime evidence: %w", err)
			}
			sequence.DurableAppsRead = s.managedAppStatusCache.NextSequence()
		}
		mark("observation_durable_apps")
		appsByID := make(map[string]model.App, len(apps))
		appIDs := make([]string, 0, len(apps))
		for _, app := range apps {
			appIDs = append(appIDs, strings.TrimSpace(app.ID))
		}
		storeSnapshot, snapshotErr := s.loadManagedAppStoreSnapshotScoped(refreshCtx, apps, items, appIDs...)
		if snapshotErr != nil {
			return managedAppStatusListCacheEntry{}, snapshotErr
		}
		mark("observation_durable_evidence")
		for _, app := range apps {
			appsByID[strings.TrimSpace(app.ID)] = app
		}
		for appID, managed := range items {
			app, ok := appsByID[strings.TrimSpace(appID)]
			if !ok {
				continue
			}
			evidence, evidenceErr := s.buildManagedAppRuntimeEvidenceWithStoreSnapshot(app, managed, true, snapshot, storeSnapshot)
			if evidenceErr != nil {
				return managedAppStatusListCacheEntry{}, evidenceErr
			}
			evidenceByAppID[appID] = evidence
		}
		// Complete absence is meaningful only for apps represented in the
		// durable store. Their namespace/service/image evidence is still
		// collected from the same successful snapshot.
		for _, app := range apps {
			appID := strings.TrimSpace(app.ID)
			if appID == "" {
				continue
			}
			if _, exists := evidenceByAppID[appID]; exists {
				continue
			}
			evidence, evidenceErr := s.buildManagedAppRuntimeEvidenceWithStoreSnapshot(app, runtime.ManagedAppObject{}, false, snapshot, storeSnapshot)
			if evidenceErr != nil {
				return managedAppStatusListCacheEntry{}, evidenceErr
			}
			evidenceByAppID[appID] = evidence
		}
		mark("observation_evidence_compute")
	}

	now := time.Now().UTC()
	sequence.RefreshCompleted = s.managedAppStatusCache.NextSequence()
	data := managedAppStatusListData{
		Items:       items,
		Evidence:    evidenceByAppID,
		OK:          true,
		ClusterID:   clusterID,
		RefreshedAt: now,
		ExpiresAt:   now.Add(s.managedAppStatusCache.TTL()),
		Sequence:    sequence,
	}
	// Only a cluster-identified inventory may populate the observed-status
	// cache.  The backing-service inventory path intentionally predates the
	// observed contract and may be used with a lightweight list-only client;
	// allowing it to overwrite this cache would erase cluster identity and
	// fresh runtime evidence, making Console/Edge report unknown or (worse)
	// reuse an unrelated inventory as observed state.
	if requireClusterIdentity {
		entry = s.managedAppStatusCache.SetList(data)
	} else {
		entry = appobservation.NewListSnapshot(data)
	}
	s.logManagedAppRefreshEvent(cacheLayer, "end", "success", sequence.RefreshCompleted, nil)
	return entry, nil
}

func (s *Server) refreshManagedAppInventory(ctx context.Context) (managedAppStatusListCacheEntry, error) {
	return s.managedAppStatusCache.RefreshInventory(func() (managedAppStatusListCacheEntry, error) {
		return s.fetchManagedAppInventory(ctx)
	})
}

func (s *Server) refreshManagedAppStatuses(ctx context.Context) (managedAppStatusListCacheEntry, error) {
	return s.managedAppStatusCache.RefreshList(func() (managedAppStatusListCacheEntry, error) {
		return s.fetchManagedAppStatuses(ctx)
	})
}

func (s *Server) refreshManagedAppStatusesAsync() {
	s.managedAppStatusCache.RefreshListAsync(func() (managedAppStatusListCacheEntry, error) {
		return s.fetchManagedAppStatuses(context.Background())
	}, func(err error) {
		if err != nil && s.shouldLogManagedAppStatusError(err) && s.log != nil {
			s.log.Printf("managed app status background list refresh error: %v", err)
		}
	})
}
