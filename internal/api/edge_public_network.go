package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"time"

	"fugue/internal/frontnetwork"
	"fugue/internal/httpx"
	"fugue/internal/kubeauth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/servingidentity"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/labels"
)

var errPublicFrontConnectionMissing = errors.New("connection_missing")

func classifyPublicFrontObservation(response *http.Response) error {
	if response.StatusCode != http.StatusNotFound {
		return nil
	}
	// The Kubernetes pod proxy also emits 404s for missing Pods. Only accept
	// the exact, bounded response from the indexed Front handler.
	body, err := io.ReadAll(io.LimitReader(response.Body, 128))
	if err == nil {
		switch string(body) {
		case "exact indexed connection unavailable\n", "indexed connection changed during observation\n":
			return errPublicFrontConnectionMissing
		}
	}
	return nil
}

func (s *Server) handleReadEdgePublicNetworkObservation(writer http.ResponseWriter, request *http.Request) {
	authority, ok := s.authorizeEdgeRequest(writer, request)
	if !ok {
		return
	}
	request.Body = http.MaxBytesReader(writer, request.Body, 2048)
	var query frontnetwork.Request
	if httpx.DecodeJSON(request, &query) != nil || frontnetwork.ValidateRequest(query) != nil {
		httpx.WriteError(writer, http.StatusBadRequest, "invalid bounded Front observation request")
		return
	}
	if !authority.IsScoped() || query.EdgeID != authority.EdgeID() || query.GroupID != authority.GroupID() {
		httpx.WriteError(writer, http.StatusForbidden, "exact node-scoped Edge identity required")
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), 2*time.Second)
	defer cancel()
	if !s.frontNetworkObservation.Wait(ctx, query.EdgeID) {
		if s.log != nil {
			s.log.Printf("public Front network observation rejected; edge_id=%s slot=%s reason=rate_limited", query.EdgeID, query.Slot)
		}
		writer.Header().Set("Retry-After", "1")
		httpx.WriteError(writer, http.StatusTooManyRequests, "Front observation budget exhausted")
		return
	}
	node, _, err := s.store.GetEdgeNode(query.EdgeID)
	if err != nil || node.EdgeGroupID != query.GroupID {
		httpx.WriteError(writer, http.StatusServiceUnavailable, "Front node identity unavailable")
		return
	}
	response, err := s.readPublicFrontNetwork(ctx, node, query)
	if err != nil {
		if s.log != nil {
			s.log.Printf("public Front network observation rejected; edge_id=%s slot=%s reason=%s", query.EdgeID, query.Slot, err.Error())
		}
		if errors.Is(err, errPublicFrontConnectionMissing) {
			httpx.WriteError(writer, http.StatusNotFound, "selected public Front connection is no longer present")
		} else {
			httpx.WriteError(writer, http.StatusServiceUnavailable, "selected public Front connection evidence unavailable")
		}
		return
	}
	writer.Header().Set("Cache-Control", "private, no-store")
	httpx.WriteJSON(writer, http.StatusOK, response)
}

func publicFrontService(services []corev1.Service, node model.EdgeNode, namespace string) (*corev1.Service, error) {
	return servingidentity.FrontService(services, node, namespace)
}

func publicFrontPod(service corev1.Service, pods []corev1.Pod, node model.EdgeNode) (*corev1.Pod, int, error) {
	return servingidentity.FrontPod(service, pods, node)
}

type publicFrontBinding struct {
	service                    *corev1.Service
	pod                        *corev1.Pod
	endpoints                  []discoveryv1.EndpointSlice
	base, slicePath, proxyPath string
}

func publicFrontBindingError(reason string) error {
	return errors.New("public Front runtime binding failed: " + reason)
}

func (s *Server) resolvePublicFrontBinding(ctx context.Context, client *clusterNodeClient, node model.EdgeNode) (publicFrontBinding, error) {
	base := "/api/v1/namespaces/" + url.PathEscape(s.controlPlaneNamespace)
	var service *corev1.Service
	var err error
	if client.shared {
		if cachedSvcs, ok := sharedAPIKubeReadInformer.listNamespaceServices(s.controlPlaneNamespace, labels.Everything()); ok {
			if svc, svcErr := publicFrontService(cachedSvcs, node, s.controlPlaneNamespace); svcErr == nil {
				service = svc
			}
		}
	}
	if service == nil {
		var services corev1.ServiceList
		if client.doJSON(ctx, http.MethodGet, base+"/services?limit=256", &services) != nil || services.Continue != "" {
			return publicFrontBinding{}, publicFrontBindingError("runtime_inventory_unavailable")
		}
		service, err = publicFrontService(services.Items, node, s.controlPlaneNamespace)
		if err != nil {
			return publicFrontBinding{}, publicFrontBindingError("serving_service_identity")
		}
	}
	var pod *corev1.Pod
	var port int
	if client.shared {
		if cachedPods, ok := sharedAPIKubeReadInformer.listNamespacePodsOnNode(s.controlPlaneNamespace, node.ID, ""); ok {
			if p, pPort, pErr := publicFrontPod(*service, cachedPods, node); pErr == nil {
				pod, port = p, pPort
			}
		}
	}
	if pod == nil {
		// Only narrow discovery to possible matches; keep the complete Service
		// inventory above to detect conflicting owners of an external IP/port.
		// Preserve the local matcher's treatment of absent, empty-valued labels.
		nonempty := make(labels.Set, len(service.Spec.Selector))
		for key, value := range service.Spec.Selector {
			if value != "" {
				nonempty[key] = value
			}
		}
		podQuery := url.Values{"fieldSelector": {"spec.nodeName=" + node.ID}, "limit": {"256"}}
		if len(nonempty) != 0 {
			podQuery.Set("labelSelector", labels.SelectorFromSet(nonempty).String())
		}
		var pods corev1.PodList
		if client.doJSON(ctx, http.MethodGet, base+"/pods?"+podQuery.Encode(), &pods) != nil || pods.Continue != "" {
			return publicFrontBinding{}, publicFrontBindingError("runtime_inventory_unavailable")
		}
		pod, port, err = publicFrontPod(*service, pods.Items, node)
		if err != nil {
			return publicFrontBinding{}, publicFrontBindingError("serving_pod_identity")
		}
	}
	slicePath := "/apis/discovery.k8s.io/v1/namespaces/" + url.PathEscape(s.controlPlaneNamespace) + "/endpointslices?" + url.Values{"labelSelector": {discoveryv1.LabelServiceName + "=" + service.Name}, "limit": {"256"}}.Encode()
	var endpoints discoveryv1.EndpointSliceList
	epFromInformer := false
	if client.shared {
		if cachedSlices, ok := sharedAPIKubeReadInformer.listServiceEndpointSlices(s.controlPlaneNamespace, service.Name); ok && dnsBackendEndpointsMatch(*service, *pod, cachedSlices, true) {
			endpoints.Items = cachedSlices
			epFromInformer = true
		}
	}
	if !epFromInformer {
		if client.doJSON(ctx, http.MethodGet, slicePath, &endpoints) != nil || endpoints.Continue != "" || !dnsBackendEndpointsMatch(*service, *pod, endpoints.Items, true) {
			return publicFrontBinding{}, publicFrontBindingError("serving_endpoints_identity")
		}
	}
	path := base + "/pods/" + url.PathEscape(pod.Name+":"+strconv.Itoa(port)) + "/proxy"
	return publicFrontBinding{service, pod, endpoints.Items, base, slicePath, path}, nil
}

func (b publicFrontBinding) verifiedBackend(ctx context.Context, client *clusterNodeClient, node model.EdgeNode) (*model.EdgeClientNetworkBackend, error) {
	var currentServices corev1.ServiceList
	var currentPod corev1.Pod
	var currentEndpoints discoveryv1.EndpointSliceList
	if client.doJSON(ctx, http.MethodGet, b.base+"/services?limit=256", &currentServices) != nil || currentServices.Continue != "" || client.doJSON(ctx, http.MethodGet, b.base+"/pods/"+url.PathEscape(b.pod.Name), &currentPod) != nil || client.doJSON(ctx, http.MethodGet, b.slicePath, &currentEndpoints) != nil || currentEndpoints.Continue != "" {
		return nil, publicFrontBindingError("runtime_recheck_unavailable")
	}
	current, err := publicFrontService(currentServices.Items, node, b.service.Namespace)
	if err != nil || current.UID != b.service.UID || current.ResourceVersion != b.service.ResourceVersion || currentPod.UID != b.pod.UID || currentPod.ResourceVersion != b.pod.ResourceVersion || !reflect.DeepEqual(currentEndpoints.Items, b.endpoints) {
		return nil, publicFrontBindingError("runtime_changed_during_observation")
	}
	digest, err := platformconfig.Digest(b.endpoints)
	if err != nil {
		return nil, publicFrontBindingError("endpoints_digest_invalid")
	}
	return &model.EdgeClientNetworkBackend{Namespace: b.pod.Namespace, PodName: b.pod.Name, PodUID: string(b.pod.UID), PodVersion: b.pod.ResourceVersion,
		ServiceName: b.service.Name, ServiceUID: string(b.service.UID), ServiceVersion: b.service.ResourceVersion, EndpointsDigest: digest}, nil
}

func (s *Server) readPublicFrontNetwork(ctx context.Context, node model.EdgeNode, query frontnetwork.Request) (frontnetwork.Response, error) {
	ctx = kubeauth.WithObservationSite(ctx, kubeauth.ObservePublicFront)
	client, err := s.newClusterNodeClient()
	if err != nil {
		return frontnetwork.Response{}, err
	}
	defer client.closeIdleConnections()
	fail := func(reason string) (frontnetwork.Response, error) {
		return frontnetwork.Response{}, publicFrontBindingError(reason)
	}
	binding, err := s.resolvePublicFrontBinding(ctx, client, node)
	if err != nil {
		return frontnetwork.Response{}, err
	}
	queryJSON, err := json.Marshal(query)
	if err != nil {
		return fail("socket_query_invalid")
	}
	var observation frontnetwork.Response
	path := binding.proxyPath + "/edge/tcp-connections?" + url.Values{"request": {string(queryJSON)}}.Encode()
	if err := readPodObservation(ctx, client, path, &observation, 4096, classifyPublicFrontObservation); err != nil {
		if errors.Is(err, errPublicFrontConnectionMissing) {
			return frontnetwork.Response{}, err
		}
		return fail("socket_inventory_unavailable")
	}
	peer, err := frontnetwork.ParseRemote(query.RemoteAddr)
	now := time.Now().UTC()
	if err != nil || observation.Schema != frontnetwork.Schema || observation.Nonce != query.Nonce || observation.EdgeID != query.EdgeID || observation.GroupID != query.GroupID ||
		observation.Sample.Slot != query.Slot || observation.Sample.Scope != frontnetwork.Scope(peer.Addr()) || observation.Sample.ObservedAt.After(now.Add(5*time.Second)) ||
		now.Sub(observation.Sample.ObservedAt) > 5*time.Second || model.ValidateEdgeClientNetworkSample(&observation.Sample) != nil {
		return fail("socket_observation_binding")
	}
	sample := observation.Sample
	sample.Backend, err = binding.verifiedBackend(ctx, client, node)
	if err != nil {
		return frontnetwork.Response{}, err
	}
	if model.ValidateEdgeClientNetworkSample(&sample) != nil {
		return fail("sample_validation_failed")
	}
	return frontnetwork.Response{Schema: frontnetwork.Schema, Nonce: query.Nonce, EdgeID: node.ID, GroupID: node.EdgeGroupID, Sample: sample}, nil
}
