package api

import (
	"context"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"time"

	"fugue/internal/kubeauth"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/servingidentity"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/labels"
)

const dnsTransportManager = servingidentity.DNSTransportManager

// The physical process owner remains node-scoped; neutral consumer receipts
// additionally bind their explicit cell. Only the uniquely selected public
// backend may write its projection; a candidate can load/probe locally before
// selection without overwriting the serving instance's receipt. This is an
// observation of Kubernetes transport, never a source of DNS serving config.
func (s *Server) validateDNSHeartbeatBackend(ctx context.Context, claims platformcontrol.PlatformComponentIdentityClaims, h platformcontrol.PlatformConsumerHeartbeatEnvelope, sets ...model.PlatformExpectedConsumerSet) int {
	status, _ := s.validateDNSHeartbeatBackendSelection(ctx, claims, h, sets...)
	return status
}

func (s *Server) validateDNSHeartbeatBackendSelection(ctx context.Context, claims platformcontrol.PlatformComponentIdentityClaims, h platformcontrol.PlatformConsumerHeartbeatEnvelope, sets ...model.PlatformExpectedConsumerSet) (int, bool) {
	notSelected := false
	private, status := s.privateDNSReceiptMember(claims, h, sets)
	if status != http.StatusOK {
		return status, false
	}
	status = s.inspectDNSBackendTransport(ctx, claims, h, nil, private, &notSelected, nil)
	return status, notSelected
}

// A reader runs only after transport identity validation and before the final
// metadata recheck. It must not retain the client or use Pod data as configuration.
func (s *Server) inspectDNSBackend(ctx context.Context, claims platformcontrol.PlatformComponentIdentityClaims, h platformcontrol.PlatformConsumerHeartbeatEnvelope, read func(context.Context, *clusterNodeClient, corev1.Pod, corev1.Service, bool) int) int {
	return s.inspectDNSBackendTransport(ctx, claims, h, read, false, nil, nil)
}

func (s *Server) inspectDNSBackendTransport(ctx context.Context, claims platformcontrol.PlatformComponentIdentityClaims, h platformcontrol.PlatformConsumerHeartbeatEnvelope, read func(context.Context, *clusterNodeClient, corev1.Pod, corev1.Service, bool) int, allowPrivate bool, notSelected *bool, rejection *string) int {
	reject := func(status int, reason string) int {
		if rejection != nil {
			*rejection = reason
		}
		return status
	}
	if claims.Component != model.PlatformConsumerComponentDNSServer {
		return http.StatusOK
	}
	if !strings.HasPrefix(claims.CredentialID, "kubernetes:") {
		if claims.AuthorityID != "" {
			return reject(http.StatusForbidden, "unsupported_credential")
		}
		return http.StatusOK
	}
	identity := strings.Split(claims.CredentialID, ":")
	if len(identity) != 4 || identity[1] == "" || identity[1] != s.controlPlaneNamespace || identity[2] == "" || identity[3] == "" || claims.NodeID == "" {
		return reject(http.StatusForbidden, "invalid_pod_credential")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ctx = kubeauth.WithObservationSite(ctx, kubeauth.ObserveDNSBackend)
	client, err := s.newClusterNodeClient()
	if err != nil {
		observeCapture(ctx, captureEvent{Stage: "backend_metadata_client", Node: claims.NodeID, ErrorClass: captureErrorClass(err)})
		return http.StatusServiceUnavailable
	}
	defer client.closeIdleConnections()
	base := "/api/v1/namespaces/" + url.PathEscape(identity[1])
	var pods corev1.PodList
	var pod *corev1.Pod
	informerPodsUsed := false
	if client.shared {
		saFilter := identity[2]
		if allowPrivate {
			saFilter = ""
		}
		if cachedPods, ok := sharedAPIKubeReadInformer.listNamespacePodsOnNode(identity[1], claims.NodeID, saFilter); ok {
			for i := range cachedPods {
				if string(cachedPods[i].UID) == identity[3] {
					if pod != nil {
						pod = nil
						break
					}
					pod = &cachedPods[i]
				}
			}
			if pod != nil {
				pods.Items = cachedPods
				informerPodsUsed = true
			}
		}
	}
	if !informerPodsUsed {
		query := url.Values{"fieldSelector": {"spec.nodeName=" + claims.NodeID}, "limit": {"256"}}
		if !allowPrivate {
			// A public observation can only authorize the claimed service account.
			// Private candidate validation also inspects the public backend, which
			// may use another account, so that path retains the full node inventory.
			query.Set("fieldSelector", query.Get("fieldSelector")+",spec.serviceAccountName="+identity[2])
		}
		if readDNSBackendMetadata(ctx, client, claims.NodeID, "pod_list", base+"/pods?"+query.Encode(), &pods) != nil || pods.Continue != "" {
			return http.StatusServiceUnavailable
		}
		pod = nil
		for i := range pods.Items {
			if string(pods.Items[i].UID) == identity[3] {
				if pod != nil {
					return reject(http.StatusForbidden, "duplicate_pod_identity")
				}
				pod = &pods.Items[i]
			}
		}
	}
	if pod == nil || pod.Name == "" || pod.ResourceVersion == "" || pod.Namespace != identity[1] || pod.Spec.NodeName != claims.NodeID || pod.Spec.ServiceAccountName != identity[2] || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return reject(http.StatusForbidden, "pod_identity_mismatch")
	}
	policy, valid := decodePlatformConsumerIdentityPolicy(pod.Annotations[platformConsumerIdentityAnnotation])
	if !valid || policy.Component != claims.Component || policy.ScopeKey != claims.ScopeKey || policy.AuthorityID != claims.AuthorityID ||
		(claims.AuthorityID != "" && pod.Labels["fugue.io/edge-group-id"] != claims.AuthorityID) || len(policy.ArtifactKinds) != len(claims.ArtifactKinds) {
		return reject(http.StatusForbidden, "pod_policy_mismatch")
	}
	for _, kind := range claims.ArtifactKinds {
		if !slices.Contains(policy.ArtifactKinds, kind) {
			return reject(http.StatusForbidden, "pod_policy_mismatch")
		}
	}
	positive := strings.EqualFold(strings.TrimSpace(h.ApplyStatus), model.PlatformConsumerApplyStatusApplied) && strings.EqualFold(strings.TrimSpace(h.ProbeStatus), model.PlatformConsumerProbeStatusPassed)
	if positive && !dnsBackendPodReady(*pod) {
		return reject(http.StatusConflict, "pod_not_ready")
	}
	var node corev1.Node
	nodeFromInformer := false
	if client.shared {
		if cachedNode, ok := sharedAPIKubeReadInformer.getNode(claims.NodeID); ok && cachedNode.Name == claims.NodeID && cachedNode.UID != "" && cachedNode.DeletionTimestamp == nil {
			node = cachedNode
			nodeFromInformer = true
		}
	}
	if !nodeFromInformer {
		if readDNSBackendNode(ctx, client, claims.NodeID, "node", &node) != nil {
			return http.StatusServiceUnavailable
		}
	}
	if node.Name != claims.NodeID || node.UID == "" || node.DeletionTimestamp != nil {
		return reject(http.StatusConflict, "node_identity_mismatch")
	}
	var services corev1.ServiceList
	svcFromInformer := false
	if client.shared {
		svcSel := labels.SelectorFromSet(labels.Set{"app.kubernetes.io/managed-by": dnsTransportManager})
		if cachedSvcs, ok := sharedAPIKubeReadInformer.listNamespaceServices(identity[1], svcSel); ok && len(cachedSvcs) > 0 {
			services.Items = cachedSvcs
			svcFromInformer = true
		}
	}
	if !svcFromInformer {
		query := url.Values{"labelSelector": {"app.kubernetes.io/managed-by=" + dnsTransportManager}, "limit": {"256"}}
		if readDNSBackendServiceList(ctx, client, claims.NodeID, "service_list", base+"/services?"+query.Encode(), &services) != nil || services.Continue != "" {
			return http.StatusServiceUnavailable
		}
	}
	selected, transportStatus := publicDNSTransportForNode(services.Items, node, identity[1])
	if transportStatus != http.StatusOK {
		return reject(transportStatus, "invalid_or_ambiguous_public_service")
	}
	var privateGuard *dnsPrivatePublicGuard
	if selected == nil || !dnsServiceSelectsPod(*selected, *pod) {
		if !allowPrivate {
			// Distinguish a verified standby from malformed/missing transport.
			// This remains a rejection; never accept or persist a serving fact.
			if selected == nil {
				return reject(http.StatusConflict, "public_service_missing")
			}
			if notSelected != nil {
				var currentPod, currentService kubernetesObjectRevision
				if readDNSBackendRevision(ctx, client, claims.NodeID, "standby_pod_recheck", base+"/pods/"+url.PathEscape(pod.Name), "Pod", &currentPod) != nil || readDNSBackendRevision(ctx, client, claims.NodeID, "standby_service_recheck", base+"/services/"+url.PathEscape(selected.Name), "Service", &currentService) != nil {
					return http.StatusServiceUnavailable
				}
				if currentPod.matches(pod) && currentService.matches(selected) {
					*notSelected = true
				}
			}
			return reject(http.StatusConflict, "public_service_selector_mismatch")
		}
		var status int
		selected, privateGuard, status = selectPrivateDNSValidationService(ctx, client, claims, *pod, node, pods.Items, selected)
		if status != http.StatusOK {
			return status
		}
	}
	slicePath := "/apis/discovery.k8s.io/v1/namespaces/" + url.PathEscape(identity[1]) + "/endpointslices?" + url.Values{"labelSelector": {discoveryv1.LabelServiceName + "=" + selected.Name}, "limit": {"256"}}.Encode()
	var endpoints discoveryv1.EndpointSliceList
	epFromInformer := false
	if client.shared {
		if cachedSlices, ok := sharedAPIKubeReadInformer.listServiceEndpointSlices(identity[1], selected.Name); ok && dnsBackendEndpointsMatch(*selected, *pod, cachedSlices, positive) {
			endpoints.Items = cachedSlices
			epFromInformer = true
		}
	}
	if !epFromInformer {
		if readDNSBackendEndpointSlices(ctx, client, claims.NodeID, "endpoints", slicePath, &endpoints) != nil || endpoints.Continue != "" {
			return http.StatusServiceUnavailable
		}
	}
	if !dnsBackendEndpointsMatch(*selected, *pod, endpoints.Items, positive) {
		return reject(http.StatusConflict, "endpointslice_mismatch")
	}
	if read != nil {
		ready := dnsBackendPodReady(*pod) && dnsBackendEndpointsMatch(*selected, *pod, endpoints.Items, true)
		if status := read(ctx, client, *pod, *selected, ready); status != http.StatusOK {
			return status
		}
	}
	// Fail on an observed replacement or readiness/selector change during the
	// lookup. Resource versions fence observations, not a lease on serving.
	var currentPod, currentService kubernetesObjectRevision
	var currentEndpoints discoveryv1.EndpointSliceList
	if readDNSBackendRevision(ctx, client, claims.NodeID, "pod_recheck", base+"/pods/"+url.PathEscape(pod.Name), "Pod", &currentPod) != nil ||
		readDNSBackendRevision(ctx, client, claims.NodeID, "service_recheck", base+"/services/"+url.PathEscape(selected.Name), "Service", &currentService) != nil ||
		readDNSBackendEndpointSlices(ctx, client, claims.NodeID, "endpoints_recheck", slicePath, &currentEndpoints) != nil || currentEndpoints.Continue != "" {
		return http.StatusServiceUnavailable
	}
	if !currentPod.matches(pod) || !currentService.matches(selected) || !reflect.DeepEqual(endpoints.Items, currentEndpoints.Items) {
		return reject(http.StatusConflict, "transport_changed_during_read")
	}
	if privateGuard != nil {
		return privateGuard.recheck(ctx, client)
	}
	return http.StatusOK
}

// Callers supply fixed stage names. Preserve the original result and request
// order; retain no URL, credential, response body or arbitrary error text.
func readDNSBackendMetadata(ctx context.Context, client *clusterNodeClient, node, stage, path string, out any) error {
	return observeDNSBackendMetadataRead(ctx, node, stage, func() error {
		return client.doJSON(ctx, http.MethodGet, path, out)
	})
}

func readDNSBackendServiceList(ctx context.Context, client *clusterNodeClient, node, stage, path string, out *corev1.ServiceList) error {
	return observeDNSBackendMetadataRead(ctx, node, stage, func() error {
		return client.getKubernetesServiceList(ctx, path, out)
	})
}

func readDNSBackendEndpointSlices(ctx context.Context, client *clusterNodeClient, node, stage, path string, out *discoveryv1.EndpointSliceList) error {
	return observeDNSBackendMetadataRead(ctx, node, stage, func() error {
		return client.getKubernetesEndpointSliceList(ctx, path, out)
	})
}

func readDNSBackendRevision(ctx context.Context, client *clusterNodeClient, node, stage, path, kind string, out *kubernetesObjectRevision) error {
	return observeDNSBackendMetadataRead(ctx, node, stage, func() error {
		return client.getKubernetesObjectRevision(ctx, path, kind, out)
	})
}

func readDNSBackendNode(ctx context.Context, client *clusterNodeClient, node, stage string, out *corev1.Node) error {
	return observeDNSBackendMetadataRead(ctx, node, stage, func() error {
		return client.getKubernetesNode(ctx, "/api/v1/nodes/"+url.PathEscape(node), out)
	})
}

func observeDNSBackendMetadataRead(ctx context.Context, node, stage string, read func() error) error {
	started := time.Now()
	err := read()
	if err != nil {
		observeCapture(ctx, captureEvent{Stage: "backend_metadata_" + stage, Node: node,
			ErrorClass: captureErrorClass(err), HTTPStatus: captureHTTPStatus(err), DurationMS: time.Since(started).Milliseconds()})
	}
	return err
}

func dnsBackendPodReady(pod corev1.Pod) bool {
	return servingidentity.PodReady(pod)
}

func dnsBackendEndpointsMatch(svc corev1.Service, pod corev1.Pod, slices []discoveryv1.EndpointSlice, positive bool) bool {
	return servingidentity.EndpointsMatch(svc, pod, slices, positive)
}
