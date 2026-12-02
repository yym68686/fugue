package api

import (
	"context"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"time"

	"fugue/internal/kubeauth"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/servingidentity"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
)

const dnsTransportManager = servingidentity.DNSPublicTransportManager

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
	namespace := s.controlPlaneNamespace
	account, podUID, valid := servingidentity.DNSPodCredential(claims, namespace)
	if !valid {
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
	base := "/api/v1/namespaces/" + url.PathEscape(namespace)
	var pods corev1.PodList
	query := url.Values{"fieldSelector": {"spec.nodeName=" + claims.NodeID}, "limit": {"256"}}
	if !allowPrivate {
		// A public observation can only authorize the claimed service account.
		// Private candidate validation also inspects the public backend, which
		// may use another account, so that path retains the full node inventory.
		query.Set("fieldSelector", query.Get("fieldSelector")+",spec.serviceAccountName="+account)
	}
	if readDNSBackendMetadata(ctx, client, claims.NodeID, "pod_list", base+"/pods?"+query.Encode(), &pods) != nil || pods.Continue != "" {
		return http.StatusServiceUnavailable
	}
	var pod *corev1.Pod
	for i := range pods.Items {
		if string(pods.Items[i].UID) == podUID {
			if pod != nil {
				return reject(http.StatusForbidden, "duplicate_pod_identity")
			}
			pod = &pods.Items[i]
		}
	}
	if pod == nil || pod.Name == "" || pod.ResourceVersion == "" || pod.Namespace != namespace || pod.Spec.NodeName != claims.NodeID || pod.Spec.ServiceAccountName != account || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return reject(http.StatusForbidden, "pod_identity_mismatch")
	}
	if !servingidentity.DNSPodPolicyMatches(*pod, claims) {
		return reject(http.StatusForbidden, "pod_policy_mismatch")
	}
	positive := strings.EqualFold(strings.TrimSpace(h.ApplyStatus), model.PlatformConsumerApplyStatusApplied) && strings.EqualFold(strings.TrimSpace(h.ProbeStatus), model.PlatformConsumerProbeStatusPassed)
	if positive && !dnsBackendPodReady(*pod) {
		return reject(http.StatusConflict, "pod_not_ready")
	}
	var node corev1.Node
	if readDNSBackendNode(ctx, client, claims.NodeID, "node", &node) != nil {
		return http.StatusServiceUnavailable
	}
	if node.Name != claims.NodeID || node.UID == "" || node.DeletionTimestamp != nil {
		return reject(http.StatusConflict, "node_identity_mismatch")
	}
	var services corev1.ServiceList
	query = url.Values{"labelSelector": {"app.kubernetes.io/managed-by=" + dnsTransportManager}, "limit": {"256"}}
	if readDNSBackendMetadata(ctx, client, claims.NodeID, "service_list", base+"/services?"+query.Encode(), &services) != nil || services.Continue != "" {
		return http.StatusServiceUnavailable
	}
	selected, transportStatus := publicDNSTransportForNode(services.Items, node, namespace)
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
	slicePath := "/apis/discovery.k8s.io/v1/namespaces/" + url.PathEscape(namespace) + "/endpointslices?" + url.Values{"labelSelector": {discoveryv1.LabelServiceName + "=" + selected.Name}, "limit": {"256"}}.Encode()
	var endpoints discoveryv1.EndpointSliceList
	if readDNSBackendMetadata(ctx, client, claims.NodeID, "endpoints", slicePath, &endpoints) != nil || endpoints.Continue != "" {
		return http.StatusServiceUnavailable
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
		readDNSBackendMetadata(ctx, client, claims.NodeID, "endpoints_recheck", slicePath, &currentEndpoints) != nil || currentEndpoints.Continue != "" {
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

func dnsBackendEndpointsMatch(svc corev1.Service, pod corev1.Pod, slices []discoveryv1.EndpointSlice, positive bool) bool {
	return servingidentity.EndpointsMatch(svc, pod, slices, positive)
}

func dnsBackendPodReady(pod corev1.Pod) bool {
	return servingidentity.PodReady(pod)
}
