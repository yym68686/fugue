package servingidentity

import (
	"context"
	"net/http"
	"net/url"
	"reflect"
	"time"

	"fugue/internal/platformcontrol"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// ObjectRevision binds the final read to the exact validated object revision.
type ObjectRevision struct {
	UID             types.UID `json:"uid"`
	ResourceVersion string    `json:"resourceVersion"`
}

func (r ObjectRevision) Matches(original metav1.Object) bool {
	return r.UID != "" && r.ResourceVersion != "" && r.UID == original.GetUID() && r.ResourceVersion == original.GetResourceVersion()
}

// DNSPublicReads contains only metadata GETs. Stages are fixed diagnostic
// names, not additional authority or caller-selected destinations.
type DNSPublicReads struct {
	Metadata func(context.Context, string, string, any) error
	Node     func(context.Context, string, *corev1.Node) error
	Revision func(context.Context, string, string, string, *ObjectRevision) error
}

// InspectPublicDNS checks the selected transport before and after a bounded
// read. Private candidate Pods are never eligible through this path.
func InspectPublicDNS(ctx context.Context, namespace string, claims platformcontrol.PlatformComponentIdentityClaims, positive bool, reads DNSPublicReads, read func(context.Context, corev1.Pod, corev1.Service, bool) int) int {
	account, uid, ok := DNSPodCredential(claims, namespace)
	if !ok {
		return http.StatusForbidden
	}
	if reads.Metadata == nil || reads.Node == nil || reads.Revision == nil {
		return http.StatusServiceUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	base := "/api/v1/namespaces/" + url.PathEscape(namespace)
	var pods corev1.PodList
	query := url.Values{"fieldSelector": {"spec.nodeName=" + claims.NodeID + ",spec.serviceAccountName=" + account}, "limit": {"256"}}
	if reads.Metadata(ctx, "pod_list", base+"/pods?"+query.Encode(), &pods) != nil || pods.Continue != "" {
		return http.StatusServiceUnavailable
	}
	var pod *corev1.Pod
	for i := range pods.Items {
		if string(pods.Items[i].UID) == uid {
			if pod != nil {
				return http.StatusForbidden
			}
			pod = &pods.Items[i]
		}
	}
	if pod == nil || pod.Name == "" || pod.ResourceVersion == "" || pod.Namespace != namespace || pod.Spec.NodeName != claims.NodeID || pod.Spec.ServiceAccountName != account || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning || !DNSPodPolicyMatches(*pod, claims) {
		return http.StatusForbidden
	}
	if positive && !PodReady(*pod) {
		return http.StatusConflict
	}
	var node corev1.Node
	if reads.Node(ctx, claims.NodeID, &node) != nil {
		return http.StatusServiceUnavailable
	}
	if node.Name != claims.NodeID || node.UID == "" || node.DeletionTimestamp != nil {
		return http.StatusConflict
	}
	var services corev1.ServiceList
	query = url.Values{"labelSelector": {"app.kubernetes.io/managed-by=" + DNSPublicTransportManager}, "limit": {"256"}}
	if reads.Metadata(ctx, "service_list", base+"/services?"+query.Encode(), &services) != nil || services.Continue != "" {
		return http.StatusServiceUnavailable
	}
	service, status := PublicDNSTransportForNode(services.Items, node, namespace)
	if status != http.StatusOK {
		return status
	}
	if service == nil || !ServiceSelectsPod(*service, *pod) {
		return http.StatusConflict
	}
	slicePath := "/apis/discovery.k8s.io/v1/namespaces/" + url.PathEscape(namespace) + "/endpointslices?" + url.Values{"labelSelector": {discoveryv1.LabelServiceName + "=" + service.Name}, "limit": {"256"}}.Encode()
	var endpoints discoveryv1.EndpointSliceList
	if reads.Metadata(ctx, "endpoints", slicePath, &endpoints) != nil || endpoints.Continue != "" {
		return http.StatusServiceUnavailable
	}
	if !EndpointsMatch(*service, *pod, endpoints.Items, positive) {
		return http.StatusConflict
	}
	if read != nil {
		if status := read(ctx, *pod, *service, PodReady(*pod) && EndpointsMatch(*service, *pod, endpoints.Items, true)); status != http.StatusOK {
			return status
		}
	}
	var currentPod, currentService ObjectRevision
	var currentEndpoints discoveryv1.EndpointSliceList
	if reads.Revision(ctx, "pod_recheck", base+"/pods/"+url.PathEscape(pod.Name), "Pod", &currentPod) != nil ||
		reads.Revision(ctx, "service_recheck", base+"/services/"+url.PathEscape(service.Name), "Service", &currentService) != nil ||
		reads.Metadata(ctx, "endpoints_recheck", slicePath, &currentEndpoints) != nil || currentEndpoints.Continue != "" {
		return http.StatusServiceUnavailable
	}
	if !currentPod.Matches(pod) || !currentService.Matches(service) || !reflect.DeepEqual(endpoints.Items, currentEndpoints.Items) {
		return http.StatusConflict
	}
	return http.StatusOK
}
