package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/netip"
	"net/url"
	"time"

	"fugue/internal/originbinding"
	"fugue/internal/releaseproof"
	"fugue/internal/runtime"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	originRevisionLabel   = originbinding.RevisionServiceLabel
	originReplicaSetLabel = "fugue.pro/origin-replicaset-uid"
)

// Attest existing Pods without restarting them. The caller's readiness proof
// establishes ownership. Test the exact identity and resource version that it
// observed: a new Pod at the same name never inherits the older cohort label.
// A later snapshot, not this write response, must witness all labels before an
// alias may receive a lease.
func (c *managedAppStatusClient) attestOriginCohort(ctx context.Context, snapshot managedAppKubeSnapshot, proof releaseproof.Readiness) (bool, error) {
	if !proof.Ready || len(proof.EndpointPods) == 0 {
		return false, nil
	}
	want := proof.EndpointPods[0].ReplicaSetUID
	if want == "" || len(validation.IsValidLabelValue(want)) != 0 {
		return false, nil
	}
	var pending []releaseproof.Pod
	for _, endpoint := range proof.EndpointPods {
		pod := snapshot.releasePods[releaseproof.NamespacedKey(proof.Namespace, endpoint.PodName)]
		owner, ok := releaseproof.SingleControllerOwner(pod.Metadata.OwnerReferences, "apps/v1", "ReplicaSet")
		if !ok || owner.Name != endpoint.ReplicaSetName || owner.UID != want || endpoint.ReplicaSetUID != want ||
			pod.Metadata.UID == "" || pod.Metadata.UID != endpoint.PodUID || pod.Metadata.Namespace != proof.Namespace ||
			pod.Metadata.Name != endpoint.PodName || pod.Metadata.DeletionTimestamp != "" || pod.Metadata.ResourceVersion == "" ||
			len(validation.IsDNS1123Subdomain(endpoint.PodName)) != 0 {
			return false, nil
		}
		if label := pod.Metadata.Labels[originReplicaSetLabel]; label != want {
			if label != "" || len(pod.Metadata.Labels) == 0 {
				return false, nil
			}
			pending = append(pending, pod)
		}
	}
	for _, pod := range pending {
		path := "/api/v1/namespaces/" + url.PathEscape(proof.Namespace) + "/pods/" + url.PathEscape(pod.Metadata.Name)
		body := []map[string]any{
			{"op": "test", "path": "/metadata/uid", "value": pod.Metadata.UID},
			{"op": "test", "path": "/metadata/resourceVersion", "value": pod.Metadata.ResourceVersion},
			{"op": "add", "path": "/metadata/labels/fugue.pro~1origin-replicaset-uid", "value": want},
		}
		if err := c.doRequest(ctx, http.MethodPatch, path, "application/json-patch+json", body, nil); err != nil && !isKubeNotFound(err) && !originKubeConflict(err) {
			return false, err
		}
	}
	return len(pending) == 0, nil
}

// No extra Pods are created. Copy only the proven Service's TCP port and
// selector, restricting that selector to the admission-attested ReplicaSet UID.
// Do not use pod-template-hash: an identically rendered Deployment can reuse
// it after deletion and silently repopulate the old Service's endpoints.
// Never adopt an arbitrary Service just because the name happens to match.
func revisionOriginService(original *corev1.Service, snapshot managedAppKubeSnapshot, proof releaseproof.Readiness, releaseID string) *corev1.Service {
	if !proof.Ready || len(proof.EndpointPods) == 0 || original == nil || original.UID == "" {
		return nil
	}
	first := proof.EndpointPods[0]
	rs := snapshot.releaseReplicaSets[releaseproof.NamespacedKey(proof.Namespace, first.ReplicaSetName)]
	if first.ReplicaSetUID == "" || rs.Metadata.UID != first.ReplicaSetUID ||
		len(validation.IsValidLabelValue(first.ReplicaSetUID)) != 0 || len(validation.IsValidLabelValue(releaseID)) != 0 {
		return nil
	}
	for _, endpoint := range proof.EndpointPods {
		pod := snapshot.releasePods[releaseproof.NamespacedKey(proof.Namespace, endpoint.PodName)]
		if endpoint.ReplicaSetUID != first.ReplicaSetUID || pod.Metadata.UID != endpoint.PodUID ||
			pod.Metadata.Labels[originReplicaSetLabel] != first.ReplicaSetUID {
			return nil
		}
	}
	selector := maps.Clone(original.Spec.Selector)
	if selector == nil || selector[originReplicaSetLabel] != "" {
		return nil
	}
	selector[originReplicaSetLabel] = first.ReplicaSetUID
	var ports []corev1.ServicePort
	for _, port := range original.Spec.Ports {
		if int(port.Port) == proof.ServicePort && port.Protocol == corev1.ProtocolTCP && port.TargetPort.IntVal > 0 {
			port.NodePort = 0
			ports = append(ports, port)
		}
	}
	if len(ports) != 1 {
		return nil
	}
	shape, err := json.Marshal(struct {
		SourceUID, ReplicaSetUID, ReleaseID string
		Selector                            map[string]string
		Port                                corev1.ServicePort
	}{string(original.UID), first.ReplicaSetUID, releaseID, selector, ports[0]})
	if err != nil {
		return nil
	}
	digest := sha256.Sum256(shape)
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: originbinding.RevisionServicePrefix + hex.EncodeToString(digest[:16]), Namespace: original.Namespace,
			Labels: map[string]string{runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue,
				runtime.FugueLabelAppID: original.Labels[runtime.FugueLabelAppID], runtime.FugueLabelTenantID: original.Labels[runtime.FugueLabelTenantID],
				runtime.FugueLabelAppReleaseID: releaseID, originRevisionLabel: "true"}},
		Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP, Ports: ports, Selector: selector},
	}
}

func (c *managedAppStatusClient) captureRevisionOriginService(ctx context.Context, desired *corev1.Service, proof releaseproof.Readiness) (svc corev1.Service, ready bool, err error) {
	path := originServiceAPIPath(desired.Namespace, desired.Name)
	if err = c.doJSON(ctx, path, &svc); isKubeNotFound(err) {
		err = c.doRequest(ctx, http.MethodPost, originServiceAPIPath(desired.Namespace, ""), "application/json", desired, &svc)
		if originKubeConflict(err) {
			return svc, false, nil
		}
		// Wait for the EndpointSlice controller to make the new identity observable.
		return svc, false, err
	}
	if err != nil {
		return svc, false, err
	}
	ip, err := originbinding.InspectService(&svc, proof.ServicePort)
	if err != nil || svc.Namespace != desired.Namespace || svc.Name != desired.Name ||
		!maps.Equal(svc.Labels, desired.Labels) || !maps.Equal(svc.Spec.Selector, desired.Spec.Selector) ||
		len(svc.OwnerReferences) != 0 || len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0] != desired.Spec.Ports[0] {
		return svc, false, nil
	}
	query := url.Values{"labelSelector": {discoveryv1.LabelServiceName + "=" + svc.Name}, "limit": {"100"}}
	slices, err := listTypedKubeResources[discoveryv1.EndpointSlice](ctx, c,
		"/apis/discovery.k8s.io/v1/namespaces/"+url.PathEscape(svc.Namespace)+"/endpointslices?"+query.Encode())
	if err != nil {
		return svc, false, err
	}
	return svc, revisionOriginEndpointsReady(svc, proof, slices, ip), nil
}

func revisionOriginEndpointsReady(svc corev1.Service, proof releaseproof.Readiness, slices []discoveryv1.EndpointSlice, ip netip.Addr) bool {
	if len(svc.Spec.Ports) != 1 {
		return false
	}
	expected := make(map[string]releaseproof.EndpointPodIdentity, len(proof.EndpointPods))
	for _, endpoint := range proof.EndpointPods {
		expected[endpoint.PodUID] = endpoint
	}
	ready := make(map[string]bool, len(expected))
	for _, slice := range slices {
		if slice.Namespace != svc.Namespace || slice.DeletionTimestamp != nil || len(slice.OwnerReferences) != 1 {
			return false
		}
		if slice.Labels[discoveryv1.LabelServiceName] != svc.Name ||
			slice.Labels[discoveryv1.LabelManagedBy] != "endpointslice-controller.k8s.io" ||
			len(slice.Ports) != 1 || slice.Ports[0].Name == nil || *slice.Ports[0].Name != svc.Spec.Ports[0].Name ||
			slice.Ports[0].Protocol == nil || *slice.Ports[0].Protocol != corev1.ProtocolTCP ||
			slice.Ports[0].Port == nil || *slice.Ports[0].Port != svc.Spec.Ports[0].TargetPort.IntVal {
			return false
		}
		owner := slice.OwnerReferences[0]
		if owner.UID != svc.UID || owner.Kind != "Service" || owner.APIVersion != "v1" || owner.Name != svc.Name ||
			owner.Controller == nil || !*owner.Controller {
			return false
		}
		if slice.AddressType != discoveryv1.AddressTypeIPv4 && slice.AddressType != discoveryv1.AddressTypeIPv6 {
			return false
		}
		for _, endpoint := range slice.Endpoints {
			// Do not rely on local implementations' terminating endpoint
			// fallback to rule out an unverified backend.
			ref := endpoint.TargetRef
			if ref == nil || ref.Kind != "Pod" || ref.Namespace != svc.Namespace ||
				(ref.APIVersion != "" && ref.APIVersion != "v1") {
				return false
			}
			pod, exists := expected[string(ref.UID)]
			if !exists || ref.Name != pod.PodName || len(endpoint.Addresses) == 0 ||
				endpoint.Conditions.Ready == nil || !*endpoint.Conditions.Ready ||
				(endpoint.Conditions.Terminating != nil && *endpoint.Conditions.Terminating) ||
				(endpoint.Conditions.Serving != nil && !*endpoint.Conditions.Serving) {
				return false
			}
			for _, raw := range endpoint.Addresses {
				address, err := netip.ParseAddr(raw)
				if err != nil || address.Is4() != (slice.AddressType == discoveryv1.AddressTypeIPv4) {
					return false
				}
				found := false
				for _, want := range pod.Addresses {
					found = found || want == address.String()
				}
				if !found {
					return false
				}
				if ip.Is4() == address.Is4() {
					ready[pod.PodUID] = true
				}
			}
		}
	}
	return len(ready) > 0 && len(ready) == len(expected)
}

func (c *managedAppStatusClient) deleteIdleRevisionOriginService(ctx context.Context, svc *corev1.Service, now time.Time) error {
	unusedSince := svc.CreationTimestamp.Time
	if raw := svc.Annotations[originbinding.ServiceLeaseUntil]; raw != "" {
		var err error
		unusedSince, err = time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return err
		}
	}
	if unusedSince.IsZero() || now.Before(unusedSince.Add(originbinding.MaxLifetime)) {
		return nil
	}
	err := c.doRequest(ctx, http.MethodDelete, originServiceAPIPath(svc.Namespace, svc.Name), "application/json",
		metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &svc.UID, ResourceVersion: &svc.ResourceVersion}}, nil)
	if isKubeNotFound(err) || originKubeConflict(err) {
		return nil
	}
	return err
}

func originKubeConflict(err error) bool {
	var status *kubeStatusError
	return errors.As(err, &status) && status.StatusCode == http.StatusConflict
}
