package servingidentity

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

const DNSPublicTransportManager = "fugue-dns-transport"

// DNSPodCredential parses the bound service account and Pod UID in the
// configured control-plane namespace.
func DNSPodCredential(claims platformcontrol.PlatformComponentIdentityClaims, namespace string) (serviceAccount, uid string, ok bool) {
	identity := strings.Split(claims.CredentialID, ":")
	if claims.Component != model.PlatformConsumerComponentDNSServer || len(identity) != 4 || identity[0] != "kubernetes" || identity[1] == "" || identity[1] != namespace || identity[2] == "" || identity[3] == "" || claims.NodeID == "" {
		return "", "", false
	}
	return identity[2], identity[3], true
}

// DNSPodPolicyMatches compares the full declared authorization, not merely
// the DNS role or the service account name.
func DNSPodPolicyMatches(pod corev1.Pod, claims platformcontrol.PlatformComponentIdentityClaims) bool {
	policy, valid := DecodeConsumerPolicy(pod.Annotations[ConsumerPolicyAnnotation])
	if !valid || policy.Component != claims.Component || policy.ScopeKey != claims.ScopeKey || policy.AuthorityID != claims.AuthorityID ||
		(claims.AuthorityID != "" && pod.Labels["fugue.io/edge-group-id"] != claims.AuthorityID) || len(policy.ArtifactKinds) != len(claims.ArtifactKinds) {
		return false
	}
	for _, kind := range claims.ArtifactKinds {
		if !slices.Contains(policy.ArtifactKinds, kind) {
			return false
		}
	}
	return true
}

// PublicDNSTransportForNode accepts exactly one current transport that is
// bound to a public DNS socket on this node.
func PublicDNSTransportForNode(services []corev1.Service, node corev1.Node, namespace string) (*corev1.Service, int) {
	var selected *corev1.Service
	for i := range services {
		svc := &services[i]
		public, local := false, false
		for _, port := range svc.Spec.Ports {
			public = public || port.Port == 53
		}
		for _, address := range node.Status.Addresses {
			local = local || slices.Contains(svc.Spec.ExternalIPs, address.Address)
		}
		if !public || !local {
			continue
		}
		if selected != nil || !validDNSPublicTransport(*svc, namespace) {
			return nil, http.StatusConflict
		}
		selected = svc
	}
	return selected, http.StatusOK
}

// Match the fields owned by the independent transport reconciler. An unrelated
// live edit must not silently become new heartbeat authority.
func validDNSPublicTransport(svc corev1.Service, namespace string) bool {
	generation, err := strconv.ParseInt(svc.Annotations["transport.fugue.dev/generation"], 10, 64)
	if err != nil || generation <= 0 || svc.Name == "" || svc.UID == "" || svc.ResourceVersion == "" || svc.Namespace != namespace || svc.DeletionTimestamp != nil || svc.Labels["app.kubernetes.io/managed-by"] != DNSPublicTransportManager || svc.Spec.Type != corev1.ServiceTypeClusterIP || svc.Spec.ExternalTrafficPolicy != corev1.ServiceExternalTrafficPolicyLocal || svc.Spec.InternalTrafficPolicy == nil || *svc.Spec.InternalTrafficPolicy != corev1.ServiceInternalTrafficPolicyLocal || svc.Spec.PublishNotReadyAddresses || len(svc.Spec.Selector) == 0 || len(svc.Spec.ExternalIPs) != 1 || len(svc.Spec.Ports) != 2 {
		return false
	}
	ports := make([]map[string]any, 0, 2)
	protocols := map[corev1.Protocol]bool{}
	for _, port := range svc.Spec.Ports {
		if port.Port != 53 || port.TargetPort.Type != intstr.Int || port.TargetPort.IntVal <= 0 || port.TargetPort.IntVal > 65535 || port.Name == "" || (port.Protocol != corev1.ProtocolTCP && port.Protocol != corev1.ProtocolUDP) || protocols[port.Protocol] {
			return false
		}
		protocols[port.Protocol] = true
		ports = append(ports, map[string]any{"name": port.Name, "protocol": port.Protocol, "port": port.Port, "targetPort": port.TargetPort.IntVal})
	}
	spec := map[string]any{"type": svc.Spec.Type, "externalIPs": svc.Spec.ExternalIPs, "externalTrafficPolicy": svc.Spec.ExternalTrafficPolicy, "internalTrafficPolicy": *svc.Spec.InternalTrafficPolicy, "publishNotReadyAddresses": false, "selector": svc.Spec.Selector, "ports": ports}
	raw, err := json.Marshal(spec)
	digest := sha256.Sum256(raw)
	return err == nil && svc.Annotations["transport.fugue.dev/digest"] == "sha256:"+hex.EncodeToString(digest[:])
}
