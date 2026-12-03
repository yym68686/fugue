package backendreader

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"time"

	"fugue/internal/dnsserver"
	"fugue/internal/model"
	"fugue/internal/observationdiagnostics"
	"fugue/internal/passiveasn/backendproof"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/platformcontrol"
	"fugue/internal/servingidentity"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"
)

type dnsSelection struct {
	selected
	scope, nodeUID, nodeVersion string
}

func (r *Reader) dns(ctx context.Context, node string, candidates []evidence.DNSCandidate, now time.Time) (dnsSelection, error) {
	nodeObject, err := r.inventory.Node(ctx, node)
	if err != nil || nodeObject == nil {
		return dnsSelection{}, ErrInventory
	}
	if nodeObject.Name != node || nodeObject.UID == "" || nodeObject.ResourceVersion == "" || nodeObject.DeletionTimestamp != nil {
		return dnsSelection{}, ErrSelection
	}
	services, err := r.services(ctx, labels.Set{"app.kubernetes.io/managed-by": servingidentity.DNSTransportManager}.String())
	if err != nil {
		return dnsSelection{}, err
	}
	service, status := servingidentity.PublicDNSTransportForNode(services, *nodeObject, r.namespace)
	if status != http.StatusOK || service == nil {
		return dnsSelection{}, ErrSelection
	}
	pods, err := r.pods(ctx, metav1.ListOptions{FieldSelector: fields.OneTermEqualSelector("spec.nodeName", node).String()})
	if err != nil {
		return dnsSelection{}, err
	}
	var result dnsSelection
	for i := range pods {
		pod := &pods[i]
		if pod.Name == "" || pod.UID == "" || pod.ResourceVersion == "" || pod.Namespace != r.namespace ||
			pod.DeletionTimestamp != nil || pod.Spec.NodeName != node || pod.Status.Phase != corev1.PodRunning ||
			!servingidentity.PodReady(*pod) || !servingidentity.ServiceSelectsPod(*service, *pod) {
			continue
		}
		scope, err := matchDNSConsumer(*pod, candidates, now)
		if err != nil {
			return dnsSelection{}, err
		}
		if scope == "" { // An unadmitted candidate must not shadow a serving Pod.
			continue
		}
		container, ok := dnsServingContainer(*pod, *service)
		if !ok || result.pod != nil {
			return dnsSelection{}, ErrSelection
		}
		bound, err := r.bind(ctx, service, pod, container, observationdiagnostics.DNS)
		if err != nil {
			return dnsSelection{}, err
		}
		result = dnsSelection{bound, scope, string(nodeObject.UID), nodeObject.ResourceVersion}
	}
	if result.pod == nil {
		return dnsSelection{}, ErrSelection
	}
	return result, nil
}

func matchDNSConsumer(pod corev1.Pod, candidates []evidence.DNSCandidate, now time.Time) (string, error) {
	policy, valid := servingidentity.DecodeConsumerPolicy(pod.Annotations[servingidentity.ConsumerPolicyAnnotation])
	if !valid || policy.Component != model.PlatformConsumerComponentDNSServer || pod.Spec.ServiceAccountName == "" ||
		policy.AuthorityID != "" && pod.Labels["fugue.io/edge-group-id"] != policy.AuthorityID {
		return "", nil
	}
	credential := "kubernetes:" + pod.Namespace + ":" + pod.Spec.ServiceAccountName + ":" + string(pod.UID)
	scope := ""
	for _, candidate := range candidates {
		c, expected := candidate.Consumer, candidate.Expected
		if !c.IdentityVerified || c.NodeID != pod.Spec.NodeName || c.Component != policy.Component || c.ScopeKey != policy.ScopeKey ||
			c.CredentialID != credential || c.ExpectedConsumerSetID == "" || expected == nil ||
			expected.ID != c.ExpectedConsumerSetID || expected.ArtifactKind != model.PlatformArtifactKindDNSAnswerBundle ||
			len(policy.ArtifactKinds) != len(c.SupportedKinds) || !slices.Contains(c.SupportedKinds, model.PlatformArtifactKindDNSAnswerBundle) {
			continue
		}
		kindsMatch := true
		for _, kind := range c.SupportedKinds {
			if !slices.Contains(policy.ArtifactKinds, kind) {
				kindsMatch = false
				break
			}
		}
		if !kindsMatch {
			continue
		}
		claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: credential, Component: c.Component, NodeID: c.NodeID,
			ScopeKey: c.ScopeKey, ArtifactKinds: c.SupportedKinds, AuthorityID: policy.AuthorityID}
		for _, member := range expected.Consumers {
			if member.ConsumerID != c.ConsumerID || !platformcontrol.ExpectedConsumerIdentityMatches(member, claims) ||
				member.HeartbeatFreshnessSeconds <= 0 || !c.LastHeartbeatAt.Add(time.Duration(member.HeartbeatFreshnessSeconds)*time.Second).After(now) {
				continue
			}
			if scope != "" {
				return "", ErrSelection
			}
			scope = c.ScopeKey
		}
	}
	return scope, nil
}

// Require that one running immutable container owns both DNS Service ports
// and the diagnostic listener; a separately labelled sidecar cannot answer.
func dnsServingContainer(pod corev1.Pod, svc corev1.Service) (string, bool) {
	match := ""
	for _, c := range pod.Spec.Containers {
		owns := len(svc.Spec.Ports) != 0
		for _, target := range svc.Spec.Ports {
			count := 0
			for _, port := range c.Ports {
				if target.TargetPort.Type == intstr.Int && port.ContainerPort == target.TargetPort.IntVal && port.Protocol == target.Protocol {
					count++
				}
			}
			owns = owns && count == 1
		}
		if !owns {
			continue
		}
		if match != "" || !strings.Contains(c.Image, "@sha256:") {
			return "", false
		}
		match = c.Name
	}
	for _, c := range pod.Status.ContainerStatuses {
		if match != "" && c.Name == match && c.Ready && c.State.Running != nil {
			for _, spec := range pod.Spec.Containers {
				if spec.Name == match && strings.TrimPrefix(c.ImageID, "docker-pullable://") == spec.Image {
					return match, true
				}
			}
		}
	}
	return "", false
}

func (r *Reader) ReadDNS(ctx context.Context, node string, candidates []evidence.DNSCandidate, observedAt time.Time) (backendproof.DNSObservation, error) {
	if node == "" || len(validation.IsDNS1123Subdomain(node)) != 0 || len(candidates) == 0 || len(candidates) > 64 {
		return backendproof.DNSObservation{}, ErrSelection
	}
	before, err := r.dns(ctx, node, candidates, time.Now().UTC())
	if err != nil {
		return backendproof.DNSObservation{}, err
	}
	var snapshot dnsserver.DNSDecisionSnapshot
	if r.read.ReadDNS(ctx, before.target, &snapshot) != nil || snapshot.NodeID != node || snapshot.ProcessID == "" || len(snapshot.Receipts) > 16 {
		return backendproof.DNSObservation{}, ErrDiagnostics
	}
	for _, receipt := range snapshot.Receipts {
		if receipt.NodeID != node || receipt.Schema != dnsserver.DNSDecisionSchema || len(receipt.ReplayInput) > dnsserver.DNSDecisionMaxBytes {
			return backendproof.DNSObservation{}, ErrDiagnostics
		}
	}
	now := time.Now().UTC()
	after, err := r.dns(ctx, node, candidates, now)
	if err != nil || !before.selected.matches(after.selected) || before.scope != after.scope ||
		before.nodeUID != after.nodeUID || before.nodeVersion != after.nodeVersion {
		return backendproof.DNSObservation{}, ErrChanged
	}
	return backendproof.ObserveDNS(snapshot, before.target.PodUID, before.scope, observedAt, now), nil
}
