package releaseguardian

import (
	"context"
	"encoding/json"
	"testing"

	"fugue/internal/declarativerelease"
	"fugue/internal/edgegroupfront"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	netv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
)

func TestFixedWorkerOptionalPolicy(t *testing.T) {
	const component = "app.kubernetes.io/component"
	j := edgegroupfront.NodeWorkerJournal{FixedTransport: true, FixedRotation: true, CandidateComponent: "edge-worker-test", Recipient: edgegroupfront.NativeRecipient{Node: "node-a", Group: "cluster"}}
	j.Candidate.Slot = "b"
	selector := metav1.LabelSelector{MatchLabels: map[string]string{component: j.CandidateComponent, "fugue.io/edge-group-id": "cluster", "fugue.io/edge-node": "node-a", "fugue.io/edge-slot": "b"}}
	ds := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "fixed", Namespace: "system", Annotations: map[string]string{"fugue.pro/production-config-sha": "revision", "fugue.pro/release-plan-digest": "plan", "fugue.pro/artifact-receipt-digest": "artifact"}}, Spec: appsv1.DaemonSetSpec{Selector: selector.DeepCopy()}}
	policy := &netv1.NetworkPolicy{
		TypeMeta: metav1.TypeMeta{Kind: "NetworkPolicy", APIVersion: "networking.k8s.io/v1"}, ObjectMeta: *ds.ObjectMeta.DeepCopy(),
		Spec: netv1.NetworkPolicySpec{PodSelector: selector, PolicyTypes: []netv1.PolicyType{netv1.PolicyTypeIngress},
			Ingress: []netv1.NetworkPolicyIngressRule{{
				From:  []netv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{component: "edge-client-front"}}}},
				Ports: []netv1.NetworkPolicyPort{{Port: ptr.To(intstr.FromInt32(28443)), Protocol: ptr.To(corev1.ProtocolTCP)}},
			}},
		},
	}
	verify := func(t *testing.T, declared, live *netv1.NetworkPolicy, extra bool) error {
		t.Helper()
		raw, err := json.Marshal(declared)
		if err != nil {
			t.Fatal(err)
		}
		var item map[string]any
		if err = json.Unmarshal(raw, &item); err != nil {
			t.Fatal(err)
		}
		resources := declarativerelease.ResourceSet{Items: []map[string]any{item, {"kind": "DaemonSet"}}}
		if extra {
			resources.Items = append(resources.Items, item)
		}
		client := fake.NewSimpleClientset()
		if live != nil {
			live = live.DeepCopy()
			live.UID = "policy-uid"
			live.ResourceVersion = "1"
			if err = client.Tracker().Add(live); err != nil {
				t.Fatal(err)
			}
		}
		store := &AuthorityStore{client: client, namespace: ds.Namespace}
		return store.verifyFixedWorkerIngress(context.Background(), j, ds, resources)
	}
	if err := verify(t, policy, policy, false); err != nil {
		t.Fatal(err)
	}
	if err := verify(t, policy, nil, false); err == nil {
		t.Fatal("missing live network policy was accepted")
	}
	if err := verify(t, policy, policy, true); err == nil {
		t.Fatal("additional resource was accepted")
	}
	drifted := policy.DeepCopy()
	drifted.Spec.Ingress[0].From[0].PodSelector.MatchLabels[component] = "different-front"
	if err := verify(t, policy, drifted, false); err == nil {
		t.Fatal("live source changed since immutable release")
	}
	for name, change := range map[string]func(*netv1.NetworkPolicy){
		"new artifact":    func(p *netv1.NetworkPolicy) { p.Annotations["fugue.pro/artifact-receipt-digest"] = "other" },
		"wrong object":    func(p *netv1.NetworkPolicy) { p.Name = "unrelated" },
		"wrong target":    func(p *netv1.NetworkPolicy) { delete(p.Spec.PodSelector.MatchLabels, "fugue.io/edge-node") },
		"egress":          func(p *netv1.NetworkPolicy) { p.Spec.PolicyTypes = append(p.Spec.PolicyTypes, netv1.PolicyTypeEgress) },
		"empty peers":     func(p *netv1.NetworkPolicy) { p.Spec.Ingress[0].From = nil },
		"all pods":        func(p *netv1.NetworkPolicy) { p.Spec.Ingress[0].From[0].PodSelector = &metav1.LabelSelector{} },
		"other namespace": func(p *netv1.NetworkPolicy) { p.Spec.Ingress[0].From[0].NamespaceSelector = &metav1.LabelSelector{} },
		"all ports":       func(p *netv1.NetworkPolicy) { p.Spec.Ingress[0].Ports = nil },
		"other slot":      func(p *netv1.NetworkPolicy) { p.Spec.Ingress[0].Ports[0].Port = ptr.To(intstr.FromInt32(18443)) },
		"range":           func(p *netv1.NetworkPolicy) { p.Spec.Ingress[0].Ports[0].EndPort = ptr.To(int32(28555)) },
		"udp":             func(p *netv1.NetworkPolicy) { p.Spec.Ingress[0].Ports[0].Protocol = ptr.To(corev1.ProtocolUDP) },
	} {
		t.Run(name, func(t *testing.T) {
			p := policy.DeepCopy()
			change(p)
			if err := verify(t, p, p, false); err == nil {
				t.Fatal("invalid release accepted")
			}
		})
	}
}
