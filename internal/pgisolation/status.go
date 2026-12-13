package pgisolation

import (
	"reflect"
	"slices"

	"fugue/internal/model"
	"fugue/internal/runtime"
	corev1 "k8s.io/api/core/v1"
	netv1 "k8s.io/api/networking/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func (s Snapshot) Describe(db model.BackingService, m meta.ObjectMeta, want netv1.NetworkPolicy, active bool) model.DatabaseIsolation {
	out := model.DatabaseIsolation{AppID: db.OwnerAppID, ServiceID: db.ID, Cluster: m.Name, ClusterUID: string(m.UID), ManagedPolicy: want.Name, ExternalPolicies: []string{}, MissingGrants: []string{}, RestoreScope: "TCP 5432 from managed apps in this workspace, database peers, API, controller, import and backup workers. Operator and monitoring ports remain scoped. Database authentication is unchanged."}
	for _, p := range s.External {
		out.ExternalPolicies = append(out.ExternalPolicies, p.Name)
	}
	slices.Sort(out.ExternalPolicies)
	switch {
	case len(s.External) > 0:
		out.Confirmation = s.Confirmation(db, m, want, active)
		if out.Confirmation == "" || s.Managed != nil && (!s.Ready(want) || s.Managed.Annotations[Handoff] != out.Confirmation) {
			out.State = "conflict"
			out.Confirmation = ""
			out.Reason = "Requires an active unheld database and one standalone, cluster-only, ingress-only policy without an overlapping managed policy"
		} else {
			out.State = "external"
			out.Reason = "Platform ingress yields to external isolation. Missing grants are inferred from the cluster policies."
		}
	case s.Managed == nil:
		out.State = "missing"
		out.Reason = "No cluster-specific ingress policy observed"
	case !s.Ready(want):
		out.State = "drifted"
		out.Reason = "Expected platform policy ownership or rules differ"
	default:
		out.State = "managed"
	}
	policies := slices.Clone(s.External)
	if s.Managed != nil {
		policies = append(policies, s.Managed)
	}
	// Report only grants we can verify for the entire cluster. DNS, credentials,
	// egress and the actual dataplane are outside this policy observation.
	for _, expected := range want.Spec.Ingress[0].From {
		if expected.NamespaceSelector == nil {
			continue
		}
		component := expected.PodSelector.MatchLabels[runtime.FugueLabelComponent]
		feature := map[string]string{"api": "read-only SQL (API)", "controller": "database management (controller)", "database-import-worker": "database imports", "backup-execution-worker": "logical backups"}[component]
		if !slices.ContainsFunc(policies, func(p *netv1.NetworkPolicy) bool { return allowsPostgres(p, want.Spec.PodSelector, expected) }) {
			out.MissingGrants = append(out.MissingGrants, feature)
		}
	}
	return out
}

func allowsPostgres(p *netv1.NetworkPolicy, cluster meta.LabelSelector, expected netv1.NetworkPolicyPeer) bool {
	if p.DeletionTimestamp != nil || !reflect.DeepEqual(p.Spec.PodSelector, cluster) || len(p.Spec.PolicyTypes) > 0 && !slices.Contains(p.Spec.PolicyTypes, netv1.PolicyTypeIngress) {
		return false
	}
	matches := func(sel, source *meta.LabelSelector) bool {
		if sel == nil {
			return true
		}
		matcher, err := meta.LabelSelectorAsSelector(sel)
		return err == nil && matcher.Matches(labels.Set(source.MatchLabels))
	}
	for _, rule := range p.Spec.Ingress {
		if len(rule.Ports) > 0 && !slices.ContainsFunc(rule.Ports, func(port netv1.NetworkPolicyPort) bool {
			if port.Protocol != nil && *port.Protocol != corev1.ProtocolTCP {
				return false
			}
			return port.Port == nil || port.Port.Type == intstr.Int && (port.Port.IntVal == 5432 || port.Port.IntVal < 5432 && port.EndPort != nil && *port.EndPort >= 5432)
		}) {
			continue
		}
		if len(rule.From) == 0 {
			return true
		}
		for _, peer := range rule.From {
			if peer.NamespaceSelector != nil && matches(peer.NamespaceSelector, expected.NamespaceSelector) && matches(peer.PodSelector, expected.PodSelector) {
				return true
			}
		}
	}
	return false
}
