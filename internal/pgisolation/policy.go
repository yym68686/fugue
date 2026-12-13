// Package pgisolation shares the PostgreSQL ingress contract between the
// administrator's preview and the live database reconciler.
package pgisolation

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	netv1 "k8s.io/api/networking/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"fugue/internal/appmanageddb"
	"fugue/internal/model"
	"fugue/internal/runtime"
)

const (
	ApprovalLifetime = 10 * time.Minute
	ServiceLabel     = "network.fugue.dev/postgres-service-id"
	ClusterLabel     = "cnpg.io/cluster"
	Handoff          = "network.fugue.dev/approved-predecessor"
	Authorize        = "postgres.ingress.restore.authorized"
	Completed        = "postgres.ingress.restore.completed"
	TenantHold       = "fugue.pro/tenant-hold-previous-hibernation"
	BillingHold      = "fugue.pro/billing-pause-previous-hibernation"
)

func selector(labels map[string]string) *meta.LabelSelector {
	return &meta.LabelSelector{MatchLabels: labels}
}

func workspacePeer(tenant string) netv1.NetworkPolicyPeer {
	p := selector(map[string]string{runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue, runtime.FugueLabelTenantID: tenant})
	p.MatchExpressions = []meta.LabelSelectorRequirement{{Key: runtime.FugueLabelAppID, Operator: meta.LabelSelectorOpExists}}
	return netv1.NetworkPolicyPeer{PodSelector: p}
}

func Desired(control, ns, cluster string, db model.BackingService, active bool, consumers []string) netv1.NetworkPolicy {
	instances := selector(map[string]string{ClusterLabel: cluster})
	peers := []netv1.NetworkPolicyPeer{{PodSelector: instances}}
	pg := db.Spec.Postgres
	if active && pg != nil {
		switch pg.ServiceName {
		case cluster:
			peers = append(peers, workspacePeer(db.TenantID))
		case "":
			for _, id := range consumers {
				peers = append(peers, netv1.NetworkPolicyPeer{PodSelector: selector(map[string]string{runtime.FugueLabelAppID: id, runtime.FugueLabelTenantID: db.TenantID})})
			}
		}
	}
	system := func(name, component string) netv1.NetworkPolicyPeer {
		labels := map[string]string{runtime.FugueLabelName: name}
		if component != "" {
			labels[runtime.FugueLabelComponent] = component
		}
		return netv1.NetworkPolicyPeer{NamespaceSelector: selector(map[string]string{"kubernetes.io/metadata.name": control}), PodSelector: selector(labels)}
	}
	peers = append(peers, system("fugue", "api"), system("fugue", "controller"))
	if active && pg != nil && !pg.Suspended && pg.ServiceName == cluster && db.Status != model.BackingServiceStatusDeleted {
		for _, c := range []string{"database-import-worker", "backup-execution-worker"} {
			peers = append(peers, system("fugue-"+c, c))
		}
	}
	rule := func(port int, from ...netv1.NetworkPolicyPeer) netv1.NetworkPolicyIngressRule {
		p := intstr.FromInt(port)
		tcp := corev1.ProtocolTCP
		return netv1.NetworkPolicyIngressRule{Ports: []netv1.NetworkPolicyPort{{Protocol: &tcp, Port: &p}}, From: from}
	}
	return netv1.NetworkPolicy{
		TypeMeta:   meta.TypeMeta{APIVersion: runtime.KubernetesNetworkPolicyAPIVersion, Kind: "NetworkPolicy"},
		ObjectMeta: meta.ObjectMeta{Name: "fugue-pg-ingress-" + cluster, Namespace: ns, Labels: map[string]string{ServiceLabel: db.ID}},
		Spec: netv1.NetworkPolicySpec{
			PodSelector: *instances, PolicyTypes: []netv1.PolicyType{netv1.PolicyTypeIngress},
			Ingress: []netv1.NetworkPolicyIngressRule{
				rule(5432, peers...),
				rule(8000, system("cloudnative-pg", "")),
				rule(9187, system("fugue", "observability-prometheus")),
			},
		},
	}
}

type Snapshot struct {
	Managed  *netv1.NetworkPolicy
	External []*netv1.NetworkPolicy
}

func Inspect(items []netv1.NetworkPolicy, desired netv1.NetworkPolicy) Snapshot {
	var s Snapshot
	cluster := desired.Spec.PodSelector.MatchLabels[ClusterLabel]
	for i := range items {
		p := &items[i]
		if p.Name == desired.Name {
			s.Managed = p
			continue
		}
		if len(p.Spec.PolicyTypes) > 0 && !slices.Contains(p.Spec.PolicyTypes, netv1.PolicyTypeIngress) {
			continue
		}
		matches := p.Spec.PodSelector.MatchLabels[ClusterLabel] == cluster
		for _, expr := range p.Spec.PodSelector.MatchExpressions {
			if expr.Key == ClusterLabel && expr.Operator == meta.LabelSelectorOpIn && slices.Contains(expr.Values, cluster) {
				matches = true
			}
		}
		if matches {
			s.External = append(s.External, p)
		}
	}
	return s
}

func (s Snapshot) Ready(want netv1.NetworkPolicy) bool {
	m := s.Managed
	return m != nil && m.UID != "" && m.ResourceVersion != "" && m.Namespace == want.Namespace && m.DeletionTimestamp == nil && len(m.OwnerReferences) == 0 && m.Labels[ServiceLabel] == want.Labels[ServiceLabel] && reflect.DeepEqual(m.Spec, want.Spec)
}

func Matches(db model.BackingService, cluster meta.ObjectMeta) bool {
	return db.ID != "" && db.OwnerAppID != "" && db.TenantID != "" && db.Type == model.BackingServiceTypePostgres &&
		db.Provisioner == model.BackingServiceProvisionerManaged && db.Spec.Postgres != nil && db.Spec.Postgres.ServiceName == cluster.Name &&
		cluster.UID != "" && cluster.DeletionTimestamp == nil && cluster.Namespace == runtime.NamespaceForTenant(db.TenantID) &&
		cluster.Labels[runtime.FugueLabelManagedBy] == runtime.FugueLabelManagedByValue && cluster.Labels[runtime.FugueLabelBackingServiceID] == db.ID &&
		cluster.Labels[runtime.FugueLabelOwnerAppID] == db.OwnerAppID && cluster.Labels[runtime.FugueLabelTenantID] == db.TenantID
}

// Confirmation binds the immutable authorization to the active owner and
// cluster, the exact predecessor version and the actual replacement grants.
func (s Snapshot) Confirmation(db model.BackingService, cluster meta.ObjectMeta, want netv1.NetworkPolicy, active bool) string {
	if len(s.External) != 1 || !active || !Matches(db, cluster) || db.Status != model.BackingServiceStatusActive || db.Spec.Postgres.Suspended || cluster.Annotations[runtime.CloudNativePGHibernationAnno] == runtime.CloudNativePGHibernationOn {
		return ""
	}
	for _, key := range []string{TenantHold, BillingHold} {
		if _, held := cluster.Annotations[key]; held {
			return ""
		}
	}
	p := s.External[0]
	if p.UID == "" || p.Name == "" || p.Namespace != cluster.Namespace || p.ResourceVersion == "" || p.DeletionTimestamp != nil ||
		len(p.OwnerReferences) != 0 || len(p.Finalizers) != 0 || p.Labels[ServiceLabel] != "" || p.Labels[runtime.FugueLabelManagedBy] != "" ||
		len(p.Spec.Egress) != 0 || !slices.Equal(p.Spec.PolicyTypes, []netv1.PolicyType{netv1.PolicyTypeIngress}) ||
		!reflect.DeepEqual(p.Spec.PodSelector, want.Spec.PodSelector) || len(p.Spec.PodSelector.MatchLabels) != 1 || p.Spec.PodSelector.MatchLabels[ClusterLabel] != cluster.Name {
		return ""
	}
	b, err := json.Marshal([]any{db.TenantID, db.ProjectID, db.OwnerAppID, db.ID, cluster.UID, cluster.Namespace, cluster.Name, p.Name, p.UID, p.ResourceVersion, p.Spec, want.Spec})
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func Authorized(events []model.AuditEvent, db model.BackingService, digest string, now time.Time) bool {
	for _, e := range events {
		if digest == "" || e.TenantID != db.TenantID || e.TargetType != "backing_service" || e.TargetID != db.ID || e.Metadata["request_id"] != digest || e.Metadata["app_id"] != db.OwnerAppID {
			continue
		}
		if e.Action == Completed {
			return false
		}
		if e.Action == Authorize {
			return (e.ActorType == model.ActorTypeAPIKey || e.ActorType == model.ActorTypeBootstrap) && e.ActorID != "" && !now.Before(e.CreatedAt) && now.Sub(e.CreatedAt) < ApprovalLifetime
		}
	}
	return false
}

func OwnedBinding(app model.App, b appmanageddb.BoundService) bool {
	db := b.Service
	return app.ID != "" && app.TenantID != "" && db.ID != "" && db.OwnerAppID == app.ID && db.TenantID == app.TenantID && b.Binding.AppID == app.ID && b.Binding.TenantID == app.TenantID && b.Binding.ServiceID == db.ID && db.Spec.Postgres != nil && db.Spec.Postgres.ServiceName != "" && db.Type == model.BackingServiceTypePostgres && db.Provisioner == model.BackingServiceProvisionerManaged
}
