package pgisolation

import (
	"testing"
	"time"

	netv1 "k8s.io/api/networking/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

func TestPostgresIsolationApprovalBoundaries(t *testing.T) {
	db := model.BackingService{ID: "db", OwnerAppID: "app", TenantID: "tenant", Status: model.BackingServiceStatusActive, Type: model.BackingServiceTypePostgres, Provisioner: model.BackingServiceProvisionerManaged, Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{ServiceName: "db"}}}
	m := meta.ObjectMeta{Name: "db", Namespace: runtime.NamespaceForTenant(db.TenantID), UID: "cluster", Labels: map[string]string{runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue, runtime.FugueLabelBackingServiceID: db.ID, runtime.FugueLabelOwnerAppID: db.OwnerAppID, runtime.FugueLabelTenantID: db.TenantID}}
	want := Desired("control", m.Namespace, m.Name, db, true, nil)
	old := netv1.NetworkPolicy{ObjectMeta: meta.ObjectMeta{Name: "external", Namespace: m.Namespace, UID: "old", ResourceVersion: "1"}, Spec: netv1.NetworkPolicySpec{PodSelector: want.Spec.PodSelector, PolicyTypes: []netv1.PolicyType{"Ingress"}}}
	s := Inspect([]netv1.NetworkPolicy{old}, want)
	digest := s.Confirmation(db, m, want, true)
	if digest == "" || s.Confirmation(db, m, want, false) != "" || s.Confirmation(db, m, Desired("other", m.Namespace, m.Name, db, true, nil), true) == digest {
		t.Fatal("invalid preview binding")
	}
	for _, edit := range []func(*netv1.NetworkPolicy){
		func(p *netv1.NetworkPolicy) { p.OwnerReferences = []meta.OwnerReference{{Name: "owner"}} },
		func(p *netv1.NetworkPolicy) { p.Finalizers = []string{"finalizer"} },
		func(p *netv1.NetworkPolicy) { p.Spec.PodSelector.MatchLabels["extra"] = "label" },
		func(p *netv1.NetworkPolicy) { p.Spec.PolicyTypes = append(p.Spec.PolicyTypes, "Egress") },
		func(p *netv1.NetworkPolicy) { p.Labels = map[string]string{ServiceLabel: "foreign"} },
	} {
		p := old.DeepCopy()
		edit(p)
		if Inspect([]netv1.NetworkPolicy{*p}, want).Confirmation(db, m, want, true) != "" {
			t.Error("accepted ambiguous policy")
		}
	}
	if Inspect([]netv1.NetworkPolicy{old, old}, want).Confirmation(db, m, want, true) != "" {
		t.Error("accepted multiple policies")
	}
	now := time.Now()
	ev := model.AuditEvent{TenantID: db.TenantID, ActorType: model.ActorTypeAPIKey, ActorID: "admin", Action: Authorize, TargetType: "backing_service", TargetID: db.ID, CreatedAt: now, Metadata: map[string]string{"app_id": db.OwnerAppID, "request_id": digest}}
	if !Authorized([]model.AuditEvent{ev}, db, digest, now) || Authorized([]model.AuditEvent{ev}, db, digest, now.Add(10*time.Minute)) || Authorized([]model.AuditEvent{ev}, db, "different", now) {
		t.Error("invalid approval lifetime or identity")
	}
	m.Annotations = map[string]string{BillingHold: ""}
	if s.Confirmation(db, m, want, true) != "" {
		t.Error("billing hold ignored")
	}
	old.Spec.Ingress = want.DeepCopy().Spec.Ingress
	old.Spec.Ingress[0].From = old.Spec.Ingress[0].From[:3]
	if got := Inspect([]netv1.NetworkPolicy{old}, want).Describe(db, m, want, true); len(got.MissingGrants) != 3 || got.State != "conflict" {
		t.Fatalf("expected partial grants %+v", got)
	}
}
