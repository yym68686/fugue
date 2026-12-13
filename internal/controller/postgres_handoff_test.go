package controller

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	netv1 "k8s.io/api/networking/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/pgisolation"
	"fugue/internal/runtime"
)

func TestPostgresHandoff(t *testing.T) {
	state, app := livePostgresFixture(t)
	db := app.BackingServices[0]
	ns := runtime.NamespaceForTenant(app.TenantID)
	m := meta.ObjectMeta{Name: db.Spec.Postgres.ServiceName, Namespace: ns, UID: "cluster", Labels: map[string]string{runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue, runtime.FugueLabelBackingServiceID: db.ID, runtime.FugueLabelOwnerAppID: app.ID, runtime.FugueLabelTenantID: db.TenantID}}
	want := pgisolation.Desired("control", ns, m.Name, db, true, nil)
	old := netv1.NetworkPolicy{ObjectMeta: meta.ObjectMeta{Name: "external", Namespace: ns, UID: "old", ResourceVersion: "1"}, Spec: netv1.NetworkPolicySpec{PodSelector: want.Spec.PodSelector, PolicyTypes: []netv1.PolicyType{"Ingress"}}}
	items := []netv1.NetworkPolicy{old}
	var writes []string
	change := true
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "GET":
			if strings.HasSuffix(r.URL.Path, "/networkpolicies") {
				_ = json.NewEncoder(w).Encode(netv1.NetworkPolicyList{Items: items})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"metadata": m})
		case "POST":
			var policy netv1.NetworkPolicy
			_ = json.NewDecoder(r.Body).Decode(&policy)
			policy.UID = "new"
			policy.ResourceVersion = "11"
			if policy.Name != want.Name || len(items) != 1 || items[0].Name != old.Name {
				t.Error("missing predecessor during staging")
			}
			items = append(items, policy)
			writes = append(writes, "create")
			if change {
				items[0].ResourceVersion = "2"
				change = false
			}
			_ = json.NewEncoder(w).Encode(policy)
		case "DELETE":
			var op meta.DeleteOptions
			_ = json.NewDecoder(r.Body).Decode(&op)
			if len(items) != 2 || !pgisolation.Inspect(items, want).Ready(want) {
				t.Error("coverage gap")
			}
			for i, p := range items {
				if strings.HasSuffix(r.URL.Path, "/"+p.Name) {
					if op.Preconditions == nil || op.Preconditions.UID == nil || *op.Preconditions.UID != p.UID || op.Preconditions.ResourceVersion == nil || *op.Preconditions.ResourceVersion != p.ResourceVersion {
						t.Error("unsafe deletion")
					}
					items = append(items[:i], items[i+1:]...)
					writes = append(writes, "delete-"+string(p.UID))
					return
				}
			}
			t.Error("unexpected deletion")
		default:
			t.Error(r.Method)
		}
	}))
	defer kube.Close()
	service := Service{Store: state, Config: config.ControllerConfig{ControlPlaneNamespace: "control"}}
	run := func() {
		t.Helper()
		mustNoErr(t, service.reconcilePostgresIngress(context.Background(), &kubeClient{baseURL: kube.URL, client: kube.Client()}, m, db, true))
	}
	approve := func() {
		t.Helper()
		digest := pgisolation.Inspect(items, want).Confirmation(db, m, want, true)
		if digest == "" {
			t.Fatal("no preview")
		}
		mustNoErr(t, state.AppendAuditEvent(model.AuditEvent{TenantID: app.TenantID, ActorType: model.ActorTypeAPIKey, ActorID: "operator", Action: pgisolation.Authorize, TargetType: "backing_service", TargetID: db.ID, Metadata: map[string]string{"request_id": digest, "app_id": app.ID, "cluster_uid": string(m.UID)}}))
	}
	run()
	if len(writes) != 0 {
		t.Fatal("unapproved external isolation changed")
	}
	approve()
	run()
	run()
	if strings.Join(writes, ",") != "create,delete-new" {
		t.Fatalf("drift changed predecessor %v", writes)
	}
	approve()
	service.newKubeClient = func(string) (*kubeClient, error) { return &kubeClient{baseURL: kube.URL, client: kube.Client()}, nil }
	mustNoErr(t, service.reconcilePostgresHandoffs(context.Background()))
	mustNoErr(t, service.reconcilePostgresHandoffs(context.Background()))
	pending, err := state.PendingPostgresHandoffs(context.Background(), time.Now().Add(pgisolation.ApprovalLifetime))
	if err != nil || len(pending) != 0 {
		t.Fatalf("expired approval scheduled: %v %v", pending, err)
	}
	if strings.Join(writes, ",") != "create,delete-new,create,delete-old" || len(items) != 1 || items[0].Name != want.Name {
		t.Fatal(writes)
	}
}
