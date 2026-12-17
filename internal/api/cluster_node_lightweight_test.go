package api

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/nodeplacement"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestLightweightEdgeRoleTransitions(t *testing.T) {
	on, off := true, false
	for _, dns := range []bool{true, false} {
		for _, app := range []bool{true, false} {
			for _, build := range []bool{true, false} {
				before := model.MachinePolicy{AllowDNS: dns, AllowAppRuntime: app, AllowBuilds: build, DesiredControlPlaneRole: model.MachineControlPlaneRoleNone}
				current := before
				apply := func(req nodeplacement.Change) {
					t.Helper()
					next, err := req.Apply(current, nil)
					if err != nil {
						t.Fatal(err)
					}
					current = nodeplacement.NormalizePolicy(model.MachineScopeTenantRuntime, next)
				}
				apply(nodeplacement.Change{AllowEdge: &on})
				saved := current
				apply(nodeplacement.Change{AllowEdge: &on, LightweightEdge: &on})
				if saved != current || !current.LightweightEdge || current.AllowAppRuntime || current.AllowBuilds || current.AllowDNS != dns {
					t.Fatalf("default or repeated activation changed permissions: %#v -> %#v", before, current)
				}
				apply(nodeplacement.Change{AllowDNS: &off})
				if current.AllowDNS || !current.LightweightEdge || !current.AllowEdge {
					t.Fatal("disabling DNS affected Edge")
				}
				apply(nodeplacement.Change{AllowDNS: &on})
				if !current.AllowDNS || !current.LightweightEdge || !current.AllowEdge {
					t.Fatal("DNS and lightweight Edge must coexist")
				}
				apply(nodeplacement.Change{AllowDNS: &dns})
				apply(nodeplacement.Change{LightweightEdge: &off})
				restored := before
				restored.AllowEdge = true
				if current != restored {
					t.Fatalf("leaving lightweight placement: got %#v want %#v", current, restored)
				}
				apply(nodeplacement.Change{LightweightEdge: &on})
				apply(nodeplacement.Change{AllowEdge: &off})
				if current != before {
					t.Fatalf("Edge disable changed other roles: got %#v want %#v", current, before)
				}
			}
		}
	}
	mixed, err := (nodeplacement.Change{AllowEdge: &on, AllowAppRuntime: &on}).Apply(model.MachinePolicy{}, nil)
	if err != nil || mixed.LightweightEdge || !mixed.AllowAppRuntime {
		t.Fatal("explicit mixed placement must be preserved")
	}
	light, err := (nodeplacement.Change{LightweightEdge: &on}).Apply(mixed, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, req := range []nodeplacement.Change{
		{AllowAppRuntime: &on}, {AllowBuilds: &on}, {AllowSharedPool: &on},
		{AllowEdge: &off, LightweightEdge: &on},
	} {
		if _, err := req.Apply(light, nil); err == nil {
			t.Errorf("accepted conflicting roles: %+v", req)
		}
	}
	revoked, err := (nodeplacement.Change{AllowAppRuntime: &off}).Apply(light, nil)
	if err != nil || revoked.SuspendedAppRuntime {
		t.Fatal("explicit revocation while suspended was lost")
	}
	if _, err := (nodeplacement.Change{LightweightEdge: &on}).Apply(model.MachinePolicy{AllowSharedPool: true, AllowEdge: true}, nil); err == nil {
		t.Fatal("lightweight Edge must not silently leave shared pool")
	}
}

func TestLightweightEdgeRequiresActualIsolation(t *testing.T) {
	machine := model.Machine{ID: "fixture", Policy: model.MachinePolicy{AllowDNS: true, AllowEdge: true, LightweightEdge: true}}
	snap := clusterNodeSnapshot{labels: nodeplacement.MachineLabels(machine)}
	if buildClusterNodePolicyView(snap, &machine, nil).EffectiveLightweightEdge {
		t.Fatal("label alone must not report success")
	}
	snap.taints = []kubeNodeTaint{{Key: runtimepkg.DedicatedTaintKey, Value: "edge", Effect: "PreferNoSchedule"}}
	if buildClusterNodePolicyView(snap, &machine, nil).EffectiveLightweightEdge {
		t.Fatal("soft taint must not report success")
	}
	snap.taints[0].Effect = "NoSchedule"
	p := buildClusterNodePolicyView(snap, &machine, nil)
	if !p.EffectiveLightweightEdge || !p.EffectiveDNS {
		t.Fatalf("live roles missing: %+v", p)
	}
	snap.labels[runtimepkg.AppRuntimeRoleLabelKey] = "true"
	if buildClusterNodePolicyView(snap, &machine, nil).EffectiveLightweightEdge {
		t.Fatal("stale app grant must not report success")
	}
}

func TestLightweightEdgePolicyRoundTripPostgres(t *testing.T) {
	db := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, db, "Dedicated placement")
	_, secret := testkit.Must2(db.CreateNodeKey(tenant.ID, "node"))(t)
	labels := map[string]string{runtimepkg.AppRuntimeRoleLabelKey: "true", runtimepkg.EdgeRoleLabelKey: "true", runtimepkg.DNSRoleLabelKey: "true", runtimepkg.EdgeWorkloadLabelKey: "static"}
	testkit.NoErr(t, testkit.Err2(db.BootstrapClusterNode(secret, "gcp1", "https://node.example", labels, "fixture", "fixture-fingerprint")))
	before := testkit.Must(db.GetMachineByClusterNodeName("gcp1"))(t)
	kube := newBootstrapControlPlaneKubeServerWithLabels(t, labels)
	defer kube.Close()
	server := NewServer(db, auth.New(db, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{client: kube.Client(), baseURL: kube.URL, bearerToken: "test-token"}, nil
	}
	patch := func(changes map[string]any, want int) *model.ClusterNodePolicy {
		t.Helper()
		rec := performJSONRequest(t, server, http.MethodPatch, "/v1/cluster/nodes/gcp1/policy", "bootstrap-secret", changes)
		mustStatus(t, rec, want)
		if want != 200 {
			return nil
		}
		var result struct {
			Node  model.ClusterNode `json:"cluster_node"`
			Error string            `json:"reconcile_error"`
		}
		mustDecodeJSON(t, rec, &result)
		if result.Error != "" || result.Node.Policy == nil {
			t.Fatalf("policy reconcile: %+v", result)
		}
		return result.Node.Policy
	}
	patch(map[string]any{"expected_machine_id": "replacement", "lightweight_edge": true}, 409)
	op := "sha256:" + strings.Repeat("a", 64)
	beforeRevision := nodeplacement.Revision(before)
	changes := map[string]any{"expected_machine_id": before.ID, "expected_policy_revision": beforeRevision,
		"placement_operation": op, "lightweight_edge": true}
	patch(map[string]any{"expected_machine_id": before.ID, "expected_policy_revision": beforeRevision, "lightweight_edge": true}, 400)
	patch(map[string]any{"expected_machine_id": before.ID, "expected_policy_revision": beforeRevision, "placement_operation": op, "lightweight_edge": true, "allow_dns": false}, 400)
	patch(map[string]any{"expected_machine_id": before.ID, "expected_policy_revision": op, "placement_operation": op, "lightweight_edge": true}, 409)
	p := patch(changes, 200)
	if p.PolicyRevision == "" || p.PolicyRevision == beforeRevision || p.PlacementOperation != op {
		t.Fatalf("unbound placement: %+v", p)
	}
	patch(changes, 409)
	saved, err := db.GetMachineByClusterNodeName(before.ClusterNodeName)
	if err != nil || nodeplacement.Revision(saved) != p.PolicyRevision || saved.PolicyReceipt.PlacementOperation != op {
		t.Fatalf("missing transaction receipt after lost response: %+v %v", saved.Policy, err)
	}
	revision := p.PolicyRevision
	p = patch(map[string]any{"allow_dns": true}, 200)
	if p.PlacementOperation != "" || p.PolicyRevision == revision {
		t.Fatal("later administrator intent retained placement authority")
	}
	if !p.EffectiveLightweightEdge || !p.EffectiveDNS || !p.LightweightEdge {
		t.Fatalf("activation: %+v", p)
	}
	if _, err := db.CompareAndSetMachinePolicy(before, before.Policy, nil, ""); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale edit: %v", err)
	}
	if _, err := db.SetRuntimePoolMode(before.RuntimeID, model.RuntimePoolModeInternalShared); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("pool bypass: %v", err)
	}
	patch(map[string]any{"allow_shared_pool": true}, 400)
	p = patch(map[string]any{"allow_dns": false}, 200)
	if p.EffectiveDNS || !p.EffectiveLightweightEdge {
		t.Fatalf("DNS disable: %+v", p)
	}
	p = patch(map[string]any{"allow_dns": true, "allow_edge": false}, 200)
	if !p.EffectiveDNS || p.EffectiveEdge || p.LightweightEdge || !p.EffectiveAppRuntime {
		t.Fatalf("Edge disable: %+v", p)
	}
}
