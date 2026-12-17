package cli

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/model"
)

func TestIndependentNodeRoleCommands(t *testing.T) {
	edgeOnly := model.ClusterNodePolicy{AllowEdge: true, EffectiveEdge: true, LightweightEdge: true, EffectiveLightweightEdge: true}
	dnsOnly := model.ClusterNodePolicy{AllowDNS: true, EffectiveDNS: true}
	together := edgeOnly
	together.AllowDNS, together.EffectiveDNS = true, true
	staleDNS := edgeOnly
	staleDNS.EffectiveDNS = true
	staleEdge := dnsOnly
	staleEdge.EffectiveEdge = true
	staleLight := dnsOnly
	staleLight.EffectiveLightweightEdge = true
	for _, tc := range []struct {
		title, flag, value, field string
		policy                    model.ClusterNodePolicy
		problem                   string
	}{
		{"remove DNS", "--dns", "off", "allow_dns", edgeOnly, ""},
		{"restore DNS", "--dns", "on", "allow_dns", together, ""},
		{"remove Edge", "--edge", "off", "allow_edge", dnsOnly, ""},
		{"remove lightweight placement", "--lightweight-edge", "off", "lightweight_edge", model.ClusterNodePolicy{AllowEdge: true, EffectiveEdge: true, AllowDNS: true, EffectiveDNS: true}, ""},
		{"DNS still effective", "--dns", "off", "allow_dns", staleDNS, "DNS policy saved"},
		{"Edge still effective", "--edge", "off", "allow_edge", staleEdge, "Edge policy saved"},
		{"placement not removed", "--edge", "off", "allow_edge", staleLight, "placement still present"},
		{"ignored DNS setting", "--dns", "off", "allow_dns", together, "does not match"},
		{"ignored Edge setting", "--edge", "off", "allow_edge", together, "does not match"},
	} {
		t.Run(tc.title, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "PATCH" || r.URL.Path != "/v1/cluster/nodes/role-node/policy" {
					t.Errorf("unexpected operation %s %s", r.Method, r.URL.Path)
					w.WriteHeader(400)
					return
				}
				var change map[string]any
				if err := json.NewDecoder(r.Body).Decode(&change); err != nil || len(change) != 1 || change[tc.field] != (tc.value == "on") {
					t.Errorf("expected only %s, got %+v, decode error %v", tc.field, change, err)
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(setClusterNodePolicyResponse{
					ClusterNode: model.ClusterNode{Name: "role-node", Policy: &tc.policy},
				})
			}))
			defer server.Close()
			var out, stderr bytes.Buffer
			err := runWithStreams([]string{"--base-url", server.URL, "--token", "fixture", "admin", "cluster", "node-policy", "set", "role-node", tc.flag, tc.value, "--json"}, &out, &stderr)
			var result map[string]json.RawMessage
			if json.Unmarshal(out.Bytes(), &result) != nil {
				t.Fatalf("missing structured command result %q", out.String())
			}
			if tc.problem == "" {
				if err != nil || result["cluster_node"] == nil || result["error"] != nil {
					t.Fatalf("valid role change failed, output %q err %v", out.String(), err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.problem) || result["error"] == nil || result["cluster_node"] != nil {
				t.Fatalf("expected %q without success output, got %v %q", tc.problem, err, out.String())
			}
		})
	}
}

func TestRoleConfirmationDistinguishesIntentFromPlacement(t *testing.T) {
	on := true
	req := setClusterNodePolicyRequest{AllowEdge: &on, LightweightEdge: &on, AllowDNS: &on}
	node := model.ClusterNode{Name: "unit", Policy: &model.ClusterNodePolicy{AllowEdge: true, LightweightEdge: true, AllowDNS: true}}
	if err := confirmNodeRoles("unit", req, node, false); err != nil {
		t.Fatalf("intent-only enrollment failed: %v", err)
	}
	if confirmNodeRoles("unit", req, node, true) == nil {
		t.Fatal("missing Edge placement confirmed")
	}
	node.Policy.EffectiveEdge = true
	if confirmNodeRoles("unit", req, node, true) == nil {
		t.Fatal("missing lightweight placement confirmed")
	}
	node.Policy.EffectiveLightweightEdge = true
	if confirmNodeRoles("unit", req, node, true) == nil {
		t.Fatal("missing DNS placement confirmed")
	}
	node.Policy.EffectiveDNS = true
	if err := confirmNodeRoles("unit", req, node, true); err != nil {
		t.Fatal(err)
	}
	if confirmNodeRoles("other", req, node, true) == nil {
		t.Fatal("foreign node confirmed")
	}
	node.Policy.AllowDNS = false
	if confirmNodeRoles("unit", req, node, false) == nil {
		t.Fatal("asynchronous enrollment ignored missing DNS intent")
	}
}
