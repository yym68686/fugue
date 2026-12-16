package nodepolicy

import (
	"fugue/internal/model"
	"fugue/internal/nodeplacement"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
	"testing"
)

func TestLightweightEdgeJoinAndLivePlacementAgree(t *testing.T) {
	rt := model.Runtime{ID: "runtime", Type: model.RuntimeTypeManagedOwned, TenantID: "tenant"}
	machine := model.Machine{ID: "node", RuntimeID: rt.ID, Policy: model.MachinePolicy{AllowEdge: true, AllowDNS: true, LightweightEdge: true}}
	node := NodeState{Conditions: []Condition{{Type: ConditionReady, Status: "True"}}, Labels: map[string]string{runtimepkg.AppRuntimeRoleLabelKey: "true"}}
	patch, changed := MachineNodePatch(node, machine, &rt)
	if !changed {
		t.Fatal("missing placement change")
	}
	labels := patch["metadata"].(map[string]any)["labels"].(map[string]any)
	for key, value := range map[string]any{runtimepkg.DNSRoleLabelKey: "true", runtimepkg.EdgeRoleLabelKey: "true", runtimepkg.LightweightEdgeLabelKey: "true", runtimepkg.AppRuntimeRoleLabelKey: nil, runtimepkg.TenantIDLabelKey: rt.TenantID} {
		if got, ok := labels[key]; !ok || got != value {
			t.Fatalf("placement must set %s to %v, got %v", key, value, labels)
		}
	}
	for key, value := range labels {
		if value == nil {
			delete(node.Labels, key)
		} else {
			node.Labels[key] = value.(string)
		}
	}
	node.Taints = patch["spec"].(map[string]any)["taints"].([]Taint)
	if len(node.Taints) != 2 || len(nodeplacement.JoinTaints(machine, &rt)) != 2 {
		t.Fatal("both tenant and dedicated isolation must be present in a single update")
	}
	if drift := DetectDrift(node, true, &machine, &rt); drift != (Drift{}) {
		t.Fatalf("inconsistent execution and preview: %+v", drift)
	}
	if _, changed := MachineNodePatch(node, machine, &rt); changed {
		t.Fatal("duplicate reconcile would write again")
	}
}

func TestBuildMachineNodeLabelsPatchPreservesLocationMetadataForDNSOnlyNode(t *testing.T) {
	t.Parallel()
	labels := map[string]string{runtimepkg.DNSRoleLabelKey: runtimepkg.NodeRoleLabelValue, runtimepkg.EdgeGroupIDLabelKey: "edge-group-country-us", runtimepkg.EdgeWorkloadLabelKey: runtimepkg.EdgeWorkloadStaticValue, runtimepkg.EdgeLocationStatusLabelKey: runtimepkg.EdgeLocationStatusReady}
	node := NodeState{}
	node.Labels = labels
	node.Conditions = []Condition{{Type: ConditionReady, Status: "True"}, {Type: ConditionDiskPressure, Status: "False"}}
	machine := model.Machine{Labels: labels, Policy: model.MachinePolicy{AllowDNS: true}}
	patch, _ := machineNodeLabelsPatch(node, machine, nil)
	for _, key := range []string{runtimepkg.EdgeGroupIDLabelKey, runtimepkg.EdgeWorkloadLabelKey, runtimepkg.EdgeLocationStatusLabelKey} {
		if value, ok := patch[key]; ok && value == nil {
			t.Fatalf("expected DNS-only location label %s to be preserved, patch=%#v", key, patch)
		}
	}
}

func TestBuildMachineNodeMergePatchAppliesNodePolicyRolesAndHealthGate(t *testing.T) {
	t.Parallel()
	node := NodeState{}
	node.Labels = map[string]string{}
	node.Conditions = []Condition{{Type: ConditionReady, Status: "True"}, {Type: ConditionDiskPressure, Status: "False"}}
	machine := model.Machine{ID: "machine_edge", Scope: model.MachineScopePlatformNode, ClusterNodeName: "edge-1", Policy: model.MachinePolicy{AllowBuilds: true, AllowEdge: true, AllowDNS: true}}
	patch, changed := MachineNodePatch(node, machine, nil)
	testkit.Require(t, changed, "expected node policy patch to change empty node")
	metadata := patch["metadata"].(map[string]any)
	labels := metadata["labels"].(map[string]any)
	for key, want := range map[string]string{runtimepkg.EdgeRoleLabelKey: runtimepkg.NodeRoleLabelValue, runtimepkg.DNSRoleLabelKey: runtimepkg.NodeRoleLabelValue, runtimepkg.BuilderRoleLabelKey: runtimepkg.NodeRoleLabelValue, runtimepkg.BuildNodeLabelKey: runtimepkg.BuildNodeLabelValue, runtimepkg.NodeSchedulableLabelKey: "true", runtimepkg.NodeHealthLabelKey: runtimepkg.NodeHealthReadyValue} {
		testkit.Equal[any](t, labels[key], want)
	}
	if spec, ok := patch["spec"]; ok {
		t.Fatalf("expected mixed build+edge node to skip dedicated taint, got spec patch %#v", spec)
	}
}

func TestBuildMachineNodeLabelsPatchPreservesUnmanagedMetadataLabels(t *testing.T) {
	t.Parallel()
	node := NodeState{}
	node.Labels = map[string]string{
		runtimepkg.NodeKeyIDLabelKey:           "nodekey_edge",
		runtimepkg.MachineIDLabelKey:           "machine_edge",
		runtimepkg.MachineScopeLabelKey:        model.MachineScopeTenantRuntime,
		runtimepkg.EdgeRoleLabelKey:            runtimepkg.NodeRoleLabelValue,
		runtimepkg.NodeSchedulableLabelKey:     "true",
		runtimepkg.NodeHealthLabelKey:          runtimepkg.NodeHealthReadyValue,
		runtimepkg.RegionLabelKey:              "us-west",
		runtimepkg.LocationCountryCodeLabelKey: "us",
		runtimepkg.PublicIPLabelKey:            "203.0.113.10",
		runtimepkg.EdgeGroupIDLabelKey:         "edge-group-country-us",
		runtimepkg.EdgeWorkloadLabelKey:        runtimepkg.EdgeWorkloadDynamicValue,
		runtimepkg.EdgeLocationStatusLabelKey:  runtimepkg.EdgeLocationStatusReady,
	}
	node.Conditions = []Condition{{Type: ConditionReady, Status: "True"}, {Type: ConditionDiskPressure, Status: "False"}}
	machine := model.Machine{ID: "machine_edge", NodeKeyID: "nodekey_edge", Scope: model.MachineScopeTenantRuntime, Policy: model.MachinePolicy{AllowEdge: true}}
	patch, changed := machineNodeLabelsPatch(node, machine, nil)
	testkit.Requiref(t, !changed, "expected unmanaged metadata labels to be preserved without drift, got patch %#v", patch)
	for _, key := range nodeplacement.MetadataLabelKeys() {
		if _, ok := patch[key]; ok {
			t.Fatalf("expected unmanaged metadata label %s to be omitted from patch, got %#v", key, patch)
		}
	}
}

func TestBuildMachineNodeLabelsPatchAppliesDeclaredMetadataLabels(t *testing.T) {
	t.Parallel()
	node := NodeState{}
	node.Labels = map[string]string{runtimepkg.NodeKeyIDLabelKey: "nodekey_edge", runtimepkg.MachineIDLabelKey: "machine_edge", runtimepkg.MachineScopeLabelKey: model.MachineScopeTenantRuntime, runtimepkg.EdgeRoleLabelKey: runtimepkg.NodeRoleLabelValue, runtimepkg.NodeSchedulableLabelKey: "true", runtimepkg.NodeHealthLabelKey: runtimepkg.NodeHealthReadyValue, runtimepkg.EdgeWorkloadLabelKey: runtimepkg.EdgeWorkloadStaticValue}
	node.Conditions = []Condition{{Type: ConditionReady, Status: "True"}, {Type: ConditionDiskPressure, Status: "False"}}
	machine := model.Machine{ID: "machine_edge", NodeKeyID: "nodekey_edge", Scope: model.MachineScopeTenantRuntime, Labels: map[string]string{runtimepkg.EdgeWorkloadLabelKey: runtimepkg.EdgeWorkloadDynamicValue, runtimepkg.EdgeGroupIDLabelKey: "edge-group-country-us"}, Policy: model.MachinePolicy{AllowEdge: true}}
	patch, changed := machineNodeLabelsPatch(node, machine, nil)
	testkit.Require(t, changed, "expected declared metadata label drift to be reconciled")
	testkit.Equal(t, patch[runtimepkg.EdgeWorkloadLabelKey], runtimepkg.EdgeWorkloadDynamicValue)
	testkit.Equal(t, patch[runtimepkg.EdgeGroupIDLabelKey], "edge-group-country-us")
	if _, ok := patch[runtimepkg.PublicIPLabelKey]; ok {
		t.Fatalf("expected undeclared public-ip metadata to be omitted from patch, got %#v", patch)
	}
}

func TestBuildRuntimeNodeLabelsPatchHonorsSavedEdgeOnlyMachinePolicy(t *testing.T) {
	t.Parallel()
	runtimeObj := model.Runtime{ID: "runtime_edge", TenantID: "tenant_edge", Type: model.RuntimeTypeManagedOwned, PoolMode: model.RuntimePoolModeDedicated, ClusterNodeName: "edge-1"}
	machine := model.Machine{ID: "machine_edge", RuntimeID: runtimeObj.ID, Policy: model.MachinePolicy{AllowAppRuntime: false, AllowEdge: true}}
	current := runtimepkg.JoinNodeLabelMap(runtimeObj)
	current[runtimepkg.EdgeRoleLabelKey] = runtimepkg.NodeRoleLabelValue
	current[runtimepkg.AppRuntimeRoleLabelKey] = runtimepkg.NodeRoleLabelValue
	current[runtimepkg.NodeSchedulableLabelKey] = "true"
	current[runtimepkg.NodeHealthLabelKey] = runtimepkg.NodeHealthReadyValue
	patch, changed := runtimeNodeLabelsPatch(current, true, false, runtimeObj, &machine)
	testkit.Require(t, changed, "expected runtime label patch to remove stale app-runtime label")
	if got, ok := patch[runtimepkg.AppRuntimeRoleLabelKey]; !ok || got != nil {
		t.Fatalf("expected stale app-runtime label removal, got %#v in %#v", got, patch)
	}
	delete(current, runtimepkg.AppRuntimeRoleLabelKey)
	if _, changed := runtimeNodeLabelsPatch(current, true, false, runtimeObj, &machine); changed {
		t.Fatalf("expected edge-only runtime labels to be reconciled without app-runtime label, got changed=true")
	}
}

func TestBuildMachineNodeMergePatchAppliesDedicatedEdgeTaintForPureEdgeNode(t *testing.T) {
	t.Parallel()
	node := NodeState{}
	node.Labels = map[string]string{}
	node.Conditions = []Condition{{Type: ConditionReady, Status: "True"}, {Type: ConditionDiskPressure, Status: "False"}}
	machine := model.Machine{ID: "machine_edge", Scope: model.MachineScopePlatformNode, ClusterNodeName: "edge-1", Policy: model.MachinePolicy{AllowEdge: true, AllowDNS: true}}
	patch, changed := MachineNodePatch(node, machine, nil)
	testkit.Require(t, changed, "expected node policy patch to change empty node")
	spec := patch["spec"].(map[string]any)
	taints := spec["taints"].([]Taint)
	testkit.Requiref(t, !(len(taints) != 1 || taints[0].Key != runtimepkg.DedicatedTaintKey || taints[0].Value != runtimepkg.DedicatedEdgeValue), "expected edge dedicated taint for pure edge+dns node, got %#v", taints)
}

func TestBuildMachineNodeMergePatchRemovesDedicatedTaintFromMixedEdgeNode(t *testing.T) {
	t.Parallel()
	node := NodeState{}
	node.Labels = map[string]string{}
	node.Taints = []Taint{{Key: runtimepkg.DedicatedTaintKey, Value: runtimepkg.DedicatedEdgeValue, Effect: "NoSchedule"}}
	node.Conditions = []Condition{{Type: ConditionReady, Status: "True"}, {Type: ConditionDiskPressure, Status: "False"}}
	machine := model.Machine{ID: "machine_mixed_edge", Scope: model.MachineScopePlatformNode, ClusterNodeName: "edge-1", Policy: model.MachinePolicy{AllowAppRuntime: true, AllowEdge: true, AllowDNS: true}}
	patch, changed := MachineNodePatch(node, machine, nil)
	testkit.Require(t, changed, "expected mixed edge policy to remove stale dedicated taint")
	spec := patch["spec"].(map[string]any)
	taints := spec["taints"].([]Taint)
	testkit.Requiref(t, len(taints) == 0, "expected stale dedicated taint to be removed, got %#v", taints)
}

func TestBuildMachineNodeMergePatchBlocksDiskPressureNodes(t *testing.T) {
	t.Parallel()
	node := NodeState{}
	node.Labels = map[string]string{runtimepkg.EdgeRoleLabelKey: runtimepkg.NodeRoleLabelValue, runtimepkg.NodeSchedulableLabelKey: "true", runtimepkg.NodeHealthLabelKey: runtimepkg.NodeHealthReadyValue}
	node.Taints = []Taint{{Key: runtimepkg.DedicatedTaintKey, Value: runtimepkg.DedicatedEdgeValue, Effect: "NoSchedule"}}
	node.Conditions = []Condition{{Type: ConditionReady, Status: "True"}, {Type: ConditionDiskPressure, Status: "True"}}
	machine := model.Machine{ID: "machine_edge", Scope: model.MachineScopePlatformNode, ClusterNodeName: "edge-1", Policy: model.MachinePolicy{AllowEdge: true}}
	patch, changed := MachineNodePatch(node, machine, nil)
	testkit.Require(t, changed, "expected disk-pressure node to receive blocked health gate")
	metadata := patch["metadata"].(map[string]any)
	labels := metadata["labels"].(map[string]any)
	testkit.Equal(t, labels[runtimepkg.NodeSchedulableLabelKey], "false")
	testkit.Equal(t, labels[runtimepkg.NodeHealthLabelKey], runtimepkg.NodeHealthBlockedValue)
	spec := patch["spec"].(map[string]any)
	taints := spec["taints"].([]Taint)
	foundHealthTaint := false
	for _, taint := range taints {
		if taint.Key == runtimepkg.NodeUnhealthyTaintKey && taint.Value == runtimepkg.NodeUnhealthyTaintValue {
			foundHealthTaint = true
		}
	}
	testkit.Requiref(t, foundHealthTaint, "expected node-unhealthy NoSchedule taint, got %#v", taints)
}

func TestNodeReconciliationDoesNotDescheduleExistingDataPlaneOnKubeletFailure(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, role, schedulable, ready, reason, disk string
		policy                                       model.MachinePolicy
		retain                                       bool
	}{
		{"edge unreachable", runtimepkg.EdgeRoleLabelKey, "true", "Unknown", "NodeStatusUnknown", "Unknown", model.MachinePolicy{AllowEdge: true}, true},
		{"dns unreachable", runtimepkg.DNSRoleLabelKey, "true", "Unknown", "NodeStatusUnknown", "Unknown", model.MachinePolicy{AllowDNS: true}, true},
		{"app unreachable", runtimepkg.AppRuntimeRoleLabelKey, "true", "Unknown", "NodeStatusUnknown", "Unknown", model.MachinePolicy{AllowAppRuntime: true}, false},
		{"edge explicitly disabled", runtimepkg.EdgeRoleLabelKey, "true", "Unknown", "NodeStatusUnknown", "Unknown", model.MachinePolicy{}, false},
		{"already ineligible", runtimepkg.EdgeRoleLabelKey, "false", "Unknown", "NodeStatusUnknown", "Unknown", model.MachinePolicy{AllowEdge: true}, false},
		{"known disk pressure", runtimepkg.EdgeRoleLabelKey, "true", "Unknown", "NodeStatusUnknown", "True", model.MachinePolicy{AllowEdge: true}, false},
		{"edge kubelet not ready", runtimepkg.EdgeRoleLabelKey, "true", "False", "KubeletNotReady", "False", model.MachinePolicy{AllowEdge: true}, true},
		{"dns kubelet not ready", runtimepkg.DNSRoleLabelKey, "true", "False", "KubeletNotReady", "False", model.MachinePolicy{AllowDNS: true}, true},
		{"app kubelet not ready", runtimepkg.AppRuntimeRoleLabelKey, "true", "False", "KubeletNotReady", "False", model.MachinePolicy{AllowAppRuntime: true}, false},
		{"edge disabled while kubelet not ready", runtimepkg.EdgeRoleLabelKey, "true", "False", "KubeletNotReady", "False", model.MachinePolicy{}, false},
		{"edge not yet placed while kubelet not ready", runtimepkg.EdgeRoleLabelKey, "", "False", "KubeletNotReady", "False", model.MachinePolicy{AllowEdge: true}, false},
		{"edge disk pressure while kubelet not ready", runtimepkg.EdgeRoleLabelKey, "true", "False", "KubeletNotReady", "True", model.MachinePolicy{AllowEdge: true}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var node NodeState
			node.Labels = map[string]string{tc.role: runtimepkg.NodeRoleLabelValue, runtimepkg.NodeSchedulableLabelKey: tc.schedulable, runtimepkg.NodeHealthLabelKey: runtimepkg.NodeHealthReadyValue}
			node.Conditions = []Condition{{Type: ConditionReady, Status: tc.ready, Reason: tc.reason}, {Type: ConditionDiskPressure, Status: tc.disk}}
			machine := model.Machine{ID: "test-machine", Policy: tc.policy}
			runtimeObj := model.Runtime{ID: "test-runtime"}
			for _, reconcile := range []struct {
				name  string
				build func() (map[string]any, bool)
			}{
				{"machine", func() (map[string]any, bool) { return MachineNodePatch(node, machine, nil) }},
				{"runtime", func() (map[string]any, bool) { return RuntimeNodePatch(node, runtimeObj, &machine) }},
			} {
				t.Run(reconcile.name, func(t *testing.T) {
					patch, changed := reconcile.build()
					testkit.Require(t, changed, "the unhealthy scheduling gate did not update")
					labels := patch["metadata"].(map[string]any)["labels"].(map[string]any)
					value, writesPlacement := labels[runtimepkg.NodeSchedulableLabelKey]
					testkit.Requiref(t, !(writesPlacement == tc.retain || writesPlacement && value != "false"), "unexpected placement change (%t): %+v", tc.retain, labels)
					testkit.Requiref(t, labels[runtimepkg.NodeHealthLabelKey] == runtimepkg.NodeHealthBlockedValue, "node health must remain blocked: %+v", labels)
					for _, taint := range patch["spec"].(map[string]any)["taints"].([]Taint) {
						if taint.Key == runtimepkg.NodeUnhealthyTaintKey && taint.Effect == "NoSchedule" {
							return
						}
					}
					t.Fatal("new workload scheduling was not blocked")
				})
			}
		})
	}
}
