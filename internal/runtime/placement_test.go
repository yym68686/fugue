package runtime

import (
	"reflect"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestSchedulingForRuntimeManagedOwnedKeepsRuntimeSpecificConstraints(t *testing.T) {
	t.Parallel()

	got := SchedulingForRuntime(model.Runtime{
		ID:       "runtime_owned",
		TenantID: "tenant_demo",
		Type:     model.RuntimeTypeManagedOwned,
	})

	wantSelector := map[string]string{
		RuntimeIDLabelKey: "runtime_owned",
		TenantIDLabelKey:  "tenant_demo",
	}
	testkit.Requiref(t, reflect.DeepEqual(got.NodeSelector, wantSelector), "expected node selector %v, got %v", wantSelector, got.NodeSelector)
	testkit.Requiref(t, len(got.Tolerations) == 1, "expected one toleration, got %d", len(got.Tolerations))
	if got.Tolerations[0].Key != TenantTaintKey || got.Tolerations[0].Value != "tenant_demo" {
		t.Fatalf("unexpected managed-owned toleration: %#v", got.Tolerations[0])
	}
}

func TestSchedulingForRuntimeManagedOwnedSharedPoolDropsTenantTaint(t *testing.T) {
	t.Parallel()

	got := SchedulingForRuntime(model.Runtime{
		ID:       "runtime_owned",
		TenantID: "tenant_demo",
		Type:     model.RuntimeTypeManagedOwned,
		PoolMode: model.RuntimePoolModeInternalShared,
	})

	wantSelector := map[string]string{SharedPoolLabelKey: SharedPoolLabelValue, RuntimeIDLabelKey: "runtime_owned"}
	testkit.Requiref(t, reflect.DeepEqual(got.NodeSelector, wantSelector), "expected node selector %v, got %v", wantSelector, got.NodeSelector)
	testkit.Requiref(t, len(got.Tolerations) == 0, "expected shared-pool managed-owned runtime to drop tenant tolerations, got %#v", got.Tolerations)
}

func TestPlacementNodeSelectorForLabelsNormalizesLocationAliases(t *testing.T) {
	t.Parallel()

	got := PlacementNodeSelectorForLabels(map[string]string{
		"region":       "ap-northeast-1",
		"zone":         "ap-northeast-1a",
		"country_code": "JP",
	})

	want := map[string]string{
		RegionLabelKey:              "ap-northeast-1",
		ZoneLabelKey:                "ap-northeast-1a",
		LocationCountryCodeLabelKey: "jp",
	}
	testkit.Requiref(t, reflect.DeepEqual(got, want), "expected placement selector %v, got %v", want, got)
}

func TestSchedulingForRuntimeManagedSharedUsesPlacementLabelsOnlyWhenPresent(t *testing.T) {
	t.Parallel()

	withoutPlacement := SchedulingForRuntime(model.Runtime{
		ID:   "runtime_shared_default",
		Type: model.RuntimeTypeManagedShared,
	})
	wantDefaultSelector := map[string]string{
		SharedPoolLabelKey: SharedPoolLabelValue,
	}
	testkit.Requiref(t, !(!reflect.DeepEqual(withoutPlacement.NodeSelector, wantDefaultSelector) || len(withoutPlacement.Tolerations) != 0), "expected unlabeled managed-shared runtime to require shared-pool selector, got %#v", withoutPlacement)

	withPlacement := SchedulingForRuntime(model.Runtime{
		ID:   "runtime_shared_tokyo",
		Type: model.RuntimeTypeManagedShared,
		Labels: map[string]string{
			RegionLabelKey: "ap-northeast-1",
		},
	})
	wantSelector := map[string]string{
		SharedPoolLabelKey: SharedPoolLabelValue,
		RegionLabelKey:     "ap-northeast-1",
	}
	testkit.Requiref(t, reflect.DeepEqual(withPlacement.NodeSelector, wantSelector), "expected shared runtime placement selector %v, got %v", wantSelector, withPlacement.NodeSelector)
	testkit.Requiref(t, len(withPlacement.Tolerations) == 0, "expected no tolerations for managed-shared placement, got %#v", withPlacement.Tolerations)
}

func TestJoinNodeLabelsAndTaintsReflectSharedPoolMembership(t *testing.T) {
	t.Parallel()

	dedicated := model.Runtime{
		ID:       "runtime_owned",
		TenantID: "tenant_demo",
		Type:     model.RuntimeTypeManagedOwned,
	}
	if got := JoinNodeLabels(dedicated); !reflect.DeepEqual(got, []string{
		RuntimeIDLabelKey + "=runtime_owned",
		TenantIDLabelKey + "=tenant_demo",
		NodeModeLabelKey + "=" + model.RuntimeTypeManagedOwned,
	}) {
		t.Fatalf("unexpected dedicated join labels: %#v", got)
	}
	if got := JoinNodeTaints(dedicated); !reflect.DeepEqual(got, []string{
		TenantTaintKey + "=tenant_demo:NoSchedule",
	}) {
		t.Fatalf("unexpected dedicated join taints: %#v", got)
	}

	shared := dedicated
	shared.PoolMode = model.RuntimePoolModeInternalShared
	if got := JoinNodeLabels(shared); !reflect.DeepEqual(got, []string{
		RuntimeIDLabelKey + "=runtime_owned",
		TenantIDLabelKey + "=tenant_demo",
		NodeModeLabelKey + "=" + model.RuntimeTypeManagedOwned,
		SharedPoolLabelKey + "=" + SharedPoolLabelValue,
	}) {
		t.Fatalf("unexpected shared-pool join labels: %#v", got)
	}
	if got := JoinNodeTaints(shared); len(got) != 0 {
		t.Fatalf("expected shared-pool join taints to be empty, got %#v", got)
	}
}
