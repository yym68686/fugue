package runtime

import (
	"encoding/json"
	"reflect"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAppNodeLossPolicyOnlyChangesExplicitAppPodTolerations(t *testing.T) {
	zero := int64(0)
	custom := int64(42)
	base := SchedulingConstraints{NodeSelector: map[string]string{"pool": "authorized"}, Tolerations: []Toleration{{Key: "tenant", Operator: "Equal", Value: "example", Effect: "NoSchedule"}, {Key: "node.kubernetes.io/unreachable", Operator: "Exists", Effect: "NoExecute", TolerationSeconds: &custom}}}
	for _, tc := range []struct {
		name    string
		policy  *model.AppNodeLossPolicy
		seconds *int64
	}{
		{"wait", &model.AppNodeLossPolicy{Mode: model.AppNodeLossWait}, nil},
		{"replace-default", &model.AppNodeLossPolicy{Mode: model.AppNodeLossReplace}, func() *int64 { x := int64(300); return &x }()},
		{"replace-zero", &model.AppNodeLossPolicy{Mode: model.AppNodeLossReplace, TolerationSeconds: &zero}, &zero},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := model.App{ID: "app_example", TenantID: "tenant_example", Name: "service", Spec: model.AppSpec{Image: "registry.example/service:one", Replicas: 1, NodeLoss: tc.policy}}
			obj := buildAppDeploymentObject("tenant_example", app, nil, base, nil)
			raw, _ := json.Marshal(obj)
			var deployment struct {
				Spec struct {
					Replicas int `json:"replicas"`
					Template struct {
						Spec struct {
							NodeSelector map[string]string `json:"nodeSelector"`
							Tolerations  []Toleration      `json:"tolerations"`
						} `json:"spec"`
					} `json:"template"`
				} `json:"spec"`
			}
			mustNoErr(t, json.Unmarshal(raw, &deployment))
			testkit.Require(t, !(deployment.Spec.Replicas != 1 || !reflect.DeepEqual(deployment.Spec.Template.Spec.NodeSelector, base.NodeSelector)), "node loss policy changed authorized capacity/placement")
			tols := deployment.Spec.Template.Spec.Tolerations
			testkit.Require(t, !(len(tols) != 3 || !reflect.DeepEqual(tols[0], base.Tolerations[0])), "unrelated tenant tolerations changed", tols)
			for _, tol := range tols[1:] {
				testkit.Require(t, !(tol.Effect != "NoExecute" || !reflect.DeepEqual(tol.TolerationSeconds, tc.seconds)), "wrong node eviction timeout", tol)
			}
			testkit.Require(t, !(len(base.Tolerations) != 2 || *base.Tolerations[1].TolerationSeconds != 42), "render mutated shared scheduling")
		})
	}
	for _, policy := range []*model.AppNodeLossPolicy{nil, {Mode: model.AppNodeLossLegacy}} {
		testkit.Require(t, reflect.DeepEqual(AppNodeLossScheduling(policy, base), base), "legacy workloads changed during upgrade")
	}
	clone := cloneSchedulingConstraints(base)
	*clone.Tolerations[1].TolerationSeconds = 0
	testkit.Require(t, *base.Tolerations[1].TolerationSeconds == 42, "scheduling clone aliases timeout")
}
