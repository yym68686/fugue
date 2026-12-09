package controller

import "testing"
import "fugue/internal/testkit"

func TestNodeLossIdentityPreservesInfiniteAndExplicitZeroTimeouts(t *testing.T) {
	wait := map[string]any{"key": "node.kubernetes.io/unreachable", "operator": "Exists", "value": "", "effect": "NoExecute"}
	actual := map[string]any{"key": "node.kubernetes.io/unreachable", "operator": "Exists", "effect": "NoExecute"}
	testkit.Require(t, revisionAppliedFieldsMatch("spec.template.spec.tolerations", actual, wait), "Kubernetes omitted an empty Exists value")
	actual["tolerationSeconds"] = float64(300)
	testkit.Require(t, !revisionAppliedFieldsMatch("spec.template.spec.tolerations", actual, wait), "finite eviction timeout accepted for wait")
	wait["tolerationSeconds"] = float64(0)
	delete(actual, "tolerationSeconds")
	testkit.Require(t, !revisionAppliedFieldsMatch("spec.template.spec.tolerations", actual, wait), "infinity accepted for explicitly immediate eviction")
	actual["tolerationSeconds"] = float64(0)
	testkit.Require(t, revisionAppliedFieldsMatch("spec.template.spec.tolerations", actual, wait), "explicit zero timeout rejected")
}
