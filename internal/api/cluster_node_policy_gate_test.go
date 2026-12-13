package api

import (
	"fugue/internal/model"
	"testing"
)

func TestNodeGateSeparatesMissingHeartbeatFromDrift(t *testing.T) {
	for _, tc := range []struct{ condition, reason string }{
		{"Unknown", "node readiness unknown, workload execution unconfirmed"},
		{"", "node readiness unknown, workload execution unconfirmed"},
		{"False", "node is not ready"},
		{"True", "runtime labels drift from desired policy"},
	} {
		status := model.ClusterNodePolicyStatus{Ready: tc.condition == "True", NodeSchedulable: true, ReconcileReasons: []string{"runtime labels drift from desired policy"}}
		if tc.condition != "" {
			status.Conditions = map[string]model.ClusterNodeCondition{clusterNodeConditionReady: {Status: tc.condition}}
		}
		if blocked, why := clusterNodePolicyRolloutGate(status); !blocked || why != tc.reason {
			t.Errorf("condition %q blocked=%t reason=%s", tc.condition, blocked, why)
		}
	}
}
