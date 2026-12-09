package model

import "testing"
import "fugue/internal/testkit"

func TestEdgeRouteDecisionCorrelationKeyIsCanonicalAndComplete(t *testing.T) {
	t.Parallel()
	testkit.Equal(t, EdgeRouteDecisionCorrelationKey(" decision_1 ", " bundle_1 ", " route_1 "), `["decision_1","bundle_1","route_1"]`, "unexpected canonical key")
	for _, values := range [][3]string{{"", "bundle", "route"}, {"decision", "", "route"}, {"decision", "bundle", ""}} {
		testkit.Equal(t, EdgeRouteDecisionCorrelationKey(values[0], values[1], values[2]), "", "incomplete correlation produced key")
	}
	testkit.Require(t, EdgeRouteDecisionCorrelationKey("a", "bc", "d") != EdgeRouteDecisionCorrelationKey("ab", "c", "d"), "canonical framing is ambiguous")
}
