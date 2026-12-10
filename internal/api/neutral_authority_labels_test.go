package api

import (
	"testing"

	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestExplicitNeutralRuntimeAuthorityPreservedByRouteDerivation(t *testing.T) {
	for _, authority := range []string{"cell-a", "edge-group-a"} {
		for _, key := range []string{runtimepkg.EdgeGroupIDLabelKey, "edge_group_id", "edgeGroupID"} {
			labels := map[string]string{key: authority, runtimepkg.LocationCountryCodeLabelKey: "us"}
			testkit.Equal(t, derivedEdgeGroupIDForLabels(labels), authority)
			testkit.Equal(t, derivedEdgeGroupIDForRuntime(model.Runtime{Labels: labels}, true, map[string]string{key: "cell-other"}), authority)
		}
		testkit.Equal(t, edgeGroupIDFromEdgeID(authority), authority)
	}
	for _, invalid := range []string{"cell-", "cell-a/path", "cell-A", "edge-group-", "edge-node"} {
		testkit.Equal(t, derivedEdgeGroupIDForLabels(map[string]string{runtimepkg.EdgeGroupIDLabelKey: invalid}), defaultEdgeGroupID)
		testkit.Requiref(t, edgeGroupIDFromEdgeID(invalid) == "", "invalid authority selector %q accepted", invalid)
	}
	testkit.Equal(t, derivedEdgeGroupIDForLabels(map[string]string{runtimepkg.LocationCountryCodeLabelKey: "us"}), defaultEdgeGroupID)
}
