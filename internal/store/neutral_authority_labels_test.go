package store

import (
	"testing"

	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store/internal/runtimepg"
	"fugue/internal/testkit"
)

func TestNeutralAuthorityLabelsSurviveManagedAndSSHProjection(t *testing.T) {
	for _, authority := range []string{"cell-a", "edge-group-a"} {
		labels := map[string]string{runtimepkg.EdgeGroupIDLabelKey: authority, runtimepkg.LocationCountryCodeLabelKey: "US"}
		retained := runtimepg.NormalizeManagedSharedLocationLabels(labels)
		testkit.Requiref(t, !(retained[runtimepkg.EdgeGroupIDLabelKey] != authority || retained[runtimepkg.LocationCountryCodeLabelKey] != "us"), "managed runtime lost authority or locality: %+v", retained)
		if got := edgeGroupIDForRuntime(model.Runtime{Labels: retained}); got != authority {
			t.Fatalf("SSH projection lost managed authority: %q", got)
		}
		for _, key := range []string{"edge_group_id", "edgeGroupID"} {
			if got := edgeGroupIDForRuntime(model.Runtime{Labels: map[string]string{key: authority}}); got != authority {
				t.Fatalf("SSH explicit authority alias %q was discarded", key)
			}
		}
	}
	for _, invalid := range []string{"cell-", "cell-a/other", "cell-A", "edge-group-"} {
		labels := map[string]string{runtimepkg.EdgeGroupIDLabelKey: invalid}
		if got := runtimepg.NormalizeManagedSharedLocationLabels(labels); len(got) != 0 {
			t.Fatalf("invalid managed authority retained: %+v", got)
		}
		testkit.Equal(t, edgeGroupIDForRuntime(model.Runtime{Labels: labels}), "", "invalid SSH authority retained")
	}
	testkit.Equal(t, edgeGroupIDForRuntime(model.Runtime{Labels: map[string]string{runtimepkg.LocationCountryCodeLabelKey: "us"}}), "", "country alone manufactured SSH authority")
}
