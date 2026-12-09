package trafficbinding

import (
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestTrafficBindingRejectsMalformedAndAmbiguousScope(t *testing.T) {
	d := "sha256:" + strings.Repeat("a", 64)
	valid := model.TrafficReleaseBinding{Schema: Schema, ReleaseSetID: "parent", ReleaseSetDigest: d, ReleaseSetGeneration: "parent-gen", RouteArtifactID: "child", RouteArtifactDigest: d, RouteArtifactGeneration: "child-gen", RouteArtifactSequence: 1, ReleaseID: "release", ReleaseChannel: "gray", FencingToken: 1, ScopeKey: "global", IntentDigest: d, PolicyDigest: d, InputSnapshotDigest: d, CompilerVersion: "compiler", ProjectionDigest: d, CanaryRuleRef: "cohort=first", EdgeGroupIDs: []string{"edge-group-a", "edge-group-b"}}
	for _, mode := range []string{"valid", "neutral-cell", "unknown-schema", "zero-fence", "bad-digest", "noncanonical", "duplicate", "invalid-group", "missing-groups", "free-selector", "shadow-with-canary", "full-with-canary"} {
		t.Run(mode, func(t *testing.T) {
			b := Clone(&valid)
			switch mode {
			case "neutral-cell":
				b.EdgeGroupIDs = []string{"cell-a", "cell-b"}
				if err := ValidateGroup(b, "cell-a", true); err != nil {
					t.Fatal("exact neutral cell rejected", err)
				}
				if err := ValidateGroup(b, "cell-foreign", true); err == nil {
					t.Fatal("neutral namespace bypassed signed cohort")
				}
			case "unknown-schema":
				b.Schema = "future"
			case "zero-fence":
				b.FencingToken = 0
			case "bad-digest":
				b.PolicyDigest = "sha256:invalid"
			case "noncanonical":
				b.EdgeGroupIDs = []string{"edge-group-b", "edge-group-a"}
			case "duplicate":
				b.EdgeGroupIDs = []string{"edge-group-a", "edge-group-a"}
			case "invalid-group":
				b.EdgeGroupIDs = []string{"anything"}
			case "missing-groups":
				b.EdgeGroupIDs = nil
			case "free-selector":
				b.CanaryRuleRef = "node=any"
			case "shadow-with-canary":
				b.ReleaseChannel = "shadow"
			case "full-with-canary":
				b.ReleaseChannel = "full"
			}
			if err := Validate(b); (err == nil) != (mode == "valid" || mode == "neutral-cell") {
				t.Fatalf("unexpected validation: %v", err)
			}
		})
	}
	testkit.NoErr(t, ValidateGroup(nil, "legacy", true), "legacy compatibility lost")
	for _, mode := range []string{"renew", "rollback", "replay", "reuse-fence", "legacy", "wrong-scope"} {
		t.Run(mode, func(t *testing.T) {
			current := Clone(&valid)
			current.FencingToken = 4
			next := Clone(current)
			switch mode {
			case "rollback":
				next.FencingToken++
				next.ReleaseID = "rollback"
				next.RouteArtifactGeneration = "old-generation"
			case "replay":
				next.FencingToken--
			case "reuse-fence":
				next.ReleaseID = "other"
			case "legacy":
				next = nil
			case "wrong-scope":
				next.ScopeKey = "foreign"
			}
			err := ValidateTransition(current, next)
			testkit.Require(t, (err == nil) == (mode == "renew" || mode == "rollback"), "unexpected transition", mode, err)
		})
	}
}
