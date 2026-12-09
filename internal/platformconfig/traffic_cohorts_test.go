package platformconfig

import (
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"reflect"
	"strings"
	"testing"
)

func TestTrafficCohortsAreCanonicalPolicyProjection(t *testing.T) {
	r := dnsQueryFixture()
	r.Policy.TrafficRolloutCohorts = []TrafficRolloutCohort{{ID: "second", EdgeGroupIDs: []string{"edge-group-b", "edge-group-a"}}, {ID: "first", EdgeGroupIDs: []string{"edge-group-a"}}}
	rebindPlacement(&r)
	before, _ := json.Marshal(r)
	out, err := Compile(r)
	mustNoErr(t, err)
	replay, err := Compile(r)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(out.ReleaseArtifact.Content, replay.ReleaseArtifact.Content)), "cohort compilation not deterministic", err)
	after, _ := json.Marshal(r)
	testkit.Require(t, string(before) == string(after), "compiler mutated caller")
	groups, err := ResolveTrafficCanary(out.ReleaseArtifact, "cohort=first")
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(groups, []string{"edge-group-a"})), groups, err)
	for _, child := range []model.PlatformArtifact{out.RouteArtifact, out.DNSArtifact, out.TLSArtifact} {
		mustNoErr(t, ValidateTrafficCohortProjection(out.ReleaseArtifact, child))
	}
	r.Policy.TrafficRolloutCohorts[1].EdgeGroupIDs = []string{"edge-group-b"}
	rebindPlacement(&r)
	changed, err := Compile(r)
	mustNoErr(t, err)
	testkit.Require(t, !(out.Lineage.PolicyDigest == changed.Lineage.PolicyDigest || out.ReleaseArtifact.Generation == changed.ReleaseArtifact.Generation || out.Lineage.IntentDigest != changed.Lineage.IntentDigest), "target change did not change policy and ReleaseSet")
	testkit.Require(t, ValidateTrafficCohortProjection(out.ReleaseArtifact, changed.RouteArtifact) != nil, "mismatched child policy accepted")
}

func TestTrafficCohortSchemaAndReferenceFailClosed(t *testing.T) {
	for _, cohorts := range [][]TrafficRolloutCohort{
		{{ID: "a", EdgeGroupIDs: nil}}, {{ID: "A", EdgeGroupIDs: []string{"edge-group-a"}}}, {{ID: "a", EdgeGroupIDs: []string{"edge-group-a", "edge-group-a"}}},
		{{ID: "a", EdgeGroupIDs: []string{"*"}}}, {{ID: strings.Repeat("a", 129), EdgeGroupIDs: []string{"edge-group-a"}}},
		{{ID: "a", EdgeGroupIDs: []string{"edge-group-a"}}, {ID: "a", EdgeGroupIDs: []string{"edge-group-b"}}},
	} {
		testkit.Require(t, ValidateTrafficRolloutCohorts(cohorts) != nil, "invalid cohort accepted", cohorts)
	}
	r := dnsQueryFixture()
	r.Policy.TrafficRolloutCohorts = []TrafficRolloutCohort{{ID: "selected", EdgeGroupIDs: []string{"edge-group-a"}}}
	rebindPlacement(&r)
	out, err := Compile(r)
	mustNoErr(t, err)
	for _, ref := range []string{"edge=edge-a", "edge_group=edge-group-a", "cohort=missing", "cohort=SELECTED", " cohort=selected", "cohort:selected", "cohort=selected,other", "cohort=*"} {
		if _, err := ResolveTrafficCanary(out.ReleaseArtifact, ref); err == nil {
			t.Fatal("unbound reference accepted", ref)
		}
	}
	out.ReleaseArtifact.Content["traffic_rollout_cohorts"] = []any{map[string]any{"id": "selected", "edge_group_ids": []string{"edge-group-b"}}}
	testkit.Require(t, ValidateTrafficCohortProjection(out.ReleaseArtifact, out.RouteArtifact) != nil, "parent widened child policy")
}
