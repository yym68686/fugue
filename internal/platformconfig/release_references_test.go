package platformconfig

import (
	"errors"
	"reflect"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestReleaseSetReferencesPreserveValidationBoundary(t *testing.T) {
	const route = model.PlatformArtifactKindEdgeRouteBundle
	for _, tc := range []struct {
		name      string
		change    func(*model.PlatformArtifact, *model.PlatformArtifact)
		readError bool
		wantCheck string
		wantReads []string
		wantPass  bool
	}{
		{name: "same signed lineage", wantCheck: "release_set.references", wantReads: []string{"route"}, wantPass: true},
		{name: "malformed references", change: func(p, _ *model.PlatformArtifact) {
			p.Content["artifact_ids"] = []any{"route", "extra"}
		}, wantCheck: "release_set.references"},
		{name: "duplicate child", change: func(p, _ *model.PlatformArtifact) {
			p.Content["artifact_ids"], p.Content["artifact_kinds"] = []any{"route", "route"}, []any{route, route}
		}, wantCheck: "release_set.references", wantReads: []string{"route"}},
		{name: "invalid explicit composition", change: func(p, _ *model.PlatformArtifact) {
			p.Content["publication_role"] = "unrecognized-role"
		}, wantCheck: "release_set.composition"},
		{name: "invalid dependency", change: func(p, _ *model.PlatformArtifact) {
			p.Content["dependencies"] = []any{map[string]any{"from": route, "to": "not-a-child", "relation": "requires"}}
		}, wantCheck: "release_set.dependencies"},
		{name: "missing child", readError: true, wantCheck: "release_set.references", wantReads: []string{"route"}},
		{name: "unvalidated child", change: func(_, c *model.PlatformArtifact) {
			c.Status = "pending"
		}, wantCheck: "release_set.references", wantReads: []string{"route"}},
		{name: "foreign generation", change: func(_, c *model.PlatformArtifact) {
			c.Metadata["release_set_generation"] = "other-generation"
		}, wantCheck: "release_set.lineage", wantReads: []string{"route"}},
		{name: "foreign intent digest", change: func(_, c *model.PlatformArtifact) {
			c.Metadata["intent_digest"] = "other-intent"
		}, wantCheck: "release_set.lineage", wantReads: []string{"route"}},
		{name: "unbound cohort", change: func(p, _ *model.PlatformArtifact) {
			p.Content["traffic_rollout_cohorts"] = []any{map[string]any{"id": "canary", "edge_group_ids": []any{"edge-a"}}}
		}, wantCheck: "release_set.cohorts", wantReads: []string{"route"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := model.PlatformArtifact{
				ArtifactKind: model.PlatformArtifactKindReleaseSet, Generation: "g1",
				Content:  map[string]any{"artifact_ids": []any{"route"}, "artifact_kinds": []any{route}},
				Metadata: map[string]string{"intent_digest": "i1", "policy_digest": "p1"},
			}
			child := model.PlatformArtifact{
				ID: "route", ArtifactKind: route, Status: model.PlatformArtifactStatusValidated,
				Content:  map[string]any{"policy": map[string]any{}},
				Metadata: map[string]string{"release_set_generation": "g1", "intent_digest": "i1", "policy_digest": "p1"},
			}
			if tc.change != nil {
				tc.change(&parent, &child)
			}
			var reads []string
			result := ValidateReleaseSetReferences(parent, func(id string) (model.PlatformArtifact, error) {
				reads = append(reads, id)
				if tc.readError || id != child.ID {
					return model.PlatformArtifact{}, errors.New("artifact not found")
				}
				return child, nil
			})
			testkit.Requiref(t, !(result.Pass != tc.wantPass || result.Name != tc.wantCheck || result.Severity != model.RobustnessSeverityBlockPublish || !reflect.DeepEqual(reads, tc.wantReads)), "validation = %+v, child reads = %v", result, reads)
		})
	}
}
