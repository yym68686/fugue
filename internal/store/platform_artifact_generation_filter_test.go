package store

import (
	"errors"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
)

func TestPlatformArtifactExactGenerationFiltersBeforeLimit(t *testing.T) {
	t.Run("file", func(t *testing.T) { verifyPlatformArtifactGenerationFilter(t, newPlatformArtifactEnsureTestStore(t)) })
	t.Run("postgres", func(t *testing.T) {
		s := billingBatchPGStore(t)
		configureTestPlatformArtifactSigning(s)
		verifyPlatformArtifactGenerationFilter(t, s)
	})
}

func verifyPlatformArtifactGenerationFilter(t *testing.T, s *Store) {
	t.Helper()
	scope := model.NewID("generation_filter")
	create := func(generation, area, kind string) model.PlatformArtifact {
		in := platformArtifactEnsureFixture(generation, 100)
		in.Scope = model.PlatformArtifactScope{ScopeType: "global", Key: area}
		in.ArtifactKind = kind
		a := testkit.Must(s.CreatePlatformArtifact(in))(t)
		t.Cleanup(func() {
			if _, err := s.db.Exec(`DELETE FROM fugue_platform_artifacts WHERE id=$1`, a.ID); err != nil {
				t.Error(err)
			}
		})

		return a
	}
	kind := model.PlatformArtifactKindEdgeRouteBundle
	one := create("TargetCase", scope, kind)
	create("unrelated-newer", scope, kind)
	create("TargetCase", scope+"-other", kind)
	create("TargetCase", scope, model.PlatformArtifactKindPolicySnapshot)
	for _, generation := range []string{" TargetCase ", "targetcase", "missing"} {
		filter := model.PlatformArtifactFilter{ArtifactKind: kind, ScopeKey: scope, Generation: generation, Limit: 1}
		full := testkit.Must(s.ListPlatformArtifacts(filter))(t)
		metadata := testkit.Must(s.ListPlatformArtifactMetadata(filter))(t)
		want := 0
		if generation == " TargetCase " {
			want = 1
		}
		testkit.Require(t, !(len(full) != want || len(metadata) != want), "exact filter changed case/scope/kind or applied limit first", generation, len(full), len(metadata))
		testkit.Require(t, !(want == 1 && (full[0].ID != one.ID || full[0].Content == nil || metadata[0].ID != one.ID || metadata[0].Content != nil)), "generation query lost content/metadata projection")
	}
	wantDuplicates, wantRows := 2, 3
	{
		in := platformArtifactEnsureFixture("TargetCase", 100)
		in.Scope = model.PlatformArtifactScope{ScopeType: "global", Key: scope}
		if _, err := s.CreatePlatformArtifact(in); !errors.Is(err, ErrConflict) {
			t.Fatal("PostgreSQL generation uniqueness changed", err)
		}
		wantDuplicates, wantRows = 1, 2
	}

	duplicates, err := s.ListPlatformArtifacts(model.PlatformArtifactFilter{ArtifactKind: kind, ScopeKey: scope, Generation: "TargetCase", Limit: 2})
	testkit.Require(t, !(err != nil || len(duplicates) != wantDuplicates), "exact lookup concealed ambiguous generations", len(duplicates), err)
	rows, err := s.ListPlatformArtifacts(model.PlatformArtifactFilter{ArtifactKind: kind, ScopeKey: scope, Limit: 10})
	testkit.Require(t, !(err != nil || len(rows) != wantRows), "omitted generation changed original listing", len(rows), err)
}
