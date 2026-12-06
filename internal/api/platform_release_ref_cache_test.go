package api

import (
	"testing"

	"fugue/internal/model"
)

func TestValidateReleaseSetReferencesCachedReusesVerifiedResultAndDetectsChanges(t *testing.T) {
	child := model.PlatformArtifact{
		ID:           "art_child_cache_test",
		ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		ScopeKey:     "global",
		Generation:   "gen-cache-test-1",
		Status:       model.PlatformArtifactStatusValidated,
		Metadata: map[string]string{
			"intent_digest":          "sha256:aaa",
			"policy_digest":          "sha256:bbb",
			"release_set_generation": "gen-parent-cache-test-1",
		},
		Content: map[string]any{
			"routes": []any{},
		},
	}
	parent := model.PlatformArtifact{
		ID:           "art_parent_cache_test",
		ArtifactKind: model.PlatformArtifactKindReleaseSet,
		ScopeKey:     "global",
		Generation:   "gen-parent-cache-test-1",
		Status:       model.PlatformArtifactStatusValidated,
		Metadata: map[string]string{
			"intent_digest": "sha256:aaa",
			"policy_digest": "sha256:bbb",
		},
		Content: map[string]any{
			"artifact_ids":   []any{child.ID},
			"artifact_kinds": []any{child.ArtifactKind},
		},
	}

	reads := 0
	read := func(id string) (model.PlatformArtifact, error) {
		reads++
		return child, nil
	}
	first := validateReleaseSetReferencesCached(parent, read)
	if !first.Pass {
		t.Fatalf("expected pass, got %+v", first)
	}
	if reads != 1 {
		t.Fatalf("expected 1 read on cache miss, got %d", reads)
	}
	second := validateReleaseSetReferencesCached(parent, read)
	if !second.Pass {
		t.Fatalf("expected pass on cache hit, got %+v", second)
	}
	if reads != 2 {
		t.Fatalf("expected fresh child read even on cache hit, got %d", reads)
	}

	// Mutating child envelope must invalidate cache entry and fail validation.
	corrupted := child
	corrupted.Status = model.PlatformArtifactStatusRejected
	third := validateReleaseSetReferencesCached(parent, func(id string) (model.PlatformArtifact, error) {
		return corrupted, nil
	})
	if third.Pass {
		t.Fatalf("expected mutated child status to fail validation")
	}
}
