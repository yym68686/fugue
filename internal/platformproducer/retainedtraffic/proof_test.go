package retainedtraffic

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestReadBoundRechecksPredecessorAfterCompleteProof(t *testing.T) {
	errRead := errors.New("input closure not available")
	first := Source{
		Parent:  model.PlatformArtifact{ID: "parent", ContentHash: "parent-hash"},
		Route:   model.PlatformArtifact{ID: "route", ContentHash: "route-hash"},
		Release: model.PlatformArtifactRelease{ID: "release", FencingToken: 1},
		LKG:     model.PlatformLKGSnapshot{ID: "lkg", ArtifactKind: "release_set", ScopeKey: "global"},
		Inputs:  []model.PlatformArtifact{{ID: "intent", ContentHash: "intent-hash"}, {ID: "policy", ContentHash: "policy-hash"}},
	}
	for _, tc := range []struct {
		name            string
		want            string
		wantSteps       []string
		firstErr        error
		proofErr        error
		changeFence     bool
		failSecondRead  bool
		cancelAfterRead bool
	}{
		{name: "stable", wantSteps: []string{"observe", "proof", "observe"}},
		{name: "first read failed", firstErr: errRead, want: errRead.Error(), wantSteps: []string{"observe"}},
		{name: "input check failed", proofErr: errRead, want: "complete input proof unavailable", wantSteps: []string{"observe", "proof"}},
		{name: "changed fence", changeFence: true, want: "source changed", wantSteps: []string{"observe", "proof", "observe"}},
		{name: "second read failed", failSecondRead: true, want: "source changed", wantSteps: []string{"observe", "proof", "observe"}},
		{name: "cancel before returning", cancelAfterRead: true, want: "source changed", wantSteps: []string{"observe", "proof", "observe"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var steps []string
			observe := func(ctx context.Context, scope string) (Source, error) {
				steps = append(steps, "observe")
				if _, ok := ctx.Deadline(); !ok || scope != "global" {
					t.Fatalf("unbounded observation or wrong scope: %q", scope)
				}
				if len(steps) == 1 {
					return first, tc.firstErr
				}
				if tc.cancelAfterRead {
					cancel()
				}
				if tc.failSecondRead {
					return Source{}, errRead
				}
				current := first
				if tc.changeFence {
					current.Release.FencingToken++
				}
				return current, nil
			}
			check := func(_ context.Context, got []store.PlatformInputReadSelection) error {
				steps = append(steps, "proof")
				want := []store.PlatformInputReadSelection{
					{ArtifactID: "parent", ContentHash: "parent-hash", ReleaseID: "release", LKGKind: "release_set", LKGScope: "global", LKG: &first.LKG},
					{ArtifactID: "route", ContentHash: "route-hash"},
					{ArtifactID: "intent", ContentHash: "intent-hash"},
					{ArtifactID: "policy", ContentHash: "policy-hash"},
				}
				testkit.Requiref(t, reflect.DeepEqual(got, want), "input selection = %+v, want %+v", got, want)
				return tc.proofErr
			}
			source, err := ReadBound(ctx, "global", observe, check)
			testkit.Requiref(t, !(!reflect.DeepEqual(steps, tc.wantSteps) || !reflect.DeepEqual(source, first)), "unexpected steps or changed predecessor: %v, %+v", steps, source)
			if tc.want == "" {
				testkit.NoErr(t, err)
			} else if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
			testkit.Requiref(t, !(tc.proofErr != nil && !errors.Is(err, tc.proofErr)), "lost original proof error: %v", err)
		})
	}
}
