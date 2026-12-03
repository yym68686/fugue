package retainedtraffic

import (
	"context"
	"fmt"
	"reflect"
	"time"

	"fugue/internal/store"
)

// ReadBound proves the complete input closure and checks that a second full
// observation agrees with the first. Only a nil error authorizes reuse.
func ReadBound(ctx context.Context, scope string, observe func(context.Context, string) (Source, error), checkInputs func(context.Context, []store.PlatformInputReadSelection) error) (Source, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	source, err := observe(ctx, scope)
	if err != nil {
		return source, err
	}
	reads := []store.PlatformInputReadSelection{
		{ArtifactID: source.Parent.ID, ContentHash: source.Parent.ContentHash, ReleaseID: source.Release.ID,
			LKGKind: source.LKG.ArtifactKind, LKGScope: source.LKG.ScopeKey, LKG: &source.LKG},
		{ArtifactID: source.Route.ID, ContentHash: source.Route.ContentHash},
	}
	for _, input := range source.Inputs {
		reads = append(reads, store.PlatformInputReadSelection{ArtifactID: input.ID, ContentHash: input.ContentHash})
	}
	if err := checkInputs(ctx, reads); err != nil {
		return source, fmt.Errorf("retained partition complete input proof unavailable: %w", err)
	}
	// A still-signed predecessor cannot borrow the current LKG or receive a
	// renewed observation timestamp just because its inputs are readable.
	current, err := observe(ctx, scope)
	if err != nil || !reflect.DeepEqual(source, current) || ctx.Err() != nil {
		return source, fmt.Errorf("retained partition source changed during read")
	}
	return source, nil
}
