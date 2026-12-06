package store

import (
	"context"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/artifactcontent"
)

// NewPlatformArtifactReadSession shares caller-owned content across fresh reads
// within ONE read-only request. It never caches an artifact envelope, authority,
// signature verdict, release or expected membership. Every invocation queries
// current database facts and the digest of the actual current body bytes.
// Sessions must not outlive a request or be used for mutation paths.
func (s *Store) NewPlatformArtifactReadSession() func(string) (model.PlatformArtifact, error) {
	return s.NewPlatformArtifactReadSessionContext(context.Background())
}

// NewPlatformArtifactReadSessionContext bounds every fresh read by ctx
// without sharing any additional authority or publication state.
func (s *Store) NewPlatformArtifactReadSessionContext(ctx context.Context) func(string) (model.PlatformArtifact, error) {
	bodies := &artifactcontent.Session{}
	return func(id string) (model.PlatformArtifact, error) {
		id = strings.TrimSpace(id)
		if id == "" {
			return model.PlatformArtifact{}, ErrInvalidInput
		}
		if err := ctx.Err(); err != nil {
			return model.PlatformArtifact{}, err
		}

		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		artifact, err := s.pgReadPlatformArtifactSession(ctx, id, bodies)
		if err != nil {
			return model.PlatformArtifact{}, mapDBErr(err)
		}
		return artifact, nil
	}
}

// NewPlatformArtifactReadOnlySession reads fresh database authority and wire
// body digests while returning an immutable read-only view of decoded content.
// Callers must never mutate the returned artifact.Content map.
func (s *Store) NewPlatformArtifactReadOnlySession() func(string) (model.PlatformArtifact, error) {
	return s.NewPlatformArtifactReadOnlySessionContext(context.Background())
}

// NewPlatformArtifactReadOnlySessionContext bounds every fresh read by ctx
// while avoiding per-request deep cloning for strictly read-only HTTP endpoints.
func (s *Store) NewPlatformArtifactReadOnlySessionContext(ctx context.Context) func(string) (model.PlatformArtifact, error) {
	return func(id string) (model.PlatformArtifact, error) {
		id = strings.TrimSpace(id)
		if id == "" {
			return model.PlatformArtifact{}, ErrInvalidInput
		}
		if err := ctx.Err(); err != nil {
			return model.PlatformArtifact{}, err
		}

		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		artifact, err := s.pgReadPlatformArtifactReadOnly(ctx, id)
		if err != nil {
			return model.PlatformArtifact{}, mapDBErr(err)
		}
		return artifact, nil
	}
}
