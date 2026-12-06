package store

import (
	"context"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/artifactcontent"
)

func (s *Store) pgReadPlatformArtifact(ctx context.Context, idOrGeneration string) (artifact model.PlatformArtifact, err error) {
	return s.pgReadPlatformArtifactSession(ctx, idOrGeneration, nil)
}

func (s *Store) pgReadPlatformArtifactSession(ctx context.Context, idOrGeneration string, session *artifactcontent.Session) (model.PlatformArtifact, error) {
	started := time.Now()
	artifact, transfer, err := platformArtifactBodies.ReadArtifact(ctx, s.db, &s.platformArtifactReader, idOrGeneration, session)
	if transfer.BodyBytes != 0 {
		s.readMetrics[artifactReadMetric].bodyBytes.Add(transfer.BodyBytes)
	}
	if transfer.BodyElided {
		s.readMetrics[artifactReadMetric].bodyElisions.Add(1)
	}
	rows := 0
	if err == nil {
		rows = 1
	}
	s.recordRead(artifactReadMetric, started, rows, err)
	return artifact, err
}

func (s *Store) pgReadPlatformArtifactReadOnly(ctx context.Context, idOrGeneration string) (model.PlatformArtifact, error) {
	started := time.Now()
	artifact, transfer, err := platformArtifactBodies.ReadArtifactReadOnly(ctx, s.db, &s.platformArtifactReader, idOrGeneration)
	if transfer.BodyBytes != 0 {
		s.readMetrics[artifactReadMetric].bodyBytes.Add(transfer.BodyBytes)
	}
	if transfer.BodyElided {
		s.readMetrics[artifactReadMetric].bodyElisions.Add(1)
	}
	rows := 0
	if err == nil {
		rows = 1
	}
	s.recordRead(artifactReadMetric, started, rows, err)
	return artifact, err
}
