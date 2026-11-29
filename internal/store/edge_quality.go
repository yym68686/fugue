package store

import (
	"context"
	"database/sql"
	"time"

	"fugue/internal/model"
	"fugue/internal/observationstorage"
)

type (
	EdgeQualityRollupBuildSession = observationstorage.EdgeQualityRollupBuildSession
	EdgeQualityRollupWriter       = observationstorage.EdgeQualityRollupWriter
)

const (
	EdgeQualityRollupAPIWriter        = observationstorage.EdgeQualityRollupAPIWriter
	EdgeQualityRollupWorkerWriter     = observationstorage.EdgeQualityRollupWorkerWriter
	EdgeQualityRollupWriterLock       = observationstorage.EdgeQualityRollupWriterLock
	EdgeQualityRollupWriterCheckpoint = observationstorage.EdgeQualityRollupWriterCheckpoint
)

func (s *Store) edgeQuality() observationstorage.ControlPlaneQuality {
	return observationstorage.NewControlPlaneQuality(s.db, func(ctx context.Context, tx *sql.Tx, cutoff time.Time) (bool, error) {
		return apiMayPruneDuringSampleIngestion(ctx, tx, performanceSampleRetention, cutoff)
	})
}

func (s *Store) RecordEdgePerformanceSamples(samples []model.EdgePerformanceSample, pruneBefore time.Time) error {
	if len(samples) == 0 && pruneBefore.IsZero() {
		return nil
	}
	if err := s.ensureDatabaseReady(); err != nil {
		return err
	}
	return s.edgeQuality().RecordEdgePerformanceSamples(samples, pruneBefore)
}

func (s *Store) ListEdgePerformanceSamples(hostname string, since time.Time) ([]model.EdgePerformanceSample, error) {
	if err := s.ensureDatabaseReady(); err != nil {
		return nil, err
	}
	return s.edgeQuality().ListEdgePerformanceSamples(hostname, since)
}

func (s *Store) ListEdgePerformanceSamplesForEdge(edgeID string, since time.Time) ([]model.EdgePerformanceSample, error) {
	if err := s.ensureDatabaseReady(); err != nil {
		return nil, err
	}
	return s.edgeQuality().ListEdgePerformanceSamplesForEdge(edgeID, since)
}

// WalkEdgePerformanceSamples visits the ordered snapshot without retaining its rows.
func (s *Store) WalkEdgePerformanceSamples(ctx context.Context, hostname string, since time.Time, visit func(model.EdgePerformanceSample) error) error {
	if ctx == nil || visit == nil {
		return ErrInvalidInput
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.ensureDatabaseReady(); err != nil {
		return err
	}
	return s.edgeQuality().WalkEdgePerformanceSamples(ctx, hostname, since, visit)
}

func (s *Store) ListEdgeQualityRollups(hostname, window string, since time.Time) ([]model.EdgeQualityRollup, error) {
	if err := s.ensureDatabaseReady(); err != nil {
		return nil, err
	}
	return s.edgeQuality().ListEdgeQualityRollups(hostname, window, since)
}

func (s *Store) BeginEdgeQualityRollupBuild(ctx context.Context) (*EdgeQualityRollupBuildSession, error) {
	if s == nil {
		return nil, ErrInvalidInput
	}
	if err := s.ensureDatabaseReady(); err != nil {
		return nil, err
	}
	return s.edgeQuality().BeginEdgeQualityRollupBuild(ctx)
}

// TransferEdgeQualityRollupsToWorker performs the one-way writer handoff after release checks.
func (s *Store) TransferEdgeQualityRollupsToWorker(ctx context.Context) (bool, error) {
	if s == nil || s.db == nil {
		return false, ErrInvalidInput
	}
	return s.edgeQuality().TransferEdgeQualityRollupsToWorker(ctx)
}
