package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/qualityrollup/contract"
	"fugue/internal/store/internal/edgequality"
)

type (
	EdgeQualityRollupBuildSession   = edgequality.EdgeQualityRollupBuildSession
	EdgeQualityRollupWriter         = edgequality.EdgeQualityRollupWriter
	EdgeQualityRollupWorkerProgress = edgequality.EdgeQualityRollupWorkerProgress
)

const (
	EdgeQualityRollupAPIWriter        = edgequality.EdgeQualityRollupAPIWriter
	EdgeQualityRollupWorkerWriter     = edgequality.EdgeQualityRollupWorkerWriter
	EdgeQualityRollupWriterLock       = edgequality.EdgeQualityRollupWriterLock
	EdgeQualityRollupWriterCheckpoint = edgequality.EdgeQualityRollupWriterCheckpoint
)

var edgeQualityCheckpointKey = observationCheckpointKey(EdgeQualityRollupWriterCheckpoint)

func (s *Store) edgeQuality() edgequality.Repository {
	return edgequality.NewRepository(s.db, func(ctx context.Context, tx *sql.Tx, cutoff time.Time) (bool, error) {
		return apiMayPruneDuringSampleIngestion(ctx, tx, performanceSampleRetention, cutoff)
	}, ErrInvalidInput, edgeQualityCheckpointKey)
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

// ObservationWorkerStore exposes the write and progress ports for the
// observation workload. The pool uses the worker's restricted database role.
type ObservationWorkerStore struct {
	store *Store
}

type observationWorkerRollupPass struct {
	contract.BuildSession
}

// OpenEdgeQualityRollupWorkerStore opens a restricted pool without bootstrapping production data.
func OpenEdgeQualityRollupWorkerStore(ctx context.Context, databaseURL string) (*ObservationWorkerStore, func() error, error) {
	databaseURL = strings.TrimSpace(databaseURL)
	if databaseURL == "" {
		return nil, nil, errors.New("rollup worker requires PostgreSQL")
	}
	db, err := openPostgresDatabase(databaseURL)
	if err != nil {
		return nil, nil, fmt.Errorf("configure rollup database: %w", err)
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	db.SetConnMaxIdleTime(time.Minute)
	s := &Store{databaseURL: databaseURL, db: db, dbReady: true}
	worker := &ObservationWorkerStore{store: s}
	if err := worker.CheckEdgeQualityRollupWorker(ctx); err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	return worker, db.Close, nil
}

// BeginRollupPass returns a session after acquiring the worker writer fence.
// A nil session and nil error indicate standby or contention.
func (s *ObservationWorkerStore) BeginRollupPass(ctx context.Context) (contract.BuildSession, error) {
	session, err := s.store.BeginEdgeQualityRollupBuild(ctx)
	if err != nil {
		return nil, err
	}
	acquired, err := session.AcquireWriter(EdgeQualityRollupWorkerWriter)
	if !acquired || err != nil {
		session.Rollback()
		return nil, err
	}
	return observationWorkerRollupPass{session}, nil
}

func (s *ObservationWorkerStore) CheckEdgeQualityRollupWorker(ctx context.Context) error {
	return s.store.edgeQuality().CheckEdgeQualityRollupWorker(ctx)
}

func (s *ObservationWorkerStore) ReadEdgeQualityRollupWorkerProgress(ctx context.Context) (EdgeQualityRollupWorkerProgress, error) {
	return s.store.edgeQuality().ReadEdgeQualityRollupWorkerProgress(ctx)
}

func (s *ObservationWorkerStore) RunQualityEvidenceRetentionPass(ctx context.Context) (QualityEvidenceRetentionPass, error) {
	return s.store.RunQualityEvidenceRetentionPass(ctx)
}

func (s *ObservationWorkerStore) ReadQualityEvidenceRetentionProgress(ctx context.Context) (QualityEvidenceRetentionProgress, error) {
	return s.store.ReadQualityEvidenceRetentionProgress(ctx)
}

func (s *ObservationWorkerStore) RunObservationSampleRetentionPass(ctx context.Context, target string, policy ObservationRetentionPolicy) (ObservationSampleRetentionPass, error) {
	return s.store.RunObservationSampleRetentionPass(ctx, target, policy)
}

func (s *ObservationWorkerStore) ReadObservationSampleRetentionProgress(ctx context.Context) ([]ObservationSampleRetentionProgress, error) {
	return s.store.ReadObservationSampleRetentionProgress(ctx)
}

// TransferEdgeQualityRollupsToWorker performs the one-way writer handoff after release checks.
func (s *Store) TransferEdgeQualityRollupsToWorker(ctx context.Context) (bool, error) {
	if s == nil || s.db == nil {
		return false, ErrInvalidInput
	}
	return s.edgeQuality().TransferEdgeQualityRollupsToWorker(ctx)
}
