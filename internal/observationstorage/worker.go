// Package observationstorage owns the database ports for edge observations.
package observationstorage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"fugue/internal/observationstorage/internal/edgequality"
	"fugue/internal/qualityrollup/contract"
	storecontract "fugue/internal/store/contract"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

type (
	EdgeQualityRollupBuildSession   = edgequality.EdgeQualityRollupBuildSession
	EdgeQualityRollupWriter         = edgequality.EdgeQualityRollupWriter
	EdgeQualityRollupWorkerProgress = edgequality.EdgeQualityRollupWorkerProgress
	ControlPlaneQuality             = edgequality.Repository
)

const (
	EdgeQualityRollupAPIWriter        = edgequality.EdgeQualityRollupAPIWriter
	EdgeQualityRollupWorkerWriter     = edgequality.EdgeQualityRollupWorkerWriter
	EdgeQualityRollupWriterLock       = edgequality.EdgeQualityRollupWriterLock
	EdgeQualityRollupWriterCheckpoint = edgequality.EdgeQualityRollupWriterCheckpoint
)

var edgeQualityCheckpointKey = contract.ObservationCheckpointKey(EdgeQualityRollupWriterCheckpoint)

// NewControlPlaneQuality connects the Store's foreground retention guard to
// sample ingestion. Its database role also owns the authority handoff.
func NewControlPlaneQuality(db *sql.DB, requestPrune func(context.Context, *sql.Tx, time.Time) (bool, error)) ControlPlaneQuality {
	return edgequality.NewRepository(db, requestPrune, storecontract.ErrInvalidInput, edgeQualityCheckpointKey)
}

// Worker carries only the held observation database pool and worker ports.
type Worker struct {
	db      *sql.DB
	quality edgequality.Repository
}

type workerRollupPass struct {
	contract.BuildSession
}

func OpenWorker(ctx context.Context, databaseURL string) (*Worker, func() error, error) {
	databaseURL = strings.TrimSpace(databaseURL)
	if databaseURL == "" {
		return nil, nil, errors.New("rollup worker requires PostgreSQL")
	}
	config, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return nil, nil, fmt.Errorf("configure rollup database: %w", err)
	}
	db := stdlib.OpenDB(*config)
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	db.SetConnMaxIdleTime(time.Minute)
	worker := &Worker{
		db:      db,
		quality: edgequality.NewRepository(db, nil, storecontract.ErrInvalidInput, edgeQualityCheckpointKey),
	}
	if err := worker.CheckEdgeQualityRollupWorker(ctx); err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	return worker, db.Close, nil
}

// BeginRollupPass returns nil and no error when the worker is in standby or
// cannot acquire the transaction lock. The session exposes data writes only.
func (s *Worker) BeginRollupPass(ctx context.Context) (contract.BuildSession, error) {
	session, err := s.quality.BeginEdgeQualityRollupBuild(ctx)
	if err != nil {
		return nil, err
	}
	acquired, err := session.AcquireWriter(EdgeQualityRollupWorkerWriter)
	if !acquired || err != nil {
		session.Rollback()
		return nil, err
	}
	return workerRollupPass{session}, nil
}

func (s *Worker) CheckEdgeQualityRollupWorker(ctx context.Context) error {
	return s.quality.CheckEdgeQualityRollupWorker(ctx)
}

func (s *Worker) ReadEdgeQualityRollupWorkerProgress(ctx context.Context) (EdgeQualityRollupWorkerProgress, error) {
	return s.quality.ReadEdgeQualityRollupWorkerProgress(ctx)
}
