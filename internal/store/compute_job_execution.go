package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// ComputeJobClaim is a controller-only, compare-and-set lease. A takeover
// observes the original pod. Only the first lease can submit that pod.
type ComputeJobClaim struct {
	ComputeJob
	Revision          int64
	RuntimeID         string
	PodUID            string
	Inputs            *ComputeJobRequest
	Dispatch          bool
	InputsUnavailable bool
}

func (s *Store) ClaimComputeJob(ctx context.Context) (*ComputeJobClaim, error) {
	var c ComputeJobClaim
	var body []byte
	// Do not pass an unprocessed queue to another executor on timeout. The
	// transition and exclusive dispatch permission are one database operation.
	err := s.db.QueryRowContext(ctx, `WITH candidate AS (
 SELECT id AS next_id,status='queued' AS dispatch FROM fugue_compute_jobs
 WHERE next_check<=now() ORDER BY next_check,id LIMIT 1 FOR UPDATE SKIP LOCKED
 )
 UPDATE fugue_compute_jobs SET revision=revision+1,next_check=now()+interval '60 seconds',
 status=CASE WHEN dispatch THEN 'starting' ELSE status END,
 updated_at=CASE WHEN dispatch THEN now() ELSE updated_at END
 FROM candidate WHERE id=next_id
 RETURNING `+jobColumns+`,revision,runtime_id,pod_uid,inputs,dispatch`).Scan(
		append(jobDest(&c.ComputeJob), &c.Revision, &c.RuntimeID, &c.PodUID, &body, &c.Dispatch)...)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(body) > 0 {
		c.Inputs, err = decodeJobInputs(c.ID, body)
		// Key rotation must not prevent reconciliation of an already
		// launched pod. No new task may start without intact inputs.
		c.InputsUnavailable = err != nil
	}
	return &c, nil
}

type ComputeJobObservation struct {
	Status          string
	Reason          string
	PodUID          string
	StartedAt       *time.Time
	FinishedAt      *time.Time
	ExitCode        *int
	InputsDelivered bool
	Log             *ComputeJobLogs
}

// Recording a terminal observation releases the reservation and discards the
// launch data atomically. Only then can cleanup remove the actual pod.
func (s *Store) RecordComputeJob(ctx context.Context, c ComputeJobClaim, o ComputeJobObservation) error {
	if c.FinishedAt != nil || c.PodUID != "" && c.PodUID != o.PodUID {
		return ErrConflict
	}
	switch o.Status {
	case JobStarting, JobRunning, JobUnknown:
		if o.FinishedAt != nil || o.ExitCode != nil || o.Log != nil {
			return ErrInvalidInput
		}
	case JobFailed, JobSucceeded, JobTimedOut:
		if o.FinishedAt == nil {
			return ErrInvalidInput
		}
	default:
		return ErrInvalidInput
	}
	if o.Status == JobSucceeded && (o.ExitCode == nil || *o.ExitCode != 0 || o.StartedAt == nil) {
		return ErrInvalidInput
	}
	if (o.InputsDelivered || o.Status == JobRunning || o.StartedAt != nil) && o.PodUID == "" {
		return ErrInvalidInput
	}
	if c.StartedAt != nil && o.StartedAt != nil && !c.StartedAt.Equal(*o.StartedAt) {
		return ErrConflict
	}
	var log *string
	var truncated bool
	if o.Log != nil && o.Log.Available {
		if len(o.Log.Text) > JobLogLimit {
			return ErrInvalidInput
		}
		log = &o.Log.Text
		truncated = o.Log.Truncated
	}
	interval := 10
	if o.Status == JobUnknown {
		interval = 60
	}
	if o.Status == JobStarting {
		interval = 5
	}
	done := o.FinishedAt != nil
	var due *time.Time
	if !done || o.PodUID != "" {
		t := time.Now().UTC().Add(time.Duration(interval) * time.Second)
		due = &t
	}
	result, err := s.db.ExecContext(ctx, `UPDATE fugue_compute_jobs SET
 status=$3,reason=$4,pod_uid=$5,started_at=coalesce(started_at,$6),finished_at=$7,exit_code=$8,
 inputs=CASE WHEN $9 THEN NULL ELSE inputs END,
 log_tail=$10,log_truncated=$11, next_check=$12,
 updated_at=CASE WHEN status<>$3 OR reason<>$4 OR pod_uid<>$5 THEN now() ELSE updated_at END,
 revision=revision+1 WHERE id=$1 AND revision=$2 AND finished_at IS NULL`,
		c.ID, c.Revision, o.Status, o.Reason, o.PodUID, o.StartedAt, o.FinishedAt, o.ExitCode, done || o.InputsDelivered, log, truncated, due)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err == nil && count != 1 {
		return ErrConflict
	}
	return err
}

func (s *Store) CompleteComputeJobCleanup(ctx context.Context, c ComputeJobClaim) error {
	if c.FinishedAt == nil || c.PodUID == "" {
		return ErrInvalidInput
	}
	_, err := s.db.ExecContext(ctx, `UPDATE fugue_compute_jobs SET next_check=NULL,revision=revision+1
 WHERE id=$1 AND revision=$2 AND pod_uid=$3 AND finished_at IS NOT NULL`, c.ID, c.Revision, c.PodUID)
	return err
}

func (s *Store) ExpireComputeJobLogs(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `UPDATE fugue_compute_jobs SET log_tail=NULL,log_truncated=false
 WHERE id IN (SELECT id FROM fugue_compute_jobs WHERE log_tail IS NOT NULL
 AND finished_at < now()-interval '14 days' ORDER BY finished_at LIMIT 100 FOR UPDATE SKIP LOCKED)`)
	return err
}
