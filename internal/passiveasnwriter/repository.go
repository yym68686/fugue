// Package passiveasnwriter owns the fenced storage transaction for the future
// Passive ASN writer. Production runtime wiring is a separate release.
package passiveasnwriter

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/frontnetwork"
	"fugue/internal/model"
	"fugue/internal/passiveasn/checkpoint"
	"fugue/internal/passiveasn/evidence"
)

const passiveASNCheckpointByteLimit = 4 << 20
const passiveASNSampleReadByteBudget = 16 << 20

var errPassiveASNWrite = errors.New("invalid Passive ASN observation write")

type Repository struct{ db *sql.DB }

// CommitForwarding shares the full writer's ownership and checkpoint locks.
// It never inserts samples or advances the closed-window cursor.
func (s Repository) CommitForwarding(ctx context.Context, observation checkpoint.Observation) (bool, error) {
	if observation.At.IsZero() {
		return false, errPassiveASNWrite
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var admitted bool
	var previous []byte
	if err := tx.QueryRowContext(ctx, `SELECT admitted,checkpoint FROM fugue_passive_asn.claim_checkpoint_v1()`).Scan(&admitted, &previous); err != nil || !admitted {
		return false, err
	}
	next, err := observation.ApplyForwarding(previous)
	if err != nil || next == nil {
		return false, err
	}
	if err := tx.QueryRowContext(ctx, `SELECT fugue_passive_asn.save_checkpoint_v1($1)`, string(next)).Scan(&admitted); err != nil || !admitted {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func NewRepository(db *sql.DB) Repository { return Repository{db: db} }

type Progress struct {
	Owner      string
	ObservedAt time.Time
}

// ReadProgress reads the persisted checkpoint cursor, not a local scheduler
// result. A replacement worker reports the same cursor before its first pass.
func (s Repository) ReadProgress(ctx context.Context) (Progress, error) {
	var data Progress
	var at sql.NullTime
	if err := s.db.QueryRowContext(ctx, `SELECT owner, observed_at FROM fugue_passive_asn.progress_v1()`).Scan(&data.Owner, &at); err != nil {
		return Progress{}, err
	}
	if data.Owner != "api" && data.Owner != "observation-worker" {
		return Progress{}, errPassiveASNWrite
	}
	data.ObservedAt = at.Time
	return data, nil
}

// CommitPassiveASNObservation is the writer's storage port, not the shadow's.
// Supply already collected samples and a pure checkpoint transition. One
// read-committed transaction holds the scheduler, writer and checkpoint fences
// through sample inserts, closed-window reads, and checkpoint advance. A
// failed pass leaves neither new samples nor a new checkpoint. The caller
// must not do network I/O from the transition.
//
// False with no error means the worker did not own the turn or this observation
// was already processed. The repository does not confer SQL privileges.
func (s Repository) CommitPassiveASNObservation(ctx context.Context, at time.Time, edges []string, samples []model.EdgeNetworkSample,
	transition func([]byte, evidence.ClosedWindows) ([]byte, error)) (bool, error) {
	if transition == nil || !validPassiveASNObservation(at, edges, samples) {
		return false, errPassiveASNWrite
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var admitted bool
	var previous []byte
	if err := tx.QueryRowContext(ctx, `SELECT admitted,checkpoint FROM fugue_passive_asn.claim_checkpoint_v1()`).Scan(&admitted, &previous); err != nil || !admitted {
		return false, err
	}
	if previous != nil {
		priorAt, err := passiveASNCheckpointTime(previous)
		// Two replicas may collect at different times in the same period.
		// The later caller must not commit a second pass for that bucket.
		if err != nil || !priorAt.Truncate(edgequality.PassiveASNInterval).Before(at.Truncate(edgequality.PassiveASNInterval)) {
			return false, err
		}
	}
	for chunk := range slices.Chunk(samples, 128) {
		raw, err := json.Marshal(chunk)
		if err != nil {
			return false, err
		}
		if err := tx.QueryRowContext(ctx, `SELECT fugue_passive_asn.record_samples_v1($1::jsonb)`, string(raw)).Scan(&admitted); err != nil || !admitted {
			return false, err
		}
	}
	remaining := passiveASNSampleReadByteBudget
	windows, err := evidence.ReadClosedWindows(ctx, at, edges, func(ctx context.Context, edges []string, since, before time.Time, limit int) ([]model.EdgeNetworkSample, error) {
		if len(edges) == 0 {
			return nil, nil
		}
		rows, err := tx.QueryContext(ctx, `SELECT sample FROM fugue_passive_asn.samples_v1($1,$2,$3,$4)`, edges, since, before, limit)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []model.EdgeNetworkSample
		for rows.Next() {
			var raw []byte
			var sample model.EdgeNetworkSample
			if err := rows.Scan(&raw); err != nil {
				return nil, err
			}
			// Both windows share this budget, including decoded row overhead.
			remaining -= len(raw) + 512
			if remaining < 0 || len(raw) > 64<<10 || json.Unmarshal(raw, &sample) != nil || sample.ID == "" ||
				!slices.Contains(edges, sample.EdgeID) || sample.ObservedAt.Before(since) || !sample.ObservedAt.Before(before) ||
				(sample.Source != model.EdgeNetworkPassiveFrontSource && sample.Source != "public_front_tcp_info_v1") ||
				len(out) >= len(edges)*limit {
				return nil, errPassiveASNWrite
			}
			out = append(out, sample)
		}
		return out, rows.Err()
	})
	if err != nil {
		return false, err
	}
	next, err := transition(previous, windows)
	if err != nil {
		return false, err
	}
	nextAt, err := passiveASNCheckpointTime(next)
	if err != nil || !nextAt.Equal(at) {
		return false, errPassiveASNWrite
	}
	if err := tx.QueryRowContext(ctx, `SELECT fugue_passive_asn.save_checkpoint_v1($1)`, string(next)).Scan(&admitted); err != nil || !admitted {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func passiveASNCheckpointTime(raw []byte) (time.Time, error) {
	var header struct {
		At time.Time `json:"observed_at"`
	}
	if len(raw) == 0 || len(raw) > passiveASNCheckpointByteLimit || json.Unmarshal(raw, &header) != nil || header.At.IsZero() {
		return time.Time{}, errPassiveASNWrite
	}
	return header.At, nil
}

func validPassiveASNObservation(at time.Time, edges []string, samples []model.EdgeNetworkSample) bool {
	if at.IsZero() || len(edges) > 32 || len(samples) > len(edges)*frontnetwork.PassiveBatchLimit {
		return false
	}
	counts := make(map[string]int, len(edges))
	for _, edge := range edges {
		if _, duplicate := counts[edge]; duplicate || len(edge) == 0 || len(edge) > 128 {
			return false
		}
		counts[edge] = 0
	}
	cutoff := at.Truncate(edgequality.PassiveASNInterval)
	oldest := cutoff.Add(-frontnetwork.PassiveBuckets * frontnetwork.PassiveInterval)
	for _, sample := range samples {
		count, known := counts[sample.EdgeID]
		if !known || count >= frontnetwork.PassiveBatchLimit || sample.Source != model.EdgeNetworkPassiveFrontSource ||
			!sample.ObservedAt.Before(cutoff) || sample.ObservedAt.Before(oldest) || model.ValidateEdgeNetworkSample(sample) != nil {
			return false
		}
		counts[sample.EdgeID]++
	}
	return true
}
