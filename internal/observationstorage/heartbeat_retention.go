package observationstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"fugue/internal/model"
)

type HeartbeatRetentionPass struct {
	State   string
	Deleted int64
}

type HeartbeatRetentionProgress struct {
	Owner                                            string
	CompletedAt                                      time.Time
	CompletedPasses, TotalDeleted, IntegrityFailures int64
}

func (s *Worker) ReadHeartbeatRetentionProgress(ctx context.Context) (HeartbeatRetentionProgress, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var progress HeartbeatRetentionProgress
	var completed sql.NullTime
	var granted bool
	err := s.db.QueryRowContext(ctx, `SELECT owner,completed_at,completed_passes,total_deleted,integrity_failures,
has_function_privilege('fugue_observation_maintenance.read_heartbeat_retention_v1(integer)', 'EXECUTE')
AND has_function_privilege('fugue_observation_maintenance.finish_heartbeat_retention_v1(text,text[],integer,integer,boolean)', 'EXECUTE')
FROM fugue_observation_maintenance.heartbeat_retention_worker_progress`).Scan(
		&progress.Owner, &completed, &progress.CompletedPasses, &progress.TotalDeleted, &progress.IntegrityFailures, &granted)
	if err != nil {
		return HeartbeatRetentionProgress{}, err
	}
	if !granted || (progress.Owner != "api" && progress.Owner != "worker") || progress.CompletedPasses < 0 ||
		progress.TotalDeleted < 0 || progress.IntegrityFailures < 0 || completed.Valid != (progress.CompletedPasses > 0) {
		return HeartbeatRetentionProgress{}, errors.New("invalid heartbeat retention progress or capability")
	}
	progress.CompletedAt = completed.Time.UTC()
	return progress, nil
}

type heartbeatRetentionBatch struct {
	State  string             `json:"state"`
	Chain  string             `json:"chain"`
	Head   int64              `json:"head"`
	At     time.Time          `json:"at"`
	Anchor *string            `json:"anchor"`
	Events []model.AuditEvent `json:"events"`
}

// Inspect and finish on one pinned transaction. PostgreSQL owns the writer
// check, cursor and mutation limits. The verifier checks the signed evidence
// before the worker submits the exact oldest prefix it has read.
func (s *Worker) RunHeartbeatRetentionPass(ctx context.Context, policy ObservationRetentionPolicy, verify func(model.AuditEvent) error) (HeartbeatRetentionPass, error) {
	if s == nil || s.db == nil || verify == nil {
		return HeartbeatRetentionPass{}, errors.New("heartbeat retention executor unavailable")
	}
	if !policy.Enabled {
		return HeartbeatRetentionPass{State: "disabled"}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return HeartbeatRetentionPass{}, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SET LOCAL statement_timeout = '2s'`); err != nil {
		return HeartbeatRetentionPass{}, err
	}
	var raw []byte
	if err = tx.QueryRowContext(ctx, `SELECT fugue_observation_maintenance.read_heartbeat_retention_v1($1)`, policy.BatchRows).Scan(&raw); err != nil {
		return HeartbeatRetentionPass{}, err
	}
	var batch heartbeatRetentionBatch
	if err = json.Unmarshal(raw, &batch); err != nil {
		return HeartbeatRetentionPass{}, err
	}
	pass := HeartbeatRetentionPass{State: batch.State}
	switch batch.State {
	case "standby", "busy":
		return pass, nil
	case "ready", "wrap", "chain_busy":
	default:
		return HeartbeatRetentionPass{}, errors.New("invalid heartbeat retention batch state")
	}
	var evidenceErr error
	ids := []string{}
	if batch.State == "ready" {
		var anchor model.AuditEvent
		if batch.Anchor != nil {
			if json.Unmarshal([]byte(*batch.Anchor), &anchor) != nil || !HeartbeatEventAllowed(anchor, batch.Chain) || verify(anchor) != nil {
				evidenceErr = errors.New("observation retention anchor integrity check failed")
			}
		}
		if evidenceErr == nil {
			_, verified, prefixErr := HeartbeatPrefix(batch.Events, anchor, batch.Chain, batch.Head, policy, batch.At, verify)
			ids = append(ids, verified...)
			evidenceErr = prefixErr
		}
	}
	if err = tx.QueryRowContext(ctx, `SELECT fugue_observation_maintenance.finish_heartbeat_retention_v1($1,$2,$3,$4,$5)`,
		batch.Chain, ids, policy.HeartbeatDays, policy.HeartbeatRowsPerChain, evidenceErr != nil).Scan(&pass.Deleted); err != nil {
		return HeartbeatRetentionPass{}, err
	}
	if pass.Deleted != int64(len(ids)) {
		return HeartbeatRetentionPass{}, errors.New("heartbeat retention committed prefix size differs")
	}
	if err = tx.Commit(); err != nil {
		return HeartbeatRetentionPass{}, err
	}
	return pass, evidenceErr
}
