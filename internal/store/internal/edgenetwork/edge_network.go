package edgenetwork

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
)

type Repository struct {
	db           *sql.DB
	requestPrune func(context.Context, *sql.Tx, time.Time) (bool, error)
	invalidInput error
}

func NewRepository(db *sql.DB, requestPrune func(context.Context, *sql.Tx, time.Time) (bool, error), invalidInput error) Repository {
	return Repository{db: db, requestPrune: requestPrune, invalidInput: invalidInput}
}

func (s Repository) RecordEdgeNetworkSamples(ctx context.Context, samples []model.EdgeNetworkSample, pruneBefore time.Time) error {
	_, err := s.recordEdgeNetworkSamples(ctx, samples, pruneBefore, false, nil)
	return err
}

func (s Repository) RecordEdgeNetworkRouteWitnesses(ctx context.Context, samples []model.EdgeNetworkSample, pruneBefore time.Time) error {
	_, err := s.recordEdgeNetworkSamples(ctx, samples, pruneBefore, true, nil)
	return err
}

type PassiveFrontWriteGuard func(context.Context, *sql.Tx) (bool, error)

// RecordPassiveFrontSamples accepts only collector-bound Front evidence. It
// never runs retention and cannot write without a guard held through commit.
func (s Repository) RecordPassiveFrontSamples(ctx context.Context, samples []model.EdgeNetworkSample, guard PassiveFrontWriteGuard) (bool, error) {
	if guard == nil {
		return false, fmt.Errorf("passive Front observation requires a write guard")
	}
	return s.recordEdgeNetworkSamples(ctx, samples, time.Time{}, false, guard)
}

func (s Repository) recordEdgeNetworkSamples(ctx context.Context, samples []model.EdgeNetworkSample, pruneBefore time.Time, witnesses bool, guard PassiveFrontWriteGuard) (bool, error) {
	if len(samples) > 128 {
		return false, fmt.Errorf("network observation batch exceeds bound")
	}
	for _, sample := range samples {
		if (sample.Source == "route_tls_witness_v1") != witnesses ||
			(sample.Source == model.EdgeNetworkPassiveFrontSource) != (guard != nil) {
			return false, fmt.Errorf("network evidence source differs from collection")
		}
		if err := model.ValidateEdgeNetworkSample(sample); err != nil {
			return false, err
		}
	}
	// A heartbeat may carry 128 observations. Send one bounded INSERT so
	// the caller's deadline does not pay one database round trip per row.
	// Preserve first-write wins and keep legacy in-line retention atomic
	// until the worker owns deletion.
	var query strings.Builder
	query.WriteString("INSERT INTO fugue_edge_network_samples (edge_id, id, hostname, observed_at, sample_json) VALUES ")
	args := make([]any, 0, len(samples)*5)
	for i, sample := range samples {
		raw, err := json.Marshal(sample)
		if err != nil {
			return false, err
		}
		if i > 0 {
			query.WriteString(", ")
		}
		base := len(args)
		fmt.Fprintf(&query, "($%d, $%d, $%d, $%d, $%d)", base+1, base+2, base+3, base+4, base+5)
		args = append(args, sample.EdgeID, sample.ID, networkObservationHostnameKey(sample.Hostname, witnesses), sample.ObservedAt, raw)
	}
	query.WriteString(" ON CONFLICT (edge_id, id) DO NOTHING")
	transaction, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer transaction.Rollback()
	if guard != nil {
		if allowed, err := guard(ctx, transaction); err != nil || !allowed {
			return false, err
		}
	}
	if !pruneBefore.IsZero() {
		allowed, err := s.requestPrune(ctx, transaction, pruneBefore)
		if err != nil {
			return false, err
		}
		if allowed {
			if _, err := transaction.ExecContext(ctx, `DELETE FROM fugue_edge_network_samples WHERE observed_at < $1`, pruneBefore); err != nil {
				return false, err
			}
		}
	}
	if len(samples) > 0 {
		if _, err := transaction.ExecContext(ctx, query.String(), args...); err != nil {
			return false, err
		}
	}
	if err := transaction.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func (s Repository) ListEdgeNetworkSamples(ctx context.Context, hostname string, since time.Time, limit int) ([]model.EdgeNetworkSample, error) {
	return s.listEdgeNetworkSamples(ctx, hostname, since, limit, false)
}

func (s Repository) ListEdgeNetworkRouteWitnesses(ctx context.Context, hostname string, since time.Time, limit int) ([]model.EdgeNetworkSample, error) {
	return s.listEdgeNetworkSamples(ctx, hostname, since, limit, true)
}

func networkObservationHostnameKey(hostname string, witnesses bool) string {
	if witnesses {
		return "route-witness:" + hostname
	}
	return hostname
}

func (s Repository) listEdgeNetworkSamples(ctx context.Context, hostname string, since time.Time, limit int, witnesses bool) ([]model.EdgeNetworkSample, error) {
	if hostname == "" || limit < 1 || limit > 4096 || since.IsZero() {
		return nil, fmt.Errorf("bounded hostname network observation query required")
	}
	samples := []model.EdgeNetworkSample{}
	rows, err := s.db.QueryContext(ctx, `SELECT sample_json FROM fugue_edge_network_samples WHERE hostname = $1 AND observed_at >= $2 ORDER BY observed_at DESC, edge_id, id LIMIT $3`, networkObservationHostnameKey(hostname, witnesses), since, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		var sample model.EdgeNetworkSample
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &sample); err != nil {
			return nil, err
		}
		samples = append(samples, sample)
	}
	return samples, rows.Err()
}
