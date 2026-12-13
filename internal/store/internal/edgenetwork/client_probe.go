package edgenetwork

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"time"

	"fugue/internal/clientmeasurement"
	"fugue/internal/model"
)

func (s Repository) RecordEdgeClientProbeReport(ctx context.Context, report model.EdgeClientProbeReport) error {
	if _, err := clientmeasurement.ValidateReport(report); err != nil {
		return err
	}
	raw, err := json.Marshal(report)
	if err != nil || len(raw) > 128<<10 {
		return errors.New("client measurement report exceeds bound")
	}
	permit := report.Plan.Permits[0]
	var retained []byte
	if err := s.db.QueryRowContext(ctx, `INSERT INTO fugue_edge_network_samples (edge_id, id, hostname, observed_at, sample_json) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (edge_id, id) DO UPDATE SET sample_json = fugue_edge_network_samples.sample_json RETURNING sample_json`, "client-probe-report", report.Plan.RoundID, "client-probe:"+permit.Hostname, permit.IssuedAt, raw).Scan(&retained); err != nil {
		return err
	}
	var existing model.EdgeClientProbeReport
	if json.Unmarshal(retained, &existing) != nil || !reflect.DeepEqual(existing, report) {
		return errors.New("client measurement round was already retained with different outcomes")
	}
	return nil
}

func (s Repository) ListEdgeClientProbeReports(ctx context.Context, hostname string, since time.Time, limit int) ([]model.EdgeClientProbeReport, error) {
	if hostname == "" || since.IsZero() || limit < 1 || limit > 256 {
		return nil, errors.New("bounded client measurement query required")
	}
	reports := []model.EdgeClientProbeReport{}
	rows, err := s.db.QueryContext(ctx, `SELECT sample_json FROM fugue_edge_network_samples WHERE hostname = $1 AND observed_at >= $2 ORDER BY observed_at DESC, edge_id, id LIMIT $3`, "client-probe:"+hostname, since, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		var report model.EdgeClientProbeReport
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if json.Unmarshal(raw, &report) != nil {
			return nil, errors.New("stored client measurement invalid")
		}
		reports = append(reports, report)
	}
	return reports, rows.Err()
}

// LatestClientProbeTimes reads only scheduling hints. No report body or route
// decision is trusted here. Capture still verifies the complete signed rounds.
func (s Repository) LatestClientProbeTimes(ctx context.Context, since, now time.Time) (map[string]time.Time, error) {
	if since.IsZero() || !now.After(since) || now.Sub(since) > 24*time.Hour {
		return nil, s.invalidInput
	}
	rows, err := s.db.QueryContext(ctx, `SELECT hostname, max(observed_at)
 FROM fugue_edge_network_samples
 WHERE edge_id = 'client-probe-report' AND observed_at >= $1 AND observed_at <= $2
 GROUP BY hostname ORDER BY max(observed_at) DESC, hostname LIMIT 20000`, since, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	times := map[string]time.Time{}
	for rows.Next() {
		var key string
		var at time.Time
		if err := rows.Scan(&key, &at); err != nil {
			return nil, err
		}
		if host, ok := strings.CutPrefix(key, "client-probe:"); ok && host != "" {
			times[host] = at.UTC()
		}
	}
	return times, rows.Err()
}
