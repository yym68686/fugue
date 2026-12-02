package workerpg

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

type Progress struct {
	Owner      string
	ObservedAt time.Time
}

// Open accepts only the separate observation login. Connection errors may
// contain configuration values; no underlying connection error is returned.
func Open(ctx context.Context, databaseURL string) (Observer, func() error, error) {
	var empty Observer
	if strings.TrimSpace(databaseURL) == "" {
		return empty, nil, errors.New("passive ASN database required")
	}
	config, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return empty, nil, errors.New("passive ASN database configuration invalid")
	}
	db := stdlib.OpenDB(*config)
	db.SetMaxOpenConns(2) // One pinned observation and one concurrent progress read.
	db.SetMaxIdleConns(2)
	db.SetConnMaxIdleTime(time.Minute)
	observer := New(db)
	if err := observer.CheckCapabilities(ctx); err != nil {
		_ = db.Close()
		return empty, nil, errors.New("passive ASN database prerequisites unavailable")
	}
	return observer, db.Close, nil
}

// CheckCapabilities inspects grants and reads durable progress without
// invoking a mutating function or requiring the worker to own the pass.
func (o Observer) CheckCapabilities(ctx context.Context) error {
	var allowed bool
	if err := o.db.QueryRowContext(ctx, `SELECT has_schema_privilege('fugue_passive_asn','USAGE') AND COALESCE(bool_and(
			COALESCE(has_function_privilege(to_regprocedure('fugue_passive_asn.' || signature),'EXECUTE'),false)),false)
		FROM unnest(ARRAY['owner_v1()', 'progress_v1()', 'route_inventory_v1()', 'client_mapping_v1()',
			'dns_candidates_v1(text)', 'claim_checkpoint_v1()', 'save_checkpoint_v1(text)',
			'samples_v1(text[],timestamptz,timestamptz,integer)', 'record_samples_v1(jsonb)']) AS required(signature)`).Scan(&allowed); err != nil || !allowed {
		return errors.New("passive ASN database capabilities unavailable")
	}
	_, err := o.Progress(ctx)
	return err
}

func (o Observer) Progress(ctx context.Context) (Progress, error) {
	var progress Progress
	var observed sql.NullTime
	if err := o.db.QueryRowContext(ctx, `SELECT owner,observed_at FROM fugue_passive_asn.progress_v1()`).Scan(&progress.Owner, &observed); err != nil {
		return Progress{}, errors.New("passive ASN durable progress unavailable")
	}
	if progress.Owner != "api" && progress.Owner != "observation-worker" {
		return Progress{}, errors.New("invalid passive ASN durable owner")
	}
	if observed.Valid {
		progress.ObservedAt = observed.Time.UTC()
	}
	return progress, nil
}
