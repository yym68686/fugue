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
	if _, err := observer.Progress(ctx); err != nil {
		_ = db.Close()
		return empty, nil, errors.New("passive ASN database prerequisites unavailable")
	}
	return observer, db.Close, nil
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
