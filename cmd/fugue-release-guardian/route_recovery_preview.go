package main

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"time"

	"fugue/internal/platformproducer/offlinerecovery"
	"fugue/internal/platformproducer/offlinerecovery/checkpointpg"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

type recoveryPreview struct {
	Binding  offlinerecovery.ReleaseBinding  `json:"binding"`
	At       time.Time                       `json:"at"`
	Schedule offlinerecovery.SchedulePreview `json:"schedule"`
}

func runRecoveryPreview(getenv func(string) string, out io.Writer) error {
	rawDSN := getenv("FUGUE_ROUTE_RECOVERY_PREVIEW_DATABASE_URL")
	if rawDSN == "" {
		return errors.New("route recovery preview database is not configured")
	}
	cfg, err := pgx.ParseConfig(rawDSN)
	if err != nil || cfg.Host == "" || cfg.Database == "" || cfg.User == "" {
		return errors.New("route recovery preview database is not configured")
	}
	rawKey := getenv("FUGUE_ROUTE_RECOVERY_PROJECTION_PUBLIC_KEY")
	public, err := base64.RawURLEncoding.DecodeString(rawKey)
	if err != nil || len(public) != ed25519.PublicKeySize || base64.RawURLEncoding.EncodeToString(public) != rawKey {
		return errors.New("route recovery projection public key is invalid")
	}
	db := stdlib.OpenDB(*cfg)
	defer db.Close()
	var compareAt time.Time
	if rawAt := getenv("FUGUE_ROUTE_RECOVERY_COMPARE_AT"); rawAt != "" {
		compareAt, err = time.Parse(time.RFC3339Nano, rawAt)
		if err != nil || compareAt.IsZero() {
			return errors.New("route recovery comparison time is invalid")
		}
	}
	preview, err := previewRecovery(db, ed25519.PublicKey(public), compareAt)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(preview)
}

func previewRecovery(db *sql.DB, key ed25519.PublicKey, compareAt time.Time) (recoveryPreview, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	// A single database snapshot binds the active lane and the checkpoints.
	// The preview command does not inherit the normal Guardian credentials
	// or start its reconciliation loops.
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return recoveryPreview{}, errors.New("route recovery preview snapshot is not available")
	}
	defer tx.Rollback()
	var at time.Time
	if err := tx.QueryRowContext(ctx, `SELECT transaction_timestamp()`).Scan(&at); err != nil {
		return recoveryPreview{}, errors.New("route recovery preview snapshot time is not available")
	}
	projection, err := checkpointpg.ReadProjection(ctx, tx, key, at)
	if err != nil || len(projection.RouteKeys) != len(projection.RouteHolds) {
		return recoveryPreview{}, errors.New("route recovery preview cannot read a verified and keyed active projection")
	}
	at, err = routeRecoveryEvaluationTime(at, projection.IssuedAt, compareAt)
	if err != nil {
		return recoveryPreview{}, err
	}
	schedule, err := offlinerecovery.PreviewVerifiedRoutes(ctx, at, projection.RouteHolds, func(ctx context.Context, key string) (time.Time, error) {
		return checkpointpg.PreviewLastAttempt(ctx, tx, key)
	})
	if err != nil {
		return recoveryPreview{}, errors.New("route recovery preview cannot read the projected checkpoint schedule")
	}
	if err := tx.Commit(); err != nil {
		return recoveryPreview{}, errors.New("route recovery preview snapshot did not complete")
	}
	return recoveryPreview{Binding: projection.Binding, At: at.UTC(), Schedule: schedule}, nil
}

func routeRecoveryEvaluationTime(snapshotAt, issuedAt, compareAt time.Time) (time.Time, error) {
	if compareAt.IsZero() {
		return snapshotAt, nil
	}
	if compareAt.Before(issuedAt) || compareAt.After(snapshotAt) || snapshotAt.Sub(compareAt) > 30*time.Second {
		return time.Time{}, errors.New("route recovery comparison time is outside the verified snapshot window")
	}
	return compareAt, nil
}
