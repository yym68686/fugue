package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"

	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/store"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

func runRouteRecoveryBaseline(cfg config.APIConfig, externalCapacity, checkpointMode string, out io.Writer) error {
	if externalCapacity != "external" || (checkpointMode != "" && checkpointMode != "fenced") {
		return errors.New("route recovery baseline requires external capacity scheduling and a known checkpoint mode")
	}
	dbConfig, err := pgx.ParseConfig(cfg.DatabaseURL)
	if err != nil || cfg.DatabaseURL == "" || dbConfig.Host == "" || dbConfig.Database == "" || dbConfig.User == "" {
		return errors.New("route recovery baseline database is not configured")
	}
	keys := bundleauth.NewKeyring(cfg.BundleSigningKey, cfg.BundleSigningKeyID, cfg.BundleSigningPreviousKey,
		cfg.BundleSigningPreviousKeyID, cfg.BundleRevokedKeyIDs)
	if keys.PrimaryKey == "" {
		return errors.New("route recovery baseline artifact verification is not configured")
	}
	db := stdlib.OpenDB(*dbConfig)
	defer db.Close()
	baseline, err := store.PreviewAPIRouteRecovery(context.Background(), db, keys, checkpointMode == "fenced")
	if err != nil {
		return errors.New("route recovery baseline could not verify the active release and checkpoints")
	}
	return json.NewEncoder(out).Encode(baseline)
}
