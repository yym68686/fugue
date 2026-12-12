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
	internal := externalCapacity == "internal" && checkpointMode == ""
	external := externalCapacity == "external" && (checkpointMode == "" || checkpointMode == "fenced")
	if !internal && !external {
		return errors.New("route recovery baseline requires external capacity scheduling and a known checkpoint mode, or internal scheduling with checkpoints disabled")
	}
	dbConfig, keys, err := routeRecoveryInputConfig(cfg)
	if err != nil {
		return err
	}
	db := stdlib.OpenDB(*dbConfig)
	defer db.Close()
	baseline, err := store.PreviewAPIRouteRecovery(context.Background(), db, keys, checkpointMode == "fenced")
	if err != nil {
		return errors.New("route recovery baseline could not verify the active release and checkpoints")
	}
	return json.NewEncoder(out).Encode(baseline)
}

func routeRecoveryInputConfig(cfg config.APIConfig) (*pgx.ConnConfig, bundleauth.Keyring, error) {
	dbConfig, err := routeRecoveryDatabaseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, bundleauth.Keyring{}, err
	}
	keys, err := routeRecoveryKeyring(cfg)
	return dbConfig, keys, err
}

func routeRecoveryDatabaseConfig(raw string) (*pgx.ConnConfig, error) {
	dbConfig, err := pgx.ParseConfig(raw)
	if err != nil || raw == "" || dbConfig.Host == "" || dbConfig.Database == "" || dbConfig.User == "" {
		return nil, errors.New("route recovery database is not configured")
	}
	return dbConfig, nil
}

func routeRecoveryKeyring(cfg config.APIConfig) (bundleauth.Keyring, error) {
	keys := bundleauth.NewKeyring(cfg.BundleSigningKey, cfg.BundleSigningKeyID, cfg.BundleSigningPreviousKey,
		cfg.BundleSigningPreviousKeyID, cfg.BundleRevokedKeyIDs)
	if keys.PrimaryKey == "" {
		return bundleauth.Keyring{}, errors.New("route recovery artifact verification is not configured")
	}
	return keys, nil
}
