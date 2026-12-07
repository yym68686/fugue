package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"

	"fugue/internal/config"
	"fugue/internal/store"

	"github.com/jackc/pgx/v5/stdlib"
)

func runRouteRecoveryProjectionAuthorizer(cfg config.APIConfig, capacity, databaseURL, verifier string, args []string, input io.Reader, out io.Writer) error {
	id, version, fence, err := routeRecoveryReleaseArgs(args)
	if err != nil {
		return err
	}
	if capacity != "external" {
		return errors.New("route recovery projection requires external capacity scheduling")
	}
	dbConfig, err := routeRecoveryDatabaseConfig(databaseURL)
	if err != nil {
		return errors.New("route recovery authorization database is not configured")
	}
	public, err := base64.RawURLEncoding.Strict().DecodeString(verifier)
	if err != nil || len(public) != ed25519.PublicKeySize || base64.RawURLEncoding.EncodeToString(public) != verifier {
		return errors.New("route recovery projection public key is invalid")
	}
	keys, err := routeRecoveryKeyring(cfg)
	if err != nil {
		return err
	}
	signed, err := readRouteRecoveryEnvelope(input)
	if err != nil {
		return err
	}
	db := stdlib.OpenDB(*dbConfig)
	defer db.Close()
	binding, err := store.AuthorizeRouteRecoveryProjection(context.Background(), db, public, keys, id, version, fence, signed)
	if err != nil {
		return errors.New("route recovery authorizer could not approve a verified projection for the exact active release")
	}
	return json.NewEncoder(out).Encode(binding)
}

func runAuthorizedRouteRecoveryProjectionInstaller(databaseURL string, args []string, input io.Reader, out io.Writer) error {
	if len(args) != 0 {
		return errors.New("install-route-recovery-projection does not take arguments")
	}
	dbConfig, err := routeRecoveryDatabaseConfig(databaseURL)
	if err != nil {
		return errors.New("route recovery installer database is not configured")
	}
	signed, err := readRouteRecoveryEnvelope(input)
	if err != nil {
		return err
	}
	db := stdlib.OpenDB(*dbConfig)
	defer db.Close()
	if err := store.InstallAuthorizedRouteRecoveryProjection(context.Background(), db, signed); err != nil {
		return errors.New("route recovery installer could not install the authorized projection")
	}
	return json.NewEncoder(out).Encode(struct {
		Installed bool `json:"installed"`
	}{true})
}

func readRouteRecoveryEnvelope(input io.Reader) (store.SignedRouteRecoveryProjection, error) {
	const maxEnvelope = 352 << 10 // 256 KiB body in base64 plus the bounded signature and JSON
	invalid := errors.New("signed route recovery envelope is invalid")
	var envelope store.SignedRouteRecoveryProjection
	raw, err := io.ReadAll(io.LimitReader(input, maxEnvelope+1))
	if err != nil || len(raw) > maxEnvelope {
		return envelope, invalid
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&envelope) != nil || d.Decode(new(any)) != io.EOF || len(envelope.Body) == 0 ||
		len(envelope.Body) > 256<<10 || len(envelope.Signature) != ed25519.SignatureSize {
		return store.SignedRouteRecoveryProjection{}, invalid
	}
	return envelope, nil
}
