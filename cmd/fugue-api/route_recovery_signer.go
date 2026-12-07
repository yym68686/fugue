package main

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"

	"fugue/internal/config"
	"fugue/internal/store"

	"github.com/jackc/pgx/v5/stdlib"
)

func runRouteRecoveryProjectionSigner(cfg config.APIConfig, capacity string, args []string, input io.Reader, out io.Writer) error {
	id, version, fence, err := routeRecoveryReleaseArgs(args)
	if err != nil {
		return err
	}
	if capacity != "external" {
		return errors.New("route recovery projection requires external capacity scheduling")
	}
	dbConfig, keys, err := routeRecoveryInputConfig(cfg)
	if err != nil {
		return err
	}
	private, err := readRouteRecoverySigningKey(input)
	if err != nil {
		return err
	}
	defer clear(private)
	db := stdlib.OpenDB(*dbConfig)
	defer db.Close()
	signed, err := store.SignCurrentRouteRecoveryProjection(context.Background(), db, private, keys, id, version, fence)
	if err != nil {
		return errors.New("route recovery projection could not verify the exact active release")
	}
	return json.NewEncoder(out).Encode(signed)
}

func routeRecoveryReleaseArgs(args []string) (string, int64, int64, error) {
	if len(args) != 3 || args[0] == "" || len(args[0]) > 128 || strings.IndexFunc(args[0], func(r rune) bool {
		return r <= ' ' || r > '~'
	}) >= 0 {
		return "", 0, 0, errors.New("route recovery projection requires release ID, version, and fence")
	}
	version, versionErr := strconv.ParseInt(args[1], 10, 64)
	fence, fenceErr := strconv.ParseInt(args[2], 10, 64)
	if versionErr != nil || fenceErr != nil || version < 1 || fence < 1 {
		return "", 0, 0, errors.New("route recovery release version and fence must be positive integers")
	}
	return args[0], version, fence, nil
}

// Accept just the canonical seed and an optional final newline from private
// input. Do not accept the ambient artifact verifier as a signing key.
func readRouteRecoverySigningKey(input io.Reader) (ed25519.PrivateKey, error) {
	encoding := base64.RawURLEncoding.Strict()
	length := encoding.EncodedLen(ed25519.SeedSize)
	raw, err := io.ReadAll(io.LimitReader(input, int64(length+2)))
	defer clear(raw)
	invalid := errors.New("route recovery projection signing seed is invalid")
	if err != nil {
		return nil, invalid
	}
	if len(raw) == length+1 && raw[length] == '\n' {
		raw = raw[:length]
	}
	if len(raw) != length {
		return nil, invalid
	}
	var seed [ed25519.SeedSize]byte
	defer clear(seed[:])
	if n, err := encoding.Decode(seed[:], raw); n != len(seed) || err != nil {
		return nil, invalid
	}
	return ed25519.NewKeyFromSeed(seed[:]), nil
}
