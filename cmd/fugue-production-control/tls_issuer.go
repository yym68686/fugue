package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"

	"fugue/internal/productioncontrol"
)

func observeTLSIssuer(ctx context.Context, args []string, out io.Writer) error {
	var settings struct {
		Provider    productioncontrol.TLSIssuerProvider `json:"provider"`
		DatabaseURL string                              `json:"databaseUrl"`
	}
	raw, err := readFile(args[0], 16<<10, true)
	if err != nil {
		return err
	}
	defer clear(raw)
	if decodePostgresObservationConfig(raw, &settings) != nil || settings.DatabaseURL == "" {
		return errors.New("invalid private TLS issuer observer configuration")
	}
	db, err := openReadOnlyPostgresObserver(settings.DatabaseURL, settings.Provider.Database, settings.Provider.Role)
	if err != nil {
		return err
	}
	defer db.Close()
	observation, err := settings.Provider.Observe(ctx, db)
	if err != nil {
		return err
	}
	if len(args) == 1 {
		return json.NewEncoder(out).Encode(observation)
	}
	legacy, err := readFile(args[1], 4<<10, false)
	if err != nil {
		return err
	}
	if err := compareTLSIssuerLegacyOwner(observation, legacy); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(struct {
		productioncontrol.TLSIssuerObservation
		LegacyOwnershipMatches bool `json:"legacyOwnershipMatches"`
	}{observation, true})
}

func compareTLSIssuerLegacyOwner(observation productioncontrol.TLSIssuerObservation, raw []byte) error {
	var legacy struct {
		Owner            string          `json:"owner"`
		PolicyGeneration int64           `json:"policyGeneration"`
		TransferUnix     json.RawMessage `json:"transferUnix"`
		Fenced           *bool           `json:"fenced"`
	}
	var transfer *int64
	if decodePostgresObservationConfig(raw, &legacy) != nil || legacy.Fenced == nil ||
		len(legacy.TransferUnix) == 0 || json.Unmarshal(legacy.TransferUnix, &transfer) != nil {
		return errors.New("invalid legacy TLS issuer observation")
	}
	if legacy.Owner != observation.Owner || legacy.PolicyGeneration != observation.PolicyGeneration ||
		*legacy.Fenced != observation.Fenced || (transfer == nil) != (observation.TransferUnix == nil) ||
		(transfer != nil && *transfer != *observation.TransferUnix) {
		return errors.New("legacy and native TLS issuer ownership observations did not match")
	}
	return nil
}
