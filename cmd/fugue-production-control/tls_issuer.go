package main

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"time"

	"fugue/internal/productioncontrol"
)

func openTLSIssuerObserver(path string) (productioncontrol.TLSIssuerProvider, *sql.DB, error) {
	var settings struct {
		Provider    productioncontrol.TLSIssuerProvider `json:"provider"`
		DatabaseURL string                              `json:"databaseUrl"`
	}
	raw, err := readFile(path, 16<<10, true)
	if err != nil {
		return settings.Provider, nil, err
	}
	defer clear(raw)
	if decodePostgresObservationConfig(raw, &settings) != nil || settings.Provider.Validate() != nil || settings.DatabaseURL == "" {
		return settings.Provider, nil, errors.New("invalid private TLS issuer observer configuration")
	}
	db, err := openReadOnlyPostgresObserver(settings.DatabaseURL, settings.Provider.Database, settings.Provider.Role)
	return settings.Provider, db, err
}

func observeTLSIssuer(ctx context.Context, args []string, out io.Writer) error {
	provider, db, err := openTLSIssuerObserver(args[0])
	if err != nil {
		return err
	}
	defer db.Close()
	observation, err := provider.Observe(ctx, db)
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

func runTLSIssuerBaseline(ctx context.Context, path, evidence string, out io.Writer, now func() time.Time) error {
	var settings struct {
		JournalFile       string                                      `json:"journalFile"`
		ObserverFile      string                                      `json:"observerFile"`
		WitnessDirectory  string                                      `json:"witnessDirectory"`
		ObserverKeyID     string                                      `json:"observerKeyId"`
		ObserverPublicKey ed25519.PublicKey                           `json:"observerPublicKey"`
		Authority         productioncontrol.TLSIssuerBaselineEvidence `json:"authority"`
	}
	raw, err := readFile(path, 16<<10, true)
	if err != nil {
		return err
	}
	if decodePostgresObservationConfig(raw, &settings) != nil || !filepath.IsAbs(settings.ObserverFile) ||
		!filepath.IsAbs(settings.JournalFile) || !filepath.IsAbs(settings.WitnessDirectory) {
		return errors.New("TLS issuer baseline requires a dedicated observer and independent technical evidence")
	}
	source, err := productioncontrol.OpenWitnessDirectory(settings.WitnessDirectory)
	if err != nil {
		return err
	}
	defer source.Close()
	if err := settings.Authority.VerifyRetained(ctx, source); err != nil {
		return err
	}
	provider, db, err := openTLSIssuerObserver(settings.ObserverFile)
	if err != nil {
		return err
	}
	defer db.Close()
	return withJournalDeadline(ctx, settings.JournalFile, evidence == "", 20*time.Second,
		func(ctx context.Context, j *productioncontrol.Journal, cluster string) error {
			if err := j.VerifyIndependentObserverKey(settings.ObserverPublicKey); err != nil {
				return err
			}
			scope := productioncontrol.Scope{ClusterID: cluster, ResourceID: productioncontrol.TLSIssuerResource}
			if evidence == "" {
				live, err := provider.Observe(ctx, db)
				if err != nil {
					return err
				}
				draft, err := productioncontrol.DraftTLSIssuerBaseline(scope, live, settings.Authority, settings.ObserverKeyID, now())
				if err != nil {
					return err
				}
				return json.NewEncoder(out).Encode(draft)
			}
			envelope, err := source.ReadExecutionWitness(ctx, evidence)
			if err != nil {
				return err
			}
			var witness productioncontrol.ExecutionWitness
			if err := decodePostgresObservationConfig(envelope, &witness); err != nil {
				return err
			}
			baseline := productioncontrol.Baseline{Scope: scope,
				Verified: productioncontrol.Version{Generation: witness.Generation, Digest: witness.VerifiedDigest}, EvidenceDigest: evidence}
			created, err := j.ImportTLSIssuerBaseline(ctx, baseline, provider, db, settings.Authority,
				source, settings.ObserverKeyID, settings.ObserverPublicKey)
			if err != nil {
				return err
			}
			return json.NewEncoder(out).Encode(productioncontrol.Recorded{Digest: evidence, Created: created})
		})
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
