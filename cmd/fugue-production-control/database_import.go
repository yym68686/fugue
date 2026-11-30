package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"time"

	"fugue/internal/productioncontrol"
)

func openDatabaseImportObserver(profile string) (productioncontrol.DatabaseImportObserver, *sql.DB, error) {
	settings := struct {
		Provider    productioncontrol.DatabaseImportObserver `json:"provider"`
		DatabaseURL string                                   `json:"databaseUrl"`
	}{}
	raw, err := readFile(profile, 16<<10, true)
	if err != nil {
		return settings.Provider, nil, err
	}
	defer clear(raw)
	if decodePostgresObservationConfig(raw, &settings) != nil || settings.Provider.Validate() != nil || settings.DatabaseURL == "" {
		return settings.Provider, nil, errors.New("invalid private database import observer configuration")
	}
	db, err := openReadOnlyPostgresObserver(settings.DatabaseURL, settings.Provider.Database, settings.Provider.Role)
	return settings.Provider, db, err
}

func observeDatabaseImport(ctx context.Context, args []string, out io.Writer) error {
	provider, db, err := openDatabaseImportObserver(args[0])
	if err != nil {
		return err
	}
	defer db.Close()
	var remaining time.Duration
	if len(args) == 3 {
		remaining, err = time.ParseDuration(args[2])
		if err != nil || remaining < 0 || remaining > 20*time.Minute {
			return errors.New("invalid minimum database import drain time")
		}
	}
	report, err := provider.Observe(ctx, db)
	if err != nil {
		return err
	}
	if len(args) == 3 {
		if err := report.RequireDrained(args[1], remaining); err != nil {
			return err
		}
	}
	return json.NewEncoder(out).Encode(report)
}
