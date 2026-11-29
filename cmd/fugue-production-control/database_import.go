package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"fugue/internal/productioncontrol"
)

func observeDatabaseImport(ctx context.Context, args []string, out io.Writer) error {
	var settings struct {
		Provider    productioncontrol.DatabaseImportObserver `json:"provider"`
		DatabaseURL string                                   `json:"databaseUrl"`
	}
	raw, err := readFile(args[0], 16<<10, true)
	if err != nil {
		return err
	}
	defer clear(raw)
	if decodePostgresObservationConfig(raw, &settings) != nil || settings.DatabaseURL == "" {
		return errors.New("invalid private database import observer configuration")
	}
	var remaining time.Duration
	if len(args) == 3 {
		remaining, err = time.ParseDuration(args[2])
		if err != nil || remaining < 0 || remaining > 20*time.Minute {
			return errors.New("invalid minimum database import drain time")
		}
	}
	db, err := openReadOnlyPostgresObserver(settings.DatabaseURL, settings.Provider.Database, settings.Provider.Role)
	if err != nil {
		return err
	}
	defer db.Close()
	report, err := settings.Provider.Observe(ctx, db)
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
