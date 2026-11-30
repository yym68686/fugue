package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"fugue/internal/productioncontrol"
)

func observeBackupExecution(ctx context.Context, args []string, out io.Writer) error {
	var started, after time.Time
	if len(args) >= 3 {
		var err error
		started, err = time.Parse(time.RFC3339Nano, args[2])
		if err != nil {
			return errors.New("invalid Worker container start time")
		}
	}
	if len(args) == 4 {
		var err error
		after, err = time.Parse(time.RFC3339Nano, args[3])
		if err != nil {
			return errors.New("invalid previous Worker scan time")
		}
	}
	var settings struct {
		Provider productioncontrol.BackupExecutionObserver `json:"provider"`
		Database string                                    `json:"databaseUrl"`
	}
	raw, err := readFile(args[0], 16<<10, true)
	if err != nil {
		return err
	}
	defer clear(raw)
	if decodePostgresObservationConfig(raw, &settings) != nil || settings.Provider.Validate() != nil || settings.Database == "" {
		return errors.New("invalid private backup execution observer configuration")
	}
	db, err := openReadOnlyPostgresObserver(settings.Database, settings.Provider.Database, settings.Provider.Role)
	if err != nil {
		return err
	}
	defer db.Close()
	observation, err := settings.Provider.Observe(ctx, db)
	if err != nil {
		return err
	}
	if len(args) >= 3 {
		if err := observation.RequireWorkerProgress(args[1], started, after); err != nil {
			return err
		}
	}
	return json.NewEncoder(out).Encode(observation)
}
