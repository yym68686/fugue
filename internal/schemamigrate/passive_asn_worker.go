package schemamigrate

import (
	"context"
	_ "embed"
	"fmt"
)

// PassiveASNWorkerSQL installs restricted entry points without granting roles
// or transferring the durable writer.
//
//go:embed passive_asn_worker.sql
var PassiveASNWorkerSQL string

// MigratePassiveASNWorker installs the worker contract without changing any
// existing owner, checkpoint, worker login or input publisher configuration.
func MigratePassiveASNWorker(ctx context.Context, databaseURL string) error {
	dsn, err := normalizeDatabaseURL(databaseURL)
	if err != nil {
		return err
	}
	db, err := openDatabase(dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	ctx, cancel := boundedContext(ctx)
	defer cancel()
	if _, err := db.ExecContext(ctx, PassiveASNWorkerSQL); err != nil {
		return fmt.Errorf("install passive ASN observation contract: %w", err)
	}
	return nil
}
