package main

import (
	"context"
	"errors"
	"log"
	"os/signal"
	"syscall"

	"fugue/internal/edgegroupfront"
	"fugue/internal/observationdiagnostics"
	"fugue/internal/passivebackend"
)

func main() {
	logger := log.Default()
	cfg := edgegroupfront.ConfigFromEnv()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	service := edgegroupfront.NewService(cfg, logger)
	reportDiagnostic := func(err error) { logger.Printf("Front Passive ASN diagnostics: %v", err) }
	if stopDiagnostic, err := passivebackend.StartBackendFromEnv(observationdiagnostics.Front, service.PassiveDiagnosticHandler(), reportDiagnostic); err != nil {
		reportDiagnostic(err)
	} else {
		defer stopDiagnostic()
	}
	if err := service.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		logger.Fatalf("edge front exited: %v", err)
	}
}
