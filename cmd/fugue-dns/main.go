package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"

	"fugue/internal/config"
	"fugue/internal/dnsserver"
	"fugue/internal/livediagnostics/runtimeprofile"
	"fugue/internal/observationdiagnostics"
	"fugue/internal/passivebackend"
)

func main() {
	cfg := config.DNSFromEnv()
	logger := log.Default()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := runtimeprofile.StartRuntimeEndpoint(ctx, "dns"); err != nil {
		logger.Printf("live diagnostics runtime endpoint unavailable: %v", err)
	}

	service := dnsserver.NewService(cfg, logger)
	if err := service.ConfigureBootstrap(os.Getenv("FUGUE_DNS_BOOTSTRAP_IP"), os.Getenv("FUGUE_DNS_BOOTSTRAP_CA_FILE")); err != nil {
		logger.Fatal(err)
	}
	service.PlatformTokenFile = os.Getenv("FUGUE_DNS_PLATFORM_TOKEN_FILE")
	reportDiagnostic := func(err error) { logger.Printf("DNS Passive ASN diagnostics: %v", err) }
	if stopDiagnostic, err := passivebackend.StartBackendFromEnv(observationdiagnostics.DNS, service.PassiveDiagnosticHandler(), reportDiagnostic); err != nil {
		reportDiagnostic(err)
	} else {
		defer stopDiagnostic()
	}
	if err := service.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		logger.Fatalf("dns exited: %v", err)
	}
}
