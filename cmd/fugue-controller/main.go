package main

import (
	"context"
	"encoding/json"
	"errors"
	"fugue/internal/dataprewarm"
	"log"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"fugue/internal/backuprestore"
	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/controller"
	"fugue/internal/inputhistory"
	"fugue/internal/kubeauth"
	"fugue/internal/livediagnostics"
	"fugue/internal/runtimeobservation"
	"fugue/internal/store"
)

func main() {
	if handled, err := inputhistory.WriteCapabilities(os.Args[1:], "store", os.Stdout); handled {
		if err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "--verify-recovery-blocks" {
		if err := backuprestore.VerifyDevice(os.Args[2:]); err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "--data-prewarm-worker" {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		file, err := os.Open("/plan/plan.json")
		if err != nil {
			log.Fatal("prewarm plan unavailable")
		}
		defer file.Close()
		var plan dataprewarm.Plan
		if err = json.NewDecoder(file).Decode(&plan); err != nil {
			log.Fatal("invalid prewarm plan")
		}
		encoder := json.NewEncoder(os.Stdout)
		if err = dataprewarm.Run(ctx, plan, "/cache", func(p dataprewarm.Progress) { _ = encoder.Encode(p) }); err != nil {
			log.Fatal(err)
		}
		return
	}

	cfg := config.ControllerFromEnv()
	if os.Getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(512 << 20)
	}
	logger := log.Default()
	store := store.New(cfg.DatabaseURL)
	store.ConfigurePlatformArtifactSigning(bundleauth.NewKeyring(cfg.BundleSigningKey, cfg.BundleSigningKeyID, cfg.BundleSigningPreviousKey, cfg.BundleSigningPreviousKeyID, cfg.BundleRevokedKeyIDs))
	if err := store.Init(); err != nil {
		logger.Fatalf("init store: %v", err)
	}
	store.ConfigureDatabaseConcurrency(16)
	store.ConfigureDatabasePool(4, time.Minute)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := livediagnostics.StartRuntimeEndpoint(ctx, "controller"); err != nil {
		logger.Printf("live diagnostics runtime endpoint unavailable: %v", err)
	}
	if err := runtimeobservation.Start(ctx, "controller", map[string]runtimeobservation.Provider{
		"http-client":   kubeauth.HTTPObservations.Snapshot,
		"release-drain": controller.ReleaseDrainObservationSnapshot,
	}); err != nil {
		logger.Printf("runtime observations unavailable: %v", err)
	}

	service := controller.New(store, cfg, logger)
	go service.StartBackgroundMetrics(ctx)
	if err := service.StartMetricsServer(ctx, cfg.MetricsBindAddr); err != nil {
		logger.Fatalf("start controller metrics server: %v", err)
	}
	if err := service.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		logger.Fatalf("controller exited: %v", err)
	}
}
