package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"fugue/internal/config"
	"fugue/internal/edge"
	"fugue/internal/livediagnostics/runtimeprofile"
	"fugue/internal/prewarmconfig"
	"fugue/internal/runtimeobservation"
)

func main() {
	logger := log.Default()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if len(os.Args) == 2 && os.Args[1] == "serve-http3" {
		if err := edge.RunHTTP3Ingress(ctx); err != nil {
			logger.Fatal(err)
		}
		return
	}
	cfg := config.EdgeFromEnv()
	if len(os.Args) == 5 && os.Args[1] == "check-host" {
		ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
		defer cancel()
		check, err := edge.CheckHost(ctx, cfg, edge.RouteBundleSourceFromEnv(), logger, os.Args[2], os.Args[3], os.Args[4])
		if err != nil {
			logger.Fatal(err)
		}
		if err = json.NewEncoder(os.Stdout).Encode(check); err != nil {
			logger.Fatal(err)
		}
		return
	}
	if len(os.Args) == 4 && (os.Args[1] == "serve-haproxy" || os.Args[1] == "serve-worker") {
		// The policy runtime and HAProxy share a cgroup. Even refused
		// requests allocate temporary objects. Pace growth against the live
		// set so a rejection burst cannot double the heap between samples.
		if os.Args[1] == "serve-haproxy" && os.Getenv("GOGC") == "" {
			debug.SetGCPercent(100 / 8)
		}
		if err := edge.RunHost(ctx, cfg, edge.RouteBundleSourceFromEnv(), logger, os.Args[1], os.Args[2], os.Args[3]); err != nil && !errors.Is(err, context.Canceled) {
			logger.Fatal(err)
		}
		return
	}
	if len(os.Args) == 3 && os.Args[1] == "check-loopback-http3" {
		result, err := edge.CheckLoopbackHTTP3(ctx, cfg, os.Args[2])
		if err != nil {
			logger.Fatal(err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
			logger.Fatal(err)
		}
		return
	}
	if len(os.Args) > 1 {
		if len(os.Args) != 2 || os.Args[1] != "check-private-prewarm" {
			logger.Fatal("unknown Edge command")
		}
		ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
		defer cancel()
		s := edge.NewServiceWithEdgeSources(cfg, edge.RouteBundleSourceFromEnv(), edge.InventoryProducerConfig{}, logger)
		hosts, err := prewarmconfig.Parse(os.Getenv("FUGUE_EDGE_PRIVATE_PREWARM_HOSTS"))
		if err != nil {
			logger.Fatal(err)
		}
		result, err := s.CheckPrivatePrewarm(ctx, hosts)
		if err != nil {
			logger.Fatal(err)
		}
		if err = json.NewEncoder(os.Stdout).Encode(result); err != nil {
			logger.Fatal(err)
		}
		return
	}
	if err := runtimeprofile.StartRuntimeEndpoint(ctx, "edge"); err != nil {
		logger.Printf("live diagnostics runtime endpoint unavailable: %v", err)
	}

	service := edge.NewServiceWithEdgeSources(cfg, edge.RouteBundleSourceFromEnv(), edge.InventoryProducerConfigFromEnv(), logger)
	service.PlatformTokenFile = os.Getenv("FUGUE_EDGE_PLATFORM_TOKEN_FILE")
	if err := runtimeobservation.Start(ctx, "edge", map[string]runtimeobservation.Provider{"traffic-serving": service.ServingObservationSnapshot}); err != nil {
		logger.Printf("local serving observation endpoint unavailable: %v", err)
	}
	if err := service.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		logger.Fatalf("edge exited: %v", err)
	}
}
