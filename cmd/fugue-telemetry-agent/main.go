package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"fugue/internal/config"
	"fugue/internal/observability"
	"fugue/internal/runtimeobservation"
)

const (
	telemetryAgentGoMemoryLimitBytes     int64 = 160 << 20
	telemetryAgentMemoryLimitBytes       int64 = 16 << 20
	telemetryAgentQueueSize                    = observability.DefaultQueueSize
	telemetryAgentBatchSize                    = 128
	telemetryAgentKubernetesLogTailLines int64 = observability.DefaultKubernetesLogTailLines
	telemetryAgentKubernetesLogMaxPods         = observability.DefaultKubernetesLogMaxPods
	telemetryAgentKubernetesLogMaxLines        = observability.DefaultKubernetesLogMaxLinesPerCycle
)

func main() {
	debug.SetMemoryLimit(telemetryAgentGoMemoryLimitBytes)
	cfg := config.TelemetryAgentFromEnv()
	observabilityConfig := boundTelemetryAgentMemory(cfg.Observability)
	// Only the standalone cluster collector owns this durable source position.
	observabilityConfig.LogCheckpointNamespace = strings.TrimSpace(os.Getenv("FUGUE_TELEMETRY_LOG_CHECKPOINT_NAMESPACE"))
	observabilityConfig.LogCheckpointName = strings.TrimSpace(os.Getenv("FUGUE_TELEMETRY_LOG_CHECKPOINT_NAME"))
	observabilityConfig.LogCheckpointDirectory = strings.TrimSpace(os.Getenv("FUGUE_TELEMETRY_LOG_CHECKPOINT_DIRECTORY"))
	observabilityConfig.LogCheckpointWriteMode = strings.TrimSpace(os.Getenv("FUGUE_TELEMETRY_LOG_CHECKPOINT_WRITE_MODE"))
	observabilityConfig.KubernetesLogNodeName = strings.TrimSpace(os.Getenv("FUGUE_TELEMETRY_LOG_NODE_NAME"))
	observabilityConfig.KubernetesLogNodeRoot = strings.TrimSpace(os.Getenv("FUGUE_TELEMETRY_LOG_NODE_ROOT"))
	observabilityConfig.KubernetesLogSpoolDirectory = strings.TrimSpace(os.Getenv("FUGUE_TELEMETRY_LOG_SPOOL_DIRECTORY"))
	if raw := strings.TrimSpace(os.Getenv("FUGUE_TELEMETRY_LOG_SPOOL_MAX_BYTES")); raw != "" {
		var err error
		observabilityConfig.KubernetesLogSpoolMaxBytes, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || observabilityConfig.KubernetesLogSpoolMaxBytes <= 0 {
			log.Fatal("invalid FUGUE_TELEMETRY_LOG_SPOOL_MAX_BYTES")
		}
	}
	if raw := strings.TrimSpace(os.Getenv("FUGUE_TELEMETRY_LOG_SPOOL_WRITE")); raw != "" {
		var err error
		observabilityConfig.KubernetesLogSpoolWrite, err = strconv.ParseBool(raw)
		if err != nil {
			log.Fatal("invalid FUGUE_TELEMETRY_LOG_SPOOL_WRITE")
		}
	}
	if raw := strings.TrimSpace(os.Getenv("FUGUE_TELEMETRY_LOG_SPOOL_DRAIN_ONLY")); raw != "" {
		var err error
		observabilityConfig.KubernetesLogSpoolDrainOnly, err = strconv.ParseBool(raw)
		if err != nil {
			log.Fatal("invalid FUGUE_TELEMETRY_LOG_SPOOL_DRAIN_ONLY")
		}
	}
	if raw := strings.TrimSpace(os.Getenv("FUGUE_TELEMETRY_LOG_OTHER_NODES_VIA_API")); raw != "" {
		hybrid, err := strconv.ParseBool(raw)
		if err != nil {
			log.Fatal("invalid FUGUE_TELEMETRY_LOG_OTHER_NODES_VIA_API")
		}
		observabilityConfig.KubernetesLogOtherNodesViaAPI = hybrid
	}
	if len(os.Args) > 1 {
		budget := 15 * time.Second
		if os.Args[1] == "serve-log-checkpoint-capsule" {
			budget = 2 * time.Minute
		}
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		ctx, cancel := context.WithTimeout(ctx, budget)
		err := runCheckpointMaintenance(ctx, observabilityConfig, os.Args[1:])
		cancel()
		if err != nil {
			log.Fatalf("checkpoint maintenance did not complete: %v", err)
		}
		log.Print("checkpoint maintenance completed")
		return
	}
	if observabilityConfig.KubernetesLogNodeName != "" || observabilityConfig.KubernetesLogNodeRoot != "" || observabilityConfig.KubernetesLogOtherNodesViaAPI {
		if err := observabilityConfig.Validate(); err != nil {
			log.Fatalf("node log collector configuration failed: %v", err)
		}
		if err := observability.VerifyNodeLogRoot(observabilityConfig.KubernetesLogNodeRoot, observabilityConfig.KubernetesLogNodeName); err != nil {
			log.Fatalf("node log mount probe failed: %v", err)
		}
	}
	if dir := observabilityConfig.LogCheckpointDirectory; dir != "" {
		if err := observability.VerifyLogCheckpointDirectory(dir); err != nil {
			log.Fatalf("log checkpoint volume verification failed: %v", err)
		}
		log.Print("verified log checkpoint volume lock, durable rename and readback")
	}
	logger := log.Default()
	if requested := cfg.Observability.Normalize().KubernetesLogMaxPods; requested != observabilityConfig.KubernetesLogMaxPods {
		logger.Printf("Kubernetes log per-cycle pod budget bounded configured=%d effective=%d; discovery remains complete and sources rotate across cycles", requested, observabilityConfig.KubernetesLogMaxPods)
	}
	agent := telemetryAgent{
		cfg:      observabilityConfig,
		logger:   logger,
		pipeline: observability.NewPipeline(observabilityConfig, logger),
	}
	if err := agent.cfg.Validate(); err != nil {
		logger.Printf("observability configuration degraded: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", agent.handleHealthz)
	mux.HandleFunc("GET /readyz", agent.handleReadyz)
	mux.HandleFunc("GET /metrics", agent.handleMetrics)
	mux.HandleFunc("POST /v1/logs", agent.pipeline.HandleOTLPHTTP)
	mux.HandleFunc("POST /v1/metrics", agent.pipeline.HandleOTLPHTTP)
	mux.HandleFunc("POST /v1/traces", agent.pipeline.HandleOTLPHTTP)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := runtimeobservation.Start(ctx, "telemetry-agent", map[string]runtimeobservation.Provider{
		"log-sources": agent.pipeline.DiagnosticSources, "exports": agent.pipeline.DiagnosticExports,
	}); err != nil {
		logger.Printf("runtime observations unavailable: %v", err)
	}
	if err := agent.pipeline.Start(ctx); err != nil {
		if observabilityConfig.KubernetesLogSpoolDirectory != "" || observabilityConfig.KubernetesLogSpoolMaxBytes != 0 || observabilityConfig.KubernetesLogSpoolWrite || observabilityConfig.KubernetesLogSpoolDrainOnly {
			log.Fatalf("could not start explicitly configured node log spool: %v", err)
		}
		logger.Printf("telemetry pipeline degraded: %v", err)
	}

	server := &http.Server{
		Addr:              cfg.BindAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := agent.pipeline.Stop(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
			logger.Printf("pipeline shutdown error: %v", err)
		}
		if err := server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
			logger.Printf("shutdown error: %v", err)
		}
	}()

	logger.Printf("fugue-telemetry-agent listening on %s", cfg.BindAddr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Fatalf("listen and serve: %v", err)
	}
	<-shutdownDone
}

func runCheckpointMaintenance(ctx context.Context, cfg observability.Config, args []string) error {
	ns, name, dir := cfg.LogCheckpointNamespace, cfg.LogCheckpointName, cfg.LogCheckpointDirectory
	// The exact scope, when present, is the last argument of a cohort
	// maintenance operation. Every stage and retry uses the same scope.
	var scope []string
	if len(args) > 1 && strings.HasPrefix(args[len(args)-1], "--namespaces=") {
		scope = []string{strings.TrimPrefix(args[len(args)-1], "--namespaces=")}
		args = args[:len(args)-1]
	}
	switch {
	case len(args) == 1 && args[0] == "restore-log-checkpoint-to-lease" && len(scope) == 0:
		return observability.RestoreKubernetesLogCheckpointToLease(ctx, ns, name, dir)
	case len(args) == 6 && args[0] == "stage-log-checkpoint-cohort-seed":
		return observability.StageKubernetesLogCheckpointCohortSeed(ctx, ns, name, dir, args[1], args[2], args[3], args[4], args[5], scope...)
	case len(args) == 6 && args[0] == "stage-drained-log-checkpoint-cohort-seed":
		return observability.StageDrainedKubernetesLogCheckpointCohortSeed(ctx, cfg, args[1], args[2], args[3], args[4], args[5], scope...)
	case len(args) == 9 && args[0] == "prepare-log-checkpoint-receiver":
		return observability.PrepareKubernetesLogCheckpointReceiver(ctx, ns, name, dir, args[1], args[2], args[3], args[4], args[5], args[6], args[7], args[8], scope...)
	case len(args) == 10 && args[0] == "import-log-checkpoint-receiver":
		return observability.ImportKubernetesLogCheckpointReceiver(ctx, ns, name, args[1], args[2], args[3], args[4], args[5], args[6], args[7], args[8], args[9], scope...)
	case len(args) == 8 && args[0] == "withdraw-log-checkpoint-source":
		return observability.WithdrawKubernetesLogCheckpointSource(ctx, ns, name, dir, args[1], args[2], args[3], args[4], args[5], args[6], args[7], scope...)
	case len(args) == 9 && args[0] == "grant-log-checkpoint-receiver":
		return observability.GrantKubernetesLogCheckpointReceiver(ctx, ns, name, args[1], args[2], args[3], args[4], args[5], args[6], args[7], args[8], scope...)
	case len(args) == 9 && args[0] == "activate-log-checkpoint-receiver":
		return observability.ActivateKubernetesLogCheckpointReceiver(ctx, ns, name, dir, args[1], args[2], args[3], args[4], args[5], args[6], args[7], args[8], scope...)
	case len(args) == 9 && args[0] == "cancel-prepared-log-checkpoint-receiver":
		return observability.CancelKubernetesLogCheckpointReceiver(ctx, ns, name, dir, args[1], args[2], args[3], args[4], args[5], args[6], args[7], args[8], scope...)
	case len(args) == 8 && args[0] == "cancel-withdrawn-log-checkpoint-source":
		return observability.CancelWithdrawnKubernetesLogCheckpointSource(ctx, ns, name, dir, args[1], args[2], args[3], args[4], args[5], args[6], args[7], scope...)
	case len(args) == 7 && args[0] == "retire-log-checkpoint-receiver":
		return observability.RetireKubernetesLogCheckpointReceiver(ctx, cfg, args[1], args[2], args[3], args[4], args[5], args[6], scope...)
	case len(args) == 8 && args[0] == "restore-log-checkpoint-cohort":
		return observability.RestoreKubernetesLogCheckpointCohort(ctx, cfg, args[1], args[2], args[3], args[4], args[5], args[6], args[7], scope...)
	case len(args) == 11 && args[0] == "serve-log-checkpoint-capsule":
		credentials := observability.LogCheckpointCourierTLS{Directory: args[3], LocalName: args[4], PeerName: args[5]}
		return observability.ServeKubernetesLogCheckpointCapsule(ctx, args[1], args[2], credentials, args[6], args[7], args[8], args[9], args[10], scope...)
	case len(args) == 11 && args[0] == "fetch-log-checkpoint-capsule":
		credentials := observability.LogCheckpointCourierTLS{Directory: args[3], LocalName: args[4], PeerName: args[5]}
		return observability.FetchKubernetesLogCheckpointCapsule(ctx, args[1], args[2], credentials, args[6], args[7], args[8], args[9], args[10], scope...)
	default:
		return errors.New("unsupported telemetry agent arguments")
	}
}

func boundTelemetryAgentMemory(cfg observability.Config) observability.Config {
	cfg = cfg.Normalize()
	// Queue payload bytes are independently bounded by admission. Count limits
	// must allow the declared default throughput; the slot array stays bounded.
	if cfg.MemoryLimitBytes > telemetryAgentMemoryLimitBytes {
		cfg.MemoryLimitBytes = telemetryAgentMemoryLimitBytes
	}
	if cfg.QueueSize > telemetryAgentQueueSize {
		cfg.QueueSize = telemetryAgentQueueSize
	}
	if cfg.BatchSize > telemetryAgentBatchSize {
		cfg.BatchSize = telemetryAgentBatchSize
	}
	if cfg.KubernetesLogTailLines > telemetryAgentKubernetesLogTailLines {
		cfg.KubernetesLogTailLines = telemetryAgentKubernetesLogTailLines
	}
	if cfg.KubernetesLogMaxPods > telemetryAgentKubernetesLogMaxPods {
		cfg.KubernetesLogMaxPods = telemetryAgentKubernetesLogMaxPods
	}
	if cfg.KubernetesLogMaxLinesPerCycle > telemetryAgentKubernetesLogMaxLines {
		cfg.KubernetesLogMaxLinesPerCycle = telemetryAgentKubernetesLogMaxLines
	}
	return cfg
}

type telemetryAgent struct {
	cfg      observability.Config
	logger   *log.Logger
	pipeline *observability.Pipeline
}

func (a telemetryAgent) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeAgentJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a telemetryAgent) handleReadyz(w http.ResponseWriter, r *http.Request) {
	status := "ok"
	message := "observability exporters are configured"
	cfg := a.cfg.Normalize()
	if !cfg.Enabled {
		status = "skipped"
		message = "observability exporters are disabled"
	} else if err := cfg.Validate(); err != nil {
		status = "degraded"
		message = err.Error()
	} else if !cfg.HasExporters() {
		status = "degraded"
		message = "observability is enabled but no exporters are configured"
	}
	writeAgentJSON(w, http.StatusOK, map[string]any{
		"status": status,
		"checks": map[string]any{
			"observability": map[string]string{
				"status":  status,
				"message": message,
			},
		},
		"observability": cfg.Status(),
		"pipeline":      a.pipeline.Snapshot(),
	})
}

func (a telemetryAgent) handleMetrics(w http.ResponseWriter, r *http.Request) {
	cfg := a.cfg.Normalize()
	statusValue := 0
	if cfg.Enabled && cfg.HasExporters() && cfg.Validate() == nil {
		statusValue = 1
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = fmt.Fprintln(w, "# HELP fugue_telemetry_agent_ready Whether the telemetry agent has valid configured exporters.")
	_, _ = fmt.Fprintln(w, "# TYPE fugue_telemetry_agent_ready gauge")
	_, _ = fmt.Fprintf(w, "fugue_telemetry_agent_ready %d\n", statusValue)
	_, _ = fmt.Fprintln(w, "# HELP fugue_telemetry_agent_retention_seconds Configured observability retention window in seconds.")
	_, _ = fmt.Fprintln(w, "# TYPE fugue_telemetry_agent_retention_seconds gauge")
	_, _ = fmt.Fprintf(w, "fugue_telemetry_agent_retention_seconds %.0f\n", cfg.Retention.Seconds())
	_, _ = fmt.Fprintf(w, "fugue_telemetry_agent_kubernetes_log_per_container_limit %d\n", cfg.KubernetesLogTailLines)
	_, _ = fmt.Fprintf(w, "fugue_telemetry_agent_kubernetes_log_cycle_limit %d\n", cfg.KubernetesLogMaxLinesPerCycle)
	_, _ = fmt.Fprintf(w, "fugue_telemetry_agent_kubernetes_log_qps %g\n", cfg.KubernetesLogQPS)
	_, _ = fmt.Fprintf(w, "fugue_telemetry_agent_kubernetes_log_burst %d\n", cfg.KubernetesLogBurst)
	for _, exporter := range []string{"metrics", "logs", "analytics", "otlp"} {
		configured := 0
		if containsExporter(cfg.Exporters(), exporter) {
			configured = 1
		}
		_, _ = fmt.Fprintf(w, "fugue_telemetry_agent_exporter_configured{exporter=\"%s\"} %d\n", exporter, configured)
	}
	_, _ = fmt.Fprint(w, a.pipeline.PrometheusMetrics())
}

func writeAgentJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func containsExporter(exporters []string, want string) bool {
	for _, exporter := range exporters {
		if strings.EqualFold(exporter, want) {
			return true
		}
	}
	return false
}
