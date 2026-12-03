package main

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"fugue/internal/observability"
	"fugue/internal/observationstorage"
	"fugue/internal/qualityrollup"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	addr := os.Getenv("FUGUE_OBSERVATION_WORKER_BIND_ADDR")
	if addr == "" {
		addr = ":9090"
	}
	if err := run(ctx, addr, os.Getenv("FUGUE_OBSERVATION_DATABASE_URL"), log.Default()); err != nil {
		// PostgreSQL configuration errors can include connection details.
		log.Fatal(err)
	}
}

func run(ctx context.Context, addr, dsn string, logger *log.Logger) error {
	startup, cancelStartup := context.WithTimeout(ctx, 10*time.Second)
	storage, closePool, err := observationstorage.OpenWorker(startup, dsn)
	cancelStartup()
	if err != nil {
		return errors.New("observation worker database prerequisites unavailable")
	}
	defer closePool()
	rollups := qualityrollup.New(storage.BeginRollupPass, logger)
	qualityRetention := os.Getenv("FUGUE_OBSERVATION_QUALITY_EVIDENCE_RETENTION") == "enabled"
	samplePolicyPath := os.Getenv("FUGUE_OBSERVATION_SAMPLE_RETENTION_POLICY_FILE")
	heartbeatPolicyPath := os.Getenv("FUGUE_OBSERVATION_HEARTBEAT_RETENTION_POLICY_FILE")
	heartbeatKeysPath := os.Getenv("FUGUE_OBSERVATION_HEARTBEAT_AUDIT_KEYS_FILE")
	var passiveShadow *passiveASNShadow
	if directory := os.Getenv("FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_CREDENTIAL_DIR"); directory != "" {
		mode := os.Getenv("FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_MODE")
		passiveShadow = newPassiveASNShadow(storage, os.Getenv("FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_NAMESPACE"),
			directory, os.Getenv("FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_CA_FILE"), mode != "" && mode != "compare")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		readiness, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if ctx.Err() != nil || storage.CheckEdgeQualityRollupWorker(readiness) != nil {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		rollups.WriteMetrics(w)
		read, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		progress, err := storage.ReadEdgeQualityRollupWorkerProgress(read)
		writeProgressMetrics(w, progress, err)
	})
	if passiveShadow != nil {
		mux.HandleFunc("GET /passive-asn-shadow/metrics", passiveShadow.metrics)
	}
	if qualityRetention {
		mux.HandleFunc("GET /maintenance/metrics", evidenceRetentionMetrics(storage))
		mux.HandleFunc("GET /maintenance/readyz", func(w http.ResponseWriter, r *http.Request) {
			if ctx.Err() != nil {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			if _, err := storage.ReadQualityEvidenceRetentionProgress(r.Context()); err != nil {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte("ok\n"))
		})
	}
	if samplePolicyPath != "" {
		mux.HandleFunc("GET /sample-retention/metrics", sampleRetentionMetrics(storage, samplePolicyPath))
		mux.HandleFunc("GET /sample-retention/readyz", func(w http.ResponseWriter, r *http.Request) {
			if ctx.Err() != nil || !sampleRetentionReady(r.Context(), storage, samplePolicyPath) {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte("ok\n"))
		})
	}
	if heartbeatPolicyPath != "" {
		mux.HandleFunc("GET /heartbeat-retention/metrics", heartbeatRetentionMetrics(storage, heartbeatPolicyPath, heartbeatKeysPath))
		mux.HandleFunc("GET /heartbeat-retention/readyz", func(w http.ResponseWriter, r *http.Request) {
			if _, err := readSampleRetentionPolicy(heartbeatPolicyPath); err != nil || ctx.Err() != nil {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			if _, err := readHeartbeatAuditKeys(heartbeatKeysPath); err != nil {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			if _, err := storage.ReadHeartbeatRetentionProgress(r.Context()); err != nil {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte("ok\n"))
		})
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler: mux, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second,
		IdleTimeout: 30 * time.Second,
	}
	serving := make(chan error, 1)
	go func() { serving <- server.Serve(listener) }()
	workerCtx, stopWorker := context.WithCancel(ctx)
	defer stopWorker()
	done := make(chan struct{})
	var maintenanceDone []<-chan struct{}
	if passiveShadow != nil {
		shadowDone := make(chan struct{})
		maintenanceDone = append(maintenanceDone, shadowDone)
		go func() {
			defer close(shadowDone)
			passiveShadow.run(workerCtx)
		}()
	}
	if qualityRetention {
		retentionDone := make(chan struct{})
		maintenanceDone = append(maintenanceDone, retentionDone)
		go func() {
			defer close(retentionDone)
			runQualityEvidenceRetention(workerCtx, storage, logger)
		}()
	}
	if samplePolicyPath != "" {
		sampleDone := make(chan struct{})
		maintenanceDone = append(maintenanceDone, sampleDone)
		go func() {
			defer close(sampleDone)
			runSampleRetention(workerCtx, storage, samplePolicyPath, logger)
		}()
	}
	if heartbeatPolicyPath != "" {
		heartbeatDone := make(chan struct{})
		maintenanceDone = append(maintenanceDone, heartbeatDone)
		go func() {
			defer close(heartbeatDone)
			runHeartbeatRetention(workerCtx, storage, heartbeatPolicyPath, heartbeatKeysPath, logger)
		}()
	}
	go func() {
		defer close(done)
		rollups.Run(workerCtx)
	}()
	select {
	case <-ctx.Done():
	case err = <-serving:
	}
	stopWorker()
	shutdown, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()
	shutdownErr := server.Shutdown(shutdown)
	select {
	case <-done:
	case <-shutdown.Done():
		return errors.Join(shutdownErr, errors.New("observation worker drain timed out"))
	}
	for _, retentionDone := range maintenanceDone {
		select {
		case <-retentionDone:
		case <-shutdown.Done():
			return errors.Join(shutdownErr, errors.New("observation maintenance drain timed out"))
		}
	}
	return errors.Join(err, shutdownErr)
}

func writeProgressMetrics(w io.Writer, progress observationstorage.EdgeQualityRollupWorkerProgress, err error) {
	const storageMetric = "fugue_edge_quality_rollup_progress_storage_available"
	if err != nil {
		observability.WriteGaugeMetric(w, storageMetric, "Whether persisted observation worker progress can be read.", nil, 0)
		return
	}
	observability.WriteGaugeMetric(w, storageMetric, "Whether persisted observation worker progress can be read.", nil, 1)
	owner := string(progress.Owner)
	if owner == "" {
		owner = "api-default"
	}
	observability.WriteGaugeMetric(w, "fugue_edge_quality_rollup_persisted_writer_owner", "Current durable writer identity.", map[string]string{"owner": owner}, 1)
	const watermark = "fugue_edge_quality_rollup_committed_window_end_timestamp_seconds"
	observability.WriteMetricHeader(w, watermark, "Last durably committed window end; survives worker replacement.", "gauge")
	for _, window := range []string{"5m", "30m", "6h", "24h"} {
		if at, found := progress.Watermarks[window]; found {
			observability.WriteMetricSample(w, watermark, map[string]string{"window": window}, float64(at.Unix()))
		}
	}
}
