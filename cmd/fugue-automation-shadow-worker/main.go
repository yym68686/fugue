package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"fugue/internal/automationshadow"
	"fugue/internal/model"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	addr := os.Getenv("FUGUE_AUTOMATION_WORKER_BIND_ADDR")
	if addr == "" {
		addr = ":9090"
	}
	interval := automationshadow.DefaultInterval
	if raw := os.Getenv("FUGUE_AUTOMATION_SHADOW_LOOP_INTERVAL"); raw != "" {
		var err error
		interval, err = time.ParseDuration(raw)
		if err != nil || interval <= 0 {
			log.Fatal("automation worker requires a positive interval")
		}
	}
	if err := run(ctx, addr, os.Getenv("FUGUE_AUTOMATION_WORKER_DATABASE_URL"), os.Getenv("FUGUE_AUTOMATION_WORKER_CLICKHOUSE_DSN"), interval); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, addr, databaseURL, analyticsDSN string, interval time.Duration) error {
	if strings.TrimSpace(databaseURL) == "" || strings.TrimSpace(analyticsDSN) == "" {
		return errors.New("automation worker requires dedicated PostgreSQL and ClickHouse credentials")
	}
	config, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return errors.New("invalid automation worker PostgreSQL configuration")
	}
	db := stdlib.OpenDB(*config)
	defer db.Close()
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	db.SetConnMaxIdleTime(time.Minute)
	scheduler := automationshadow.PostgresScheduler{DB: db}
	evidence, err := automationshadow.NewClickHouseEvidence(analyticsDSN)
	if err != nil {
		return err
	}
	checkInputs := func(ctx context.Context) error {
		if _, err := automationshadow.ReadPostgresShadowGate(ctx, db); err != nil {
			return errors.New("automation gate input unavailable")
		}
		return evidence.CheckAccess(ctx)
	}
	var leader atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		check, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()
		if ctx.Err() != nil || scheduler.CheckCapabilities(check) != nil || checkInputs(check) != nil {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		check, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		ownsWriter, err := scheduler.OwnsWriter(check)
		progress, progressErr := scheduler.ReadProgress(check)
		if err != nil || progressErr != nil {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			OwnsWriter bool `json:"owns_writer"`
			Leader     bool `json:"leader"`
			automationshadow.Progress
		}{ownsWriter, leader.Load(), progress})
	})

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	serving := make(chan error, 1)
	go func() { serving <- server.Serve(listener) }()
	worker, stopWorker := context.WithCancel(ctx)
	defer stopWorker()
	done := make(chan struct{})
	policies := automationshadow.PostgresPolicies{DB: db}
	apps := automationshadow.PostgresApps{DB: db}
	runner := automationshadow.Runner{
		Evaluator: automationshadow.Evaluator{Interval: interval},
		SetLeader: leader.Store,
		CheckWorkerInputs: func(ctx context.Context) error {
			if err := scheduler.CheckCapabilities(ctx); err != nil {
				return err
			}
			return checkInputs(ctx)
		},
		RecordLeadershipError: func(error) {
			log.Print("automation shadow leadership unavailable, retrying")
		},
		RecordRun: func(_ time.Time, elapsed time.Duration, summary automationshadow.RunSummary, err error) {
			log.Printf("automation shadow pass: elapsed=%s shadow_policies=%d evaluations=%d intents=%d dispatches=%d evaluation_errors=%d success=%t",
				elapsed.Round(time.Millisecond), summary.ShadowPolicies, summary.Evaluations, summary.IntentsCreated,
				summary.DispatchesCreated, summary.Errors, err == nil)
		},
	}
	go func() {
		defer close(done)
		runner.RunWorker(worker, scheduler, func(session automationshadow.PostgresShadowSession) automationshadow.Evaluator {
			return automationshadow.Evaluator{
				Interval: interval, Policies: policies, ReadApp: apps.ReadApp, QueryOutcomes: evidence.RequestOutcomes,
				PersistIntent: session.AppendIntent,
				PrepareDispatch: func(intent model.AutomationActionIntent, layer string) (model.AutomationActionDispatch, bool, error) {
					dispatcher := automationshadow.Dispatcher{
						Store: automationshadow.PostgresDispatches{Session: session, Context: worker, ObservationLayer: layer},
						GatePolicies: func() ([]model.GatePolicy, error) {
							policy, err := session.ReadGate(worker)
							return []model.GatePolicy{policy}, err
						},
					}
					return dispatcher.Prepare(intent, layer)
				},
			}
		})
	}()
	select {
	case <-ctx.Done():
	case err = <-serving:
	}
	stopWorker()
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	shutdownErr := server.Shutdown(shutdown)
	select {
	case <-done:
	case <-shutdown.Done():
		return errors.Join(shutdownErr, errors.New("automation shadow worker drain timed out"))
	}
	return errors.Join(err, shutdownErr)
}
