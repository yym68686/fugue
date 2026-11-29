package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"fugue/internal/backupcredential"
	"fugue/internal/backupinventory"
	"fugue/internal/backupusage/inventoryscan"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Getenv("FUGUE_BACKUP_INVENTORY_DATABASE_URL"), os.Getenv(backupcredential.EnvKey)); err != nil {
		log.Fatal(err)
	}
}

type standbyObservation struct {
	at       int64
	backends int
}

func run(ctx context.Context, dsn, key string) error {
	startup, cancel := context.WithTimeout(ctx, 8*time.Second)
	db, err := backupinventory.OpenWorkerStore(startup, dsn, key)
	cancel()
	if err != nil {
		return err
	}
	defer db.Close()
	listener, err := net.Listen("tcp", ":9090")
	if err != nil {
		return err
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	var standby atomic.Pointer[standbyObservation]
	server := &http.Server{Handler: health(ctx, db, &standby), ReadHeaderTimeout: 3 * time.Second,
		WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8 << 10}
	serving := make(chan error, 1)
	go func() { serving <- server.Serve(listener) }()
	done := make(chan struct{})
	go func() {
		defer close(done)
		runInventory(ctx, db, &standby)
	}()
	select {
	case <-ctx.Done():
	case err = <-serving:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	}
	stop()
	shutdown, finish := context.WithTimeout(context.Background(), 15*time.Second)
	defer finish()
	serverErr := server.Shutdown(shutdown)
	select {
	case <-done:
		return errors.Join(err, serverErr)
	case <-shutdown.Done():
		return errors.Join(err, serverErr, errors.New("backup inventory drain timed out"))
	}
}

func runInventory(ctx context.Context, db *backupinventory.WorkerStore, standby *atomic.Pointer[standbyObservation]) {
	var nextProbe time.Time
	for ctx.Err() == nil {
		probe, cancel := context.WithTimeout(ctx, 2*time.Second)
		owner, err := db.Owner(probe)
		cancel()
		if err == nil && owner == "worker" {
			backupinventory.NewWorker(db, inventoryscan.ConfigFromEnv(), time.Hour).Run(ctx, func(error) {
				log.Print("backup inventory pass failed; retained the last committed checkpoint")
			})
			return
		}
		if err == nil && !time.Now().Before(nextProbe) {
			probe, cancel := context.WithTimeout(ctx, 25*time.Second)
			count, err := backupinventory.VerifyWorkerBackends(probe, db)
			cancel()
			if err == nil {
				standby.Store(&standbyObservation{at: time.Now().Unix(), backends: count})
				nextProbe = time.Now().Add(time.Minute)
			} else if ctx.Err() == nil {
				standby.Store(nil)
				log.Print("backup inventory standby could not list every configured backend")
			}
		}
		timer := time.NewTimer(10 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

func health(ctx context.Context, db *backupinventory.WorkerStore, standby *atomic.Pointer[standbyObservation]) http.Handler {
	owner := func(r *http.Request) (string, error) {
		probe, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return db.Owner(probe)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if _, err := owner(r); err != nil {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		value, err := owner(r)
		if err != nil {
			_, _ = w.Write([]byte("fugue_backup_inventory_store_available 0\n"))
			return
		}
		active := 0
		if value == "worker" {
			active = 1
		}
		var observation standbyObservation
		if previous := standby.Load(); previous != nil {
			observation = *previous
		}
		_, _ = fmt.Fprintf(w, "fugue_backup_inventory_store_available 1\nfugue_backup_inventory_owns_execution %d\nfugue_backup_inventory_last_standby_timestamp_seconds %d\nfugue_backup_inventory_standby_backends %d\nfugue_backup_inventory_last_commit_timestamp_seconds %d\n",
			active, observation.at, observation.backends, db.LastCommit())
	})
	return mux
}
