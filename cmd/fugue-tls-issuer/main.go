package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"fugue/internal/store"
	"fugue/internal/tlsissuer"
)

func main() {
	recoverHost := flag.String("recover-host", "", "hostname with a held order")
	recoverOrder := flag.String("recover-order", "", "exact existing order URI reported by its certificate authority")
	flag.Parse()
	if flag.NArg() != 0 || (*recoverHost == "") != (*recoverOrder == "") {
		log.Fatal("provide both TLS order recovery flags, or start the normal worker")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	dsn := os.Getenv("FUGUE_TLS_ISSUER_DATABASE_URL")
	if *recoverHost != "" {
		if err := recoverHeldOrder(ctx, dsn, *recoverHost, *recoverOrder); err != nil {
			log.Fatal(err)
		}
		log.Print("TLS order recovery committed")
		return
	}
	if err := run(ctx, dsn, log.Default()); err != nil {
		log.Fatal(err)
	}
}

func recoverHeldOrder(ctx context.Context, dsn, host, uri string) error {
	ctx, stop := context.WithTimeout(ctx, 45*time.Second)
	defer stop()
	worker, err := tlsissuer.OpenPostgresWorker(ctx, dsn)
	if err != nil {
		return err
	}
	defer worker.Close()
	if err := tlsissuer.RecoverWorkerOrder(ctx, worker, host, uri); err != nil {
		return errors.New("TLS order recovery could not verify the held order with the existing account")
	}
	return nil
}

func run(ctx context.Context, dsn string, logger *log.Logger) error {
	startup, cancel := context.WithTimeout(ctx, 8*time.Second)
	worker, err := tlsissuer.OpenPostgresWorker(startup, dsn)
	cancel()
	if err != nil {
		return err
	}
	defer worker.Close()
	listener, err := net.Listen("tcp", ":9090")
	if err != nil {
		return err
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	var entered, completed atomic.Int64
	server := &http.Server{Handler: health(ctx, worker, &entered, &completed), ReadHeaderTimeout: 3 * time.Second,
		WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8 << 10}
	serving := make(chan error, 1)
	go func() { serving <- server.Serve(listener) }()
	done := make(chan struct{})
	go func() {
		defer close(done)
		tlsissuer.RunWorker(ctx, worker, logger.Printf,
			func() { entered.Store(time.Now().Unix()) }, func() { completed.Store(time.Now().Unix()) })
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
		return errors.Join(err, serverErr, errors.New("TLS issuer drain timed out"))
	}
}

func health(ctx context.Context, worker *tlsissuer.PostgresWorker, entered, completed *atomic.Int64) http.Handler {
	check := func(request *http.Request) (store.TLSIssuanceWriter, bool) {
		if ctx.Err() != nil {
			return "", false
		}
		probe, cancel := context.WithTimeout(request.Context(), 2*time.Second)
		defer cancel()
		owner, err := worker.ReadTLSIssuanceWriter(probe)
		return owner, err == nil
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if _, ok := check(r); !ok {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		owner, ok := check(r)
		if !ok {
			_, _ = w.Write([]byte("fugue_tls_issuer_store_available 0\n"))
			return
		}
		active := 0
		if owner == store.TLSIssuanceWorkerWriter {
			active = 1
		}
		_, _ = fmt.Fprintf(w, "fugue_tls_issuer_store_available 1\nfugue_tls_issuer_owns_execution %d\nfugue_tls_issuer_last_active_pass_timestamp_seconds %d\nfugue_tls_issuer_last_completed_pass_timestamp_seconds %d\n",
			active, entered.Load(), completed.Load())
	})
	return mux
}
