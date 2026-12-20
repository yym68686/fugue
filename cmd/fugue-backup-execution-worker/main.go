package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"fugue/internal/backupcredential"
	"fugue/internal/backupworker"
	"fugue/internal/kubelease"
	"fugue/internal/model"
	"fugue/internal/storagemaintenance"
	"fugue/internal/store"
	"fugue/internal/store/backupexecutionpg"
	"fugue/internal/store/contract"
)

const (
	executionSlots = 4
	queueCapacity  = 1024
)

var (
	_ backupworker.ExecutionStore = (*backupexecutionpg.BackupExecutionWorker)(nil)
	_ backupworker.ScheduleStore  = (*backupexecutionpg.BackupExecutionWorker)(nil)
	_ backupworker.TargetStore    = (*backupexecutionpg.BackupExecutionWorker)(nil)
	_ interface {
		ListUnpublishedBackupRetries(context.Context, int) ([]model.BackupRun, error)
	} = (*backupexecutionpg.BackupExecutionWorker)(nil)
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func coordinationConfig() (backupworker.CoordinationConfig, error) {
	seconds := func(name string, fallback int) (time.Duration, error) {
		value := strings.TrimSpace(os.Getenv(name))
		if value == "" {
			return time.Duration(fallback) * time.Second, nil
		}
		n, err := strconv.ParseInt(value, 10, 32)
		if err != nil || n <= 0 {
			return 0, fmt.Errorf("invalid lease configuration in %s", name)
		}
		return time.Duration(n) * time.Second, nil
	}
	duration, durationErr := seconds("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_DURATION_SECONDS", 120)
	renew, renewErr := seconds("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_RENEW_SECONDS", 30)
	if err := errors.Join(durationErr, renewErr); err != nil {
		return backupworker.CoordinationConfig{}, err
	}
	cfg := backupworker.CoordinationConfig{
		LeaseName:      strings.TrimSpace(os.Getenv("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_NAME")),
		LeaseNamespace: strings.TrimSpace(os.Getenv("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_NAMESPACE")),
		LeaseDuration:  duration, RenewPeriod: renew,
	}
	if cfg.LeaseName == "" || cfg.LeaseNamespace == "" || renew >= duration {
		return backupworker.CoordinationConfig{}, errors.New("backup worker requires a configured shared Kubernetes lease and renewal interval")
	}
	return cfg, nil
}

func run(ctx context.Context) error {
	logger := log.Default()
	mode := strings.TrimSpace(os.Getenv("FUGUE_BACKUP_EXECUTION_MODE"))
	if mode != "standby" && mode != "enabled" {
		return errors.New("backup execution mode must be standby or enabled")
	}
	coordination, err := coordinationConfig()
	if err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, 8*time.Second)
	db, err := store.OpenBackupExecutionWorker(startup, os.Getenv("FUGUE_BACKUP_EXECUTION_DATABASE_URL"), os.Getenv(backupcredential.EnvKey))
	cancel()
	if err != nil {
		return err
	}
	defer db.Close()
	var source *sql.DB
	sourceDSN := strings.TrimSpace(os.Getenv("FUGUE_CONTROL_PLANE_BACKUP_SOURCE_DATABASE_URL"))
	podUID := strings.TrimSpace(os.Getenv("FUGUE_BACKUP_EXECUTION_POD_UID"))
	maintenance := strings.EqualFold(strings.TrimSpace(os.Getenv("FUGUE_BACKUP_MAINTENANCE_CAPABILITIES")), "true")
	if mode == "enabled" {
		if podUID == "" {
			return errors.New("backup execution Pod UID is required in enabled mode")
		}
		probe, done := context.WithTimeout(ctx, 8*time.Second)
		err := db.VerifyCleanupCapabilities(probe)
		if err == nil && maintenance {
			err = db.VerifyMaintenanceCapabilities(probe)
		}
		if err == nil {
			source, err = store.OpenBackupExecutionSource(probe, sourceDSN)
		}
		done()
		if err != nil {
			return err
		}
		defer source.Close()
	}
	kube, err := backupworker.NewKubernetes()
	if err != nil {
		return fmt.Errorf("initialize backup worker cluster client: %w", err)
	}
	defer kube.CloseIdleConnections()
	listener, err := net.Listen("tcp", ":9090")
	if err != nil {
		return err
	}

	ctx, stop := context.WithCancel(ctx)
	defer stop()
	queue := make(chan string, queueCapacity)
	var scheduled sync.Map
	describe := func(manifest *model.BackupManifest) {
		invariants, err := store.BackupSourceInvariants(ctx, source)
		backupworker.DescribeControlPlaneManifest(manifest, "postgres", os.Getenv("FUGUE_CONTROL_PLANE_CNPG_BACKUP_NAME"),
			strings.EqualFold(os.Getenv("FUGUE_CONTROL_PLANE_CNPG_BACKUP_ENABLED"), "true"), invariants, err)
	}
	executor, scheduler := newBackupExecution(db, kube, coordination, logger, sourceDSN, describe, func(ctx context.Context, id string) {
		if ctx.Err() != nil {
			return
		}
		if _, alreadyScheduled := scheduled.LoadOrStore(id, struct{}{}); alreadyScheduled {
			return
		}
		select {
		case queue <- id:
		default:
			// Work beyond the bounded in-memory queue stays pending in PostgreSQL.
			scheduled.Delete(id)
		}
	})
	var lastScan atomic.Int64
	health := backupHealth(ctx, db, kube, coordination, mode, &lastScan)
	server := &http.Server{Handler: health, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second,
		IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8 << 10}
	serving := make(chan error, 1)
	go func() { serving <- server.Serve(listener) }()
	var tasks sync.WaitGroup
	for range executionSlots {
		tasks.Go(func() {
			for ctx.Err() == nil {
				select {
				case <-ctx.Done():
					return
				case id := <-queue:
					if ctx.Err() == nil {
						executor.Run(ctx, id)
					}
					scheduled.Delete(id)
				}
			}
		})
	}
	if mode == "enabled" {
		if maintenance {
			tasks.Go(func() { runStorageMaintenance(ctx, db, kube, logger) })
		}
		cleanup := backupworker.Cleanup{
			Store: db, Log: logger, WithLock: db.WithCleanup,
			NewLonghornClient: func() (backupworker.LonghornCleanupClient, error) { return kube, nil },
		}
		tasks.Go(func() {
			ticker := time.NewTicker(time.Minute)
			defer ticker.Stop()
			for ctx.Err() == nil {
				cleanup.SweepDeletedArtifacts(ctx)
				cleanup.SweepFailedRunObjects(ctx)
				cleanup.SweepLonghornErrors(ctx)
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		})
		tasks.Go(func() {
			ticker := time.NewTicker(time.Minute)
			defer ticker.Stop()
			for ctx.Err() == nil {
				if scheduler.Scan(ctx) {
					probe, cancel := context.WithTimeout(ctx, 2*time.Second)
					scanned, err := db.RecordScan(probe, podUID)
					cancel()
					if err == nil {
						lastScan.Store(scanned.Unix())
					} else if ctx.Err() == nil && !errors.Is(err, contract.ErrConflict) {
						logger.Print("backup scheduler could not persist its scan")
					}
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		})
	}
	select {
	case <-ctx.Done():
	case err = <-serving:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	}
	stop()
	drained := make(chan struct{})
	go func() { tasks.Wait(); close(drained) }()
	shutdown, finish := context.WithTimeout(context.Background(), 25*time.Second)
	defer finish()
	serverErr := server.Shutdown(shutdown)
	select {
	case <-drained:
		return errors.Join(err, serverErr)
	case <-shutdown.Done():
		return errors.Join(err, serverErr, errors.New("backup execution drain timed out"))
	}
}

func runStorageMaintenance(ctx context.Context, db *backupexecutionpg.BackupExecutionWorker, kube *backupworker.Kubernetes, logger *log.Logger) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for ctx.Err() == nil {
		pass, cancel := context.WithTimeout(ctx, 4*time.Minute)
		err := db.WithBackupMaintenanceQueue(pass, func(queue backupexecutionpg.BackupMaintenanceQueue) error {
			recovery := backupworker.LonghornRecovery{
				Store: queue, OpenClient: func() (backupworker.LonghornClient, error) { return kube, nil },
				Enabled: backupworker.LonghornBackupEnabled(), Namespace: os.Getenv(backupworker.LonghornBackupNamespaceEnv),
			}
			executor := storagemaintenance.BackupExecutor{
				Store: queue, ReconcileLonghorn: recovery.Reconcile, CountCleanupCandidates: queue.CountCleanupCandidates,
			}
			runner := storagemaintenance.Runner{
				Store: queue, RunJob: executor.Run,
				WithExecution: func(_ context.Context, run func(bool) error) error { return run(true) },
			}
			return runner.Sweep(queue.Context())
		})
		cancel()
		if err != nil && ctx.Err() == nil {
			logger.Printf("backup maintenance: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func newBackupExecution(db *backupexecutionpg.BackupExecutionWorker, kube *backupworker.Kubernetes, coordination backupworker.CoordinationConfig,
	logger *log.Logger, sourceDSN string, describe func(*model.BackupManifest), dispatch func(context.Context, string)) (backupworker.Executor, backupworker.Scheduler) {
	hostname, _ := os.Hostname()
	timeout, err := time.ParseDuration(strings.TrimSpace(os.Getenv("FUGUE_BACKUP_RUN_TIMEOUT")))
	if err != nil || timeout <= 0 {
		timeout = 30 * time.Minute
	}
	targets := backupworker.Targets{Store: db}
	checks := backupworker.ClaimChecks{GetApp: db.GetApp, GetBackupPolicy: db.GetBackupPolicy}
	longhorn := backupworker.LonghornEngine{
		Store: db, NewClient: func() (backupworker.LonghornClient, error) { return kube, nil },
		ControlPlaneCluster:   os.Getenv("FUGUE_CONTROL_PLANE_POSTGRES_CLUSTER_NAME"),
		ControlPlaneNamespace: os.Getenv("FUGUE_CONTROL_PLANE_NAMESPACE"),
	}
	database := backupworker.DatabaseEngines{
		Store: db, Log: logger, AppPostgresPassword: db.BackupAppPostgresPassword, AppSnapshot: longhorn.RunApp,
		ControlPlaneSource: func() string { return sourceDSN }, DescribeControlPlane: describe,
	}
	files := backupworker.FileEngines{Store: db, ServiceSnapshot: longhorn.RunService, Log: logger, Registry: backupworker.RegistryConfig{
		PushBase: os.Getenv("FUGUE_REGISTRY_PUSH_BASE"), PullBase: os.Getenv("FUGUE_REGISTRY_PULL_BASE"),
		Mirror: os.Getenv("FUGUE_CLUSTER_JOIN_REGISTRY_ENDPOINT"), GCLeaseName: os.Getenv("FUGUE_REGISTRY_GC_LEASE_NAME"),
	}}
	workspace := backupworker.WorkspaceEngine{Store: db, Log: logger, Snapshot: db.ResolveWorkspaceSnapshot}
	engines := backupworker.Engines{Targets: targets,
		ControlPlaneDatabase: database.RunControlPlane, ControlPlaneSnapshot: longhorn.RunControlPlane, AppDatabase: database.RunApp,
		PersistentStorage: files.RunPersistentStorage, DataWorkspace: workspace.Run, Registry: files.RunRegistry,
	}
	scheduler := backupworker.Scheduler{
		Store: db, Log: logger, OwnsExecution: db.OwnsExecution, RebindTarget: targets.RebindAppDatabaseTarget,
		Execute: dispatch,
	}
	executor := backupworker.Executor{Store: db, Log: logger, Timeout: timeout, LeaseOwner: "fugue-backup-execution-worker/" + hostname,
		RecoverAfterShutdown:    true,
		CoordinationRenewPeriod: coordination.RenewPeriod, Check: checks.Check, Backup: engines.Run, LonghornResultForClaim: db.LonghornResultForClaim,
		NewCoordinationLease: func(runID string) (backupworker.CoordinationLease, error) {
			return coordination.NewLease(runID, func() (kubelease.Client, func(), error) { return kube, nil, nil },
				func(id string) (model.BackupRun, error) { return db.GetBackupRun(id, "", true) })
		},
		ScheduleRetry: func(_ context.Context, run model.BackupRun, err error) {
			if !errors.Is(err, backupworker.ErrPolicyDisabled) && !errors.Is(err, backupworker.ErrManagedPostgresSuspended) {
				scheduler.ScheduleRetry(run)
			}
		},
	}
	return executor, scheduler
}

func backupHealth(ctx context.Context, db *backupexecutionpg.BackupExecutionWorker, kube *backupworker.Kubernetes,
	coordination backupworker.CoordinationConfig, mode string, lastScan *atomic.Int64) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		probe, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		owns, err := db.OwnsExecution(probe)
		if err != nil || ctx.Err() != nil || mode == "standby" && owns {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		if _, found, err := kube.Get(probe, coordination.LeaseNamespace, coordination.LeaseName); err != nil || !found {
			http.Error(w, "backup coordination unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		probe, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		owns, err := db.OwnsExecution(probe)
		available, active := 0, 0
		if err == nil {
			available = 1
			if owns && mode == "enabled" {
				active = 1
			}
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = fmt.Fprintf(w, "fugue_backup_execution_store_available %d\nfugue_backup_execution_owns_execution %d\nfugue_backup_execution_last_scan_timestamp_seconds %d\n",
			available, active, lastScan.Load())
	})
	return mux
}
