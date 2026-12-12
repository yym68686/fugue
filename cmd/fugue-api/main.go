package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"fugue/internal/api"
	"fugue/internal/auth"
	"fugue/internal/backupcredential"
	"fugue/internal/config"
	"fugue/internal/edgeauthkey"
	"fugue/internal/inputhistory"
	"fugue/internal/kubeauth"
	"fugue/internal/livediagnostics"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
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
	cfg := config.APIFromEnv()
	if len(os.Args) > 1 && os.Args[1] == "install-route-recovery-projection" {
		if err := runAuthorizedRouteRecoveryProjectionInstaller(os.Getenv("FUGUE_ROUTE_RECOVERY_INSTALL_DATABASE_URL"),
			os.Args[2:], os.Stdin, os.Stdout); err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "authorize-route-recovery-projection" {
		if err := runRouteRecoveryProjectionAuthorizer(cfg, os.Getenv("FUGUE_EDGE_CAPACITY_OBSERVER"),
			os.Getenv("FUGUE_ROUTE_RECOVERY_AUTHORIZATION_DATABASE_URL"), os.Getenv("FUGUE_ROUTE_RECOVERY_PROJECTION_PUBLIC_KEY"),
			os.Args[2:], os.Stdin, os.Stdout); err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "sign-route-recovery-projection" {
		if err := runRouteRecoveryProjectionSigner(cfg, os.Getenv("FUGUE_EDGE_CAPACITY_OBSERVER"),
			os.Args[2:], os.Stdin, os.Stdout); err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "route-recovery-baseline" {
		if len(os.Args) != 2 {
			log.Fatal("route-recovery-baseline does not take arguments")
		}
		if err := runRouteRecoveryBaseline(cfg, os.Getenv("FUGUE_EDGE_CAPACITY_OBSERVER"),
			os.Getenv("FUGUE_ROUTE_RECOVERY_CHECKPOINT"), os.Stdout); err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "backfill-backup-credentials" {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		count, err := store.BackfillBackupCredentials(ctx, cfg.DatabaseURL, os.Getenv(backupcredential.EnvKey), 20)
		if err != nil {
			log.Fatal("backup credential backfill failed")
		}
		fmt.Println(count)
		return
	}
	if len(os.Args) == 2 && (os.Args[1] == "sign-edge-activation" || os.Args[1] == "sign-edge-remediation") {
		if err := runEdgeActivationSigner(os.Args[1], cfg.EdgeActivationPlanSigningProjectionDir); err != nil {
			fmt.Fprintln(os.Stderr, "edge activation signing failed")
			os.Exit(1)
		}
		return
	}
	keySnapshot, err := edgeauthkey.Load(cfg.EdgeActivationPlanSigningProjectionDir)
	if err == nil {
		cfg.EdgeActivationPlanSigningKey = keySnapshot.Key
		cfg.EdgeActivationPlanSigningKeyID = keySnapshot.KeyID
		cfg.EdgeActivationPlanSigningKeyGeneration = keySnapshot.Generation
	}
	logger := log.Default()
	workers, err := api.ParseWorkerFrontBindings(os.Getenv("FUGUE_WORKER_FRONT_BINDINGS"))
	if err != nil {
		logger.Fatal(err)
	}
	restore, err := platformconfig.ParseHostedDeclarationRestorePlan(os.Getenv("FUGUE_HOSTED_DNS_DECLARATION_RESTORE"))
	if err != nil {
		logger.Fatal(err)
	}
	store := store.New(cfg.DatabaseURL)
	switch os.Getenv("FUGUE_REQUIRE_PLATFORM_PRODUCER_WRITER_FENCE") {
	case "true":
		store.ConfigurePlatformProducerWriterFence(true)
	case "", "false": // Compatible rollout; no custody change yet.
	default:
		logger.Fatal("FUGUE_REQUIRE_PLATFORM_PRODUCER_WRITER_FENCE must be true or false")
	}
	switch os.Getenv("FUGUE_EDGE_CAPACITY_OBSERVER") {
	case "", "internal", "external":
	default:
		logger.Fatal("FUGUE_EDGE_CAPACITY_OBSERVER must be empty, internal or external")
	}
	switch os.Getenv("FUGUE_ROUTE_RECOVERY_CHECKPOINT") {
	case "fenced":
		if os.Getenv("FUGUE_EDGE_CAPACITY_OBSERVER") != "external" {
			logger.Fatal("fenced route recovery requires the independent external capacity observer")
		}
		if err := store.ConfigurePlatformRouteRecoveryCheckpoint(); err != nil {
			logger.Fatal("fenced route recovery requires FUGUE_REQUIRE_PLATFORM_PRODUCER_WRITER_FENCE=true")
		}
	case "": // Do not activate without the declared database capability.
	default:
		logger.Fatal("FUGUE_ROUTE_RECOVERY_CHECKPOINT must be empty or fenced")
	}
	store.ConfigureDataBlobDir(os.Getenv("FUGUE_DATA_BLOB_DIR"))
	if err := store.ConfigureBackupCredentials(os.Getenv(backupcredential.EnvKey)); err != nil {
		logger.Fatalf("configure backup credentials: %v", err)
	}
	if err := store.Init(); err != nil {
		logger.Fatalf("init store: %v", err)
	}
	store.ConfigureDatabasePool(cfg.DatabaseMaxIdleConnections, cfg.DatabaseConnectionMaxIdleTime)
	store.ConfigureSSHIdentityKeyFile(cfg.SSHIdentityKeyringFile)

	isolatedFilesystem, err := api.LoadIsolatedFilesystemExecutor(os.Getenv("FUGUE_FILESYSTEM_HELPER_PATH"))
	if err != nil {
		logger.Fatalf("load isolated filesystem helper: %v", err)
	}
	if isolatedFilesystem != nil {
		logger.Printf("isolated app filesystem executor enabled")
	}

	authenticator := auth.New(store, cfg.BootstrapAdminKey)
	authenticator.WorkloadIdentitySigningKey = cfg.WorkloadIdentitySigningKey
	authenticator.PlatformComponentIdentityKeyring = platformComponentIdentityKeyringFromEnv()
	authenticator.EdgeRouteIntentIdentityKeyring = edgeRouteIntentIdentityKeyringFromEnv()

	server := api.NewServer(store, authenticator, logger, api.ServerConfig{
		WorkerFrontBindings:             workers,
		HostedDeclarationRestore:        restore,
		BackupInventory:                 api.BackupInventoryConfigFromEnv(),
		EmbeddedBackupExecution:         cfg.EmbeddedBackupExecution,
		ExternalBackupMaintenance:       cfg.ExternalBackupMaintenance,
		DatabaseURL:                     cfg.DatabaseURL,
		ObjectStorageUsageTimeout:       cfg.ObjectStorageUsageTimeout,
		ControlPlaneNamespace:           cfg.ControlPlaneNamespace,
		ControlPlaneReleaseInstance:     cfg.ControlPlaneReleaseInstance,
		ControlPlanePostgresClusterName: cfg.ControlPlanePostgresClusterName,
		BackupCoordination: api.BackupCoordinationConfig{
			LeaseName:      cfg.BackupCoordination.LeaseName,
			LeaseNamespace: cfg.BackupCoordination.LeaseNamespace,
			LeaseDuration:  cfg.BackupCoordination.LeaseDuration,
			RenewPeriod:    cfg.BackupCoordination.RenewPeriod,
		},
		ControlPlaneCNPGBackupEnabled:          cfg.ControlPlaneCNPGBackupEnabled,
		ControlPlaneCNPGBackupName:             cfg.ControlPlaneCNPGBackupName,
		RegistryGCLeaseName:                    cfg.RegistryGCLeaseName,
		ControlPlaneGitHubRepository:           cfg.ControlPlaneGitHubRepository,
		ControlPlaneGitHubWorkflow:             cfg.ControlPlaneGitHubWorkflow,
		ControlPlaneGitHubAPIURL:               cfg.ControlPlaneGitHubAPIURL,
		ControlPlaneGitHubToken:                cfg.ControlPlaneGitHubToken,
		AppBaseDomain:                          cfg.AppBaseDomain,
		APIPublicDomain:                        cfg.APIPublicDomain,
		SSHPublicHost:                          cfg.SSHPublicHost,
		SSHPublicPortStart:                     cfg.SSHPublicPortStart,
		SSHPublicPortEnd:                       cfg.SSHPublicPortEnd,
		DNSStaticRecordsJSON:                   cfg.DNSStaticRecordsJSON,
		DNSNameservers:                         cfg.DNSNameservers,
		DNSRouteAAnswerIPs:                     cfg.DNSRouteAAnswerIPs,
		DNSBundleTTL:                           cfg.DNSBundleTTL,
		EdgeAuthorityServicesJSON:              cfg.EdgeAuthorityServicesJSON,
		PlatformRoutesJSON:                     cfg.PlatformRoutesJSON,
		CompilerInputOmitOriginal:              cfg.CompilerInputOmitOriginal,
		EdgeQualityRankingMode:                 cfg.EdgeQualityRankingMode,
		AppSafeZeroDowntimePublicEnabled:       cfg.AppSafeZeroDowntimePublicEnabled,
		ImageStoreMode:                         cfg.ImageStoreMode,
		RegistryPushBase:                       cfg.RegistryPushBase,
		RegistryPullBase:                       cfg.RegistryPullBase,
		ClusterJoinRegistryEndpoint:            cfg.ClusterJoinRegistryEndpoint,
		MovableRWOStorageClass:                 cfg.MovableRWOStorageClass,
		ManagedPostgresStorageClass:            cfg.ManagedPostgresStorageClass,
		ClusterJoinServer:                      cfg.ClusterJoinServer,
		ClusterJoinServerFallbacks:             cfg.ClusterJoinServerFallbacks,
		ClusterJoinCAHash:                      cfg.ClusterJoinCAHash,
		ClusterJoinBootstrapTokenTTL:           cfg.ClusterJoinBootstrapTokenTTL,
		ClusterJoinK3SVersion:                  cfg.ClusterJoinK3SVersion,
		ClusterJoinMeshProvider:                cfg.ClusterJoinMeshProvider,
		ClusterJoinMeshLoginServer:             cfg.ClusterJoinMeshLoginServer,
		ClusterJoinMeshAuthKey:                 cfg.ClusterJoinMeshAuthKey,
		BundleSigningKey:                       cfg.BundleSigningKey,
		BundleSigningKeyID:                     cfg.BundleSigningKeyID,
		BundleSigningPreviousKey:               cfg.BundleSigningPreviousKey,
		BundleSigningPreviousKeyID:             cfg.BundleSigningPreviousKeyID,
		BundleRevokedKeyIDs:                    cfg.BundleRevokedKeyIDs,
		HeartbeatAuditKeyring:                  platformConsumerHeartbeatAuditKeyringFromEnv(),
		BundleValidFor:                         cfg.BundleValidFor,
		EdgeActivationPlanSigningKey:           cfg.EdgeActivationPlanSigningKey,
		EdgeActivationPlanSigningKeyID:         cfg.EdgeActivationPlanSigningKeyID,
		EdgeActivationPlanSigningKeyGeneration: cfg.EdgeActivationPlanSigningKeyGeneration,
		EdgeActivationPlanSigningProjectionDir: cfg.EdgeActivationPlanSigningProjectionDir,
		AgentEdgeSigningKeyFile:                cfg.AgentEdgeSigningKeyFile,
		ImportWorkDir:                          cfg.ImportWorkDir,
		AutomationShadowLoop: api.AutomationShadowLoopConfig{
			Enabled:  cfg.AutomationShadowLoopEnabled,
			Interval: cfg.AutomationShadowLoopInterval,
		},
		Observability:              cfg.Observability,
		IsolatedFilesystemExecutor: isolatedFilesystem,
	})
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	storagePolicyPath := os.Getenv("FUGUE_STORAGE_POLICY_FILE")
	go store.RunStoragePolicy(ctx, storagePolicyPath)
	defer stop()
	billingStatementsReady := false
	go store.RunBillingStatementWarmer(ctx, min(cfg.DatabaseBillingWarmConnections, cfg.DatabaseMaxIdleConnections), func(err error) {
		if err != nil && ctx.Err() == nil {
			// Database errors may contain SQL or connection details.
			logger.Printf("billing statement preparation failed; normal queries remain available")
		}
		if err == nil && !billingStatementsReady {
			logger.Printf("billing statement preparation ready connections=%d", min(cfg.DatabaseBillingWarmConnections, cfg.DatabaseMaxIdleConnections))
		}
		billingStatementsReady = err == nil
	})
	if err := livediagnostics.StartRuntimeEndpoint(ctx, "api"); err != nil {
		logger.Printf("live diagnostics runtime endpoint unavailable: %v", err)
	}
	storageObservation := func(ctx context.Context) (any, error) {
		return store.StorageObservation(ctx, storagePolicyPath)
	}
	if err := runtimeobservation.Start(ctx, "api", map[string]runtimeobservation.Provider{"storage": storageObservation, "database": runtimeobservation.DatabaseObservations.Snapshot, "http-client": kubeauth.HTTPObservations.Snapshot, "operations": server.OperationSnapshot, "producer-runtime": server.ProducerRuntimeObservation}); err != nil {
		logger.Printf("runtime observations unavailable: %v", err)
	}
	warmersDone := server.StartBackgroundWarmers(ctx)
	go server.StartBackgroundPassiveASN(ctx)
	go server.StartBackgroundPlatformConfiguration(ctx)
	go server.StartBackgroundOriginServiceCleanup(ctx)
	go server.StartBackgroundAppTrafficShadow(ctx, cfg.DatabaseURL)
	go server.StartBackgroundNodeParticipation(ctx, os.Getenv("FUGUE_AUTOMATIC_NODE_PARTICIPATION_POLICY"), cfg.BindAddr, cfg.BootstrapAdminKey)
	go server.StartBackgroundStorageMaintenance(ctx)
	if cfg.EmbeddedBackupExecution {
		go server.StartEmbeddedBackupExecution(ctx)
	}
	go server.StartBackgroundMetrics(ctx)
	go server.StartBackgroundAutomationShadowLoop(ctx)

	var metricsServer *http.Server
	if cfg.MetricsBindAddr != "" {
		metricsServer = &http.Server{
			Addr:              cfg.MetricsBindAddr,
			Handler:           server.MetricsHandler(),
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			logger.Printf("fugue-api metrics listening on %s", cfg.MetricsBindAddr)
			if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Fatalf("metrics listen and serve: %v", err)
			}
		}()
	}

	httpServer := newAPIHTTPServer(cfg.BindAddr, server.Handler())
	edgeControlTLSConfig, err := edgeControlRouteIntentTLSConfigFromEnv(os.Getenv)
	if err != nil {
		logger.Fatalf("configure edge-control RouteIntent TLS: %v", err)
	}
	edgeControlTLSServer, edgeControlTLSListener, err := newEdgeControlRouteIntentTLSServer(edgeControlTLSConfig, server.Handler())
	if err != nil {
		logger.Fatalf("configure edge-control RouteIntent TLS listener: %v", err)
	}
	if edgeControlTLSServer != nil {
		go func() {
			logger.Printf("fugue-api edge-control RouteIntent TLS listening on %s", edgeControlTLSConfig.BindAddr)
			if err := edgeControlTLSServer.Serve(edgeControlTLSListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Fatalf("edge-control RouteIntent TLS serve: %v", err)
			}
		}()
	}

	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		server.SetReady(false)
		if cfg.ShutdownDrainDelay > 0 {
			time.Sleep(cfg.ShutdownDrainDelay)
		}
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
			logger.Printf("shutdown error: %v", err)
		}
		if metricsServer != nil {
			if err := metricsServer.Shutdown(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
				logger.Printf("metrics shutdown error: %v", err)
			}
		}
		if edgeControlTLSServer != nil {
			if err := edgeControlTLSServer.Shutdown(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
				logger.Printf("edge-control RouteIntent TLS shutdown error: %v", err)
			}
		}
		// Workers share the HTTP shutdown deadline; waiting here must not
		// start another full timeout after the Kubernetes grace budget.
		select {
		case <-warmersDone:
		case <-shutdownCtx.Done():
			logger.Printf("background warmer shutdown deadline exceeded")
		}
	}()

	logger.Printf("fugue-api listening on %s", cfg.BindAddr)
	if err := serveUntilShutdownCompletes(func() error { return serveAPIHTTP(httpServer) }, shutdownDone); err != nil {
		logger.Fatalf("listen and serve: %v", err)
	}
}

func runEdgeActivationSigner(mode, projectionDirectory string) error {
	snapshot, err := edgeauthkey.Load(projectionDirectory)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(io.LimitReader(os.Stdin, 1<<20))
	decoder.DisallowUnknownFields()
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetEscapeHTML(false)
	switch mode {
	case "sign-edge-activation":
		var request model.EdgeActivationAdvance
		if err := decoder.Decode(&request); err != nil {
			return err
		}
		if err := ensureSignerEOF(decoder); err != nil {
			return err
		}
		if err := api.SignEdgeActivationAdvance(&request, snapshot.Key, snapshot.KeyID, snapshot.Generation, request.Authorization.RunnerObservedSecretUID, request.Authorization.RunnerObservedSecretVersion); err != nil {
			return err
		}
		return encoder.Encode(request)
	case "sign-edge-remediation":
		var request model.EdgeRemediationAdvance
		if err := decoder.Decode(&request); err != nil {
			return err
		}
		if err := ensureSignerEOF(decoder); err != nil {
			return err
		}
		if err := api.SignEdgeRemediationAdvance(&request, snapshot.Key, snapshot.KeyID, snapshot.Generation, request.Authorization.RunnerObservedSecretUID, request.Authorization.RunnerObservedSecretVersion); err != nil {
			return err
		}
		return encoder.Encode(request)
	default:
		return errors.New("unsupported edge activation signing command")
	}
}

func ensureSignerEOF(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("edge activation signing input has multiple documents")
		}
		return err
	}
	return nil
}
