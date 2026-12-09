package config

import (
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestAPIDatabaseIdlePoolConfiguration(t *testing.T) {
	t.Setenv("FUGUE_DATABASE_MAX_IDLE_CONNECTIONS", "")
	t.Setenv("FUGUE_DATABASE_CONNECTION_MAX_IDLE_TIME", "")
	t.Setenv("FUGUE_DATABASE_BILLING_WARM_CONNECTIONS", "")
	defaults := APIFromEnv()
	testkit.Require(t, !(defaults.DatabaseMaxIdleConnections != 16 || defaults.DatabaseConnectionMaxIdleTime != 5*time.Minute), "unexpected database idle pool defaults")
	testkit.Require(t, defaults.DatabaseBillingWarmConnections == 4, "unexpected statement preparation default")
	t.Setenv("FUGUE_DATABASE_MAX_IDLE_CONNECTIONS", "2")
	t.Setenv("FUGUE_DATABASE_CONNECTION_MAX_IDLE_TIME", "30s")
	t.Setenv("FUGUE_DATABASE_BILLING_WARM_CONNECTIONS", "0")
	override := APIFromEnv()
	testkit.Require(t, !(override.DatabaseMaxIdleConnections != 2 || override.DatabaseConnectionMaxIdleTime != 30*time.Second), "database idle pool overrides were ignored")
	testkit.Require(t, override.DatabaseBillingWarmConnections == 0, "statement preparation cannot be disabled independently")
}

func TestAPIFromEnvEmbeddedBackupExecution(t *testing.T) {
	t.Setenv("FUGUE_EMBEDDED_BACKUP_EXECUTION", "")
	testkit.Require(t, APIFromEnv().EmbeddedBackupExecution, "installations without an external worker must retain the embedded executor")
	t.Setenv("FUGUE_EMBEDDED_BACKUP_EXECUTION", "false")
	testkit.Require(t, !APIFromEnv().EmbeddedBackupExecution, "an explicit false must disable the embedded executor")
}

func TestAPIFromEnvExternalBackupMaintenance(t *testing.T) {
	t.Setenv("FUGUE_EXTERNAL_BACKUP_MAINTENANCE", "")
	testkit.Require(t, !APIFromEnv().ExternalBackupMaintenance, "standalone installations must retain embedded maintenance by default")
	t.Setenv("FUGUE_EXTERNAL_BACKUP_MAINTENANCE", "true")
	testkit.Require(t, APIFromEnv().ExternalBackupMaintenance, "an external maintenance worker must be selectable independently")
}

func TestAPIFromEnvObjectStorageUsageTimeout(t *testing.T) {
	t.Setenv("FUGUE_OBJECT_STORAGE_USAGE_TIMEOUT", "3m")
	cfg := APIFromEnv()
	testkit.Requiref(t, cfg.ObjectStorageUsageTimeout == 3*time.Minute, "expected object storage usage timeout 3m, got %s", cfg.ObjectStorageUsageTimeout)
}

func TestEdgeWorkloadIdentityCannotBeInjectedThroughEnvironment(t *testing.T) {
	t.Setenv("FUGUE_EDGE_SLOT", "forged-slot")
	t.Setenv("FUGUE_EDGE_ID", "forged-edge")
	t.Setenv("FUGUE_EDGE_GROUP_ID", "forged-group")
	t.Setenv("FUGUE_EDGE_INSTANCE_UID", "forged-uid")
	t.Setenv("FUGUE_EDGE_RELEASE_EPOCH", "forged-epoch")
	cfg := EdgeFromEnv()
	testkit.Requiref(t, !(cfg.EdgeID == "forged-edge" || cfg.EdgeGroupID == "forged-group" || cfg.EdgeSlot == "forged-slot" || cfg.EdgeInstanceUID == "forged-uid" || cfg.EdgeReleaseEpoch == "forged-epoch"), "edge workload identity must come only from the read-only Downward API volume: %+v", cfg)
}

func TestDNSFromEnvDefaultsEdgeHealthProbeEnabled(t *testing.T) {
	t.Setenv("FUGUE_DNS_EDGE_HEALTH_PROBE_ENABLED", "")
	t.Setenv("FUGUE_DNS_EDGE_HEALTH_PROBE_PATHS_JSON", "")

	cfg := DNSFromEnv()
	testkit.Require(t, cfg.EdgeHealthProbeEnabled, "expected DNS edge health probe to default enabled")
	testkit.Requiref(t, cfg.EdgeHealthProbePathsJSON == "", "expected edge health probes to default to TCP-only mode, got path %q", cfg.EdgeHealthProbePathsJSON)
}

func TestDNSFromEnvAllowsDisablingEdgeHealthProbe(t *testing.T) {
	t.Setenv("FUGUE_DNS_EDGE_HEALTH_PROBE_ENABLED", "false")

	cfg := DNSFromEnv()
	testkit.Require(t, !cfg.EdgeHealthProbeEnabled, "expected explicit env value to disable DNS edge health probe")
}

func TestObservabilityFromEnvDefaultsToDisabledTwentyFourHourRetention(t *testing.T) {
	for _, key := range []string{
		"FUGUE_OBSERVABILITY_ENABLED",
		"FUGUE_OBSERVABILITY_RETENTION",
		"FUGUE_OBSERVABILITY_METRICS_REMOTE_WRITE_URL",
		"FUGUE_OBSERVABILITY_METRICS_QUERY_URL",
		"FUGUE_OBSERVABILITY_LOKI_URL",
		"FUGUE_OBSERVABILITY_CLICKHOUSE_DSN",
		"FUGUE_OBSERVABILITY_OTLP_ENDPOINT",
		"FUGUE_OBSERVABILITY_RUNTIME_LOG_PATHS",
		"FUGUE_OBSERVABILITY_PROMETHEUS_SCRAPE_URLS",
		"FUGUE_OBSERVABILITY_KUBERNETES_LOGS_ENABLED",
		"FUGUE_OBSERVABILITY_KUBERNETES_LOG_NAMESPACES",
		"FUGUE_OBSERVABILITY_KUBERNETES_LOG_NAMESPACE_PREFIXES",
		"FUGUE_OBSERVABILITY_KUBERNETES_LOG_LABEL_SELECTOR",
		"FUGUE_OBSERVABILITY_CLICKHOUSE_QUERY_MAX_PAYLOAD_BYTES",
		"FUGUE_OBSERVABILITY_COMPONENT",
	} {
		t.Setenv(key, "")
	}

	cfg := ObservabilityFromEnv()
	testkit.Require(t, !cfg.Enabled, "expected observability to be disabled by default")
	testkit.Requiref(t, cfg.Retention == 24*time.Hour, "expected 24h retention, got %s", cfg.Retention)
	if cfg.HasExporters() {
		t.Fatalf("expected no exporters by default, got %+v", cfg.Exporters())
	}
}

func TestObservabilityFromEnvReadsExporterConfiguration(t *testing.T) {
	t.Setenv("FUGUE_OBSERVABILITY_ENABLED", "true")
	t.Setenv("FUGUE_OBSERVABILITY_RETENTION", "2h")
	t.Setenv("FUGUE_OBSERVABILITY_METRICS_REMOTE_WRITE_URL", "https://metrics.example.test/api/v1/write")
	t.Setenv("FUGUE_OBSERVABILITY_METRICS_QUERY_URL", "https://metrics.example.test/api/v1/query")
	t.Setenv("FUGUE_OBSERVABILITY_LOKI_URL", "https://loki.example.test")
	t.Setenv("FUGUE_OBSERVABILITY_CLICKHOUSE_DSN", "clickhouse://user:secret@example.test/fugue")
	t.Setenv("FUGUE_OBSERVABILITY_OTLP_ENDPOINT", "otel.example.test:4317")
	t.Setenv("FUGUE_OBSERVABILITY_RUNTIME_LOG_PATHS", "/var/log/pods/app.log,/var/log/pods/app.log")
	t.Setenv("FUGUE_OBSERVABILITY_PROMETHEUS_SCRAPE_URLS", "http://127.0.0.1:9100/metrics")
	t.Setenv("FUGUE_OBSERVABILITY_KUBERNETES_LOGS_ENABLED", "true")
	t.Setenv("FUGUE_OBSERVABILITY_KUBERNETES_LOG_NAMESPACES", "fugue-system,fg-tenant")
	t.Setenv("FUGUE_OBSERVABILITY_KUBERNETES_LOG_NAMESPACE_PREFIXES", "fg-")
	t.Setenv("FUGUE_OBSERVABILITY_KUBERNETES_LOG_LABEL_SELECTOR", "app.kubernetes.io/managed-by=fugue")
	t.Setenv("FUGUE_OBSERVABILITY_KUBERNETES_LOG_POLL_INTERVAL", "7s")
	t.Setenv("FUGUE_OBSERVABILITY_KUBERNETES_LOG_QPS", "12.5")
	t.Setenv("FUGUE_OBSERVABILITY_KUBERNETES_LOG_BURST", "25")
	t.Setenv("FUGUE_OBSERVABILITY_KUBERNETES_LOG_TAIL_LINES", "33")
	t.Setenv("FUGUE_OBSERVABILITY_KUBERNETES_LOG_MAX_LINE_BYTES", "2097152")
	t.Setenv("FUGUE_OBSERVABILITY_KUBERNETES_LOG_MAX_PODS", "44")
	t.Setenv("FUGUE_OBSERVABILITY_KUBERNETES_LOG_MAX_LINES_PER_CYCLE", "55")
	t.Setenv("FUGUE_OBSERVABILITY_QUEUE_SIZE", "66")
	t.Setenv("FUGUE_OBSERVABILITY_BATCH_SIZE", "11")
	t.Setenv("FUGUE_OBSERVABILITY_CLICKHOUSE_QUERY_MAX_PAYLOAD_BYTES", "888")
	t.Setenv("FUGUE_OBSERVABILITY_MEMORY_LIMIT_BYTES", "777")
	t.Setenv("FUGUE_OBSERVABILITY_TENANT_EVENT_QUOTA_PER_MINUTE", "1000")
	t.Setenv("FUGUE_OBSERVABILITY_APP_EVENT_QUOTA_PER_MINUTE", "100")
	t.Setenv("FUGUE_OBSERVABILITY_TENANT_EVENT_QUOTA_OVERRIDES", "tenant_hot=2000,tenant_bad=0,bad")
	t.Setenv("FUGUE_OBSERVABILITY_APP_RETENTION_OVERRIDES", "app_hot=6h,app_bad=0s,bad")
	t.Setenv("FUGUE_OBSERVABILITY_TENANT_ID", "tenant_123")
	t.Setenv("FUGUE_OBSERVABILITY_PROJECT_ID", "project_123")
	t.Setenv("FUGUE_OBSERVABILITY_APP_ID", "app_123")
	t.Setenv("FUGUE_OBSERVABILITY_RUNTIME_ID", "runtime_123")
	t.Setenv("FUGUE_OBSERVABILITY_COMPONENT", "runtime")

	cfg := ObservabilityFromEnv()
	testkit.Require(t, cfg.Enabled, "expected observability to be enabled")
	testkit.Requiref(t, cfg.Retention == 2*time.Hour, "expected configured retention, got %s", cfg.Retention)
	status := cfg.Status()
	testkit.Requiref(t, !(!status.MetricsConfigured || !status.MetricsQueryConfigured || !status.LogsConfigured || !status.AnalyticsConfigured || !status.OTLPConfigured), "expected all exporters configured, got %+v", status)
	testkit.Requiref(t, !(!status.RuntimeLogPipelineConfigured || !status.PrometheusScrapeConfigured || !status.IdentityConfigured), "expected pipeline inputs and identity configured, got %+v", status)
	testkit.Requiref(t, status.KubernetesLogsConfigured, "expected Kubernetes logs configured, got %+v", status)
	testkit.Requiref(t, !(len(cfg.RuntimeLogPaths) != 1 || cfg.RuntimeLogPaths[0] != "/var/log/pods/app.log"), "expected runtime log paths to be normalized, got %+v", cfg.RuntimeLogPaths)
	testkit.Requiref(t, !(len(cfg.KubernetesLogNamespaces) != 2 || cfg.KubernetesLogNamespaces[0] != "fugue-system" || cfg.KubernetesLogNamespaces[1] != "fg-tenant"), "expected Kubernetes log namespaces to be parsed, got %+v", cfg.KubernetesLogNamespaces)
	testkit.Requiref(t, !(cfg.KubernetesLogLabelSelector != "app.kubernetes.io/managed-by=fugue" || cfg.KubernetesLogPollInterval != 7*time.Second || cfg.KubernetesLogQPS != 12.5 || cfg.KubernetesLogBurst != 25 || cfg.KubernetesLogTailLines != 33 || cfg.KubernetesLogMaxLineBytes != 2097152 || cfg.KubernetesLogMaxPods != 44 || cfg.KubernetesLogMaxLinesPerCycle != 55), "expected Kubernetes log settings from env, got %+v", cfg)
	testkit.Requiref(t, !(cfg.QueueSize != 66 || cfg.BatchSize != 11 || cfg.ClickHouseQueryMaxPayloadBytes != 888 || cfg.MemoryLimitBytes != 777), "expected telemetry pipeline sizing from env, got %+v", cfg)
	testkit.Requiref(t, !(cfg.TenantEventQuotaPerMinute != 1000 || cfg.AppEventQuotaPerMinute != 100), "expected quota settings from env, got %+v", cfg)
	testkit.Requiref(t, !(cfg.TenantEventQuotaFor("tenant_hot") != 2000 || cfg.TenantEventQuotaFor("tenant_123") != 1000), "expected tenant quota overrides from env, got %+v", cfg.TenantEventQuotaOverrides)
	testkit.Requiref(t, !(cfg.RetentionForApp("app_hot") != 6*time.Hour || cfg.RetentionForApp("app_123") != 2*time.Hour), "expected app retention overrides from env, got %+v", cfg.AppRetentionOverrides)
}

func TestControlPlaneMetricsBindAddrFromEnv(t *testing.T) {
	t.Setenv("FUGUE_API_METRICS_BIND_ADDR", ":19090")
	t.Setenv("FUGUE_CONTROLLER_METRICS_BIND_ADDR", ":19091")

	apiCfg := APIFromEnv()
	testkit.Requiref(t, apiCfg.MetricsBindAddr == ":19090", "expected API metrics bind addr from env, got %q", apiCfg.MetricsBindAddr)
	controllerCfg := ControllerFromEnv()
	testkit.Requiref(t, controllerCfg.MetricsBindAddr == ":19091", "expected controller metrics bind addr from env, got %q", controllerCfg.MetricsBindAddr)
}

func TestAPIFromEnvReadsDefaultManagedPostgresStorageClass(t *testing.T) {
	t.Setenv("FUGUE_DEFAULT_MANAGED_POSTGRES_STORAGE_CLASS_NAME", "fugue-postgres-rwo")

	cfg := APIFromEnv()
	testkit.Requiref(t, cfg.ManagedPostgresStorageClass == "fugue-postgres-rwo", "expected managed postgres storage class from env, got %q", cfg.ManagedPostgresStorageClass)
}

func TestAPIFromEnvReadsDNSNameservers(t *testing.T) {
	t.Setenv("FUGUE_DNS_NAMESERVERS", "ns1.dns.fugue.pro, ns2.dns.fugue.pro")

	cfg := APIFromEnv()
	testkit.Requiref(t, !(len(cfg.DNSNameservers) != 2 || cfg.DNSNameservers[0] != "ns1.dns.fugue.pro" || cfg.DNSNameservers[1] != "ns2.dns.fugue.pro"), "expected API DNS nameservers from env, got %+v", cfg.DNSNameservers)
}

func TestAPIFromEnvReadsSafeZeroDowntimePublicFlag(t *testing.T) {
	t.Setenv("FUGUE_APP_SAFE_ZERO_DOWNTIME_PUBLIC_ENABLED", "")
	testkit.Require(t, APIFromEnv().AppSafeZeroDowntimePublicEnabled, "expected safe zero downtime public enablement to default true")

	t.Setenv("FUGUE_APP_SAFE_ZERO_DOWNTIME_PUBLIC_ENABLED", "false")
	testkit.Require(t, !APIFromEnv().AppSafeZeroDowntimePublicEnabled, "expected safe zero downtime public enablement to support env disable")

	t.Setenv("FUGUE_APP_SAFE_ZERO_DOWNTIME_PUBLIC_ENABLED", "true")
	testkit.Require(t, APIFromEnv().AppSafeZeroDowntimePublicEnabled, "expected safe zero downtime public enablement from env")
}

func TestControllerAppMemoryRequestResizeDefaultAndDisable(t *testing.T) {
	t.Setenv("FUGUE_APP_MEMORY_REQUEST_RESIZE_ENABLED", "")
	testkit.Require(t, ControllerFromEnv().AppMemoryRequestResizeEnabled, "app memory request resize must default enabled")
	t.Setenv("FUGUE_APP_MEMORY_REQUEST_RESIZE_ENABLED", "false")
	testkit.Require(t, !ControllerFromEnv().AppMemoryRequestResizeEnabled, "explicit disable ignored")
}

func TestAPIFromEnvReadsAutomationShadowLoopConfiguration(t *testing.T) {
	t.Setenv("FUGUE_AUTOMATION_SHADOW_LOOP_ENABLED", "")
	t.Setenv("FUGUE_AUTOMATION_SHADOW_LOOP_INTERVAL", "")
	defaults := APIFromEnv()
	testkit.Requiref(t, !(!defaults.AutomationShadowLoopEnabled ||
		defaults.AutomationShadowLoopInterval != 30*time.Second), "unexpected automation shadow-loop defaults: enabled=%t interval=%s", defaults.AutomationShadowLoopEnabled, defaults.AutomationShadowLoopInterval)

	t.Setenv("FUGUE_AUTOMATION_SHADOW_LOOP_ENABLED", "false")
	t.Setenv("FUGUE_AUTOMATION_SHADOW_LOOP_INTERVAL", "7s")
	configured := APIFromEnv()
	testkit.Requiref(t, !(configured.AutomationShadowLoopEnabled ||
		configured.AutomationShadowLoopInterval != 7*time.Second), "unexpected automation shadow-loop configuration: enabled=%t interval=%s", configured.AutomationShadowLoopEnabled, configured.AutomationShadowLoopInterval)
}

func TestControllerColdDirectTransportIsOptIn(t *testing.T) {
	t.Setenv("FUGUE_CONTROLLER_POSTGRES_COLD_DIRECT", "")
	testkit.Require(t, !ControllerFromEnv().PostgresColdDirectEnabled, "cold copy transport changed without an explicit release")
	t.Setenv("FUGUE_CONTROLLER_POSTGRES_COLD_DIRECT", "true")
	testkit.Require(t, ControllerFromEnv().PostgresColdDirectEnabled, "direct cold copy could not be selected")
}

func TestControllerFromEnvReadsAppObservabilityEndpoint(t *testing.T) {
	t.Setenv("FUGUE_APP_OBSERVABILITY_ENDPOINT", "http://telemetry-agent.fugue-system.svc.cluster.local:7834")

	cfg := ControllerFromEnv()
	testkit.Requiref(t, cfg.AppObservabilityEndpoint == "http://telemetry-agent.fugue-system.svc.cluster.local:7834", "expected app observability endpoint from env, got %q", cfg.AppObservabilityEndpoint)
}

func TestControllerFromEnvReadsManagedAppReconcileFallbackInterval(t *testing.T) {
	t.Setenv("FUGUE_CONTROLLER_MANAGED_APP_RECONCILE_FALLBACK_INTERVAL", "7m")

	cfg := ControllerFromEnv()
	testkit.Requiref(t, cfg.ManagedAppReconcileFallbackInterval == 7*time.Minute, "expected managed app reconcile fallback interval 7m, got %s", cfg.ManagedAppReconcileFallbackInterval)
}

func TestControllerFromEnvDefaultsManagedPostgresInPlaceResizeClosed(t *testing.T) {
	for _, key := range []string{
		"FUGUE_MANAGED_POSTGRES_IN_PLACE_RESIZE_ENABLED",
		"FUGUE_MANAGED_POSTGRES_IN_PLACE_CPU_REQUEST_UPSCALE_ENABLED",
		"FUGUE_MANAGED_POSTGRES_IN_PLACE_CPU_REQUEST_DOWNSCALE_ENABLED",
		"FUGUE_MANAGED_POSTGRES_IN_PLACE_MEMORY_REQUEST_UPSCALE_ENABLED",
		"FUGUE_MANAGED_POSTGRES_IN_PLACE_MEMORY_REQUEST_DOWNSCALE_ENABLED",
		"FUGUE_MANAGED_POSTGRES_IN_PLACE_CPU_LIMIT_UPSCALE_ENABLED",
		"FUGUE_MANAGED_POSTGRES_IN_PLACE_CPU_LIMIT_DOWNSCALE_ENABLED",
		"FUGUE_MANAGED_POSTGRES_IN_PLACE_MEMORY_LIMIT_UPSCALE_ENABLED",
		"FUGUE_MANAGED_POSTGRES_IN_PLACE_MEMORY_LIMIT_DOWNSCALE_ENABLED",
		"FUGUE_MANAGED_POSTGRES_IN_PLACE_RECOVERY_ENABLED",
	} {
		t.Setenv(key, "")
	}
	cfg := ControllerFromEnv()
	resize := cfg.ManagedPostgresInPlaceResize
	testkit.Requiref(t, !(resize.Enabled || resize.CPURequestUpscaleEnabled || resize.CPURequestDownscaleEnabled ||
		resize.MemoryRequestUpscaleEnabled || resize.MemoryRequestDownscaleEnabled || resize.CPULimitUpscaleEnabled ||
		resize.CPULimitDownscaleEnabled || resize.MemoryLimitUpscaleEnabled || resize.MemoryLimitDownscaleEnabled ||
		resize.RecoveryEnabled), "managed postgres in-place resize must be closed by default: %+v", cfg)
}

func TestManagedPostgresAutoCPURequestDefaultsOnAndCanBeDisabled(t *testing.T) {
	key := "FUGUE_MANAGED_POSTGRES_AUTO_CPU_REQUEST_RESIZE_ENABLED"
	t.Setenv(key, "")
	testkit.Require(t, ControllerFromEnv().ManagedPostgresInPlaceResize.AutoCPURequestResizeEnabled, "automatic database CPU request resize must default on")
	t.Setenv(key, "false")
	testkit.Require(t, !ControllerFromEnv().ManagedPostgresInPlaceResize.AutoCPURequestResizeEnabled, "explicit CPU request policy switch was ignored")
}

func TestManagedPostgresAutoMemoryRequestDefaultsOnAndCanBeDisabled(t *testing.T) {
	t.Setenv("FUGUE_MANAGED_POSTGRES_AUTO_MEMORY_REQUEST_RESIZE_ENABLED", "")
	testkit.Require(t, ControllerFromEnv().ManagedPostgresInPlaceResize.AutoMemoryRequestResizeEnabled, "database memory request policy should default on independently of app/CPU policy")
	t.Setenv("FUGUE_MANAGED_POSTGRES_AUTO_MEMORY_REQUEST_RESIZE_ENABLED", "false")
	testkit.Require(t, !ControllerFromEnv().ManagedPostgresInPlaceResize.AutoMemoryRequestResizeEnabled, "explicit memory auto-resize kill switch was ignored")
}

func TestControllerFromEnvReadsManagedPostgresInPlaceResizeGates(t *testing.T) {
	t.Setenv("FUGUE_MANAGED_POSTGRES_IN_PLACE_RESIZE_ENABLED", "true")
	t.Setenv("FUGUE_MANAGED_POSTGRES_IN_PLACE_CPU_REQUEST_UPSCALE_ENABLED", "true")
	t.Setenv("FUGUE_MANAGED_POSTGRES_IN_PLACE_CPU_REQUEST_DOWNSCALE_ENABLED", "true")
	t.Setenv("FUGUE_MANAGED_POSTGRES_IN_PLACE_MEMORY_REQUEST_UPSCALE_ENABLED", "true")
	t.Setenv("FUGUE_MANAGED_POSTGRES_IN_PLACE_MEMORY_REQUEST_DOWNSCALE_ENABLED", "true")
	t.Setenv("FUGUE_MANAGED_POSTGRES_IN_PLACE_CPU_LIMIT_UPSCALE_ENABLED", "true")
	t.Setenv("FUGUE_MANAGED_POSTGRES_IN_PLACE_CPU_LIMIT_DOWNSCALE_ENABLED", "true")
	t.Setenv("FUGUE_MANAGED_POSTGRES_IN_PLACE_MEMORY_LIMIT_UPSCALE_ENABLED", "true")
	t.Setenv("FUGUE_MANAGED_POSTGRES_IN_PLACE_MEMORY_LIMIT_DOWNSCALE_ENABLED", "true")
	t.Setenv("FUGUE_MANAGED_POSTGRES_IN_PLACE_RECOVERY_ENABLED", "true")
	cfg := ControllerFromEnv()
	resize := cfg.ManagedPostgresInPlaceResize
	testkit.Requiref(t, !(!resize.Enabled || !resize.CPURequestUpscaleEnabled || !resize.CPURequestDownscaleEnabled ||
		!resize.MemoryRequestUpscaleEnabled || !resize.MemoryRequestDownscaleEnabled || !resize.CPULimitUpscaleEnabled ||
		!resize.CPULimitDownscaleEnabled || !resize.MemoryLimitUpscaleEnabled || !resize.MemoryLimitDownscaleEnabled ||
		!resize.RecoveryEnabled), "expected managed postgres in-place resize gates from env: %+v", cfg)
}

func TestControllerFromEnvReadsStrictDrainConfiguration(t *testing.T) {
	t.Setenv("FUGUE_STRICT_DRAIN_MODE", "fixed-sleep")
	t.Setenv("FUGUE_STRICT_DRAIN_TIMEOUT_SECONDS", "321")
	t.Setenv("FUGUE_STRICT_DRAIN_TERMINATION_GRACE_BUFFER_SECONDS", "33")
	t.Setenv("FUGUE_STRICT_DRAIN_MIN_READY_SECONDS", "11")
	t.Setenv("FUGUE_STRICT_DRAIN_QUIET_PERIOD_SECONDS", "3")
	t.Setenv("FUGUE_STRICT_DRAIN_POLL_INTERVAL_MS", "250")
	t.Setenv("FUGUE_STRICT_DRAIN_NATIVE_SIDECAR_ENABLED", "false")
	t.Setenv("FUGUE_DRAIN_AGENT_PORT", "19191")
	t.Setenv("FUGUE_DRAIN_AGENT_IMAGE_REPOSITORY", "ghcr.io/example/drain")
	t.Setenv("FUGUE_DRAIN_AGENT_IMAGE_TAG", "sha-test")
	t.Setenv("FUGUE_DRAIN_AGENT_IMAGE_DIGEST", "sha256:abc")
	t.Setenv("FUGUE_DRAIN_AGENT_IMAGE_PULL_POLICY", "Always")

	cfg := ControllerFromEnv()
	testkit.Requiref(t, !(cfg.StrictDrainMode != "fixed-sleep" ||
		cfg.StrictDrainTimeoutSeconds != 321 ||
		cfg.StrictDrainTerminationGraceBufferSeconds != 33 ||
		cfg.StrictDrainMinReadySeconds != 11 ||
		cfg.StrictDrainQuietPeriodSeconds != 3 ||
		cfg.StrictDrainPollIntervalMilliseconds != 250 ||
		cfg.StrictDrainNativeSidecarEnabled ||
		cfg.StrictDrainAgentPort != 19191 ||
		cfg.StrictDrainAgentImageRepository != "ghcr.io/example/drain" ||
		cfg.StrictDrainAgentImageTag != "sha-test" ||
		cfg.StrictDrainAgentImageDigest != "sha256:abc" ||
		cfg.StrictDrainAgentImagePullPolicy != "Always"), "unexpected strict drain config: %+v", cfg)
}

func TestControllerFromEnvDefaultsImageCacheOrphanPruneToLimitedDelete(t *testing.T) {
	t.Setenv("FUGUE_IMAGE_STORE_ORPHAN_PRUNE_MODE", "")
	t.Setenv("FUGUE_IMAGE_STORE_ORPHAN_PRUNE_MAX_DELETE_BYTES_PER_NODE", "")

	cfg := ControllerFromEnv()
	testkit.Requiref(t, cfg.ImageStoreOrphanPruneMode == "delete", "expected image-cache orphan prune to default to delete, got %q", cfg.ImageStoreOrphanPruneMode)
	testkit.Requiref(t, cfg.ImageStoreOrphanPruneMaxDeleteBytesPerNode == "10Gi", "expected image-cache orphan prune budget to default to 10Gi, got %q", cfg.ImageStoreOrphanPruneMaxDeleteBytesPerNode)
}

func TestControllerFromEnvLocalPVInventorySchedule(t *testing.T) {
	t.Setenv("FUGUE_LOCALPV_INVENTORY_ENABLED", "")
	t.Setenv("FUGUE_LOCALPV_INVENTORY_INTERVAL", "")

	cfg := ControllerFromEnv()
	testkit.Requiref(t, !(!cfg.LocalPVInventoryEnabled || cfg.LocalPVInventoryInterval != 15*time.Minute), "expected LocalPV inventory to default to enabled every 15m, got enabled=%t interval=%s", cfg.LocalPVInventoryEnabled, cfg.LocalPVInventoryInterval)

	t.Setenv("FUGUE_LOCALPV_INVENTORY_ENABLED", "false")
	t.Setenv("FUGUE_LOCALPV_INVENTORY_INTERVAL", "5m")
	cfg = ControllerFromEnv()
	testkit.Requiref(t, !(cfg.LocalPVInventoryEnabled || cfg.LocalPVInventoryInterval != 5*time.Minute), "expected LocalPV inventory env override, got enabled=%t interval=%s", cfg.LocalPVInventoryEnabled, cfg.LocalPVInventoryInterval)
}

func TestOriginNetworkProbeRequiresExplicitConfiguration(t *testing.T) {
	t.Setenv("FUGUE_EDGE_ORIGIN_NETWORK_PROBE_INTERVAL", "")
	t.Setenv("FUGUE_EDGE_ORIGIN_NETWORK_PROBE_HOSTNAMES", "")
	defaults := EdgeFromEnv()
	testkit.Require(t, !(defaults.OriginNetworkProbeInterval != 0 || len(defaults.OriginNetworkProbeHostnames) != 0), "origin probes enabled implicitly")
	t.Setenv("FUGUE_EDGE_ORIGIN_NETWORK_PROBE_INTERVAL", "30s")
	t.Setenv("FUGUE_EDGE_ORIGIN_NETWORK_PROBE_HOSTNAMES", "app.example.test,other.example.test")
	configured := EdgeFromEnv()
	testkit.Require(t, !(configured.OriginNetworkProbeInterval != 30*time.Second || len(configured.OriginNetworkProbeHostnames) != 2 || configured.OriginNetworkProbeHostnames[0] != "app.example.test"), "explicit observation configuration lost", configured.OriginNetworkProbeInterval, configured.OriginNetworkProbeHostnames)
}

func TestControllerFromEnvManagedAppRolloutTimeout(t *testing.T) {
	t.Setenv("FUGUE_CONTROLLER_MANAGED_APP_ROLLOUT_TIMEOUT", "")

	cfg := ControllerFromEnv()
	testkit.Requiref(t, cfg.ManagedAppRolloutTimeout == time.Hour, "expected default managed app rollout timeout 1h, got %s", cfg.ManagedAppRolloutTimeout)

	t.Setenv("FUGUE_CONTROLLER_MANAGED_APP_ROLLOUT_TIMEOUT", "45m")
	cfg = ControllerFromEnv()
	testkit.Requiref(t, cfg.ManagedAppRolloutTimeout == 45*time.Minute, "expected configured managed app rollout timeout 45m, got %s", cfg.ManagedAppRolloutTimeout)
}

func TestControllerFromEnvReadsRegistryMaintenanceNames(t *testing.T) {
	t.Setenv("FUGUE_CONTROLLER_REGISTRY_GC_LEASE_NAME", "registry-gc-state")
	t.Setenv("FUGUE_CONTROLLER_REGISTRY_JANITOR_CRONJOB_NAME", "registry-retention")
	t.Setenv("FUGUE_CONTROLLER_REGISTRY_GC_CRONJOB_NAME", "registry-gc")

	cfg := ControllerFromEnv()
	testkit.Requiref(t, !(cfg.RegistryGCLeaseName != "registry-gc-state" ||
		cfg.RegistryJanitorCronJobName != "registry-retention" ||
		cfg.RegistryGCCronJobName != "registry-gc"), "unexpected registry maintenance names: %+v", cfg)
}

func TestAPIFromEnvReadsRegistryGCLeaseName(t *testing.T) {
	t.Setenv("FUGUE_REGISTRY_GC_LEASE_NAME", "registry-gc-state")

	cfg := APIFromEnv()
	testkit.Requiref(t, cfg.RegistryGCLeaseName == "registry-gc-state", "expected registry GC lease name from env, got %q", cfg.RegistryGCLeaseName)
}

func TestAPIFromEnvReadsControlPlaneBackupCoordinationLease(t *testing.T) {
	t.Setenv("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_NAME", "fugue-fugue-control-plane-db-backup")
	t.Setenv("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_NAMESPACE", "fugue-system")
	t.Setenv("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_DURATION_SECONDS", "120")
	t.Setenv("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_RENEW_SECONDS", "30")

	cfg := APIFromEnv()
	testkit.Requiref(t, !(cfg.BackupCoordination.LeaseName != "fugue-fugue-control-plane-db-backup" ||
		cfg.BackupCoordination.LeaseNamespace != "fugue-system" ||
		cfg.BackupCoordination.LeaseDuration != 120*time.Second ||
		cfg.BackupCoordination.RenewPeriod != 30*time.Second), "unexpected backup coordination Lease config: %+v", cfg)
}

func TestAPIFromEnvDerivesBackupCoordinationLeaseForBootstrapRollout(t *testing.T) {
	t.Setenv("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_NAME", "")
	t.Setenv("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_NAMESPACE", "")
	t.Setenv("FUGUE_CONTROL_PLANE_NAMESPACE", "fugue-system")
	t.Setenv("FUGUE_CONTROL_PLANE_RELEASE_INSTANCE", "fugue")
	t.Setenv("FUGUE_REGISTRY_GC_LEASE_NAME", "custom-fullname-registry-gc")

	cfg := APIFromEnv()
	testkit.Requiref(t, cfg.BackupCoordination.LeaseName == "custom-fullname-control-plane-db-backup", "unexpected derived backup coordination Lease name: %q", cfg.BackupCoordination.LeaseName)
	testkit.Requiref(t, cfg.BackupCoordination.LeaseNamespace == "fugue-system", "unexpected derived backup coordination Lease namespace: %q", cfg.BackupCoordination.LeaseNamespace)
}

func TestControllerFromEnvLoadsArtifactVerificationKeys(t *testing.T) {
	t.Setenv("FUGUE_BUNDLE_SIGNING_KEY", "current-key")
	t.Setenv("FUGUE_BUNDLE_SIGNING_KEY_ID", "current-id")
	t.Setenv("FUGUE_BUNDLE_SIGNING_PREVIOUS_KEY", "previous-key")
	t.Setenv("FUGUE_BUNDLE_SIGNING_PREVIOUS_KEY_ID", "previous-id")
	t.Setenv("FUGUE_BUNDLE_REVOKED_KEY_IDS", "revoked-id")
	cfg := ControllerFromEnv()
	testkit.Require(t, !(cfg.BundleSigningKey != "current-key" || cfg.BundleSigningKeyID != "current-id" || cfg.BundleSigningPreviousKey != "previous-key" || cfg.BundleSigningPreviousKeyID != "previous-id" || len(cfg.BundleRevokedKeyIDs) != 1 || cfg.BundleRevokedKeyIDs[0] != "revoked-id"), "controller artifact verification key configuration incomplete")
}

func TestControllerFromEnvPassiveASNInputPublisherIsOptIn(t *testing.T) {
	t.Setenv("FUGUE_CONTROLLER_PASSIVE_ASN_INPUT_PUBLISHER", "")
	testkit.Require(t, !ControllerFromEnv().PassiveASNInputPublisherEnabled, "publisher started by default")
	t.Setenv("FUGUE_CONTROLLER_PASSIVE_ASN_INPUT_PUBLISHER", "true")
	testkit.Require(t, ControllerFromEnv().PassiveASNInputPublisherEnabled, "publisher opt-in was ignored")
}
