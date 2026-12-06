package observability

import (
	"testing"
	"time"
)

func TestConfigNormalizeKeepsObservabilityDisabledByDefault(t *testing.T) {
	cfg := (Config{}).Normalize()
	if cfg.Enabled {
		t.Fatal("expected observability to be disabled by default")
	}
	if cfg.Retention != 24*time.Hour {
		t.Fatalf("expected default retention to be 24h, got %s", cfg.Retention)
	}
	if cfg.Mode() != "disabled" {
		t.Fatalf("expected disabled mode, got %s", cfg.Mode())
	}
	if cfg.QueueSize != 32768 || cfg.BatchSize != 512 || cfg.MaxPayloadBytes != DefaultMaxPayloadBytes || cfg.ClickHouseQueryMaxPayloadBytes != DefaultClickHouseQueryMaxPayloadBytes || cfg.MemoryLimitBytes != 128<<20 {
		t.Fatalf("expected telemetry pipeline defaults, got %+v", cfg.Status())
	}
	if cfg.KubernetesLogTailLines != 2000 || cfg.KubernetesLogMaxLinesPerCycle != 20000 {
		t.Fatalf("expected Kubernetes log collection defaults, got %+v", cfg.Status())
	}
}

func TestLogLineLimitIsIndependentAndBounded(t *testing.T) {
	for _, n := range []int{0, 2 << 20, 100 << 20} {
		cfg := (Config{MaxPayloadBytes: 1024, KubernetesLogMaxLineBytes: n}).Normalize()
		want := n
		if want == 0 {
			want = 4 << 20
		}
		want = min(want, 8<<20)
		if cfg.MaxPayloadBytes != 1024 || cfg.KubernetesLogMaxLineBytes != want {
			t.Fatalf("unbounded/coupled limits: %+v", cfg)
		}
	}
}

func TestNodeLogModeRequiresAnExplicitSourceAndDurableDelivery(t *testing.T) {
	cfg := Config{
		Enabled: true, KubernetesLogsEnabled: true,
		KubernetesLogNamespaces: []string{"fixture-system", "fixture-apps"},
		KubernetesLogNodeName:   "fixture-node", KubernetesLogNodeRoot: "/fixture/cri",
		LogCheckpointNamespace: "fixture-system", LogCheckpointName: "node-checkpoint",
		LogCheckpointDirectory: "/fixture/checkpoints", LokiURL: "https://logs.example.test/loki/api/v1/push",
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Config){
		"no node":       func(c *Config) { c.KubernetesLogNodeName = "" },
		"no root":       func(c *Config) { c.KubernetesLogNodeRoot = "" },
		"broad root":    func(c *Config) { c.KubernetesLogNodeRoot = "/" },
		"no checkpoint": func(c *Config) { c.LogCheckpointDirectory = "" },
		"lease writes":  func(c *Config) { c.LogCheckpointWriteMode = "lease" },
		"metrics only":  func(c *Config) { c.LokiURL = ""; c.MetricsRemoteWriteURL = "https://metrics.example.test/api/v1/write" },
		"no scope":      func(c *Config) { c.KubernetesLogNamespaces = nil },
		"prefix scope":  func(c *Config) { c.KubernetesLogNamespacePrefixes = []string{"fixture-"} },
		"invalid scope": func(c *Config) { c.KubernetesLogNamespaces = []string{"../fixture"} },
		"hybrid without a local reader": func(c *Config) {
			c.KubernetesLogNodeName, c.KubernetesLogNodeRoot = "", ""
			c.KubernetesLogOtherNodesViaAPI = true
		},
	} {
		t.Run(name, func(t *testing.T) {
			candidate := cfg
			change(&candidate)
			if err := candidate.Validate(); err == nil {
				t.Fatal("accepted an unsafe node collection configuration")
			}
		})
	}
}

func TestNodeLogSpoolConfigurationRequiresLogBackendAndSeparateStorage(t *testing.T) {
	cfg := Config{
		Enabled: true, KubernetesLogsEnabled: true,
		KubernetesLogNamespaces: []string{"fixture-system"},
		KubernetesLogNodeName:   "fixture-node", KubernetesLogNodeRoot: "/fixture/cri",
		LogCheckpointNamespace: "fixture-system", LogCheckpointName: "node-checkpoint",
		LogCheckpointDirectory: "/fixture/checkpoints", LokiURL: "https://logs.example.test",
		KubernetesLogSpoolDirectory: "/fixture/checkpoints/spool", KubernetesLogSpoolMaxBytes: 16 << 20,
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	draining := cfg
	draining.KubernetesLogSpoolDrainOnly = true
	if err := draining.Validate(); err != nil {
		t.Fatal(err)
	}
	incumbent := draining
	incumbent.KubernetesLogOtherNodesViaAPI = true
	if err := incumbent.Validate(); err != nil {
		t.Fatalf("hybrid incumbent must be able to drain before a checkpoint handoff: %v", err)
	}
	for _, mutate := range []func(*Config){
		func(c *Config) { c.KubernetesLogSpoolWrite = true },
		func(c *Config) { c.KubernetesLogSpoolDirectory, c.KubernetesLogSpoolMaxBytes = "", 0 },
	} {
		invalid := draining
		mutate(&invalid)
		if err := invalid.Validate(); err == nil {
			t.Fatal("accepted drain-only mode without exclusive receiver journal")
		}
	}
	for _, mutate := range []func(*Config){
		func(c *Config) { c.KubernetesLogSpoolDirectory = c.LogCheckpointDirectory },
		func(c *Config) { c.KubernetesLogSpoolDirectory = c.KubernetesLogNodeRoot },
		func(c *Config) { c.KubernetesLogSpoolDirectory = "/fixture/other-volume/spool" },
		func(c *Config) { c.KubernetesLogSpoolDirectory = "" },
		func(c *Config) { c.KubernetesLogSpoolMaxBytes = 0 },
		func(c *Config) { c.LokiURL = ""; c.ClickHouseDSN = "https://analytics.example.test" },
	} {
		invalid := cfg
		mutate(&invalid)
		if err := invalid.Validate(); err == nil {
			t.Fatal("accepted an unsafe spool configuration")
		}
	}
}

func TestConfigStatusDoesNotExposeBackendSecrets(t *testing.T) {
	cfg := Config{
		Enabled:                        true,
		MetricsRemoteWriteURL:          "https://metrics.example.test/api/v1/write",
		MetricsQueryURL:                "https://metrics.example.test/api/v1/query",
		LokiURL:                        "https://loki.example.test",
		ClickHouseDSN:                  "clickhouse://user:secret@example.test/fugue",
		OTLPEndpoint:                   "otel.example.test:4317",
		RuntimeLogPaths:                []string{"/var/log/pods/app.log"},
		PrometheusScrapeURLs:           []string{"http://127.0.0.1:9100/metrics"},
		KubernetesLogsEnabled:          true,
		KubernetesLogNamespaces:        []string{"fugue-system"},
		KubernetesLogNamespacePrefixes: []string{"fg-"},
		Identity:                       Identity{TenantID: "tenant_123", Component: "runtime"},
	}.Normalize()
	status := cfg.Status()
	if !status.Enabled || !status.MetricsConfigured || !status.MetricsQueryConfigured || !status.LogsConfigured || !status.AnalyticsConfigured || !status.OTLPConfigured {
		t.Fatalf("expected all exporters to be marked configured, got %+v", status)
	}
	if !status.RuntimeLogPipelineConfigured || !status.PrometheusScrapeConfigured || !status.IdentityConfigured {
		t.Fatalf("expected input pipelines and identity to be marked configured, got %+v", status)
	}
	if !status.KubernetesLogsConfigured {
		t.Fatalf("expected Kubernetes log pipeline to be marked configured, got %+v", status)
	}
	if status.Retention != "24h0m0s" {
		t.Fatalf("expected normalized retention, got %s", status.Retention)
	}
	if len(status.Exporters) != 3 {
		t.Fatalf("expected implemented exporter names only, got %+v", status.Exporters)
	}
	if status.Exporters[0] != "analytics" || status.Exporters[1] != "logs" || status.Exporters[2] != "metrics" {
		t.Fatalf("unexpected implemented exporters: %+v", status.Exporters)
	}
	backends := cfg.Backends()
	if len(backends) != 4 || backends[0] != "analytics" || backends[1] != "logs" || backends[2] != "metrics" || backends[3] != "otlp" {
		t.Fatalf("unexpected configured backends: %+v", backends)
	}
}

func TestConfigBackendsIncludeMetricsQueryWithoutExporter(t *testing.T) {
	cfg := Config{
		Enabled:         true,
		MetricsQueryURL: "https://metrics.example.test/api/v1/query",
	}.Normalize()
	if cfg.HasExporters() {
		t.Fatalf("metrics query URL should not be treated as a write exporter: %+v", cfg.Exporters())
	}
	backends := cfg.Backends()
	if len(backends) != 1 || backends[0] != "metrics" {
		t.Fatalf("expected metrics backend from query URL, got %+v", backends)
	}
}

func TestConfigNormalizesQuotaAndRetentionPolicies(t *testing.T) {
	cfg := Config{
		Retention:                 24 * time.Hour,
		TenantEventQuotaPerMinute: -1,
		AppEventQuotaPerMinute:    50,
		TenantEventQuotaOverrides: map[string]int{
			" tenant_a ": 10,
			"tenant_b":   0,
			"":           20,
		},
		AppRetentionOverrides: map[string]time.Duration{
			" app_a ": 6 * time.Hour,
			"app_b":   0,
		},
	}.Normalize()

	if cfg.TenantEventQuotaPerMinute != 0 {
		t.Fatalf("expected negative tenant quota to be disabled, got %d", cfg.TenantEventQuotaPerMinute)
	}
	if cfg.AppEventQuotaPerMinute != 50 {
		t.Fatalf("expected app quota to be retained, got %d", cfg.AppEventQuotaPerMinute)
	}
	if got := cfg.TenantEventQuotaFor("tenant_a"); got != 10 {
		t.Fatalf("expected tenant override quota, got %d", got)
	}
	if got := cfg.TenantEventQuotaFor("tenant_b"); got != 0 {
		t.Fatalf("expected invalid tenant override to be dropped, got %d", got)
	}
	if got := cfg.RetentionForApp("app_a"); got != 6*time.Hour {
		t.Fatalf("expected app retention override, got %s", got)
	}
	if got := cfg.RetentionForApp("app_b"); got != 24*time.Hour {
		t.Fatalf("expected invalid app retention override to fall back, got %s", got)
	}
	status := cfg.Status()
	if status.TenantEventQuotaOverrideCount != 1 || status.AppRetentionOverrideCount != 1 {
		t.Fatalf("expected policy override counts in status, got %+v", status)
	}
}

func TestConfigModeTreatsMetricsAsBaselineExporter(t *testing.T) {
	cfg := Config{
		Enabled:               true,
		MetricsRemoteWriteURL: "https://metrics.example.test/api/v1/write",
		OTLPEndpoint:          "otel.example.test:4317",
	}.Normalize()
	if !cfg.HasExporters() {
		t.Fatalf("metrics exporter should be active: %+v", cfg.Exporters())
	}
	if got := cfg.Mode(); got != "baseline" {
		t.Fatalf("expected metrics-only mode to be baseline, got %s", got)
	}

	cfg.LokiURL = "https://loki.example.test"
	if got := cfg.Mode(); got != "baseline" {
		t.Fatalf("expected Loki-only mode to be baseline, got %s", got)
	}

	cfg.ClickHouseDSN = "http://clickhouse.example.test:8123?database=fugue_observability"
	if got := cfg.Mode(); got != "instrumented" {
		t.Fatalf("expected ClickHouse mode to be instrumented, got %s", got)
	}
}

func TestConfigValidateRejectsBadURLs(t *testing.T) {
	for _, cfg := range []Config{
		{Enabled: true, MetricsRemoteWriteURL: "ftp://metrics.example.test"},
		{Enabled: true, MetricsQueryURL: "ftp://metrics.example.test"},
		{Enabled: true, LokiURL: "://bad"},
		{Enabled: true, ClickHouseDSN: "postgres://clickhouse.example.test"},
		{Enabled: true, OTLPEndpoint: "missing-port"},
		{Enabled: true, PrometheusScrapeURLs: []string{"ftp://127.0.0.1/metrics"}},
	} {
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected validation error for %+v", cfg)
		}
	}
}
