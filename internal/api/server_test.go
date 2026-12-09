package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestInstallScriptsUseConfiguredPublicAPIDomain(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	server := NewServer(stateStore, nil, nil, ServerConfig{
		APIPublicDomain:              "api.fugue.pro",
		ClusterJoinServer:            "https://k3s.example.com",
		ClusterJoinBootstrapTokenTTL: time.Minute,
		RegistryPushBase:             "registry.fugue.internal:5000",
		RegistryPullBase:             "registry.fugue.internal:5000",
		ClusterJoinRegistryEndpoint:  "127.0.0.1:30500",
	})

	for _, tc := range []struct {
		name string
		path string
		want string
	}{
		{
			name: "join cluster",
			path: "/install/join-cluster.sh",
			want: `FUGUE_API_BASE=${FUGUE_API_BASE:-"https://api.fugue.pro"}`,
		},
		{
			name: "node updater",
			path: "/install/node-updater.sh",
			want: `FUGUE_API_BASE="${FUGUE_API_BASE:-https://api.fugue.pro}"`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			req.Host = "fugue-fugue.fugue-system.svc.cluster.local:80"
			recorder := httptest.NewRecorder()

			server.Handler().ServeHTTP(recorder, req)

			mustStatus(t, recorder, http.StatusOK)
			body := recorder.Body.String()
			if !strings.Contains(body, tc.want) {
				t.Fatalf("expected script to contain %q, got:\n%s", tc.want, body[:min(len(body), 512)])
			}
			testkit.Requiref(t, !strings.Contains(body, "fugue-fugue.fugue-system.svc.cluster.local"), "script leaked internal service hostname")
		})
	}
}

func TestCreateNodeKeyAllowsEmptyBodyForTenantKey(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Empty Body Tenant")
	_, secret := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"runtime.attach"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	req := httptest.NewRequest(http.MethodPost, "/v1/node-keys", nil)
	req.Header.Set("Authorization", "Bearer "+secret)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusCreated)
	body := recorder.Body.String()
	testkit.Requiref(t, strings.Contains(body, `"label":"default"`), "expected default label in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, `"secret":"fugue_nk_`), "expected node key secret in response body, got %s", body)
}

func TestInternalControlPlaneHostsBypassAppProxy(t *testing.T) {
	// Keep the store intentionally uninitialized. If app proxy tries an app-route
	// lookup for these hosts, the request fails before it reaches /healthz.
	s := newStoreTestDatabase(t, "")
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{AppBaseDomain: "fugue.pro"})

	for _, host := range []string{
		"10.42.0.198",
		"fugue-fugue",
		"fugue-fugue.fugue-system.svc.cluster.local",
	} {
		t.Run(host, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "http://"+host+"/healthz", nil)
			req.Host = host
			recorder := httptest.NewRecorder()

			server.Handler().ServeHTTP(recorder, req)

			mustStatus(t, recorder, http.StatusOK)
		})
	}
}

func TestReadyzReportsHealthyDependencies(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	kubeServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/apis/apps/v1/namespaces/fugue-system/deployments" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
			return
		}
		http.NotFound(w, r)
	}))
	defer kubeServer.Close()

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		ControlPlaneNamespace: "fugue-system",
	})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	for _, want := range []string{
		`"status":"ok"`,
		`"store":{"status":"ok"}`,
		`"kubernetes_api":{"status":"ok"}`,
	} {
		testkit.Requiref(t, strings.Contains(body, want), "expected readyz response to contain %q, got %s", want, body)
	}
}

func TestMetricsHandlerReportsAPIReadiness(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := httptest.NewRecorder()
	mustNoErr(t, server.refreshMetrics(context.Background()))
	server.MetricsHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	mustStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	for _, want := range []string{
		`fugue_component_info{component="api"} 1.000000`,
		`fugue_api_ready 1.000000`,
		`fugue_go_goroutines{component="api"}`,
		`fugue_hosted_dns_zones{status="active"} 0.000000`,
		`fugue_hosted_dns_record_publish_lag_seconds 0.000000`,
		`fugue_app_domain_managed_dns_pending 0.000000`,
		`fugue_dns_route_source_verification_cache_total{result="hit"}`,
		`fugue_dns_route_source_verification_cache_total{result="miss"}`,
		`fugue_dns_route_source_verification_cache_total{result="bypass"}`,
	} {
		testkit.Requiref(t, strings.Contains(body, want), "metrics output missing %q:\n%s", want, body)
	}
	testkit.Require(t, !(strings.Contains(body, "fugue_storage_lifecycle_") || strings.Contains(body, "fugue_observation_retention_")), "API still exports storage or retention metrics owned by dedicated workers")
	testkit.Require(t, !strings.Contains(body, "fugue_dns_observation_"), "API still exports retired DNS ranking poll metrics")

	server.SetReady(false)
	recorder = httptest.NewRecorder()
	mustNoErr(t, server.refreshMetrics(context.Background()))
	server.MetricsHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), `fugue_api_ready 0.000000`), "expected not-ready gauge after SetReady(false), got:\n%s", recorder.Body.String())
}

func TestHandlerDoesNotRegisterLegacyCoreEdgeRoutes(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	server := NewServer(s, auth.New(s, "edge-secret"), nil, ServerConfig{})
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/v1/edge/routes?token=edge-secret", nil)

	server.Handler().ServeHTTP(recorder, request)

	mustStatus(t, recorder, http.StatusNotFound)
}

func TestReadyzReportsKubernetesDependencyAsDegradedWithoutFailingReadiness(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		ControlPlaneNamespace: "fugue-system",
	})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return nil, errors.New("cluster unavailable")
	}

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	for _, want := range []string{
		`"status":"degraded"`,
		`"store":{"status":"ok"}`,
		`"kubernetes_api":{"status":"degraded","message":"cluster unavailable"}`,
	} {
		testkit.Requiref(t, strings.Contains(body, want), "expected readyz response to contain %q, got %s", want, body)
	}
}

func TestReadyzObservabilityDisabledIsSkipped(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	for _, want := range []string{
		`"status":"ok"`,
		`"observability":{"status":"skipped","message":"observability exporters are disabled"}`,
		`"kubernetes_api":{"status":"skipped","message":"control plane namespace is not configured"}`,
	} {
		testkit.Requiref(t, strings.Contains(body, want), "expected readyz response to contain %q, got %s", want, body)
	}
}

func TestReadyzObservabilityEnabledWithoutBackendsIsNonCriticalDegradation(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		Observability: observability.Config{Enabled: true},
	})
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	for _, want := range []string{
		`"status":"degraded"`,
		`"observability":{"status":"degraded","message":"observability is enabled but no backend endpoints are configured"}`,
	} {
		testkit.Requiref(t, strings.Contains(body, want), "expected readyz response to contain %q, got %s", want, body)
	}
}

func TestReadyzObservabilityMetricsQueryBackendIsHealthy(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		Observability: observability.Config{
			Enabled:         true,
			MetricsQueryURL: "https://metrics.example.test/api/v1/query",
		},
	})
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	for _, want := range []string{
		`"status":"ok"`,
		`"observability":{"status":"ok","message":"configured backends: metrics; retention: 24h0m0s"}`,
	} {
		testkit.Requiref(t, strings.Contains(body, want), "expected readyz response to contain %q, got %s", want, body)
	}
}

func TestReadyzCachesKubernetesDependencyDegradation(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		ControlPlaneNamespace: "fugue-system",
	})
	var clientFactoryCalls int32
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		atomic.AddInt32(&clientFactoryCalls, 1)
		return nil, errors.New("cluster unavailable")
	}

	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
		recorder := httptest.NewRecorder()

		server.Handler().ServeHTTP(recorder, req)

		mustStatus(t, recorder, http.StatusOK)
		if body := recorder.Body.String(); !strings.Contains(body, `"kubernetes_api":{"status":"degraded","message":"cluster unavailable"}`) {
			t.Fatalf("expected cached degraded kubernetes status, got %s", body)
		}
	}

	if got := atomic.LoadInt32(&clientFactoryCalls); got != 1 {
		t.Fatalf("expected one kubernetes readiness check, got %d", got)
	}
}

func TestListAuditEventsDefaultsToRecentLimit(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Audit Events Limit Tenant")
	_, secret := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.read"})

	now := time.Now().UTC()
	for i := 0; i < defaultAuditEventListLimit+5; i++ {
		if err := s.AppendAuditEvent(model.AuditEvent{
			TenantID:   tenant.ID,
			ActorType:  model.ActorTypeSystem,
			ActorID:    "test",
			Action:     "audit.test",
			TargetType: "event",
			TargetID:   fmt.Sprintf("event-%03d", i),
			CreatedAt:  now.Add(time.Duration(i) * time.Second),
		}); err != nil {
			t.Fatalf("append audit event %d: %v", i, err)
		}
	}

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/audit-events", secret, nil, http.StatusOK)

	var response struct {
		AuditEvents []model.AuditEvent `json:"audit_events"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Requiref(t, len(response.AuditEvents) == defaultAuditEventListLimit, "expected default limit %d, got %d", defaultAuditEventListLimit, len(response.AuditEvents))
	if got := response.AuditEvents[0].TargetID; got != "event-204" {
		t.Fatalf("expected newest event first, got %q", got)
	}
	if got := response.AuditEvents[len(response.AuditEvents)-1].TargetID; got != "event-005" {
		t.Fatalf("expected oldest returned event to respect default limit, got %q", got)
	}

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/audit-events?limit=3", secret, nil, http.StatusOK)
	response.AuditEvents = nil
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Requiref(t, len(response.AuditEvents) == 3, "expected three audit events, got %+v", response.AuditEvents)
	if got := response.AuditEvents[2].TargetID; got != "event-202" {
		t.Fatalf("expected custom limit to keep three newest events, got %q", got)
	}

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/audit-events?limit=1001", secret, nil, http.StatusBadRequest)
}

func TestJoinClusterEnvIncludesMeshConfig(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Join Cluster Tenant")
	key, nodeSecret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	var createdSecret map[string]any
	kubeServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/namespaces/kube-system/secrets":
			mustNoErr(t, json.NewDecoder(r.Body).Decode(&createdSecret))
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"name": "bootstrap-token-created"}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer kubeServer.Close()

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		ClusterJoinServer:            "https://100.64.0.1:6443",
		ClusterJoinServerFallbacks:   "https://100.64.0.2:6443, https://100.64.0.3:6443",
		ClusterJoinCAHash:            "deadbeef",
		ClusterJoinBootstrapTokenTTL: time.Minute,
		ClusterJoinK3SVersion:        "v1.35.4+k3s1",
		RegistryPullBase:             "10.128.0.2:30500",
		ClusterJoinRegistryEndpoint:  "100.64.0.1:30500",
		ClusterJoinMeshProvider:      "tailscale",
		ClusterJoinMeshLoginServer:   "https://mesh.fugue.pro",
		ClusterJoinMeshAuthKey:       "tskey-example",
	})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	form := url.Values{}
	form.Set("node_key", nodeSecret)
	form.Set("node_name", "alicehk2")
	req := httptest.NewRequest(http.MethodPost, "/v1/nodes/join-cluster/env", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_SERVER='https://100.64.0.1:6443'"), "expected join server in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_SERVER_FALLBACKS='https://100.64.0.2:6443,https://100.64.0.3:6443'"), "expected join server fallbacks in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_TOKEN='K10deadbeef::"), "expected secure bootstrap token in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_MESH_PROVIDER='tailscale'"), "expected mesh provider in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_REGISTRY_BASE='10.128.0.2:30500'"), "expected registry base in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_REGISTRY_ENDPOINT='100.64.0.1:30500'"), "expected registry endpoint in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_K3S_VERSION='v1.35.4+k3s1'"), "expected k3s version in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_MESH_LOGIN_SERVER='https://mesh.fugue.pro'"), "expected mesh login server in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_MESH_AUTH_KEY='tskey-example'"), "expected mesh auth key in response body, got %s", body)
	testkit.Require(t, createdSecret != nil, "expected bootstrap secret request")
	metadata := createdSecret["metadata"].(map[string]any)
	labels := metadata["labels"].(map[string]any)
	testkit.Requiref(t, labels[clusterJoinTokenLabelManaged] == clusterJoinTokenLabelValue, "expected fugue bootstrap token label, got %#v", labels)
	testkit.Requiref(t, labels[clusterJoinTokenLabelNodeKey] == key.ID, "expected node key label %q, got %#v", key.ID, labels)
	testkit.Requiref(t, strings.TrimSpace(labels[clusterJoinTokenLabelRuntime].(string)) != "", "expected runtime id label in bootstrap secret, got %#v", labels)
	if got, _ := createdSecret["type"].(string); got != "bootstrap.kubernetes.io/token" {
		t.Fatalf("expected bootstrap token secret type, got %#v", createdSecret["type"])
	}
	stringData := createdSecret["stringData"].(map[string]any)
	tokenID, _ := stringData["token-id"].(string)
	testkit.Requiref(t, tokenID != "", "expected bootstrap token id in secret payload, got %#v", stringData)
	if tokenSecret, _ := stringData["token-secret"].(string); tokenSecret == "" {
		t.Fatalf("expected bootstrap token secret in secret payload, got %#v", stringData)
	}
	if authUsage, _ := stringData["usage-bootstrap-authentication"].(string); authUsage != "true" {
		t.Fatalf("expected bootstrap auth usage in secret payload, got %#v", stringData)
	}
	if signingUsage, _ := stringData["usage-bootstrap-signing"].(string); signingUsage != "true" {
		t.Fatalf("expected bootstrap signing usage in secret payload, got %#v", stringData)
	}
	if authGroup, _ := stringData["auth-extra-groups"].(string); authGroup != clusterJoinTokenAuthGroup {
		t.Fatalf("expected bootstrap auth group %q, got %#v", clusterJoinTokenAuthGroup, stringData)
	}
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_BOOTSTRAP_TOKEN_ID='"+tokenID+"'"), "expected bootstrap token id %q in response body, got %s", tokenID, body)
}

func TestJoinClusterEnvSupportsEdgeOnlyJoinLabels(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Edge Only Join Tenant")
	_, nodeSecret, err := s.CreateNodeKey(tenant.ID, "edge")
	mustNoErr(t, err)

	kubeServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/namespaces/kube-system/secrets":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"name": "bootstrap-token-created"}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer kubeServer.Close()

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		ClusterJoinServer:            "https://100.64.0.1:6443",
		ClusterJoinCAHash:            "deadbeef",
		ClusterJoinBootstrapTokenTTL: time.Minute,
		RegistryPullBase:             "10.128.0.2:30500",
		ClusterJoinRegistryEndpoint:  "100.64.0.1:30500",
	})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	form := url.Values{}
	form.Set("node_key", nodeSecret)
	form.Set("node_name", "edge-1")
	form.Set("machine_name", "edge-1")
	form.Set("machine_fingerprint", "edge-1-fingerprint")
	form.Set("labels", strings.Join([]string{
		runtime.EdgeRoleLabelKey + "=" + runtime.NodeRoleLabelValue,
		runtime.LocationCountryCodeLabelKey + "=JP",
		runtime.PublicIPLabelKey + "=203.0.113.44",
		runtime.EdgeGroupIDLabelKey + "=edge-group-country-jp",
		runtime.EdgeWorkloadLabelKey + "=" + runtime.EdgeWorkloadDynamicValue,
		runtime.EdgeLocationStatusLabelKey + "=" + runtime.EdgeLocationStatusReady,
	}, ","))
	req := httptest.NewRequest(http.MethodPost, "/v1/nodes/join-cluster/env", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	testkit.Requiref(t, strings.Contains(body, runtime.EdgeRoleLabelKey+"="+runtime.NodeRoleLabelValue), "expected edge role label in join env, got %s", body)
	for _, want := range []string{
		runtime.LocationCountryCodeLabelKey + "=jp",
		runtime.PublicIPLabelKey + "=203.0.113.44",
		runtime.EdgeGroupIDLabelKey + "=edge-group-country-jp",
		runtime.EdgeWorkloadLabelKey + "=" + runtime.EdgeWorkloadDynamicValue,
		runtime.EdgeLocationStatusLabelKey + "=" + runtime.EdgeLocationStatusReady,
	} {
		testkit.Requiref(t, strings.Contains(body, want), "expected dynamic edge label %q in join env, got %s", want, body)
	}
	testkit.Requiref(t, !strings.Contains(body, runtime.AppRuntimeRoleLabelKey+"="+runtime.NodeRoleLabelValue), "expected edge-only join env to omit app-runtime label, got %s", body)
	testkit.Requiref(t, !strings.Contains(body, runtime.DNSRoleLabelKey+"="+runtime.NodeRoleLabelValue), "expected edge-only join env to omit dns label, got %s", body)
	testkit.Requiref(t, strings.Contains(body, runtime.DedicatedTaintKey+"="+runtime.DedicatedEdgeValue+":NoSchedule"), "expected edge dedicated taint in join env, got %s", body)

	machine, err := s.GetMachineByClusterNodeName("edge-1")
	mustNoErr(t, err)
	testkit.Requiref(t, !(machine.Policy.AllowAppRuntime || !machine.Policy.AllowEdge), "expected stored edge-only machine policy, got %#v", machine.Policy)
	testkit.Requiref(t, !(machine.Labels[runtime.LocationCountryCodeLabelKey] != "JP" ||
		machine.Labels[runtime.PublicIPLabelKey] != "203.0.113.44" ||
		machine.Labels[runtime.EdgeGroupIDLabelKey] != "edge-group-country-jp" ||
		machine.Labels[runtime.EdgeWorkloadLabelKey] != runtime.EdgeWorkloadDynamicValue ||
		machine.Labels[runtime.EdgeLocationStatusLabelKey] != runtime.EdgeLocationStatusReady), "expected dynamic edge metadata to be stored on machine, got %#v", machine.Labels)
}

func TestJoinClusterEnvNormalizesNodeNameAndWritesRequestedAudit(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Join Cluster Audit Tenant")
	_, nodeSecret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)

	kubeServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/namespaces/kube-system/secrets":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"name": "bootstrap-token-created"}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer kubeServer.Close()

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		ClusterJoinServer:            "https://100.64.0.1:6443",
		ClusterJoinCAHash:            "deadbeef",
		ClusterJoinBootstrapTokenTTL: time.Minute,
		RegistryPullBase:             "10.128.0.2:30500",
		ClusterJoinRegistryEndpoint:  "100.64.0.1:30500",
	})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	form := url.Values{}
	form.Set("node_key", nodeSecret)
	form.Set("node_name", "VM-0-17-ubuntu-2")
	form.Set("machine_name", "VM-0-17-ubuntu")
	form.Set("machine_fingerprint", "cluster-name-fingerprint")

	req := httptest.NewRequest(http.MethodPost, "/v1/nodes/join-cluster/env", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_NODE_NAME='vm-0-17-ubuntu-2'"), "expected normalized node name in response body, got %s", body)

	events, err := s.ListAuditEvents(tenant.ID, false, 0)
	mustNoErr(t, err)
	testkit.Requiref(t, len(events) == 1, "expected one audit event, got %+v", events)
	if events[0].Action != auditActionNodeJoinClusterRequested {
		t.Fatalf("expected audit action %q, got %q", auditActionNodeJoinClusterRequested, events[0].Action)
	}
	if events[0].Metadata["name"] != "vm-0-17-ubuntu-2" {
		t.Fatalf("expected normalized audit node name, got %+v", events[0].Metadata)
	}
}

func TestJoinClusterEnvRejectsInvalidKubernetesNodeName(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Join Cluster Invalid Name Tenant")
	_, nodeSecret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		ClusterJoinServer:            "https://100.64.0.1:6443",
		ClusterJoinCAHash:            "deadbeef",
		ClusterJoinBootstrapTokenTTL: time.Minute,
		RegistryPullBase:             "10.128.0.2:30500",
		ClusterJoinRegistryEndpoint:  "100.64.0.1:30500",
	})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		t.Fatal("cluster client should not be created for invalid node names")
		return nil, nil
	}

	form := url.Values{}
	form.Set("node_key", nodeSecret)
	form.Set("node_name", "VM_0_17_ubuntu")

	req := httptest.NewRequest(http.MethodPost, "/v1/nodes/join-cluster/env", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusBadRequest)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "invalid cluster node name"), "expected invalid node name error, got %s", recorder.Body.String())

	events, err := s.ListAuditEvents(tenant.ID, false, 0)
	mustNoErr(t, err)
	testkit.Requiref(t, len(events) == 0, "expected no audit events for invalid node name, got %+v", events)
}

func TestJoinClusterInstallScriptAddsTopologyLabels(t *testing.T) {
	t.Parallel()

	var server Server
	script := server.joinClusterInstallScript("https://api.fugue.pro")

	for _, want := range []string{
		`FUGUE_NODE_PUBLIC_IP`,
		`FUGUE_NODE_REGION`,
		`FUGUE_NODE_ZONE`,
		`FUGUE_NODE_COUNTRY_CODE`,
		`https://ipapi.co/json/`,
		`fugue.io/public-ip`,
		`fugue.io/location-country-code`,
		`topology.kubernetes.io/region`,
		`topology.kubernetes.io/zone`,
		`FUGUE_JOIN_NODE_LABELS="$(append_location_node_labels)"`,
		`/v1/nodes/join-cluster/cleanup`,
		`--data-urlencode "machine_fingerprint=${machine_fingerprint}"`,
		`--data-urlencode "current_node_name=${FUGUE_JOIN_NODE_NAME}"`,
		`--data-urlencode "bootstrap_token_id=${FUGUE_JOIN_BOOTSTRAP_TOKEN_ID:-}"`,
		`cleanup_stale_cluster_nodes`,
		`FUGUE_EDGE_ONLY="${FUGUE_EDGE_ONLY:-}"`,
		`FUGUE_EDGE_WORKLOAD="${FUGUE_EDGE_WORKLOAD:-}"`,
		`FUGUE_EDGE_GROUP_ID="${FUGUE_EDGE_GROUP_ID:-}"`,
		`--edge-only`,
		`--country|--country-code)`,
		`--region)`,
		`--public-ip)`,
		`--edge-group|--edge-group-id)`,
		`--edge-workload)`,
		`append_runtime_label "fugue.io/role.edge" "true"`,
		`apply_join_role_shortcuts`,
		`sync_edge_metadata_runtime_labels`,
		`fugue.io/edge-workload`,
		`fugue.io/edge-group-id`,
		`fugue.io/edge-location-status`,
		`missing_location`,
		`/v1/metadata/geoip`,
		`https://ipinfo.io/country`,
		`https://ifconfig.co/country-iso`,
		`FUGUE_JOIN_USE_MESH_FOR_FLANNEL`,
		`keeping k3s node/flannel address`,
	} {
		testkit.Requiref(t, strings.Contains(script, want), "expected join-cluster install script to contain %q", want)
	}
}

func TestJoinClusterInstallScriptAvoidsRedundantRestarts(t *testing.T) {
	t.Parallel()

	var server Server
	script := server.joinClusterInstallScript("https://api.fugue.pro")

	if got := strings.Count(script, `run_systemd_action_and_wait restart k3s-agent 900`); got != 1 {
		t.Fatalf("expected exactly one k3s-agent restart request in install script, got %d", got)
	}
	testkit.Requiref(t, !strings.Contains(script, `systemctl restart tailscaled`), "expected tailscaled to avoid unconditional restarts")

	for _, want := range []string{
		`log_step() {`,
		`detect_package_manager() {`,
		`ensure_join_prerequisites() {`,
		`ensure_commands_installed curl ip awk df cmp`,
		`Installing join prerequisites for missing commands`,
		`dnf install -y "$@"`,
		`yum install -y "$@"`,
		`microdnf install -y "$@"`,
		`apk add --no-cache "$@"`,
		`zypper --non-interactive install --no-recommends "$@"`,
		`printf 'diffutils'`,
		`printf 'iproute'`,
		`format_duration() {`,
		`run_with_heartbeat() {`,
		`print_install_timeline() {`,
		`FUGUE_PROGRESS_HEARTBEAT_SECONDS="${FUGUE_PROGRESS_HEARTBEAT_SECONDS:-15}"`,
		`wait_for_systemd_unit_active() {`,
		`run_systemd_action_and_wait() {`,
		`write_file_if_changed`,
		`remove_file_if_present`,
		`cmp -s`,
		`restart_k3s_agent_if_needed "${k3s_restart_needed}"`,
		`state="$(systemctl is-active k3s-agent 2>/dev/null || true)"`,
		`if [ "${state}" != "active" ]; then`,
		`if [ "${state}" = "activating" ]; then`,
		`forcing a clean restart so it reloads the latest join configuration`,
		`forcing a clean restart with the updated configuration.`,
		`systemctl stop k3s-agent >/dev/null 2>&1 || true`,
		`systemctl reset-failed k3s-agent >/dev/null 2>&1 || true`,
		`run_systemd_action_and_wait start k3s-agent 900`,
		`run_systemd_action_and_wait start tailscaled 60`,
		`tailscale mesh login failed. The control-plane mesh auth key may be expired`,
		`Waiting for ${unit} to become active`,
		`Heartbeat: long-running steps print progress every ${FUGUE_PROGRESS_HEARTBEAT_SECONDS}s so the install never looks stuck.`,
		`This is normal on a first install.`,
		`Downloading and installing k3s agent binaries`,
		`Installing NFS client tools`,
		`nfs-common`,
		`nfs-utils`,
		`nfs-client`,
		`reconcile_cni_bridge_mtu`,
		`FLANNEL_MTU`,
		`configure_k3s_api_load_balancer() {`,
		`fugue-k3s-api-lb.service`,
		`haproxy -Ws -f /etc/fugue/k3s-api-lb.cfg`,
		`server: "%s"\n' "${FUGUE_JOIN_EFFECTIVE_SERVER:-${FUGUE_JOIN_SERVER}}"`,
		`Requesting join parameters from control plane...`,
		`Cluster node join finished in $(format_duration $(( $(date +%s) - script_started_at ))).`,
		`case "${http_code}" in`,
		`000|409|429|5??)`,
		`--max-time 5`,
		`INSTALL_K3S_SKIP_START="true"`,
		`sanitize_k3s_env_file() {`,
		`sanitize_k3s_agent_environment_files() {`,
		`/etc/systemd/system/k3s-agent.service.env`,
		`/etc/default/k3s-agent`,
		`/etc/sysconfig/k3s-agent`,
		`Sanitized stale K3S_* environment overrides from ${target_path}.`,
		`k3s-agent environment files are already free of stale K3S_* overrides.`,
		`ensure_k3s_agent_service_override() {`,
		`/etc/systemd/system/k3s-agent.service.d/10-fugue-managed.conf`,
		`Environment="K3S_URL="`,
		`Environment="K3S_TOKEN="`,
		`Environment="K3S_CONFIG_FILE="`,
		`Environment="K3S_NODE_LABEL="`,
		`ExecStart=${k3s_binary} agent`,
		`Updated k3s-agent systemd override to ignore stale installer settings.`,
		`ensure_k3s_agent_non_stub_resolv_conf() {`,
		`*stub-resolv.conf)`,
		`/run/systemd/resolve/resolv.conf`,
		`Pointed /etc/resolv.conf at /run/systemd/resolve/resolv.conf for k3s/containerd image pulls`,
		`host_resolv_conf_changed=1`,
		`Reconciling optional local DNS escape hatch`,
		`FUGUE_JOIN_NODE_DNS_ESCAPE_HATCH_ENABLED:-false`,
		`dnsmasq iptables`,
		`iptables-nft`,
		`fugue-node-dns-escape-hatch.service`,
		`fugue-node-dns-escape-hatch.timer`,
		`render_service_host_records() {`,
		`detect_kube_dns_service_ip() {`,
		`Fugue node DNS escape hatch skipping because iptables is unavailable.`,
		`bind-interfaces`,
		`failed to start dnsmasq; removed kube-dns redirect rules`,
		`k3s_restart_needed=1`,
	} {
		testkit.Requiref(t, strings.Contains(script, want), "expected join-cluster install script to contain %q", want)
	}
	testkit.Requiref(t, !strings.Contains(script, "bind-dynamic"), "join-cluster install script must not use dnsmasq bind-dynamic")
}

func TestJoinClusterInstallScriptSupportsResourceCaps(t *testing.T) {
	t.Parallel()

	var server Server
	script := server.joinClusterInstallScript("https://api.fugue.pro")

	for _, want := range []string{
		`FUGUE_LIMIT_CPU`,
		`FUGUE_K3S_VERSION`,
		`FUGUE_LIMIT_MEMORY`,
		`FUGUE_LIMIT_DISK`,
		`FUGUE_LIMIT_DISK_PATH`,
		`--cpu LIMIT`,
		`--memory LIMIT`,
		`--disk LIMIT`,
		`parse_args "$@"`,
		`value="${value#"${value%%[![:space:]]*}"}"`,
		`value="${value%%"${value##*[![:space:]]}"}"`,
		`parse_cpu_millicores() {`,
		`milli="${raw%m}"`,
		`parse_quantity_bytes() {`,
		`local version="${FUGUE_JOIN_K3S_VERSION:-${FUGUE_K3S_VERSION:-}}"`,
		`INSTALL_K3S_VERSION="${version}"`,
		`configure_resource_limits() {`,
		`system-reserved=${system_reserved}`,
		`ephemeral-storage=$(format_bytes_quantity "${reserved}")`,
		`printf 'kubelet-arg:\n'`,
		`FUGUE_KUBELET_SYSTEM_RESERVED="system-reserved=${system_reserved}"`,
		`resource_limit_cpu=${FUGUE_EFFECTIVE_LIMIT_CPU:-}`,
		`resource_limit_memory=${FUGUE_EFFECTIVE_LIMIT_MEMORY:-}`,
		`resource_limit_disk=${FUGUE_EFFECTIVE_LIMIT_DISK:-}`,
		`kubelet_system_reserved=${FUGUE_KUBELET_SYSTEM_RESERVED:-}`,
		`fugue_host_zram_plan`,
		`fugue_host_zram_stage`,
		`fugue_host_zram_activate`,
		`FUGUE_HOST_ZRAM_PERCENT="${FUGUE_HOST_ZRAM_PERCENT:-25}"`,
		`FUGUE_HOST_ZRAM_MIN_NODE_BYTES="${FUGUE_HOST_ZRAM_MIN_NODE_BYTES:-4294967296}"`,
		`FUGUE_HOST_ZRAM_MAX_BYTES="${FUGUE_HOST_ZRAM_MAX_BYTES:-4294967296}"`,
		`printf '  - "fail-swap-on=false"\n'`,
		`host_zram_state=${FUGUE_HOST_ZRAM_STATE:-unknown}`,
		`Kubernetes Pods remain NoSwap`,
	} {
		testkit.Requiref(t, strings.Contains(script, want), "expected join-cluster install script to contain %q", want)
	}
}

func TestJoinClusterInstallScriptHasValidBashSyntax(t *testing.T) {
	t.Parallel()

	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}

	var server Server
	script := server.joinClusterInstallScript("https://api.fugue.pro")
	scriptPath := filepath.Join(t.TempDir(), "join-cluster.sh")
	mustNoErr(t, os.WriteFile(scriptPath, []byte(script), 0o700))

	cmd := exec.Command("bash", "-n", scriptPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("bash -n %s: %v\n%s", scriptPath, err, output)
	}
}

func TestJoinClusterCleanupRemovesStaleSameMachineNode(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Join Cluster Cleanup Tenant")
	key, nodeSecret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)

	_, staleRuntime, err := s.BootstrapClusterNode(nodeSecret, "alicehk2", "https://alicehk2.example.com", nil, "alicehk2", "stale-store-fingerprint")
	mustNoErr(t, err)
	_, currentRuntime, err := s.BootstrapClusterNode(nodeSecret, "fortedrape8", "https://fortedrape8.example.com", nil, "fortedrape8", "machine-123")
	mustNoErr(t, err)

	deletedNodes := make([]string, 0, 1)
	deletedTokens := make([]string, 0, 1)
	kubeServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name": "alicehk2",
							"labels": map[string]string{
								runtime.NodeModeLabelKey:  model.RuntimeTypeManagedOwned,
								runtime.RuntimeIDLabelKey: staleRuntime.ID,
							},
						},
						"status": map[string]any{
							"conditions": []map[string]string{
								{"type": "Ready", "status": "False"},
							},
							"nodeInfo": map[string]string{
								"machineID": "machine-123",
							},
						},
					},
					{
						"metadata": map[string]any{
							"name": "fortedrape8",
							"labels": map[string]string{
								runtime.NodeModeLabelKey:  model.RuntimeTypeManagedOwned,
								runtime.RuntimeIDLabelKey: currentRuntime.ID,
							},
						},
						"status": map[string]any{
							"conditions": []map[string]string{
								{"type": "Ready", "status": "True"},
							},
							"nodeInfo": map[string]string{
								"machineID": "machine-123",
							},
						},
					},
				},
			})
		case "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		case "/api/v1/nodes/alicehk2/proxy/stats/summary", "/api/v1/nodes/fortedrape8/proxy/stats/summary":
			_ = json.NewEncoder(w).Encode(map[string]any{"node": map[string]any{}})
		case "/api/v1/nodes/alicehk2":
			if r.Method != http.MethodDelete {
				http.NotFound(w, r)
				return
			}
			deletedNodes = append(deletedNodes, "alicehk2")
			_ = json.NewEncoder(w).Encode(map[string]any{})
		case "/api/v1/namespaces/kube-system/secrets/bootstrap-token-abc123":
			switch r.Method {
			case http.MethodGet:
				_ = json.NewEncoder(w).Encode(map[string]any{
					"metadata": map[string]any{
						"name": "bootstrap-token-abc123",
						"labels": map[string]string{
							clusterJoinTokenLabelNodeKey: key.ID,
						},
					},
				})
			case http.MethodDelete:
				deletedTokens = append(deletedTokens, "abc123")
				_ = json.NewEncoder(w).Encode(map[string]any{})
			default:
				http.NotFound(w, r)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer kubeServer.Close()

	server := &Server{
		store:                        s,
		clusterJoinServer:            "https://100.64.0.1:6443",
		clusterJoinBootstrapTokenTTL: time.Minute,
		registryPullBase:             "10.128.0.2:30500",
		clusterJoinRegistryEndpoint:  "100.64.0.1:30500",
	}
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	form := url.Values{}
	form.Set("node_key", nodeSecret)
	form.Set("machine_fingerprint", "machine-123")
	form.Set("current_node_name", "fortedrape8")
	form.Set("bootstrap_token_id", "abc123")
	req := httptest.NewRequest(http.MethodPost, "/v1/nodes/join-cluster/cleanup", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	recorder := httptest.NewRecorder()

	server.handleJoinClusterCleanup(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_CLEANUP_NODE_COUNT='1'"), "expected cleanup node count in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_CLEANUP_NODES='alicehk2'"), "expected cleanup node list in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_CLEANUP_RUNTIME_IDS='"+staleRuntime.ID+"'"), "expected cleanup runtime list in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, "FUGUE_JOIN_CLEANUP_BOOTSTRAP_TOKEN_REMOVED='true'"), "expected bootstrap token cleanup result in response body, got %s", body)
	testkit.Requiref(t, slices.Equal(deletedNodes, []string{"alicehk2"}), "expected kube delete for alicehk2, got %+v", deletedNodes)
	testkit.Requiref(t, slices.Equal(deletedTokens, []string{"abc123"}), "expected bootstrap token delete for abc123, got %+v", deletedTokens)

	staleRuntime, err = s.GetRuntime(staleRuntime.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, staleRuntime.Status == model.RuntimeStatusOffline, "expected stale runtime offline, got %q", staleRuntime.Status)
	testkit.Requiref(t, staleRuntime.NodeKeyID == "", "expected stale runtime node key cleared, got %q", staleRuntime.NodeKeyID)
	testkit.Requiref(t, staleRuntime.ClusterNodeName == "", "expected stale runtime cluster node name cleared, got %q", staleRuntime.ClusterNodeName)
	testkit.Requiref(t, !(staleRuntime.FingerprintHash != "" || staleRuntime.FingerprintPrefix != ""), "expected stale runtime fingerprint cleared, got prefix=%q hash=%q", staleRuntime.FingerprintPrefix, staleRuntime.FingerprintHash)

	currentRuntime, err = s.GetRuntime(currentRuntime.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, currentRuntime.Status == model.RuntimeStatusActive, "expected current runtime active, got %q", currentRuntime.Status)
	testkit.Require(t, currentRuntime.ClusterNodeName != "", "expected current runtime to remain attached to its cluster node")
}

func TestRevokeNodeKeyCleansManagedOwnedNodesAndBootstrapTokens(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Revoke Cleanup Tenant")
	key, nodeSecret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	runtimeObj, err := func() (model.Runtime, error) {
		_, runtimeObj, err := s.BootstrapClusterNode(nodeSecret, "worker-1", "https://worker-1.example.com", nil, "worker-1", "fingerprint-1")
		return runtimeObj, err
	}()
	mustNoErr(t, err)
	_, apiSecret := mustCreateAPIKey(t, s, tenant.ID, "runtime-attach", []string{"runtime.attach"})

	deletedNodes := make([]string, 0, 1)
	deletedTokens := make([]string, 0, 1)
	kubeServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/kube-system/secrets":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name": "bootstrap-token-abc123",
						},
					},
				},
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/namespaces/kube-system/secrets/bootstrap-token-abc123":
			deletedTokens = append(deletedTokens, "abc123")
			_ = json.NewEncoder(w).Encode(map[string]any{})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/nodes/"+runtimeObj.ClusterNodeName:
			deletedNodes = append(deletedNodes, runtimeObj.ClusterNodeName)
			_ = json.NewEncoder(w).Encode(map[string]any{})
		default:
			http.NotFound(w, r)
		}
	}))
	defer kubeServer.Close()

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		ClusterJoinServer:            "https://100.64.0.1:6443",
		ClusterJoinBootstrapTokenTTL: time.Minute,
		RegistryPullBase:             "10.128.0.2:30500",
		ClusterJoinRegistryEndpoint:  "100.64.0.1:30500",
	})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/node-keys/"+key.ID+"/revoke", nil)
	req.Header.Set("Authorization", "Bearer "+apiSecret)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	testkit.Requiref(t, strings.Contains(body, `"status":"revoked"`), "expected revoked node key in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, `"deleted_cluster_nodes":["worker-1"]`), "expected deleted cluster node in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, `"deleted_bootstrap_token_ids":["abc123"]`), "expected deleted bootstrap token id in response body, got %s", body)
	testkit.Requiref(t, slices.Equal(deletedNodes, []string{runtimeObj.ClusterNodeName}), "expected deleted managed-owned node %q, got %+v", runtimeObj.ClusterNodeName, deletedNodes)
	testkit.Requiref(t, slices.Equal(deletedTokens, []string{"abc123"}), "expected deleted bootstrap token abc123, got %+v", deletedTokens)

	updatedRuntime, err := s.GetRuntime(runtimeObj.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, updatedRuntime.Status == model.RuntimeStatusOffline, "expected runtime offline after revoke cleanup, got %q", updatedRuntime.Status)
	testkit.Requiref(t, updatedRuntime.NodeKeyID == "", "expected runtime node key cleared after revoke cleanup, got %q", updatedRuntime.NodeKeyID)
	testkit.Requiref(t, updatedRuntime.ClusterNodeName == "", "expected runtime cluster node cleared after revoke cleanup, got %q", updatedRuntime.ClusterNodeName)
}

func TestRevokeNodeKeyInvalidatesExternalRuntimeCredentialsWithoutClusterJoinConfig(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "External Revoke Tenant")
	key, nodeSecret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	runtimeObj, runtimeKey, err := func() (model.Runtime, string, error) {
		_, runtimeObj, runtimeKey, err := s.BootstrapNode(nodeSecret, "worker-1", "https://worker-1.example.com", nil, "worker-1", "fingerprint-1")
		return runtimeObj, runtimeKey, err
	}()
	mustNoErr(t, err)
	if _, _, err := s.AuthenticateRuntimeKey(runtimeKey); err != nil {
		t.Fatalf("authenticate runtime key before revoke: %v", err)
	}
	_, apiSecret := mustCreateAPIKey(t, s, tenant.ID, "runtime-attach", []string{"runtime.attach"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	req := httptest.NewRequest(http.MethodPost, "/v1/node-keys/"+key.ID+"/revoke", nil)
	req.Header.Set("Authorization", "Bearer "+apiSecret)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	testkit.Requiref(t, strings.Contains(body, `"status":"revoked"`), "expected revoked node key in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, `"detached_runtime_ids":["`+runtimeObj.ID+`"]`), "expected detached external runtime id in response body, got %s", body)

	updatedRuntime, err := s.GetRuntime(runtimeObj.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, updatedRuntime.Status == model.RuntimeStatusOffline, "expected runtime offline after revoke cleanup, got %q", updatedRuntime.Status)
	testkit.Requiref(t, updatedRuntime.NodeKeyID == "", "expected runtime node key cleared after revoke cleanup, got %q", updatedRuntime.NodeKeyID)
	testkit.Requiref(t, !(updatedRuntime.AgentKeyPrefix != "" || updatedRuntime.AgentKeyHash != ""), "expected runtime agent key cleared after revoke cleanup, got prefix=%q hash=%q", updatedRuntime.AgentKeyPrefix, updatedRuntime.AgentKeyHash)
	if _, _, err := s.AuthenticateRuntimeKey(runtimeKey); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected runtime key invalid after revoke, got %v", err)
	}
}

func TestNodesEndpointIsDeprecatedCompatibilityView(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Nodes Compatibility Tenant")
	_, nodeSecret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	if _, _, _, err := s.BootstrapNode(nodeSecret, "worker", "https://a.example.com", nil, "worker", "fingerprint-a"); err != nil {
		t.Fatalf("bootstrap node: %v", err)
	}
	_, apiSecret := mustCreateAPIKey(t, s, tenant.ID, "viewer", []string{"project.write"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	req := httptest.NewRequest(http.MethodGet, "/v1/nodes", nil)
	req.Header.Set("Authorization", "Bearer "+apiSecret)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	if recorder.Header().Get("Deprecation") != "true" {
		t.Fatalf("expected deprecation header, got %q", recorder.Header().Get("Deprecation"))
	}
	if !strings.Contains(recorder.Header().Get("Warning"), "/v1/runtimes and /v1/cluster/nodes") {
		t.Fatalf("expected warning header, got %q", recorder.Header().Get("Warning"))
	}
}

func TestNodeKeyUsagesEndpointReturnsRuntimes(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Node Key Usages Tenant")
	key, nodeSecret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	if _, _, _, err := s.BootstrapNode(nodeSecret, "worker", "https://a.example.com", nil, "worker", "fingerprint-a"); err != nil {
		t.Fatalf("bootstrap node: %v", err)
	}
	_, apiSecret := mustCreateAPIKey(t, s, tenant.ID, "viewer", []string{"project.write"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	req := httptest.NewRequest(http.MethodGet, "/v1/node-keys/"+key.ID+"/usages", nil)
	req.Header.Set("Authorization", "Bearer "+apiSecret)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	testkit.Requiref(t, strings.Contains(body, `"usage_count":1`), "expected usage_count in response body, got %s", body)
	testkit.Requiref(t, strings.Contains(body, `"runtimes":[`), "expected runtimes list in response body, got %s", body)
}

func TestListRuntimesAllowsSkippingManagedLocationSync(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Runtime Sync Skip Tenant")
	_, apiSecret := mustCreateAPIKey(t, s, tenant.ID, "viewer", []string{"project.write"})

	clusterClientCalls := 0
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		clusterClientCalls++
		return nil, errors.New("unexpected cluster inventory lookup")
	}

	req := httptest.NewRequest(http.MethodGet, "/v1/runtimes?sync_locations=false", nil)
	req.Header.Set("Authorization", "Bearer "+apiSecret)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	testkit.Requiref(t, clusterClientCalls == 0, "expected managed location sync to be skipped, got %d calls", clusterClientCalls)

	serverTiming := recorder.Header().Get("Server-Timing")
	testkit.Requiref(t, strings.Contains(serverTiming, "store_runtimes;dur="), "expected store_runtimes timing metric, got %q", serverTiming)
	testkit.Requiref(t, !strings.Contains(serverTiming, "runtime_sync;dur="), "expected runtime_sync timing metric to be absent, got %q", serverTiming)
}
