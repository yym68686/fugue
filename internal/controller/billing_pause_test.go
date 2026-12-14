package controller

import (
	"context"
	"encoding/json"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"
)

func TestBillingPauseDoesNotConfuseTerminatingWithStopped(t *testing.T) {
	var pods []kubePod
	testkit.NoErr(t, json.Unmarshal([]byte(`[
	  {"metadata":{"deletionTimestamp":"2026-01-01T00:00:00Z"},"spec":{"nodeName":"node-b"},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}},
	  {"spec":{"nodeName":"node-a"},"status":{"phase":"Running"}},
	  {"spec":{"nodeName":"node-failed"},"status":{"phase":"Failed"}}
	]`), &pods))
	got := observeBillingPausePods(pods)
	testkit.Requiref(t, !(!got.Running || got.Ready || !reflect.DeepEqual(got.Nodes, []string{"node-a", "node-b"})), "bad stop evidence: %+v", got)
}

func TestBillingPauseObservesCNPGInstancesWithoutFugueLabels(t *testing.T) {
	target := store.BillingPauseTarget{TenantID: "tenant", ProjectID: "project"}
	target.ID = "service"
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/apis/postgresql.cnpg.io/v1/namespaces/ns/clusters":
			testkit.CheckEqual(t, r.URL.Query().Get("labelSelector"), "fugue.pro/backing-service-id=service")
			_, _ = io.WriteString(w, `{"items":[{"metadata":{"name":"demo"}}]}`)
		case "/apis/postgresql.cnpg.io/v1/namespaces/ns/clusters/demo":
			_, _ = io.WriteString(w, `{"metadata":{"name":"demo","labels":{"fugue.pro/tenant-id":"tenant","fugue.pro/project-id":"project","fugue.pro/backing-service-id":"service"}}}`)
		case "/api/v1/namespaces/ns/pods":
			testkit.CheckEqual(t, r.URL.Query().Get("labelSelector"), "cnpg.io/cluster=demo")
			_, _ = io.WriteString(w, `{"items":[{"metadata":{"labels":{"cnpg.io/cluster":"demo"}},"spec":{"nodeName":"node"},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer fake.Close()
	client := &kubeClient{baseURL: fake.URL, client: fake.Client()}
	got, err := observeBillingPausePostgres(context.Background(), client, "ns", target)
	testkit.Requiref(t, !(err != nil || !got.Running || !got.Ready || got.Ambiguous || !slices.Equal(got.Nodes, []string{"node"})), "expected ready CNPG workload with stop evidence, got %+v, %v", got, err)
}

func TestBillingPauseRequiresObservedDeploymentGeneration(t *testing.T) {
	ctx := context.Background()
	target := store.BillingPauseTarget{TenantID: "tenant", ProjectID: "project"}
	target.ID = "app"
	for _, tc := range []struct {
		name, deployment string
		stopped          bool
	}{
		{"stale", `{"metadata":{"generation":3,"labels":{"fugue.pro/app-id":"app","fugue.pro/tenant-id":"tenant"}},"spec":{"replicas":0},"status":{"observedGeneration":2}}`, false},
		{"live remaining", `{"metadata":{"generation":3,"labels":{"fugue.pro/app-id":"app","fugue.pro/tenant-id":"tenant"}},"spec":{"replicas":0},"status":{"observedGeneration":3,"replicas":1}}`, false},
		{"verified zero", `{"metadata":{"generation":3,"labels":{"fugue.pro/app-id":"app","fugue.pro/tenant-id":"tenant"}},"spec":{"replicas":0},"status":{"observedGeneration":3}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/apis/apps/v1/namespaces/ns/deployments":
					if r.URL.Query().Get("labelSelector") != billingPauseAppSelector(target) {
						t.Errorf("unexpected ownership selector: %q", r.URL.RawQuery)
					}
					_, _ = io.WriteString(w, `{"items":[{"metadata":{"name":"demo"}}]}`)
				case "/apis/apps/v1/namespaces/ns/deployments/demo":
					_, _ = io.WriteString(w, tc.deployment)
				default:
					http.NotFound(w, r)
				}
			}))
			defer fake.Close()
			client := &kubeClient{baseURL: fake.URL, client: fake.Client()}
			got, err := billingPauseAppDeploymentsStopped(ctx, client, "ns", target)
			testkit.Requiref(t, !(err != nil || got != tc.stopped), "stopped=%v, want %v, err=%v", got, tc.stopped, err)
		})
	}
}

func TestObserveAppPauseDeploymentsRequiresExactTenantAndAppLabels(t *testing.T) {
	target := store.BillingPauseTarget{TenantID: "tenant"}
	target.ID = "app"
	for _, test := range []struct {
		name, deployment string
		stopped          bool
		ready            int
	}{
		{name: "owned and stopped", deployment: `{"metadata":{"generation":3,"labels":{"fugue.pro/app-id":"app","fugue.pro/tenant-id":"tenant"}},"spec":{"replicas":0},"status":{"observedGeneration":3}}`, stopped: true},
		{name: "owned but still ready", deployment: `{"metadata":{"generation":3,"labels":{"fugue.pro/app-id":"app","fugue.pro/tenant-id":"tenant"}},"spec":{"replicas":0},"status":{"observedGeneration":3,"replicas":1,"readyReplicas":1}}`, ready: 1},
		{name: "changed owner", deployment: `{"metadata":{"generation":3,"labels":{"fugue.pro/app-id":"other","fugue.pro/tenant-id":"tenant"}},"spec":{"replicas":0},"status":{"observedGeneration":3}}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/apis/apps/v1/namespaces/ns/deployments":
					_, _ = io.WriteString(w, `{"items":[{"metadata":{"name":"demo"}}]}`)
				case "/apis/apps/v1/namespaces/ns/deployments/demo":
					_, _ = io.WriteString(w, test.deployment)
				default:
					http.NotFound(w, r)
				}
			}))
			defer fake.Close()
			client := &kubeClient{baseURL: fake.URL, client: fake.Client()}
			ready, stopped, err := observeAppPauseDeployments(context.Background(), client, "ns", target)
			if err != nil || stopped != test.stopped || ready != test.ready {
				t.Fatalf("ready=%d stopped=%t err=%v, want ready=%d stopped=%t", ready, stopped, err, test.ready, test.stopped)
			}
		})
	}
}

func TestBillingPausePostgresAllowsStaleProjectLabelAfterProjectMove(t *testing.T) {
	target := store.BillingPauseTarget{TenantID: "tenant", ProjectID: "project-moved"}
	target.ID = "service"
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/apis/postgresql.cnpg.io/v1/namespaces/ns/clusters":
			_, _ = io.WriteString(w, `{"items":[{"metadata":{"name":"demo"}}]}`)
		case "/apis/postgresql.cnpg.io/v1/namespaces/ns/clusters/demo":
			_, _ = io.WriteString(w, `{"metadata":{"name":"demo","labels":{"fugue.pro/tenant-id":"tenant","fugue.pro/project-id":"project-old","fugue.pro/backing-service-id":"service"}}}`)
		case "/api/v1/namespaces/ns/pods":
			_, _ = io.WriteString(w, `{"items":[{"metadata":{"labels":{"cnpg.io/cluster":"demo"}},"spec":{"nodeName":"node"},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer fake.Close()
	client := &kubeClient{baseURL: fake.URL, client: fake.Client()}
	got, err := observeBillingPausePostgres(context.Background(), client, "ns", target)
	testkit.Requiref(t, !(err != nil || !got.Running || !got.Ready || got.Ambiguous || !slices.Equal(got.Nodes, []string{"node"})), "expected moved CNPG workload to stay matched without ambiguity, got %+v, %v", got, err)
}
