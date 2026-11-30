package controller

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"

	"fugue/internal/store"
)

func TestBillingPauseSettlementEnrollment(t *testing.T) {
	targets := []store.BillingPauseTarget{
		{TenantID: "canary"},
		{TenantID: "canary"},
		{TenantID: "future-tenant"},
		{TenantID: "already-held"},
	}
	for i, id := range []string{"app-1", "app-2", "app-3", "app-4"} {
		targets[i].ID = id
	}
	existing := map[string]bool{"app-4": true}
	for _, tc := range []struct {
		name       string
		configured []string
		want       []string
	}{
		{name: "preview"},
		{name: "only canary", configured: []string{" canary ", ""}, want: []string{"canary"}},
		{name: "global", configured: []string{"*"}, want: []string{"canary", "future-tenant"}},
		{name: "mixed list does not widen scope", configured: []string{"canary", "*"}, want: []string{"canary"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			all, selected := billingPauseTenantPolicy(tc.configured)
			got := billingPauseSettlementTenants(targets, existing, all, selected)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("settles %v, want %v", got, tc.want)
			}
		})
	}
}

func TestBillingPauseDoesNotConfuseTerminatingWithStopped(t *testing.T) {
	var pods []kubePod
	if err := json.Unmarshal([]byte(`[
	  {"metadata":{"deletionTimestamp":"2026-01-01T00:00:00Z"},"spec":{"nodeName":"node-b"},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}},
	  {"spec":{"nodeName":"node-a"},"status":{"phase":"Running"}},
	  {"spec":{"nodeName":"node-failed"},"status":{"phase":"Failed"}}
	]`), &pods); err != nil {
		t.Fatal(err)
	}
	got := observeBillingPausePods(pods)
	if !got.running || got.ready || !reflect.DeepEqual(got.nodes, []string{"node-a", "node-b"}) {
		t.Fatalf("bad stop evidence: %+v", got)
	}
}

func TestBillingPauseObservesCNPGInstancesWithoutFugueLabels(t *testing.T) {
	target := store.BillingPauseTarget{TenantID: "tenant", ProjectID: "project"}
	target.ID = "service"
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/apis/postgresql.cnpg.io/v1/namespaces/ns/clusters":
			if got := r.URL.Query().Get("labelSelector"); got != "fugue.pro/backing-service-id=service" {
				t.Errorf("unexpected cluster selector %q", got)
			}
			_, _ = io.WriteString(w, `{"items":[{"metadata":{"name":"demo"}}]}`)
		case "/apis/postgresql.cnpg.io/v1/namespaces/ns/clusters/demo":
			_, _ = io.WriteString(w, `{"metadata":{"name":"demo","labels":{"fugue.pro/tenant-id":"tenant","fugue.pro/project-id":"project","fugue.pro/backing-service-id":"service"}}}`)
		case "/api/v1/namespaces/ns/pods":
			if got := r.URL.Query().Get("labelSelector"); got != "cnpg.io/cluster=demo" {
				t.Errorf("unexpected instance selector %q", got)
			}
			_, _ = io.WriteString(w, `{"items":[{"metadata":{"labels":{"cnpg.io/cluster":"demo"}},"spec":{"nodeName":"node"},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer fake.Close()
	client := &kubeClient{baseURL: fake.URL, client: fake.Client()}
	got, err := observeBillingPausePostgres(context.Background(), client, "ns", target)
	if err != nil || !got.running || !got.ready || got.ambiguous || !slices.Equal(got.nodes, []string{"node"}) {
		t.Fatalf("expected ready CNPG workload with stop evidence, got %+v, %v", got, err)
	}
}

func TestBillingPauseRequiresObservedDeploymentGeneration(t *testing.T) {
	ctx := context.Background()
	target := store.BillingPauseTarget{TenantID: "tenant", ProjectID: "project"}
	target.ID = "app"
	for _, tc := range []struct {
		name, deployment string
		stopped          bool
	}{
		{"stale", `{"metadata":{"generation":3},"spec":{"replicas":0},"status":{"observedGeneration":2}}`, false},
		{"live remaining", `{"metadata":{"generation":3},"spec":{"replicas":0},"status":{"observedGeneration":3,"replicas":1}}`, false},
		{"verified zero", `{"metadata":{"generation":3},"spec":{"replicas":0},"status":{"observedGeneration":3}}`, true},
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
			if err != nil || got != tc.stopped {
				t.Fatalf("stopped=%v, want %v, err=%v", got, tc.stopped, err)
			}
		})
	}
}
