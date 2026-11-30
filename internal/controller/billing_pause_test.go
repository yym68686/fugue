package controller

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"fugue/internal/store"
)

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
