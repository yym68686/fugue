package main

import (
	"context"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

func TestRehomeSuccessorKubernetesReaderCannotMutate(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != "GET" || r.URL.Path != "/api/v1/namespaces/fixture/pods" ||
			r.URL.Query().Get("labelSelector") != "app=fixture" || r.URL.Query().Get("limit") != "101" {
			t.Errorf("unexpected provider request: %s %s", r.Method, r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"PodList","metadata":{},"items":[]}`)
	}))
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	reads, err := newRehomeSuccessorReads(&rest.Config{Host: server.URL, TLSClientConfig: rest.TLSClientConfig{CAData: ca}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := reads.readProvider(ctx, nil, "", "get", "pods", "--namespace", "fixture", "--selector", "app=fixture", "--output", "json"); err != nil {
		t.Fatal(err)
	}
	if _, err := reads.readProvider(ctx, nil, "", "get", "pods", "--namespace", "fixture", "--selector", "", "--output", "json"); err == nil {
		t.Fatal("accepted an unbounded list")
	}
	if _, err := reads.readProvider(ctx, nil, "", "exec", "fixture", "--namespace", "fixture", "--", "id"); err == nil {
		t.Fatal("successor reader allowed an exec")
	}
	if err := reads.client.CoreV1().Pods("fixture").Delete(ctx, "fixture", metav1.DeleteOptions{}); err == nil || !strings.Contains(err.Error(), "non-read") {
		t.Fatalf("expected local provider write denial, got %v", err)
	}
	if requests.Load() != 1 {
		t.Fatalf("unexpected number of requests: %d", requests.Load())
	}
}
