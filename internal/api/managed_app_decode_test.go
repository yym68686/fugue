package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
)

type observationRoundTripper func(*http.Request) (*http.Response, error)

func (f observationRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestTypedObservationPreservesCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := &managedAppStatusClient{baseURL: "https://cluster", client: &http.Client{Transport: observationRoundTripper(func(r *http.Request) (*http.Response, error) { return nil, r.Context().Err() })}}
	if err := c.doJSON(ctx, "/api/v1/namespaces", &kubeTypedResourceList[kubeMetadataEvidence]{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel lost: %v", err)
	}
}

func BenchmarkRuntimeObservationDecode(b *testing.B) {
	// Large fields such as managedFields and env are irrelevant to readiness.
	object := `{"metadata":{"name":"demo","namespace":"tenant-a","generation":3,"managedFields":[{"fieldsV1":{"blob":"` + strings.Repeat("x", 2048) + `"}}]},"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"web","image":"example@sha256:abc","env":[{"name":"DATA","value":"` + strings.Repeat("y", 2048) + `"}]}]}}},"status":{"readyReplicas":1,"observedGeneration":3}}`
	payload := []byte(`{"items":[` + strings.TrimSuffix(strings.Repeat(object+",", 300), ",") + `]}`)
	b.Run("map-roundtrip", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			var list struct{ Items []map[string]any }
			if err := json.Unmarshal(payload, &list); err != nil {
				b.Fatal(err)
			}
			for _, v := range list.Items {
				var out kubeDeploymentRuntimeEvidence
				if err := decodeKubeObject(v, &out); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("typed", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			var list kubeTypedResourceList[kubeDeploymentRuntimeEvidence]
			if err := json.Unmarshal(payload, &list); err != nil {
				b.Fatal(err)
			}
		}
	})
}
