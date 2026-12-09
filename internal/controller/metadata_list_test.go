package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
)

func TestNameOnlyListNegotiatesMetadataAndPreservesFallbackAndErrors(t *testing.T) {
	for _, kind := range []string{"PartialObjectMetadataList", "SecretList"} {
		t.Run(kind, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				testkit.Checkf(t, !(r.Header.Get("Accept") != metadataListAccept || r.URL.Query().Get("labelSelector") != "owner=sample" || r.URL.Query().Has("resourceVersion") || r.Method != "GET"), "metadata request changed semantics: %s %s %v", r.Method, r.URL, r.Header)
				if strings.HasSuffix(r.URL.Path, "/missing") {
					http.Error(w, "missing", 404)
					return
				}
				fmt.Fprintf(w, `{"kind":%q,"items":[{"metadata":{"name":"first"},"data":{"unused":"content"}},{"metadata":{"name":"second"}}]}`, kind)
			}))
			defer server.Close()
			client := &kubeClient{client: server.Client(), baseURL: server.URL}
			names, err := client.listNamespacedResourceNames(context.Background(), "/api/v1/namespaces/sample/secrets", "owner=sample")
			testkit.Requiref(t, !(err != nil || !reflect.DeepEqual(names, []string{"first", "second"})), "metadata/fallback result changed: names=%v err=%v", names, err)
			if _, err := client.listNamespacedResourceNames(context.Background(), "/missing", "owner=sample"); err == nil {
				t.Fatal("metadata request hid API failure")
			}
		})
	}
}

func TestReplicaSetMetadataSelectionPreservesOrderingAndFullEvidenceStatus(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Checkf(t, !(r.Method != http.MethodGet || r.URL.Query().Get("labelSelector") != "owner=sample" || r.URL.Query().Has("resourceVersion")), "changed read semantics: %s %s", r.Method, r.URL)
		var items []map[string]any
		for _, item := range []struct{ name, revision, created string }{
			{"old", "8", "2026-01-01T00:00:00Z"},
			{"later", "9", "2026-01-02T00:00:00Z"},
			{"z", "9", "2026-01-03T00:00:00Z"},
			{"a", "9", "2026-01-03T00:00:00Z"},
		} {
			v := map[string]any{"metadata": map[string]any{"name": item.name, "creationTimestamp": item.created, "annotations": map[string]string{"deployment.kubernetes.io/revision": item.revision}}}
			if r.Header.Get("Accept") == "application/json" {
				v["status"] = map[string]int{"readyReplicas": 2}
			} else if r.Header.Get("Accept") != metadataListAccept {
				t.Error("unexpected representation", r.Header.Get("Accept"))
			}
			items = append(items, v)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
	}))
	defer server.Close()
	c := &kubeClient{client: server.Client(), baseURL: server.URL}
	metadata, err := c.listReplicaSetMetadataBySelector(t.Context(), "sample", "owner=sample")
	mustNoErr(t, err)
	full, err := c.listReplicaSetsBySelector(t.Context(), "sample", "owner=sample")
	testkit.Requiref(t, !(err != nil || len(full) != len(metadata) || len(full) != 4), "incomplete list: metadata=%v full=%v err=%v", metadata, full, err)
	for i, want := range []string{"a", "z", "later", "old"} {
		if metadata[i].Metadata.Name != want || !reflect.DeepEqual(metadata[i].Metadata, full[i].Metadata) || full[i].Status.ReadyReplicas != 2 {
			t.Fatalf("changed ordering or lost full evidence at %d: metadata=%+v full=%+v", i, metadata[i], full[i])
		}
	}
}

func TestNameOnlyListRetriesRejectedRepresentationWithoutChangingRead(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		testkit.Checkf(t, r.URL.String() == "/api/v1/namespaces/sample/secrets?labelSelector=owner%3Dsample", "fallback changed read: %s", r.URL)
		switch r.Header.Get("Accept") {
		case "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1,application/json;q=0.9":
			http.Error(w, "unsupported representation", http.StatusNotAcceptable)
		case "application/json":
			fmt.Fprint(w, `{"items":[{"metadata":{"name":"kept"}}]}`)
		default:
			t.Error("unexpected representation", r.Header.Get("Accept"))
		}
	}))
	defer server.Close()
	c := &kubeClient{client: server.Client(), baseURL: server.URL}
	names, err := c.listNamespacedResourceNames(t.Context(), "/api/v1/namespaces/sample/secrets", "owner=sample")
	if err != nil || !reflect.DeepEqual(names, []string{"kept"}) || calls.Load() != 2 {
		t.Fatalf("fallback: %v %v calls=%d", names, err, calls.Load())
	}
}

func TestNodeNameEnumerationRequestsMetadataButStateReadsRemainFresh(t *testing.T) {
	var metadataReads, fullReads, singleReads atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Checkf(t, !(r.Method != http.MethodGet || r.URL.RawQuery != ""), "changed Node read: %s %s", r.Method, r.URL)
		if r.URL.Path == "/api/v1/nodes/worker" {
			singleReads.Add(1)
			testkit.Check(t, r.Header.Get("Accept") == "application/json", "individual Node read lost spec/status")
			fmt.Fprint(w, `{"metadata":{"name":"worker"},"spec":{"unschedulable":true},"status":{"conditions":[{"type":"Ready","status":"False"}]}}`)
			return
		}
		testkit.Checkf(t, r.URL.Path == "/api/v1/nodes", "wrong Node path %s", r.URL.Path)
		if r.Header.Get("Accept") == metadataListAccept {
			metadataReads.Add(1)
			fmt.Fprint(w, `{"kind":"PartialObjectMetadataList","items":[{"metadata":{"name":"worker"}},{"metadata":{"name":" "}},{"metadata":{"name":"second"}}]}`)
		} else {
			fullReads.Add(1)
			fmt.Fprint(w, `{"items":[{"metadata":{"name":"worker"},"status":{"conditions":[{"type":"Ready","status":"True"}]}}]}`)
		}
	}))
	defer server.Close()
	c := &kubeClient{client: server.Client(), baseURL: server.URL}
	names, err := c.listNodeNames(t.Context())
	testkit.Requiref(t, !(err != nil || !reflect.DeepEqual(names, []string{"worker", "second"})), "name enumeration changed: %v %v", names, err)
	ready, err := c.listNodeReadyStates(t.Context())
	testkit.Requiref(t, !(err != nil || !ready["worker"]), "readiness list changed: %v %v", ready, err)
	node, found, err := c.getNode(t.Context(), "worker")
	testkit.Requiref(t, !(err != nil || !found || !node.Spec.Unschedulable || kubeNodeReady(node)), "fresh individual Node state lost: %+v %v", node, err)
	testkit.Require(t, !(metadataReads.Load() != 1 || fullReads.Load() != 1 || singleReads.Load() != 1), "Node read paths unexpectedly reused or changed representation")
}

func TestNodeNameEnumerationFallbackAndFailure(t *testing.T) {
	for _, status := range []int{http.StatusNotAcceptable, http.StatusForbidden, http.StatusInternalServerError} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				testkit.Check(t, r.URL.String() == "/api/v1/nodes", "changed fallback URL", r.URL)
				if r.Header.Get("Accept") == metadataListAccept {
					http.Error(w, "unavailable", status)
					return
				}
				testkit.Check(t, r.Header.Get("Accept") == "application/json", "invalid fallback representation")
				fmt.Fprint(w, `{"items":[{"metadata":{"name":"worker"}}]}`)
			}))
			defer server.Close()
			c := &kubeClient{client: server.Client(), baseURL: server.URL}
			names, err := c.listNodeNames(t.Context())
			if status == http.StatusNotAcceptable {
				testkit.Requiref(t, !(err != nil || !reflect.DeepEqual(names, []string{"worker"}) || calls != 2), "fallback failed: %v %v %d", names, err, calls)
			} else if err == nil || calls != 1 {
				t.Fatalf("API failure hidden or retried: %v %d", err, calls)
			}
		})
	}
}
