package releaseguardian

import (
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/productioncontrol"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

func TestRegistryRehomePermissionsReaderPinnedReadOnlyTransport(t *testing.T) {
	const token = "synthetic-read-only-token"
	calls := 0
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer "+token || r.URL.Path != "/api/v1/namespaces/fixture" {
			t.Errorf("unexpected provider request: %s %s", r.Method, r.URL.Path)
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"fixture","uid":"fixture-namespace-uid"}}`)
	}))
	defer server.Close()
	cfg := rest.Config{Host: server.URL, BearerToken: token, TLSClientConfig: rest.TLSClientConfig{
		CAData: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}),
	}}
	binding := productioncontrol.ParticipationKubernetesBinding{
		Endpoint: server.URL, CADigest: digest(server.Certificate().Raw), NamespaceUID: "fixture-namespace-uid",
	}
	for _, mutate := range []func(*rest.Config){
		func(c *rest.Config) { c.BearerToken = "" },
		func(c *rest.Config) { c.Insecure = true },
		func(c *rest.Config) { c.Impersonate.UserName = "fixture" },
		func(c *rest.Config) { c.BearerTokenFile = "/fixture/token" },
		func(c *rest.Config) { c.CertData = []byte("fixture-certificate") },
		func(c *rest.Config) { c.Host = "https://127.0.0.1:1" },
		func(c *rest.Config) { c.CAData = []byte("different CA") },
	} {
		bad := cfg
		mutate(&bad)
		if _, err := newRegistryRehomePermissionsReader(&bad, binding); err == nil {
			t.Fatal("unsafe permissions-reader config accepted")
		}
	}
	client, err := newRegistryRehomePermissionsReader(&cfg, binding)
	if err != nil {
		t.Fatal(err)
	}
	ns, err := client.CoreV1().Namespaces().Get(t.Context(), "fixture", metav1.GetOptions{})
	if err != nil || string(ns.UID) != binding.NamespaceUID {
		t.Fatalf("GET failed: %v", err)
	}
	if err := client.CoreV1().Namespaces().Delete(t.Context(), "fixture", metav1.DeleteOptions{}); err == nil ||
		!strings.Contains(err.Error(), "only permits plain GET") {
		t.Fatalf("non-GET not rejected locally: %v", err)
	}
	if calls != 1 {
		t.Fatalf("reader made %d provider calls; want exactly one", calls)
	}
}
