package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"fugue/internal/runtime"

	"fugue/internal/testkit"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// This rehearsal exercises real defaulting and SSA, not a mocked spec. It
// accepts only an explicitly supplied disposable, loopback kind context.
func TestManagedAppChildAuditLiveKubernetes(t *testing.T) {
	path := os.Getenv("FUGUE_AUDIT_TEST_KUBECONFIG")
	if path == "" {
		t.Skip("requires a disposable local kind fugue-audit-* cluster")
	}
	raw, err := clientcmd.LoadFromFile(path)
	mustNoErr(t, err)
	testkit.Require(t, strings.HasPrefix(raw.CurrentContext, "kind-fugue-audit-"), "refusing non-test Kubernetes context")
	config, err := clientcmd.NewDefaultClientConfig(*raw, &clientcmd.ConfigOverrides{}).ClientConfig()
	mustNoErr(t, err)
	endpoint, err := url.Parse(config.Host)
	testkit.Require(t, !(err != nil || endpoint.Hostname() != "127.0.0.1"), "refusing non-loopback test Kubernetes endpoint")
	httpClient, err := rest.HTTPClientFor(config)
	mustNoErr(t, err)
	c := &kubeClient{baseURL: config.Host, client: httpClient, bearerToken: config.BearerToken}
	ns := fmt.Sprintf("audit-test-%d", time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	if _, err := c.doJSON(ctx, "POST", "/api/v1/namespaces", map[string]any{
		"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": ns},
	}, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := c.doJSON(ctx, "DELETE", "/api/v1/namespaces/"+ns, nil, nil); err != nil {
			t.Error(err)
		}
	})
	deploy, _ := managedAppChildFixture(true)
	service, _ := managedAppChildFixture(false)
	for _, object := range []map[string]any{deploy, service} {
		objectMapField(object, "metadata")["namespace"] = ns
	}
	// The API stores real defaults even though no Pod has to be started.
	objectMapField(deploy, "spec")["replicas"] = 0
	mustNoErr(t, c.applyObjects(ctx, []map[string]any{deploy, service}))
	stats := &kubeWriteStats{}
	ctx = withManagedAppWriteObservation(ctx, stats)
	mustNoErr(t, c.applyObjects(ctx, []map[string]any{deploy, service}))
	mustNoErr(t, c.replaceObjectSpec(ctx, deploy))
	if got := stats.summary(); got != "apply_skipped_noop[apps/v1/Deployment]=1 apply_skipped_noop[v1/Service]=1 replace_spec_skipped_noop[apps/v1/Deployment]=1" {
		t.Fatalf("unexpected Kubernetes writes: %s", got)
	}
	deploymentPath, err := runtime.ObjectAPIPath(ns, deploy)
	mustNoErr(t, err)
	servicePath, err := runtime.ObjectAPIPath(ns, service)
	mustNoErr(t, err)
	before, _, err := c.getRawObject(ctx, servicePath)
	mustNoErr(t, err)
	// Verify a restart or a later audit sees changes made by another field
	// manager, rather than trusting the first pass's observation.
	for _, drift := range []struct{ path, body string }{
		{deploymentPath, `{"spec":{"template":{"spec":{"containers":[{"name":"sample","image":"registry.example/test:changed"}]}}}}`},
		{servicePath, `{"spec":{"selector":{"app":"changed"}}}`},
	} {
		if _, err := c.doRequest(ctx, "PATCH", drift.path+"?fieldManager=drift-test", "application/strategic-merge-patch+json", json.RawMessage(drift.body), nil); err != nil {
			t.Fatal(err)
		}
	}
	stats.reset()
	ctx = withManagedAppWriteObservation(ctx, stats)
	mustNoErr(t, c.applyObjects(ctx, []map[string]any{deploy, service}))
	mustNoErr(t, c.replaceObjectSpec(ctx, deploy))
	if got := stats.summary(); !strings.Contains(got, "apply_attempted[apps/v1/Deployment]=1") || !strings.Contains(got, "apply_attempted[v1/Service]=1") {
		t.Fatalf("external drift was not repaired: %s", got)
	}
	currentDeploy, _, err := c.getRawObject(ctx, deploymentPath)
	testkit.Requiref(t, !(err != nil || !managedAppChildSpecEqual(currentDeploy, deploy)), "deployment did not converge: %v", err)
	currentService, _, err := c.getRawObject(ctx, servicePath)
	testkit.Requiref(t, !(err != nil || !managedAppChildSpecEqual(currentService, service) ||
		nestedObjectValue(before, "spec", "clusterIP") != nestedObjectValue(currentService, "spec", "clusterIP")), "service did not converge with original allocation: %v", err)
}
