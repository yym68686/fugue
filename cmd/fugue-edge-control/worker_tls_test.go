package main

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"

	"fugue/internal/edgecontrol"
	"fugue/internal/testkit"
)

func TestWorkerTLSConfigValidatesServiceIdentityNotGroupID(t *testing.T) {
	if err := (workerTLSConfig{}).validate(); err != nil {
		t.Fatalf("disabled worker listener: %v", err)
	}
	cfg := workerTLSConfig{"0.0.0.0:8443", "/var/run/fugue/tls", "edge-control-fixture.platform-system.svc"}
	if err := cfg.validate(); err != nil {
		t.Fatalf("valid Service DNS identity: %v", err)
	}
	for _, host := range []string{"edge-group-fixture..svc", "edge-group-fixture.-platform.svc", "*.platform.svc", "edge-group-fixture.platform.svc.evil", "Edge-Control.platform.svc", "edge-group-fixture.platform.svc:8443"} {
		cfg.name = host
		testkit.Checkf(t, cfg.validate() != nil, "invalid TLS Service accepted: %q", host)
	}
}

func TestWorkerTLSListenerPassesOnlyBundleReads(t *testing.T) {
	const name = "edge-control.fixture.svc"
	const query = "edge_group_id=fixture&edge_id=fixture"
	h := workerTLSHandler(name, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Require(t, r.URL.RawQuery == query, "Worker identity query was not forwarded")
		w.WriteHeader(http.StatusNoContent)
	}))
	for _, c := range []struct {
		path, method, sni, host string
		status                  int
	}{
		{edgecontrol.GroupBundleReadPathV1, "GET", name, name, 204},
		{edgecontrol.GroupCandidateBundleReadPathV1, "GET", name, name + ":8443", 204},
		{edgecontrol.GroupCandidateEnvelopeReadPathV1, "GET", name, name, 204},
		{edgecontrol.GroupBundleReadPathV1, "POST", name, name, 404},
		{edgecontrol.GroupBundleReadPathV1, "GET", "other.fixture.svc", name, 404},
		{edgecontrol.GroupBundleReadPathV1, "GET", name, "other.fixture.svc", 404},
		{"/readyz", "GET", name, name, 404},
	} {
		req := httptest.NewRequest(c.method, "https://"+c.host+c.path+"?"+query, nil)
		req.TLS = &tls.ConnectionState{ServerName: c.sni}
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		testkit.Checkf(t, res.Code == c.status, "%s %s, Host=%s, SNI=%s: status %d, want %d", c.method, c.path, c.host, c.sni, res.Code, c.status)
	}
}
