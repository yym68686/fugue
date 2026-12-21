package edge

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
)

func TestResponseTimingUsesOnlyCompletedHeaderIntervals(t *testing.T) {
	obs := edgeProxyObservation{
		DispatchWait: 2 * time.Millisecond, CacheLookup: time.Millisecond,
		OriginWroteRequest: true, OriginRequestWrite: 3 * time.Millisecond,
		Upstream: time.Second,
	}
	obs.initializeOriginTrace()
	const local = "fugue_queue;dur=2.000, fugue_cache_lookup;dur=1.000"
	if got := obs.serverTiming(true); got != local {
		t.Fatalf("missing first byte must not fall back to total upstream duration in headers: %q", got)
	}
	if got := originResponseHeaderWait(obs); got != 997*time.Millisecond {
		t.Fatalf("final log should still account for total wait, got %v", got)
	}
	obs.OriginTTFB = 11 * time.Millisecond
	if got := obs.serverTiming(false); got != local {
		t.Fatalf("cache hit exposed origin timing: %q", got)
	}
	if got := obs.serverTiming(true); got != local+", fugue_origin_wait;dur=8.000, fugue_origin_ttfb;dur=11.000" {
		t.Fatalf("expected measured request-to-first-byte interval: %q", got)
	}
}

func TestStableReleaseAssetCache(t *testing.T) {
	t.Parallel()
	var hits atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		w.Header().Set("Cache-Control", "max-age=31536000")
		w.Header().Set("Content-Type", "application/javascript")
		w.Header().Set("Vary", "Accept-Encoding")
		switch strings.Split(strings.TrimPrefix(r.URL.Path, "/assets/"), "-")[0] {
		case "cookie":
			w.Header().Set("Set-Cookie", "session=private")
		case "private":
			w.Header().Set("Cache-Control", "private, max-age=3600")
		case "revalidate":
			w.Header().Set("Cache-Control", "no-cache, max-age=3600")
		case "vary":
			w.Header().Add("Vary", "Accept-Language")
		case "html":
			w.Header().Set("Content-Type", "text/html")
		case "json":
			w.Header().Set("Content-Type", "application/json")
		case "zero":
			w.Header().Set("Cache-Control", "public, max-age=0")
		case "old":
			w.Header().Set("Cache-Control", "max-age=30")
			w.Header().Set("Age", "30")
		case "aged":
			w.Header().Set("Cache-Control", "max-age=300")
			w.Header().Set("Age", "120")
		}
		fmt.Fprintf(w, "asset-%d", n)
	}))
	defer backend.Close()
	s := NewService(config.EdgeConfig{AssetCachePath: t.TempDir(), AssetCacheMaxBytes: 1 << 20}, log.New(io.Discard, "", 0))
	mustNoErr(t, s.collectHTTPCache(context.Background(), time.Now()))
	bundle := testBundle("stable-a")
	route := &bundle.Routes[0]
	route.UpstreamURL = backend.URL
	route.CachePolicyID = "assets"
	route.CacheNamespace = "unchanged"
	route.DeploymentGeneration = "g1"
	route.Upstreams = []model.EdgeRouteUpstream{{Role: model.AppReleaseRoleStable, ReleaseID: "release-a", Status: model.EdgeRouteStatusActive, Weight: 100, UpstreamURL: backend.URL, DeploymentGeneration: "g1"}}
	bundle.CachePolicies = []model.CachePolicy{{ID: "assets", Kind: model.CachePolicyKindStaticAssets, PathPatterns: []string{"*.js", "/assets/*"}, TTLSeconds: 31536000, VaryAllowlist: []string{"Accept-Encoding"}, PurgeMode: model.CachePolicyPurgeModeGeneration, EdgeCacheControl: "public, max-age=31536000, immutable"}, {ID: "pages", Kind: model.CachePolicyKindHTMLDocuments, PathPatterns: []string{"/"}, TTLSeconds: 60}}
	publish := func(version string) {
		bundle.Version = version
		s.recordSyncSuccess(bundle, version, time.Now().UTC(), false)
	}
	publish("stable-a")
	const path = "/assets/app-Q9v2_W8z.js"
	get := func(path, encoding, header, want string) *httptest.ResponseRecorder {
		t.Helper()
		before := hits.Load()
		req := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro"+path, nil)
		req.Header.Set("Accept-Encoding", encoding)
		if header != "" {
			req.Header.Set(header, "fixture")
		}
		rec := httptest.NewRecorder()
		s.ProxyHandler().ServeHTTP(rec, req)
		got := rec.Header().Get("X-Fugue-Cache")
		if got == "" {
			got = "bypass"
		}
		if rec.Code != 200 || got != want || (hits.Load() == before) != (want == "hit") {
			t.Fatalf("%s %s %s got %d %q, origin delta %d, want %q", path, encoding, header, rec.Code, got, hits.Load()-before, want)
		}
		return rec
	}
	miss := get(path, "br, gzip", "", "miss")
	hit := get(path, "br, gzip", "", "hit")
	for _, metric := range []string{"fugue_before_origin", "fugue_origin_acquire", "fugue_origin_wait", "fugue_worker_headers"} {
		if !strings.Contains(strings.Join(miss.Header().Values("Server-Timing"), ","), metric+";dur=") {
			t.Fatalf("missing %s from %v", metric, miss.Header().Values("Server-Timing"))
		}
	}
	if !strings.Contains(strings.Join(hit.Header().Values("Server-Timing"), ","), "fugue_worker_headers;dur=") {
		t.Fatal("hit did not measure its own Worker header latency")
	}
	if miss.Body.String() != hit.Body.String() || len(hit.Header().Values(edgeRequestIDHeader)) != 1 || miss.Header().Get(edgeRequestIDHeader) == hit.Header().Get(edgeRequestIDHeader) || strings.Contains(strings.Join(hit.Header().Values("Server-Timing"), ","), "fugue_origin") {
		t.Fatalf("hit replayed stale request metadata or changed bytes: %v", hit.Header())
	}
	get(path, "br;q=0, gzip", "", "miss")
	for _, h := range []string{"Cookie", "Authorization", "X-API-Key", "Proxy-Authorization", "X-Fugue-Release-Stickiness", edgeHealthProbeHeader,
		"Range", "If-None-Match", "RSC"} {
		get(path, "br, gzip", h, "bypass")
	}
	for _, name := range []string{"X-Fugue-Route-Probe", "X-Fugue-Route-Probe-Nonce"} {
		req := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro"+path, nil)
		req.Header.Set("Accept-Encoding", "br, gzip")
		req.Header.Set(name, "invalid")
		if cacheableReleaseAsset(req, *route) {
			t.Fatalf("%s must bypass the shared cache", name)
		}
	}
	get("/assets/aged-Q9v2_W8z.js", "identity", "", "miss")
	aged := get("/assets/aged-Q9v2_W8z.js", "identity", "", "hit")
	if aged.Header().Get("Age") != "120" || aged.Header().Get("Cache-Control") != "max-age=300" {
		t.Fatalf("shared cache extended freshness: %v", aged.Header())
	}
	for _, name := range []string{"private", "cookie", "revalidate", "vary", "html", "json", "zero", "old"} {
		response := get("/assets/"+name+"-Q9v2_W8z.js", "identity", "", "bypass")
		if response.Header().Get("X-Fugue-Cache") != "bypass" {
			t.Fatalf("%s did not reach response eligibility checks", name)
		}
	}
	for _, url := range []string{"/", "/assets/app.js", "/api/info-Q9v2_W8z.js", "/healthz"} {
		get(url, "identity", "", "bypass")
	}
	stable := route.Upstreams[0]
	changed := stable
	changed.ReleaseID = "release-b"
	route.Upstreams = []model.EdgeRouteUpstream{changed}
	publish("stable-b")
	get(path, "br, gzip", "", "miss")
	route.Upstreams = []model.EdgeRouteUpstream{stable, changed}
	publish("split")
	get(path, "br, gzip", "", "bypass")
	route.Upstreams = []model.EdgeRouteUpstream{stable}
	publish("rollback")
	get(path, "br, gzip", "", "hit")
	stable.DeploymentGeneration = "g2"
	route.Upstreams = []model.EdgeRouteUpstream{stable}
	publish("replacement")
	get(path, "br, gzip", "", "miss")
}
