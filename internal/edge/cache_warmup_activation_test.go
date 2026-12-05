package edge

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/edgegroupfront"
	"fugue/internal/model"
)

const testCacheWarmupGroup = "edge-group-fixture"

func newActivationWarmupFixture(t *testing.T, path, listener string) (*Service, model.EdgeRouteBundle) {
	t.Helper()
	s := NewServiceWithRouteBundleSource(config.EdgeConfig{
		EdgeID: "fixture-node", EdgeInstanceUID: "fixture-worker-uid",
		EdgeGroupID: testCacheWarmupGroup, EdgeSlot: model.EdgeSlotA, EdgeReleaseEpoch: strings.Repeat("a", 40),
		CaddyEnabled: true, CaddyTLSMode: caddyTLSModeOff, CaddyListenAddr: listener,
		CacheWarmupEnabled: true, CacheWarmupTimeout: 30 * time.Second,
	}, RouteBundleSourceConfig{
		CandidateURL:        "https://authority.example.test/v1/edge/candidate-routes",
		ActivationStateFile: path,
	}, log.New(io.Discard, "", 0))
	bundle := testBundle("cache-warmup-activation")
	bundle.Routes[0].Hostname = "warmup.fixture.test"
	bundle.Routes[0].EdgeGroupID = testCacheWarmupGroup
	bundle.Routes[0].CachePolicyID = "static-assets-immutable-v1"
	s.recordSyncSuccess(bundle, "", time.Now(), false)
	return s, bundle
}

func TestStandbyDoesNotScheduleOrRetryCacheWarmup(t *testing.T) {
	path := writeInventoryActivationFixture(t, time.Now(), testCacheWarmupGroup, model.EdgeSlotB, strings.Repeat("b", 40))
	var requests atomic.Int32
	admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer admin.Close()
	s, bundle := newActivationWarmupFixture(t, path, "127.0.0.1:1")
	s.Config.CaddyAdminURL = admin.URL
	s.Config.CaddyProxyListenAddr = "127.0.0.1:2"
	if s.edgeCacheWarmupSignature(bundle, "current") == "" {
		t.Fatal("fixture is missing a cache warmup route")
	}
	s.recordEdgeCacheWarmup("earlier-failure", "", edgeWarmupReport{}, 0, errors.New("previous cache warmup failed"))
	s.cacheWarmupClientFactory = func(_, _ string) *http.Client {
		t.Error("standby attempted to make a warmup client")
		return nil
	}
	for range 3 {
		if err := s.applyCurrentCaddyConfig(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := s.maybeWarmupCurrentEdgeCache(context.Background(), bundle, "current"); err != nil {
			t.Fatal(err)
		}
	}
	if s.caddyWarmupDone != nil || requests.Load() == 0 {
		t.Fatal("standby must apply Caddy without scheduling an HTTP cache warmup")
	}
}

func TestCacheWarmupDemotionCancelsOnlyItsRequestsAndResumesOnRollback(t *testing.T) {
	now := time.Now()
	path := writeInventoryActivationFixture(t, now, testCacheWarmupGroup, model.EdgeSlotA, strings.Repeat("a", 40))
	started, canceled := make(chan struct{}, 1), make(chan struct{}, 1)
	var block atomic.Bool
	block.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(edgeCacheWarmupHeader) == "1" && block.Load() {
			started <- struct{}{}
			<-r.Context().Done()
			canceled <- struct{}{}
			return
		}
		_, _ = io.WriteString(w, "ok")
	}))
	defer server.Close()
	s, bundle := newActivationWarmupFixture(t, path, server.Listener.Addr().String())
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.maybeWarmupCurrentEdgeCache(ctx, bundle, "current") }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("selected Worker did not start cache warmup")
	}
	write := func(from, to, sha, op string, generation, rollbackOf uint64) {
		t.Helper()
		_, err := edgegroupfront.ApplyActivationCAS(path, edgegroupfront.ActivationCASRequest{
			GroupID: testCacheWarmupGroup, ExpectedGeneration: generation, ExpectedSlot: from, TargetSlot: to,
			BundleGeneration: "test-bundle", WorkerSourceCommit: strings.Repeat(sha, 40),
			WorkerImageDigest: "sha256:" + strings.Repeat(sha, 64), Operation: op,
			RollbackOfGeneration: rollbackOf, Reason: "test cache warmup selection",
		}, now.Add(time.Duration(generation)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
	}
	write("a", "b", "b", edgegroupfront.ActivationOperationPromote, 1, 0)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("warmup should be canceled by the demotion: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("demotion did not cancel an in-flight warmup")
	}
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("warmup HTTP connection was not canceled")
	}
	if s.metrics.CacheWarmupError != 0 {
		t.Fatal("demotion recorded a false cache warmup failure")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatalf("ordinary probe no longer connects: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ordinary probe returned %d", resp.StatusCode)
	}
	block.Store(false)
	write("b", "a", "a", edgegroupfront.ActivationOperationRollback, 2, 2)
	if err := s.maybeWarmupCurrentEdgeCache(ctx, bundle, "current"); err != nil || s.metrics.CacheWarmupSuccess != 1 {
		t.Fatalf("exact Worker did not resume warmup after rollback: %v", err)
	}
}

func TestCacheWarmupActivationFencesPhysicalIdentityAndMissingState(t *testing.T) {
	path := writeInventoryActivationFixture(t, time.Now(), testCacheWarmupGroup, model.EdgeSlotA, strings.Repeat("a", 40))
	s, _ := newActivationWarmupFixture(t, path, "127.0.0.1:1")
	image := "example.test/edge@sha256:" + strings.Repeat("b", 64)
	s.RouteBundleSource.ReporterImageRef = &image
	if generation, allowed := s.cacheWarmupActivation(); !allowed || generation != 1 {
		t.Fatal("exact physical Worker should be allowed to warm")
	}
	image = "example.test/edge@sha256:" + strings.Repeat("a", 64)
	if _, allowed := s.cacheWarmupActivation(); allowed {
		t.Fatal("a retained physical Worker must not warm just because it has the same slot")
	}
	s.RouteBundleSource.ReporterImageRef = nil
	s.RouteBundleSource.ActivationStateFile = path + ".missing"
	if _, allowed := s.cacheWarmupActivation(); allowed {
		t.Fatal("an A/B Worker without activation must not warm")
	}
	s.RouteBundleSource.CandidateURL = ""
	if generation, allowed := s.cacheWarmupActivation(); !allowed || generation != 0 {
		t.Fatal("standalone Worker behavior must not change")
	}
}
