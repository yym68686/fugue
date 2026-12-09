package edge

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/edgegroupfront"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestEdgeControlRouteSourceSurvivesCoreBlackholeAndRejectsGroupReplayAndBlackhole(t *testing.T) {
	const groupID = "edge-group-country-us"
	const edgeID = "edge-us-1"
	const readerToken = "reader-token-0123456789-abcdef-0123456789"
	const keyID = "edge-us-key-v1"
	key := []byte("0123456789abcdef0123456789abcdef")
	root := t.TempDir()
	tokenFile := filepath.Join(root, "reader-token")
	mustNoErr(t, os.WriteFile(tokenFile, []byte(readerToken+"\n"), 0o600))
	keyringFile := filepath.Join(root, "verifier-keyring.json")
	writeEdgeVerifierKeyring(t, keyringFile, groupID, keyID, key)
	cachePath := filepath.Join(root, "routes-cache.json")

	type publication struct {
		bundle   model.EdgeRouteBundle
		sequence uint64
		epoch    uint64
	}
	var publicationMu sync.Mutex
	current := publication{bundle: signedEdgeControlTestBundle(groupID, "generation-one", 1, 0, keyID, key), sequence: 1}
	routeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet || request.URL.Path != edgeControlBundlePath || request.URL.Query().Get("token") != "" || request.Header.Get("Authorization") != "Bearer "+readerToken ||
			request.URL.Query().Get("edge_id") != edgeID || request.URL.Query().Get("edge_group_id") != groupID {
			t.Fatalf("unexpected route request: %s %s", request.Method, request.URL.String())
		}
		testkit.Require(t, !strings.Contains(request.URL.String(), readerToken), "reader token leaked into route URL")
		publicationMu.Lock()
		observed := current
		publicationMu.Unlock()
		w.Header().Set("ETag", strconv.Quote(observed.bundle.Version))
		w.Header().Set(edgeControlGroupHeader, groupID)
		w.Header().Set(edgeControlGenerationHeader, observed.bundle.Generation)
		w.Header().Set(edgeControlPublicationHeader, strconv.FormatUint(observed.sequence, 10))
		w.Header().Set(edgeControlRecoveryEpochHeader, strconv.FormatUint(observed.epoch, 10))
		if request.Header.Get("If-None-Match") == strconv.Quote(observed.bundle.Version) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		_ = json.NewEncoder(w).Encode(observed.bundle)
	}))
	defer routeServer.Close()
	caddy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Check(t, !(r.Method != http.MethodPost || r.URL.Path != "/load"), "unexpected Caddy operation", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusOK)
	}))
	defer caddy.Close()

	service := NewServiceWithRouteBundleSource(config.EdgeConfig{
		APIURL:               "http://127.0.0.1:1",
		EdgeDesiredStateURL:  "http://127.0.0.1:1/v1/edge/nodes/edge-us-1/desired-state",
		EdgeToken:            "heartbeat-token",
		EdgeID:               edgeID,
		EdgeGroupID:          groupID,
		CachePath:            cachePath,
		HTTPTimeout:          100 * time.Millisecond,
		CaddyEnabled:         true,
		CaddyAdminURL:        caddy.URL,
		CaddyListenAddr:      "127.0.0.1:18080",
		CaddyProxyListenAddr: "127.0.0.1:18081",
		CaddyTLSMode:         caddyTLSModeOff,
	}, RouteBundleSourceConfig{
		URL:                 routeServer.URL + edgeControlBundlePath,
		TokenFile:           tokenFile,
		VerifierKeyringFile: keyringFile,
	}, log.New(io.Discard, "", 0))
	defer service.cancelCurrentCaddyWarmup()
	mustNoErr(t, service.SyncOnce(context.Background()))
	status := service.Status()
	testkit.Requiref(t, !(status.RouteBundleSource != edgeControlRouteSourceV1 || status.PublicationSequence != 1 || status.RecoveryEpoch != 0 || status.ServingGeneration != "generation-one"), "unexpected first publication status: %+v", status)

	// An HTTP 200 replay cannot advance the worker's durable publication CAS.
	service.mu.Lock()
	service.etag = ""
	service.mu.Unlock()
	if err := service.SyncOnce(context.Background()); err == nil {
		t.Fatal("replayed edge-control publication unexpectedly replaced LKG")
	}
	if got := service.Status(); got.PublicationSequence != 1 || got.ServingGeneration != "generation-one" || !got.Healthy {
		t.Fatalf("replay did not preserve the group LKG: %+v", got)
	}

	// A newer, correctly signed publication that blackholes every route is also
	// rejected before cache promotion.
	blackhole := signedEdgeControlTestBundle(groupID, "generation-blackhole", 2, 0, keyID, key)
	blackhole.Routes = nil
	blackhole.Signature = ""
	blackhole.Signatures = nil
	blackhole = bundleauth.SignEdgeRouteBundleWithKeyring(blackhole, bundleauth.NewKeyring(string(key), keyID, "", "", nil), 30*time.Minute)
	publicationMu.Lock()
	current = publication{bundle: blackhole, sequence: 2}
	publicationMu.Unlock()
	if err := service.SyncOnce(context.Background()); err == nil {
		t.Fatal("catastrophic edge-control route candidate unexpectedly replaced LKG")
	}
	if got := service.Status(); got.PublicationSequence != 1 || got.ServingGeneration != "generation-one" || !got.Healthy {
		t.Fatalf("catastrophic candidate did not preserve the group LKG: %+v", got)
	}
	state, healthy, serving, bootstrap := inventoryProducerHealth(service.Status(), service.Config)
	testkit.Require(t, !(state != model.EdgeHealthHealthy || !healthy || !serving || bootstrap || !service.Status().StaleCache), "rejected signed candidate invalidated the applied LKG's serving inventory")

	// A process restart verifies and restores the independently signed group LKG
	// without consulting Core.
	restarted := NewServiceWithRouteBundleSource(service.Config, service.RouteBundleSource, log.New(io.Discard, "", 0))
	mustNoErr(t, restarted.LoadCache())
	if got := restarted.Status(); got.PublicationSequence != 1 || got.ServingGeneration != "generation-one" || !got.Healthy {
		t.Fatalf("restart restored the wrong group LKG: %+v", got)
	}
}

func TestEdgeControlRouteSourceRejectsMismatchedGroupVerifier(t *testing.T) {
	root := t.TempDir()
	keyringFile := filepath.Join(root, "verifier-keyring.json")
	writeEdgeVerifierKeyring(t, keyringFile, "edge-group-country-de", "edge-de-key-v1", []byte("0123456789abcdef0123456789abcdef"))
	if _, err := loadEdgeRouteVerifierKeyring(keyringFile, "edge-group-country-us"); err == nil {
		t.Fatal("cross-group verifier keyring unexpectedly accepted")
	}
}

func TestEdgeControlRouteHTTPClientIgnoresEnvironmentProxyAndRedirects(t *testing.T) {
	client := newEdgeRouteBundleHTTPClient(time.Second)
	transport, ok := client.Transport.(*http.Transport)
	if !ok || transport.Proxy != nil || transport.ForceAttemptHTTP2 {
		t.Fatalf("route client can leak group credentials through proxy or HTTP/2: %#v", client.Transport)
	}
	if err := client.CheckRedirect(nil, nil); err == nil {
		t.Fatal("route client unexpectedly follows redirects")
	}
}

func TestEdgeControlReaderCredentialNeverEntersRequestURLOrURLError(t *testing.T) {
	const readerToken = "reader-token-0123456789-abcdef-0123456789"
	root := t.TempDir()
	tokenFile := filepath.Join(root, "token")
	mustNoErr(t, os.WriteFile(tokenFile, []byte(readerToken), 0o600))
	service := NewServiceWithRouteBundleSource(config.EdgeConfig{
		APIURL: "http://core.invalid", EdgeToken: "heartbeat-token", EdgeID: "edge-us-1", EdgeGroupID: "edge-group-country-us",
	}, RouteBundleSourceConfig{
		URL: "http://edge-control-us.fugue-system.svc:8092/v1/edge/routes", TokenFile: tokenFile,
		VerifierKeyringFile: filepath.Join(root, "verifier.json"),
	}, log.New(io.Discard, "", 0))
	request, _, err := service.newRoutesRequestWithSelection(context.Background())
	mustNoErr(t, err)
	urlError := fmt.Errorf("request failed: %s", request.URL.String())
	if request.URL.Query().Get("token") != "" || strings.Contains(request.URL.String(), readerToken) || strings.Contains(urlError.Error(), readerToken) ||
		request.Header.Get("Authorization") != "Bearer "+readerToken {
		t.Fatalf("reader credential escaped fixed Authorization transport: url=%s", request.URL.Redacted())
	}
}

func TestRouteBundleSourceFromEnvIsIndependentFromHeartbeatAPI(t *testing.T) {
	t.Setenv("FUGUE_API_URL", "https://api.example.test")
	t.Setenv("FUGUE_EDGE_ROUTE_BUNDLE_URL", "http://edge-control-us.fugue-system.svc:8092/v1/edge/routes")
	t.Setenv("FUGUE_EDGE_ROUTE_BUNDLE_TOKEN_FILE", "/var/run/secrets/fugue-edge/route-reader/token")
	t.Setenv("FUGUE_EDGE_ROUTE_BUNDLE_VERIFIER_KEYRING_FILE", "/var/run/secrets/fugue-edge/bundle-verifier/keyring.json")
	heartbeat := config.EdgeFromEnv()
	routes := RouteBundleSourceFromEnv()
	testkit.Requiref(t, !(heartbeat.APIURL != "https://api.example.test" ||
		routes.URL != "http://edge-control-us.fugue-system.svc:8092/v1/edge/routes" ||
		routes.TokenFile != "/var/run/secrets/fugue-edge/route-reader/token" ||
		routes.VerifierKeyringFile != "/var/run/secrets/fugue-edge/bundle-verifier/keyring.json"), "edge route source was not independently configured: heartbeat=%+v routes=%+v", heartbeat, routes)
}

func TestProductionEdgeServiceRequiresEdgeControlRouteSource(t *testing.T) {
	service := NewServiceWithEdgeSources(config.EdgeConfig{
		APIURL:      "http://api.example.test",
		EdgeToken:   "edge-heartbeat-token",
		EdgeGroupID: "edge-group-country-us",
	}, RouteBundleSourceConfig{}, InventoryProducerConfig{}, log.New(io.Discard, "", 0))
	if err := service.validateConfig(); err == nil || !strings.Contains(err.Error(), "requires the Edge Control route bundle source") {
		t.Fatalf("missing production Edge Control source was accepted: %v", err)
	}
}

func TestInactiveWorkerLoadsCandidateWithoutChangingActiveWorkerOrAuthority(t *testing.T) {
	const groupID = "edge-group-country-us"
	const readerToken = "reader-token-0123456789-abcdef-0123456789"
	const keyID = "edge-us-key-v1"
	const candidateRecord = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const releaseRecord = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	key := []byte("0123456789abcdef0123456789abcdef")
	now := time.Now().UTC()
	root := t.TempDir()
	tokenFile := filepath.Join(root, "reader-token")
	mustNoErr(t, os.WriteFile(tokenFile, []byte(readerToken+"\n"), 0o600))
	keyringFile := filepath.Join(root, "verifier-keyring.json")
	writeEdgeVerifierKeyring(t, keyringFile, groupID, keyID, key)
	activationFile := writeInventoryActivationFixtureWithBundle(t, now, groupID, model.EdgeSlotA, strings.Repeat("1", 40), "generation-current")

	current := signedEdgeControlTestBundle(groupID, "generation-current", 1, 0, keyID, key)
	canaryRoute := current.Routes[0]
	canaryRoute.Hostname = "candidate-canary.example.test"
	stableRoute := current.Routes[0]
	stableRoute.Hostname = "stable.example.test"
	current.Routes = []model.EdgeRouteBinding{canaryRoute, stableRoute}
	current.Signature, current.Signatures = "", nil
	current = bundleauth.SignEdgeRouteBundleWithKeyring(current, bundleauth.NewKeyring(string(key), keyID, "", "", nil), 30*time.Minute)

	// This is a valid, signed and routable candidate, but deliberately lacks
	// the canary route. The inactive worker may load it; CurrentAuthority must
	// remain on slot A and ordinary traffic must retain the current bundle.
	candidate := signedEdgeControlTestBundle(groupID, "generation-candidate", 2, 0, keyID, key)
	candidate.Routes = []model.EdgeRouteBinding{stableRoute}
	candidate.Signature, candidate.Signatures = "", nil
	candidate = bundleauth.SignEdgeRouteBundleWithKeyring(candidate, bundleauth.NewKeyring(string(key), keyID, "", "", nil), 30*time.Minute)

	var currentRequests, candidateRequests int
	routeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet || request.Header.Get("Authorization") != "Bearer "+readerToken ||
			request.URL.Query().Get("edge_group_id") != groupID {
			t.Fatalf("unexpected route request: %s %s", request.Method, request.URL.String())
		}
		var bundle model.EdgeRouteBundle
		var sequence uint64
		switch request.URL.Path {
		case edgeControlBundlePath:
			currentRequests++
			bundle, sequence = current, 1
		case edgeControlCandidateBundlePath:
			candidateRequests++
			bundle, sequence = candidate, 2
			w.Header().Set(edgeControlCandidateRecordHeader, candidateRecord)
			w.Header().Set(edgeControlReleaseRecordHeader, releaseRecord)
			w.Header().Set(edgeControlCandidateSlotHeader, model.EdgeSlotB)
		default:
			t.Fatalf("unexpected route path: %s", request.URL.Path)
		}
		w.Header().Set("ETag", strconv.Quote(bundle.Version))
		w.Header().Set(edgeControlGroupHeader, groupID)
		w.Header().Set(edgeControlGenerationHeader, bundle.Generation)
		w.Header().Set(edgeControlPublicationHeader, strconv.FormatUint(sequence, 10))
		w.Header().Set(edgeControlRecoveryEpochHeader, "0")
		_ = json.NewEncoder(w).Encode(bundle)
	}))
	defer routeServer.Close()

	newWorker := func(slot, cacheName string) *Service {
		return NewServiceWithRouteBundleSource(config.EdgeConfig{
			APIURL: "http://127.0.0.1:1", EdgeToken: "heartbeat-token", EdgeID: "edge-us-" + slot,
			EdgeGroupID: groupID, EdgeSlot: slot, CachePath: filepath.Join(root, cacheName), HTTPTimeout: time.Second,
		}, RouteBundleSourceConfig{
			URL: routeServer.URL + edgeControlBundlePath, CandidateURL: routeServer.URL + edgeControlCandidateBundlePath,
			TokenFile: tokenFile, VerifierKeyringFile: keyringFile, ActivationStateFile: activationFile,
		}, log.New(io.Discard, "", 0))
	}
	active := newWorker(model.EdgeSlotA, "active-cache.json")
	inactive := newWorker(model.EdgeSlotB, "inactive-cache.json")
	mustNoErr(t, active.SyncOnce(context.Background()))
	mustNoErr(t, inactive.SyncOnce(context.Background()))
	activeStatus, inactiveStatus := active.Status(), inactive.Status()
	testkit.Requiref(t, !(activeStatus.CandidateBundleLoaded || activeStatus.ServingGeneration != "generation-current" || activeStatus.RouteCount != 2), "active worker was changed by candidate loading: %+v", activeStatus)
	testkit.Requiref(t, !(!inactiveStatus.CandidateBundleLoaded || inactiveStatus.CandidateRecordDigest != candidateRecord ||
		inactiveStatus.CandidateReleaseRecordDigest != releaseRecord || inactiveStatus.CandidateWorkerSlot != model.EdgeSlotB ||
		inactiveStatus.ServingGeneration != "generation-candidate" || inactiveStatus.RouteCount != 1), "inactive worker did not bind the candidate: %+v", inactiveStatus)
	activeBundle, ok := active.Bundle()
	testkit.Requiref(t, !(!ok || len(activeBundle.Routes) != 2 || activeBundle.Routes[0].Hostname != "candidate-canary.example.test"), "ordinary current bundle changed: %+v", activeBundle)
	activation, exists, err := edgegroupfront.ReadActivationState(activationFile)
	testkit.Requiref(t, !(err != nil || !exists || activation.ActiveSlot != model.EdgeSlotA || activation.Generation != 1), "candidate loading changed CurrentAuthority: state=%+v exists=%t err=%v", activation, exists, err)
	testkit.Requiref(t, !(currentRequests != 1 || candidateRequests != 1), "route source selection current=%d candidate=%d", currentRequests, candidateRequests)
}

func TestInactiveWorkerTreatsEmptyCandidateAsHealthyLKG(t *testing.T) {
	const groupID = "edge-group-country-us"
	const keyID = "edge-us-key-v1"
	key := []byte("0123456789abcdef0123456789abcdef")
	root := t.TempDir()
	tokenFile := filepath.Join(root, "reader-token")
	mustNoErr(t, os.WriteFile(tokenFile, []byte("reader-token-0123456789-abcdef-0123456789\n"), 0o600))
	keyringFile := filepath.Join(root, "keyring.json")
	writeEdgeVerifierKeyring(t, keyringFile, groupID, keyID, key)
	activationFile := writeInventoryActivationFixture(t, time.Now().UTC(), groupID, model.EdgeSlotA, strings.Repeat("1", 40))
	current := signedEdgeControlTestBundle(groupID, "generation-current", 1, 0, keyID, key)
	routeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		testkit.Requiref(t, request.URL.Path == edgeControlCandidateBundlePath, "unexpected route path %q", request.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer routeServer.Close()

	service := NewServiceWithRouteBundleSource(config.EdgeConfig{
		APIURL: "http://127.0.0.1:1", EdgeToken: "heartbeat-token", EdgeID: "edge-us-b", EdgeGroupID: groupID, EdgeSlot: model.EdgeSlotB,
		CachePath: filepath.Join(root, "cache.json"), HTTPTimeout: time.Second, MaxStale: time.Hour,
	}, RouteBundleSourceConfig{
		URL: routeServer.URL + edgeControlBundlePath, CandidateURL: routeServer.URL + edgeControlCandidateBundlePath,
		TokenFile: tokenFile, VerifierKeyringFile: keyringFile, ActivationStateFile: activationFile,
	}, log.New(io.Discard, "", 0))
	service.recordSyncSuccess(current, strconv.Quote(current.Version), time.Now().UTC(), false)
	mustNoErr(t, service.SyncOnce(context.Background()))
	status := service.Status()
	testkit.Requiref(t, !(!status.Healthy || status.StaleCache || status.LastError != "" || status.ServingGeneration != current.Generation), "empty candidate degraded cached worker: %+v", status)

	// A settled inactive slot continues to receive 204 after its immutable
	// candidate has been cleared. Bundle age remains visible, but it must not
	// make the standby DaemonSet unready or block the next safe transition.
	service.recordNoCandidate(current.ValidUntil.Add(service.Config.MaxStale + time.Minute))
	status = service.Status()
	testkit.Requiref(t, !(!status.Healthy || !status.StaleCache || !status.MaxStaleExceeded || status.Status != "degraded" ||
		status.DegradedReason != "inactive candidate is empty; retaining standby LKG beyond max_stale"), "expired inactive standby was not ready and degraded: %+v", status)
	recorder := httptest.NewRecorder()
	service.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("expired inactive standby readiness=%d body=%s", recorder.Code, recorder.Body.String())
	}

	service.recordNoCandidate(current.ValidUntil.Add(edgeEmergencyLKGMaxAge + time.Minute))
	status = service.Status()
	testkit.Requiref(t, !(status.Healthy || status.Status != "unhealthy"), "inactive standby exceeded emergency retention but remained ready: %+v", status)
	recorder = httptest.NewRecorder()
	service.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("over-retained inactive standby readiness=%d body=%s", recorder.Code, recorder.Body.String())
	}

	service.Config.CaddyEnabled = true
	service.mu.Lock()
	service.metrics.CaddyLastError = "caddy admin unavailable"
	service.mu.Unlock()
	service.recordNoCandidate(current.ValidUntil.Add(service.Config.MaxStale + time.Minute))
	status = service.Status()
	testkit.Requiref(t, !(status.Healthy || status.Status != "caddy-error" || status.CaddyLastError == ""), "inactive standby candidate exception masked Caddy failure: %+v", status)
}

func TestEmptyCandidateRetriesFailedCaddyWithVerifiedCache(t *testing.T) {
	const groupID, keyID = "edge-group-test-a", "test-key"
	key := []byte("0123456789abcdef0123456789abcdef")
	root := t.TempDir()
	tokenFile, keyringFile := filepath.Join(root, "reader-token"), filepath.Join(root, "keyring.json")
	mustNoErr(t, os.WriteFile(tokenFile, []byte("reader-token-0123456789-abcdef-0123456789\n"), 0600))
	writeEdgeVerifierKeyring(t, keyringFile, groupID, keyID, key)
	activationFile := writeInventoryActivationFixture(t, time.Now().UTC(), groupID, model.EdgeSlotA, strings.Repeat("1", 40))
	activationBefore, _ := os.ReadFile(activationFile)
	routes := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Check(t, r.URL.Path == edgeControlCandidateBundlePath, "unexpected serving source", r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer routes.Close()
	var mu sync.Mutex
	ready, attempts := false, 0
	caddy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		attempts++
		testkit.Check(t, !(r.Method != http.MethodPost || r.URL.Path != "/load"), "unexpected Caddy operation", r.Method, r.URL.Path)
		if !ready {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer caddy.Close()
	service := NewServiceWithRouteBundleSource(config.EdgeConfig{APIURL: "http://127.0.0.1:1", EdgeToken: "heartbeat-token", EdgeID: "edge-test", EdgeGroupID: groupID, EdgeSlot: model.EdgeSlotB, CachePath: filepath.Join(root, "cache.json"), HTTPTimeout: time.Second, MaxStale: time.Hour, CaddyEnabled: true, CaddyAdminURL: caddy.URL, CaddyListenAddr: "127.0.0.1:18080", CaddyProxyListenAddr: "127.0.0.1:18081", CaddyTLSMode: caddyTLSModeOff}, RouteBundleSourceConfig{URL: routes.URL + edgeControlBundlePath, CandidateURL: routes.URL + edgeControlCandidateBundlePath, TokenFile: tokenFile, VerifierKeyringFile: keyringFile, ActivationStateFile: activationFile}, log.New(io.Discard, "", 0))
	defer service.cancelCurrentCaddyWarmup()
	bundle := signedEdgeControlTestBundle(groupID, "verified-cache", 1, 0, keyID, key)
	mustNoErr(t, service.writeCache(cacheFile{Version: cacheFileVersion, ETag: strconv.Quote(bundle.Version), CachedAt: time.Now().UTC(), RouteBundleSource: edgeControlRouteSourceV1, PublicationSequence: 1, Bundle: bundle}))
	cacheBefore, _ := os.ReadFile(service.Config.CachePath)
	mustNoErr(t, service.LoadCache())
	publicationBefore, _ := service.currentRoutePublicationAndBundle()
	if err := service.applyCurrentCaddyConfig(context.Background()); err == nil {
		t.Fatal("startup apply unexpectedly succeeded")
	}
	mustNoErr(t, service.SyncOnce(context.Background()))
	testkit.Require(t, !(service.Status().Healthy || service.Status().CaddyLastError == ""), "failed retry masked Caddy failure")
	mu.Lock()
	ready = true
	mu.Unlock()
	mustNoErr(t, service.SyncOnce(context.Background()))
	status := service.Status()
	testkit.Requiref(t, !(!status.Healthy || status.CaddyLastError != "" || status.CaddyAppliedVersion != bundle.Version || service.metricSnapshot().Metrics.CaddyRouteCount == 0), "empty candidate never recovered cached Caddy: %+v", status)
	mu.Lock()
	count := attempts
	mu.Unlock()
	testkit.Requiref(t, count == 3, "expected startup and two bounded sync attempts, got %d", count)
	cacheAfter, _ := os.ReadFile(service.Config.CachePath)
	activationAfter, _ := os.ReadFile(activationFile)
	publicationAfter, current := service.currentRoutePublicationAndBundle()
	testkit.Require(t, !(string(cacheBefore) != string(cacheAfter) || string(activationBefore) != string(activationAfter) || publicationBefore != publicationAfter || current.Version != bundle.Version || !current.ValidUntil.Equal(bundle.ValidUntil)), "Caddy recovery changed artifact, lease or traffic authority")
}

func TestInactiveWorkerRejectsEmptyCandidateAfterActivationChanges(t *testing.T) {
	const groupID = "edge-group-country-us"
	const keyID = "edge-us-key-v1"
	key := []byte("0123456789abcdef0123456789abcdef")
	root := t.TempDir()
	tokenFile := filepath.Join(root, "reader-token")
	mustNoErr(t, os.WriteFile(tokenFile, []byte("reader-token-0123456789-abcdef-0123456789\n"), 0o600))
	keyringFile := filepath.Join(root, "keyring.json")
	writeEdgeVerifierKeyring(t, keyringFile, groupID, keyID, key)
	now := time.Now().UTC()
	activationFile := writeInventoryActivationFixture(t, now, groupID, model.EdgeSlotA, strings.Repeat("1", 40))
	routeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, err := edgegroupfront.ApplyActivationCAS(activationFile, edgegroupfront.ActivationCASRequest{
			GroupID: groupID, ExpectedGeneration: 1, ExpectedSlot: model.EdgeSlotA, TargetSlot: model.EdgeSlotB,
			BundleGeneration: "bundle-generation-2", WorkerSourceCommit: strings.Repeat("2", 40),
			WorkerImageDigest: "sha256:" + strings.Repeat("3", 64), Operation: edgegroupfront.ActivationOperationPromote,
			Reason: "activate worker while candidate request is running",
		}, now.Add(time.Second))
		mustNoErr(t, err)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer routeServer.Close()

	service := NewServiceWithRouteBundleSource(config.EdgeConfig{
		APIURL: "http://127.0.0.1:1", EdgeToken: "heartbeat-token", EdgeID: "edge-us-b", EdgeGroupID: groupID, EdgeSlot: model.EdgeSlotB,
		CachePath: filepath.Join(root, "cache.json"), HTTPTimeout: time.Second,
	}, RouteBundleSourceConfig{
		URL: routeServer.URL + edgeControlBundlePath, CandidateURL: routeServer.URL + edgeControlCandidateBundlePath,
		TokenFile: tokenFile, VerifierKeyringFile: keyringFile, ActivationStateFile: activationFile,
	}, log.New(io.Discard, "", 0))
	current := signedEdgeControlTestBundle(groupID, "generation-current", 1, 0, keyID, key)
	service.recordSyncSuccess(current, strconv.Quote(current.Version), now, false)
	if err := service.SyncOnce(context.Background()); err == nil || !strings.Contains(err.Error(), "authority changed") {
		t.Fatalf("activation race accepted empty inactive candidate: %v", err)
	}
	if status := service.Status(); status.LastError == "" {
		t.Fatalf("activation race was not retained in readiness evidence: %+v", status)
	}
}

func TestCandidateRouteSourceRejectsActivationChangeAndCrossSlotRecord(t *testing.T) {
	root := t.TempDir()
	now := time.Now().UTC()
	activationFile := writeInventoryActivationFixture(t, now, "edge-group-country-us", model.EdgeSlotA, strings.Repeat("1", 40))
	service := NewServiceWithRouteBundleSource(config.EdgeConfig{EdgeGroupID: "edge-group-country-us", EdgeSlot: model.EdgeSlotB}, RouteBundleSourceConfig{
		URL:          "http://edge-control-us.fugue-system.svc:8092" + edgeControlBundlePath,
		CandidateURL: "http://edge-control-us.fugue-system.svc:8092" + edgeControlCandidateBundlePath,
		TokenFile:    filepath.Join(root, "token"), VerifierKeyringFile: filepath.Join(root, "keyring"),
		ActivationStateFile: activationFile,
	}, log.New(io.Discard, "", 0))
	mustNoErr(t, validateEdgeControlRouteSourceConfig(service.edgeRouteSourceConfig()))
	selection, err := service.selectRouteBundleSource()
	testkit.Requiref(t, !(err != nil || !selection.candidate), "inactive candidate selection failed: selection=%+v err=%v", selection, err)
	if _, err := edgegroupfront.ApplyActivationCAS(activationFile, edgegroupfront.ActivationCASRequest{
		GroupID: "edge-group-country-us", ExpectedGeneration: 1, ExpectedSlot: model.EdgeSlotA, TargetSlot: model.EdgeSlotB,
		BundleGeneration: "bundle-generation-2", WorkerSourceCommit: strings.Repeat("2", 40),
		WorkerImageDigest: "sha256:" + strings.Repeat("c", 64), Operation: edgegroupfront.ActivationOperationPromote,
		Reason: "candidate source selection race test",
	}, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := service.validateRouteBundleSourceSelection(selection); err == nil {
		t.Fatal("candidate bundle selection survived an authority CAS change")
	}
	publication := routePublicationMetadata{Source: edgeControlRouteSourceV1, GroupID: "edge-group-country-us", Generation: "generation", PublicationSequence: 1}
	headers := http.Header{}
	headers.Set(edgeControlCandidateRecordHeader, "sha256:"+strings.Repeat("a", 64))
	headers.Set(edgeControlReleaseRecordHeader, "sha256:"+strings.Repeat("b", 64))
	headers.Set(edgeControlCandidateSlotHeader, model.EdgeSlotA)
	if _, err := bindCandidatePublication(headers, publication, model.EdgeSlotB); err == nil {
		t.Fatal("candidate record for another worker slot was accepted")
	}
}

func TestHeartbeatServingAuthorityFollowsFrontActiveSlot(t *testing.T) {
	now := time.Now().UTC()
	activationFile := writeInventoryActivationFixture(t, now, "edge-group-country-us", model.EdgeSlotB, strings.Repeat("1", 40))
	newWorker := func(slot string) *Service {
		root := t.TempDir()
		return NewServiceWithRouteBundleSource(config.EdgeConfig{
			EdgeGroupID: "edge-group-country-us",
			EdgeSlot:    slot,
		}, RouteBundleSourceConfig{
			URL:                 "http://edge-control-us.fugue-system.svc:8092" + edgeControlBundlePath,
			CandidateURL:        "http://edge-control-us.fugue-system.svc:8092" + edgeControlCandidateBundlePath,
			TokenFile:           filepath.Join(root, "token"),
			VerifierKeyringFile: filepath.Join(root, "keyring"),
			ActivationStateFile: activationFile,
		}, log.New(io.Discard, "", 0))
	}

	active, known := newWorker(model.EdgeSlotB).servingActiveForHeartbeat()
	testkit.Requiref(t, !(!known || !active), "front-selected B slot was not reported active: known=%t active=%t", known, active)
	inactive, known := newWorker(model.EdgeSlotA).servingActiveForHeartbeat()
	testkit.Requiref(t, !(!known || inactive), "standby A slot was reported active: known=%t active=%t", known, inactive)
}

func TestActiveWorkerRejectsCurrentPublicationOutsideActivationGeneration(t *testing.T) {
	selection := routeSourceSelection{candidate: false, activeSlot: model.EdgeSlotB, activationGeneration: 2, expectedGeneration: "verified-candidate-generation"}
	oldCurrent := routePublicationMetadata{Source: edgeControlRouteSourceV1, GroupID: "edge-group-country-de",
		Generation: "old-current-generation", PublicationSequence: 40, RecoveryEpoch: 3}
	if err := validateRouteBundleActivationBinding(selection, oldCurrent); err == nil {
		t.Fatal("active worker accepted old current during authority CAS window")
	}
	promoted := oldCurrent
	promoted.Generation = selection.expectedGeneration
	promoted.PublicationSequence++
	mustNoErr(t, validateRouteBundleActivationBinding(selection, promoted))
	selection.candidate = true
	mustNoErr(t, validateRouteBundleActivationBinding(selection, oldCurrent))
}

func TestActiveWorkerAcceptsOnlyActivationBoundCurrentRefresh(t *testing.T) {
	selection := routeSourceSelection{candidate: false, activeSlot: model.EdgeSlotA, activationGeneration: 37,
		expectedGeneration: "routes-current", expectedPublicationSequence: 11341, expectedRecoveryEpoch: 109}
	current := routePublicationMetadata{Source: edgeControlRouteSourceV1, GroupID: "edge-group-country-de",
		Generation: "routes-current", PublicationSequence: 11341, RecoveryEpoch: 109}
	mustNoErr(t, validateRouteBundleActivationBinding(selection, current))
	refreshed := current
	refreshed.PublicationSequence++
	refreshed.RecoveryEpoch++
	refreshed.Generation = "routes-refreshed"
	mustNoErr(t, validateRouteBundleActivationBinding(selection, refreshed))
	for name, mutate := range map[string]func(*routePublicationMetadata){
		"old sequence":        func(value *routePublicationMetadata) { value.PublicationSequence = 11340 },
		"recovery regression": func(value *routePublicationMetadata) { value.RecoveryEpoch = 108 },
		"wrong generation":    func(value *routePublicationMetadata) { value.Generation = "routes-other" },
	} {
		t.Run(name, func(t *testing.T) {
			changed := current
			mutate(&changed)
			if err := validateRouteBundleActivationBinding(selection, changed); err == nil {
				t.Fatal("publication outside the Front authority was accepted")
			}
		})
	}
	generation, sequence, recovery, err := parseActivatedPublicationVersion("routes-current.p11341.r109")
	testkit.Requiref(t, !(err != nil || generation != "routes-current" || sequence != 11341 || recovery != 109), "activation publication version was not parsed exactly: generation=%q sequence=%d recovery=%d err=%v", generation, sequence, recovery, err)
}

func TestActivatedCandidateAttestationFollowsPromotedCurrentPublications(t *testing.T) {
	selection := routeSourceSelection{activeSlot: model.EdgeSlotB, expectedGeneration: "candidate-generation", expectedPublicationSequence: 11502}
	loadedCandidate := routePublicationMetadata{
		Source: edgeControlRouteSourceV1, GroupID: "edge-group-country-us", Generation: "candidate-generation",
		PublicationSequence: 11502, Candidate: true, CandidatePublicationSequence: 11502, CandidateRecord: "sha256:" + strings.Repeat("a", 64),
		ReleaseRecord: "sha256:" + strings.Repeat("b", 64), WorkerSlot: model.EdgeSlotB,
	}
	promoted := routePublicationMetadata{
		Source: edgeControlRouteSourceV1, GroupID: loadedCandidate.GroupID, Generation: loadedCandidate.Generation,
		PublicationSequence: 11502, RecoveryEpoch: 41,
	}
	promoted = retainActivatedCandidateAttestation(selection, model.EdgeSlotB, loadedCandidate, promoted)
	testkit.Requiref(t, !(promoted.Candidate || promoted.CandidateRecord != loadedCandidate.CandidateRecord ||
		promoted.ReleaseRecord != loadedCandidate.ReleaseRecord || promoted.WorkerSlot != loadedCandidate.WorkerSlot || promoted.CandidatePublicationSequence != loadedCandidate.PublicationSequence), "promoted current lost candidate attestation: %+v", promoted)
	refreshed := promoted
	refreshed.Generation = "current-refresh"
	refreshed.PublicationSequence++
	refreshed.CandidatePublicationSequence = 0
	refreshed.CandidateRecord, refreshed.ReleaseRecord, refreshed.WorkerSlot = "", "", ""
	refreshed = retainActivatedCandidateAttestation(selection, model.EdgeSlotB, promoted, refreshed)
	testkit.Requiref(t, !(refreshed.CandidateRecord != "" || refreshed.ReleaseRecord != "" || refreshed.WorkerSlot != "" || refreshed.CandidatePublicationSequence != 0), "new current publication retained stale release attestation: %+v", refreshed)
	samePublication := promoted
	samePublication.CandidateRecord, samePublication.ReleaseRecord, samePublication.WorkerSlot = "", "", ""
	samePublication.Candidate = false
	samePublication = retainActivatedCandidateAttestation(selection, model.EdgeSlotB, promoted, samePublication)
	testkit.Requiref(t, !(samePublication.CandidateRecord != loadedCandidate.CandidateRecord || samePublication.CandidatePublicationSequence != loadedCandidate.PublicationSequence), "same current publication lost release attestation: %+v", samePublication)
	otherSlotCurrent := promoted
	otherSlotCurrent.CandidateRecord, otherSlotCurrent.ReleaseRecord, otherSlotCurrent.WorkerSlot = "", "", ""
	if got := retainActivatedCandidateAttestation(selection, model.EdgeSlotA, loadedCandidate, otherSlotCurrent); got.CandidateRecord != "" {
		t.Fatal("attestation helper unexpectedly rewrote another worker slot")
	}
}

func TestCandidatePublicationMayStartAtIndependentRecoveryEpoch(t *testing.T) {
	current := routePublicationMetadata{
		Source:              edgeControlRouteSourceV1,
		GroupID:             "edge-group-country-de",
		Generation:          "current-generation",
		PublicationSequence: 11233,
		RecoveryEpoch:       3,
	}
	candidate := current
	candidate.Generation = "candidate-generation"
	candidate.PublicationSequence = 11448
	candidate.RecoveryEpoch = 0
	candidate.Candidate = true
	candidate.CandidateRecord = "sha256:" + strings.Repeat("a", 64)
	candidate.ReleaseRecord = "sha256:" + strings.Repeat("b", 64)
	candidate.WorkerSlot = model.EdgeSlotB
	mustNoErr(t, validateRoutePublicationAdvance(current, candidate))
	candidate.Candidate = false
	if err := validateRoutePublicationAdvance(current, candidate); err == nil {
		t.Fatal("ordinary publication regressed recovery epoch was accepted")
	}
}

func TestLegacyCacheDropsUnboundPromotedAttestation(t *testing.T) {
	cached := cacheFile{
		RouteBundleSource: edgeControlRouteSourceV1, PublicationSequence: 11503, RecoveryEpoch: 41,
		CandidateRecordDigest: "sha256:" + strings.Repeat("a", 64), ReleaseRecordDigest: "sha256:" + strings.Repeat("b", 64),
		CandidateWorkerSlot: model.EdgeSlotB, Bundle: model.EdgeRouteBundle{EdgeGroupID: "edge-group-country-us", Generation: "routes"},
	}
	metadata := routePublicationFromCache(cached)
	testkit.Requiref(t, !(metadata.CandidateRecord != "" || metadata.ReleaseRecord != "" || metadata.WorkerSlot != "" || metadata.CandidatePublicationSequence != 0), "legacy promoted cache retained unbound attestation: %+v", metadata)
	cached.Candidate = true
	metadata = routePublicationFromCache(cached)
	testkit.Requiref(t, !(metadata.CandidatePublicationSequence != cached.PublicationSequence || metadata.CandidateRecord != cached.CandidateRecordDigest), "legacy candidate cache lost its publication binding: %+v", metadata)
}

func TestCandidatePublicationCanPromoteToCurrentOnRecoveryAdvance(t *testing.T) {
	previousCandidate := routePublicationMetadata{
		Source:              edgeControlRouteSourceV1,
		GroupID:             "edge-group-country-de",
		Generation:          "candidate-generation",
		PublicationSequence: 11502,
		RecoveryEpoch:       0,
		Candidate:           true,
		CandidateRecord:     "sha256:" + strings.Repeat("a", 64),
		ReleaseRecord:       "sha256:" + strings.Repeat("b", 64),
		WorkerSlot:          model.EdgeSlotB,
	}
	current := previousCandidate
	current.Generation = "current-generation"
	current.PublicationSequence = 11271
	current.RecoveryEpoch = 41
	current.Candidate = false
	current.CandidateRecord = ""
	current.ReleaseRecord = ""
	current.WorkerSlot = ""
	mustNoErr(t, validateRoutePublicationAdvance(previousCandidate, current))
	current.RecoveryEpoch = previousCandidate.RecoveryEpoch
	if err := validateRoutePublicationAdvance(previousCandidate, current); err == nil {
		t.Fatal("candidate-to-current transition without recovery advance was accepted")
	}
}

func signedEdgeControlTestBundle(groupID, generation string, sequence, recoveryEpoch uint64, keyID string, key []byte) model.EdgeRouteBundle {
	now := time.Now().UTC()
	bundle := testBundle(groupPublicationVersion(generation, sequence, recoveryEpoch))
	bundle.Generation = generation
	bundle.EdgeGroupID = groupID
	bundle.Issuer = "fugue-edge-control"
	bundle.GeneratedAt = now
	bundle.Routes[0].EdgeGroupID = groupID
	bundle.Routes[0].RuntimeEdgeGroupID = groupID
	return bundleauth.SignEdgeRouteBundleWithKeyring(bundle, bundleauth.NewKeyring(string(key), keyID, "", "", nil), 30*time.Minute)
}

func writeEdgeVerifierKeyring(t *testing.T, path, groupID, keyID string, key []byte) {
	t.Helper()
	value := edgeRouteVerifierKeyringFile{
		Schema: edgeControlSigningKeyringSchemaV1, Generation: 1,
		Group: edgeRouteVerifierKeyring{GroupID: groupID, PrimaryKeyID: keyID, PrimaryKey: base64.RawURLEncoding.EncodeToString(key)},
	}
	raw, err := json.Marshal(value)
	mustNoErr(t, err)
	mustNoErr(t, os.WriteFile(path, raw, 0o600))
}
