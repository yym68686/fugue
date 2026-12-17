package edge

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"io"
	"log"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/routeproof"
)

func eventFixture(t *testing.T, target netip.AddrPort, ca []byte) (*Service, eventGrant, ed25519.PrivateKey) {
	t.Helper()
	cfg := config.EdgeConfig{EdgeGroupID: "group-a", EdgeID: "edge-1", BundleSigningKey: "disposable-route-key", BundleSigningKeyID: "fixture"}
	s := newServiceWithEdgeSources(cfg, RouteBundleSourceConfig{}, InventoryProducerConfig{}, false, log.New(io.Discard, "", 0))
	s.flows.streamBytes = eventBufferBytes
	now := time.Now()
	u := model.EdgeRouteUpstream{UpstreamURL: "https://origin.example.test", ReleaseID: "release-a", Role: "stable", Weight: 100, DeploymentGeneration: "deploy-a"}
	route := model.EdgeRouteBinding{Hostname: "app.example.test", PathPrefix: "/", EdgeGroupID: cfg.EdgeGroupID, RouteKind: model.EdgeRouteKindCustomDomain,
		Status: model.EdgeRouteStatusActive, RoutePolicy: model.EdgeRoutePolicyEnabled, TenantID: "t", AppID: "app", RuntimeID: "runtime",
		RouteGeneration: "gen-a", DecisionID: "decision", UpstreamKind: model.EdgeRouteUpstreamKindMesh, UpstreamScope: model.EdgeRouteUpstreamScopeMesh,
		UpstreamURL: u.UpstreamURL, Upstreams: []model.EdgeRouteUpstream{u}, Streaming: true}
	bundle := bundleauth.SignEdgeRouteBundle(model.EdgeRouteBundle{Version: "release-a", GeneratedAt: now, EdgeID: cfg.EdgeID, EdgeGroupID: cfg.EdgeGroupID,
		Routes: []model.EdgeRouteBinding{route}}, cfg.BundleSigningKey, cfg.BundleSigningKeyID, 2*time.Hour)
	if err := s.verifyBundle(bundle, now); err != nil {
		t.Fatal(err)
	}
	s.recordSyncSuccess(bundle, "", now, false)
	proof, err := routeproof.Digest(route)
	if err != nil {
		t.Fatal(err)
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	e := eventEndpoint{Node: cfg.EdgeID, Group: cfg.EdgeGroupID, Proof: proof, Generation: route.RouteGeneration, Decision: route.DecisionID,
		UID: "instance-a", Address: target, ServerName: "instance-a.origin.example.test", CA: eventHash(ca), Issued: now, Until: now.Add(12 * time.Minute)}
	return s, signEventGrant(t, e, key), key
}

func signEventGrant(t *testing.T, e eventEndpoint, key ed25519.PrivateKey) eventGrant {
	t.Helper()
	raw, err := e.signingBytes()
	if err != nil {
		t.Fatal(err)
	}
	return eventGrant{Endpoint: e, Signature: ed25519.Sign(key, raw)}
}

func fixtureEventPlane(t *testing.T) (*eventPlane, eventGrant, ed25519.PrivateKey) {
	t.Helper()
	ca := []byte("fixture root")
	s, g, k := eventFixture(t, netip.MustParseAddrPort("192.0.2.2:443"), ca)
	p, err := s.newEventPlane([]eventGrant{g}, k.Public().(ed25519.PublicKey), ca, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return p, g, k
}

const streamRequest = "app.example.test\napp.example.test\nPOST\n/v1/tasks\n256\n192.0.2.1\nh2"

func TestEventStreamReceiptsOnlyReleaseOnce(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	p.service.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	result, code := p.admit(context.Background(), streamRequest)
	if code != 200 {
		t.Fatalf("grant = %v", code)
	}
	token := strings.Fields(result)[0]
	f := &p.service.flows
	if f.activeBytes != 2*eventBufferBytes || f.dispatching != 1 {
		t.Fatal("missing upload reservation")
	}
	if !p.receipt(token+" headers 200 0") || !p.receipt(token+" headers 503 0") ||
		f.dispatching != 0 || f.activeBytes != 2*eventBufferBytes || f.originReductions != 0 {
		t.Fatal("early response released an unfinished upload or counted twice")
	}
	if !p.receipt(token+" upload 256 0") || !p.receipt(token+" upload 256 0") ||
		f.activeBytes != eventBufferBytes || f.uploadReleased != eventBufferBytes {
		t.Fatal("wrong upload release")
	}
	if !p.receipt(token+" ok 256 1000") || !p.receipt(token+" abort 256 1000") ||
		f.activeBytes != 0 || f.active != 0 || p.service.metrics.proxyObservations != 1 ||
		p.service.lastBusinessSuccess.IsZero() || p.service.activeProxyRequests != 0 {
		t.Fatal("receipt replay double counted a completion")
	}
}

func TestEventLateReceiptsCannotSettleAnotherStream(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	s := p.service
	s.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	admit := func() string {
		t.Helper()
		grant, code := p.admit(t.Context(), streamRequest)
		if code != 200 {
			t.Fatalf("expected admission, got %d", code)
		}
		return strings.Fields(grant)[0]
	}
	first := admit()
	if !p.receipt(first + " abort 41 0") {
		t.Fatal("cancellation before upload and origin headers went unacknowledged")
	}
	checkFlowDrained(t, &s.flows)
	second := admit()
	for _, late := range []string{" upload 256 0", " headers 200 0", " ok 256 42", " abort 41 0"} {
		if !p.receipt(first + late) {
			t.Fatal("duplicate receipt would cause a delivery retry")
		}
	}
	if s.flows.activeBytes != 2*eventBufferBytes || s.flows.dispatching != 1 || s.activeProxyRequests != 1 ||
		s.metrics.proxyObservations != 1 || !s.lastBusinessSuccess.IsZero() {
		t.Fatal("late receipt overrode the abort or released another stream's capacity")
	}
	if !p.receipt(second+" upload 256 0") || !p.receipt(second+" headers 200 0") || !p.receipt(second+" ok 256 42") {
		t.Fatal("next stream did not settle")
	}
	checkFlowDrained(t, &s.flows)
	if s.metrics.proxyObservations != 2 || s.activeProxyRequests != 0 || s.lastBusinessSuccess.IsZero() {
		t.Fatal("expected exactly one cancellation and one complete response")
	}
}

func TestEventReleaseIdentityAndLease(t *testing.T) {
	p, g, k := fixtureEventPlane(t)
	key := k.Public().(ed25519.PublicKey)
	makePlane := func(g eventGrant) (*eventPlane, error) {
		return p.service.newEventPlane([]eventGrant{g}, key, []byte("fixture root"), time.Now())
	}
	other := g
	other.Endpoint.Address = netip.MustParseAddrPort("192.0.2.3:443")
	if _, err := makePlane(other); err == nil {
		t.Fatal("unsigned destination change")
	}
	for name, edit := range map[string]func(*eventEndpoint){
		"wrong node":         func(e *eventEndpoint) { e.Node = "other" },
		"wrong group":        func(e *eventEndpoint) { e.Group = "other" },
		"different decision": func(e *eventEndpoint) { e.Decision = "new" },
		"wrong root":         func(e *eventEndpoint) { e.CA = "other" },
		"renewal too late":   func(e *eventEndpoint) { e.Until = time.Now().Add(time.Second) },
		"not instance bound": func(e *eventEndpoint) { e.ServerName = "shared.example.test" },
		"malformed tls name": func(e *eventEndpoint) { e.ServerName = "instance-a.origin.example.test\n" },
	} {
		t.Run(name, func(t *testing.T) {
			e := g.Endpoint
			edit(&e)
			if _, err := makePlane(signEventGrant(t, e, k)); err == nil {
				t.Fatal("accepted an invalid grant")
			}
		})
	}
	e := g.Endpoint
	e.UID = "instance-b"
	e.ServerName = "instance-b.origin.example.test"
	next, err := makePlane(signEventGrant(t, e, k))
	if err != nil {
		t.Fatal(err)
	}
	if p.refresh(next) {
		t.Fatal("reused a pool across an endpoint change")
	}
	e = g.Endpoint
	e.Issued = time.Now()
	e.Until = e.Issued.Add(14 * time.Minute)
	next, err = makePlane(signEventGrant(t, e, k))
	if err != nil || !p.refresh(next) {
		t.Fatalf("exact lease renewal: %v", err)
	}
	old, err := makePlane(g)
	if err != nil || p.refresh(old) {
		t.Fatal("older lease replaced the renewed grant")
	}
	if _, err := p.render(netip.MustParseAddrPort("0.0.0.0:443")); err == nil {
		t.Fatal("qualification exposed a public listener")
	}
	cfg, err := p.render(netip.MustParseAddrPort("127.0.0.1:8443"))
	if err != nil {
		t.Fatal(err)
	}
	for _, required := range []string{"retries 0", "strict-sni", "verify required", "verifyhost " + e.ServerName, "proto h2", "http-reuse always", "filter fugue-body\n  filter lua.meter"} {
		if !strings.Contains(cfg, required) {
			t.Fatalf("missing proxy requirement %q", required)
		}
	}
}

func TestEventAdmissionRechecksPublishedRoute(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	s := p.service
	s.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	for _, bad := range []string{
		strings.Replace(streamRequest, "app.example.test", "other.example.test", 1),
		strings.Replace(streamRequest, "/v1/tasks", "/v1/../admin", 1),
		strings.Replace(streamRequest, "/v1/tasks", "/%2Fadmin", 1),
		strings.Replace(streamRequest, "256", "-1", 1),
		strings.Replace(streamRequest, "POST", "CONNECT", 1),
		streamRequest + "\nextra",
	} {
		if _, status := p.admit(context.Background(), bad); status == 200 {
			t.Fatal("accepted untrusted route metadata")
		}
	}
	grant, status := p.admit(context.Background(), streamRequest)
	if status != 200 {
		t.Fatalf("grant %d", status)
	}
	token := strings.Fields(grant)[0]
	previous, _ := s.Bundle()
	bundle := previous
	bundle.Version = "release-b"
	bundle.Routes = append([]model.EdgeRouteBinding(nil), previous.Routes...)
	bundle.Routes[0].DecisionID = "decision-b"
	s.recordSyncSuccess(bundle, "", time.Now(), false)
	if _, status := p.admit(context.Background(), streamRequest); status == 200 {
		t.Fatal("accepted a superseded route decision")
	}
	if p.stopAdmission() != 1 {
		t.Fatal("drain lost a live stream")
	}
	s.recordSyncSuccess(previous, "", time.Now(), false)
	if _, status := p.admit(context.Background(), streamRequest); status == 200 {
		t.Fatal("admission resumed during drain")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { p.receipt(token + " abort 100 0") })
	}
	wg.Wait()
	if p.stopAdmission() != 0 || s.metrics.proxyObservations != 1 || s.flows.active != 0 ||
		s.flows.dispatching != 0 || !s.lastBusinessSuccess.IsZero() {
		t.Fatal("cancellation leaked or became a success")
	}
}

func TestEventSnapshotRequiresCurrentControlAuthority(t *testing.T) {
	p, g, k := fixtureEventPlane(t)
	key := k.Public().(ed25519.PublicKey)
	dir := t.TempDir()
	cfg := p.service.Config
	cfg.CachePath = filepath.Join(dir, "cache")
	verifier := filepath.Join(dir, "verifier")
	signing := strings.Repeat("s", 32)
	writeEdgeVerifierKeyring(t, verifier, cfg.EdgeGroupID, "fixture", []byte(signing))
	s := NewServiceWithEdgeSources(cfg, RouteBundleSourceConfig{VerifierKeyringFile: verifier}, InventoryProducerConfig{}, nil)
	raw, err := json.Marshal([]eventGrant{g})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "endpoints.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	load := func(seq uint64, candidate, corrupt bool) error {
		bundle, _ := p.service.Bundle()
		bundle.Issuer = "fugue-edge-control"
		bundle.Generation = "g"
		bundle.Version = groupPublicationVersion(bundle.Generation, seq, 0)
		bundle = bundleauth.SignEdgeRouteBundle(bundle, signing, "fixture", time.Hour)
		if corrupt {
			bundle.Routes = append([]model.EdgeRouteBinding(nil), bundle.Routes...)
			bundle.Routes[0].AppID = "tamper"
		}
		raw, err := json.Marshal(cacheFile{Version: cacheFileVersion, RouteBundleSource: edgeControlRouteSourceV1,
			PublicationSequence: seq, Candidate: candidate, Bundle: bundle})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cfg.CachePath, raw, 0600); err != nil {
			t.Fatal(err)
		}
		_, err = s.loadEventSnapshot(dir, key, []byte("fixture root"), time.Now())
		return err
	}
	if err := load(2, false, false); err != nil {
		t.Fatal(err)
	}
	if load(1, false, false) == nil || load(3, true, false) == nil || load(3, false, true) == nil {
		t.Fatal("accepted stale, candidate or corrupt authority")
	}
	if err := load(3, false, false); err != nil {
		t.Fatal(err)
	}
}
