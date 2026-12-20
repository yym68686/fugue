package edge

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/testkit"
)

func isProjectedReader(key, node, group string, r *http.Request) bool {
	authority := platformcontrol.DerivePlatformComponentIdentityKeyring(key, "inventory-platform-current", "", "", nil)
	claims, err := platformcontrol.ParsePlatformComponentIdentity(authority, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), time.Now().UTC())
	return err == nil && claims.CredentialID == "edge-route-reader" && claims.NodeID == node &&
		claims.ScopeKey == group && claims.Component == model.PlatformConsumerComponentEdgeWorker &&
		len(claims.ArtifactKinds) == 1 && claims.ArtifactKinds[0] == model.PlatformArtifactKindEdgeRouteBundle
}

// Endpoint selection happens on connect. A retained predecessor may keep
// answering 503 on an otherwise healthy TCP connection after the handoff.
func TestHostProjectionFollowsPrivateServiceHandoff(t *testing.T) {
	const authority = "gateway.example.test"
	ca, roots, cert := relayFixtureCertificates(t, time.Now())
	var requests atomic.Int32
	var retained atomic.Value
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || len(r.TLS.VerifiedChains) == 0 || r.TLS.ServerName != authority {
			t.Error("expected an authenticated publication read")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		switch requests.Add(1) {
		case 1:
			w.WriteHeader(http.StatusNotModified)
		case 2:
			retained.Store(r.RemoteAddr)
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			if r.RemoteAddr == retained.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		}
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert(authority, 2)}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots}
	srv.StartTLS()
	defer srv.Close()
	address := netip.MustParseAddrPort(srv.Listener.Addr().String())
	client := gatewayConfig{Role: "sender", RouteHost: authority, PeerSAN: authority, Address: address,
		Node: "sender", Peer: "receiver", Group: "group"}
	root := writeGatewayFixture(t, ca, client, cert("sender.example.test", 3))
	pub, _ := testkit.Must2(ed25519.GenerateKey(rand.Reader))(t)
	key := filepath.Join(root, "route.pub")
	mustNoErr(t, os.WriteFile(key, pub, 0600))
	host := NewService(config.EdgeConfig{EdgeID: client.Node, EdgeGroupID: client.Group}, log.New(io.Discard, "", 0))
	host.RouteBundleSource = RouteBundleSourceConfig{
		URL:         "https://" + authority + ":" + strconv.Itoa(int(address.Port())) + edgeControlBundlePath,
		BootstrapIP: address.Addr().String(), BootstrapCAFile: filepath.Join(root, "ca.pem"), VerifierKeyringFile: key,
	}
	mustNoErr(t, host.installRouteBundleBootstrap())
	_, _, err := host.configureGateway(root)
	mustNoErr(t, err)
	defer host.RouteBundleHTTPClient.CloseIdleConnections()
	for i, want := range []int{http.StatusNotModified, http.StatusServiceUnavailable, http.StatusOK} {
		req := testkit.Must(http.NewRequestWithContext(t.Context(), http.MethodGet, host.RouteBundleSource.URL, nil))(t)
		if i == 1 {
			req.Header.Set("Accept", observationMedia)
		}
		res := testkit.Must(host.RouteBundleHTTPClient.Do(req))(t)
		res.Body.Close()
		if res.StatusCode != want || requests.Load() != int32(i+1) {
			t.Fatalf("read %d: got HTTP %d after %d requests, want %d without replay", i+1, res.StatusCode, requests.Load(), want)
		}
	}
}

func TestHostProjectionRetainsOriginalReaderAndExpiry(t *testing.T) {
	const node, group, peer, auth = "reader-a", "group-a", "peer-a", "gateway.example.test:9001"
	const key = "0123456789abcdef0123456789abcdef"
	const expected = "/v1/edge/routes?edge_group_id=group-a&edge_id=reader-a"
	now := time.Now().UTC().Truncate(time.Second)
	base := model.EdgeRouteBundle{
		SchemaVersion: model.BundleSchemaVersionV1, Issuer: "fugue-edge-control", EdgeGroupID: group,
		GeneratedAt: now, Generation: "g-1", Version: groupPublicationVersion("g-1", 3, 1),
		Routes: []model.EdgeRouteBinding{{Hostname: "tenant.example.test", TenantID: "t", AppID: "app-a"}},
	}
	signed := bundleauth.SignEdgeRouteBundleWithKeyring(base, bundleauth.NewKeyring(key, "key-a", "", "", nil), time.Minute)
	readerFile, readerKey := writeInventoryProducerKeyringFixture(t, group)
	var reads atomic.Int32
	var response atomic.Value
	control := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		if r.RequestURI != expected || r.Method != "GET" || r.Header.Get("X-Forwarded-For") != "" || r.Header.Get("Cookie") != "" {
			t.Error("unexpected forwarded request")
		}
		w.Header().Set(edgeControlGroupHeader, group)
		w.Header().Set(edgeControlGenerationHeader, signed.Generation)
		w.Header().Set(edgeControlPublicationHeader, "3")
		w.Header().Set(edgeControlRecoveryEpochHeader, "1")
		w.Header().Set("ETag", strconv.Quote("release"))
		b := signed
		if !isProjectedReader(readerKey, node, group, r) {
			t.Error("wrong scoped route reader credential")
		}
		switch response.Load().(string) {
		case "reader":
		case "held":
			if r.Header.Get("If-None-Match") != strconv.Quote("release") {
				t.Error("lost held reader ETag")
			}
			w.WriteHeader(http.StatusNotModified)
			return
		case "changed":
			b.Routes = nil
		case "rollback":
			w.Header().Set(edgeControlPublicationHeader, "1")
		default:
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(b)
	}))
	defer control.Close()
	public, private := testkit.Must2(ed25519.GenerateKey(rand.Reader))(t)
	svc := NewService(config.EdgeConfig{EdgeID: peer, EdgeGroupID: group}, log.New(io.Discard, "", 0))
	verifier := filepath.Join(t.TempDir(), "group")
	writeEdgeVerifierKeyring(t, verifier, group, "key-a", []byte(key))
	svc.RouteBundleSource = RouteBundleSourceConfig{URL: control.URL + edgeControlBundlePath, VerifierKeyringFile: verifier}
	svc.InventoryProducer.IdentityKeyringFile = readerFile
	svc.RouteBundleHTTPClient = control.Client()
	g := &serviceGateway{service: svc, peer: node, projection: &routeProjection{authority: auth, signer: private}}
	request := func(path, token string, expectedStatus int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest("GET", path, nil)
		req.Host = auth
		// The TLS transport independently verifies the client certificate.
		ca := control.Certificate()
		req.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{ca}}, PeerCertificates: []*x509.Certificate{ca}}
		if token == "injected" {
			req.Header.Set("Authorization", "Bearer injected")
		}
		response.Store(token)
		req.Header.Set("X-Forwarded-For", "192.0.2.1")
		req.Header.Set("Cookie", "must not reach group control")
		if token == "held" {
			req.Header.Set("If-None-Match", strconv.Quote("release"))
		}
		w := httptest.NewRecorder()
		g.ServeHTTP(w, req)
		if w.Code != expectedStatus {
			t.Fatalf("%q got status %d, expected %d", token, w.Code, expectedStatus)
		}
		if expectedStatus != 200 && w.Body.Len() != 0 {
			t.Fatal("disclosed unverified upstream content")
		}
		return w
	}
	for _, path := range []string{strings.Replace(expected, node, "other", 1), strings.Replace(expected, group, "other", 1), expected + "&edge_id=extra", strings.Replace(expected, "/routes", "/candidate-routes", 1)} {
		request(path, "reader", 403)
	}
	request(expected, "injected", 403)
	svc.InventoryProducer.IdentityKeyringFile = ""
	request(expected, "reader", 503)
	svc.InventoryProducer.IdentityKeyringFile = readerFile
	if reads.Load() != 0 {
		t.Fatal("a different target reached the route store")
	}
	request(expected, "revoked", 401)
	request(expected, "rollback", 503)
	request(expected, "changed", 503)
	request(expected, "held", 304)
	w := request(expected, "reader", 200)
	var got model.EdgeRouteBundle
	testkit.NoErr(t, json.Unmarshal(w.Body.Bytes(), &got))
	if got.Signature == signed.Signature || len(got.Signatures) != 0 || got.ValidUntil != signed.ValidUntil || got.Version != signed.Version {
		t.Fatal("projection changed lifetime, generation or leaked group MAC")
	}
	pub := &routeProjection{verifier: public}
	testkit.NoErr(t, pub.verify(got, node, now))
	if pub.verify(got, peer, now) == nil || pub.verify(got, node, got.ValidUntil) == nil || pub.verify(signed, node, now) == nil {
		t.Fatal("accepted another recipient, expired route or cluster signature")
	}
	other, _ := testkit.Must2(ed25519.GenerateKey(rand.Reader))(t)
	if (&routeProjection{verifier: other}).verify(got, node, now) == nil {
		t.Fatal("accepted a retired signing key")
	}
	got.Routes[0].TenantID = "another"
	if pub.verify(got, node, now) == nil {
		t.Fatal("accepted tenant change")
	}
	svc.Config.Draining = true
	request(expected, "reader", 503)
	if reads.Load() != 5 {
		t.Fatal("a draining gateway fetched a new publication")
	}
}
