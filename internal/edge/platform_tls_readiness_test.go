package edge

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/routeartifact"
	"fugue/internal/testkit"
	"io"
	"log"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type tlsProbeBufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c tlsProbeBufferedConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

func TestTLSReadinessTransportVerifiesCertificateAndProxyHeader(t *testing.T) {
	for _, scenario := range []string{"trusted", "proxy", "untrusted", "wrong hostname", "expired", "future"} {
		t.Run(scenario, func(t *testing.T) {
			now := time.Now()
			before, after := now.Add(-time.Hour), now.Add(time.Hour)
			if scenario == "expired" {
				before, after = now.Add(-2*time.Hour), now.Add(-time.Hour)
			}
			if scenario == "future" {
				before, after = now.Add(time.Hour), now.Add(2*time.Hour)
			}
			cert, key := testCaddyTLSKeyPairAt(t, "tls.example.test", before, after)
			pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
			mustNoErr(t, err)
			roots := x509.NewCertPool()
			roots.AppendCertsFromPEM([]byte(cert))
			if scenario == "untrusted" {
				roots = x509.NewCertPool()
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			mustNoErr(t, err)
			defer listener.Close()
			done := make(chan error, 1)
			go func() {
				raw, e := listener.Accept()
				if e != nil {
					done <- e
					return
				}
				defer raw.Close()
				raw.SetDeadline(time.Now().Add(2 * time.Second))
				var conn net.Conn = raw
				if scenario == "proxy" {
					reader := bufio.NewReader(raw)
					header, e := reader.ReadString('\n')
					if e != nil {
						done <- e
						return
					}
					if !strings.HasPrefix(header, "PROXY TCP4 ") {
						done <- errors.New("missing PROXY header")
						return
					}
					conn = tlsProbeBufferedConn{Conn: raw, reader: reader}
				}
				server := tls.Server(conn, &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12})
				done <- server.Handshake()
			}()
			hostname := "tls.example.test"
			if scenario == "wrong hostname" {
				hostname = "other.example.test"
			}
			leaf, err := probePlatformTLSWithRoots(context.Background(), listener.Addr().String(), hostname, scenario == "proxy", time.Second, roots)
			expected := scenario == "trusted" || scenario == "proxy"
			testkit.Requiref(t, !((err == nil) != expected || (leaf != nil) != expected), "certificate verification mismatch: %v", err)
			serverErr := <-done
			testkit.Require(t, !(expected && serverErr != nil), serverErr)
		})
	}
	for _, address := range []string{"example.test:443", "192.0.2.1:443", "127.0.0.1:0", "127.0.0.1:65536"} {
		testkit.WantErr(t, testkit.Err(localTLSProbeAddress(address)), "nonlocal or invalid target accepted", address)
	}
	if address, err := localTLSProbeAddress("0.0.0.0:8443"); err != nil || address != "127.0.0.1:8443" {
		t.Fatal(address, err)
	}
}

func tlsReadinessFixture(t *testing.T) (*Service, edgePlatformCandidate, model.PlatformArtifact, platformTLSCandidatePayload, *x509.Certificate) {
	t.Helper()
	candidate, route := tlsShadowFixtures(t)
	s := NewService(config.EdgeConfig{EdgeID: "node-a", EdgeGroupID: "edge-group-test", BundleSigningKey: "synthetic-tls-key", BundleSigningKeyID: "signer", CaddyEnabled: true, CaddyTLSMode: caddyTLSModePublicOnDemand, CaddyListenAddr: "127.0.0.1:8443"}, log.New(io.Discard, "", 0))
	payload := testkit.Must(s.verifyPlatformTLSCandidate(candidate, route))(t)
	payload.Policy.TLSReadiness = &platformconfig.ReadinessProbePolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 1, FactFreshnessSeconds: 120, MaxConcurrency: 2, MaxProbes: 100}
	bundle := testkit.Must(routeartifact.MaterializeForGroup(route.Artifact, "edge-group-test"))(t)
	bundle.ValidUntil = time.Now().Add(time.Minute)
	s.recordSyncSuccess(bundle, "", time.Now(), false)
	s.recordCaddyApply(bundle.Version, len(bundle.Routes), "config", nil)
	cert, key := testCaddyTLSKeyPair(t, payload.Certificates[0].Hostname)
	pair := testkit.Must(tls.X509KeyPair([]byte(cert), []byte(key)))(t)
	leaf := testkit.Must(x509.ParseCertificate(pair.Certificate[0]))(t)
	return s, candidate, route.Artifact, payload, leaf
}

func TestTLSReadinessFreshnessBindingAndRestart(t *testing.T) {
	s, candidate, route, payload, leaf := tlsReadinessFixture(t)
	calls := 0
	probe := func(context.Context, string, string, bool, time.Duration) (*platformTLSCertificate, error) {
		calls++
		return &platformTLSCertificate{Leaf: leaf, ValidUntil: leaf.NotAfter}, nil
	}
	receipt, err := s.observePlatformTLSReadiness(context.Background(), candidate, route, nil, payload, probe)
	mustNoErr(t, err)
	testkit.Require(t, !(calls != 1 || len(receipt.Facts) != 1 || !receipt.Facts[0].Ready || receipt.Facts[0].ValidUntil.After(receipt.BundleValidUntil)), "unbound TLS fact", receipt)
	s.platformTLSReadiness = receipt
	s.platformTLSCandidate.State = "shadow_verified"
	original, _ := json.Marshal(receipt)
	reused, err := s.observePlatformTLSReadiness(context.Background(), candidate, route, nil, payload, probe)
	testkit.Require(t, !(err != nil || reused != receipt || calls != 1), "fresh in-process observation was not reused", err)
	current := s.Status().PlatformTLSCandidate
	testkit.Require(t, !(!current.TLSVerified || current.Serving || current.Readiness.Serving || current.Readiness.ReadyProbes != 1), "fresh TLS evidence misreported", current)
	expired := summarizePlatformTLSReadiness(receipt, receipt.BundleVersion, receipt.BundleValidUntil)
	testkit.Require(t, !(expired.ReadyProbes != 0 || expired.FailedProbes != 1), "expired evidence stayed ready")
	changed := summarizePlatformTLSReadiness(receipt, "other", time.Now())
	testkit.Require(t, changed.ReadyProbes == 0, "other serving bundle reused facts")
	after, _ := json.Marshal(receipt)
	testkit.Require(t, string(original) == string(after), "summary renewed original evidence")
	candidate.Assignment.FencingToken++
	if _, err = s.observePlatformTLSReadiness(context.Background(), candidate, route, nil, payload, probe); err != nil || calls != 2 {
		t.Fatal("new assignment reused old observation", err)
	}
	// A restarted process has no in-memory receipt, even if a saved candidate
	// file contains old observations. It must perform a real handshake again.
	s.platformTLSReadiness = nil
	if _, err = s.observePlatformTLSReadiness(context.Background(), candidate, route, nil, payload, probe); err != nil || calls != 3 {
		t.Fatal("restart skipped observation", err)
	}
}

func TestTLSReadinessFailsClosedWithoutChangingServing(t *testing.T) {
	for _, scenario := range []string{"untrusted TLS", "foreign tenant", "missing allowlist", "different bundle", "expired bundle", "cancelled", "invalid policy"} {
		t.Run(scenario, func(t *testing.T) {
			s, c, r, p, leaf := tlsReadinessFixture(t)
			bundle, _ := s.Bundle()
			initial, _ := json.Marshal(bundle)
			var calls atomic.Int32
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch scenario {
			case "foreign tenant":
				bundle.Routes[0].TenantID = "other"
				s.recordSyncSuccess(bundle, "", time.Now(), false)
			case "missing allowlist":
				bundle.TLSAllowlist = nil
				s.recordSyncSuccess(bundle, "", time.Now(), false)
			case "expired bundle":
				bundle.ValidUntil = time.Now().Add(-time.Second)
				s.recordSyncSuccess(bundle, "", time.Now(), false)
			case "cancelled":
				cancel()
			case "invalid policy":
				p.Policy.TLSReadiness.MaxConcurrency = 0
			}
			probe := func(ctx context.Context, _, _ string, _ bool, _ time.Duration) (*platformTLSCertificate, error) {
				calls.Add(1)
				if scenario == "different bundle" {
					updated := bundle
					updated.Version = "different"
					s.recordSyncSuccess(updated, "", time.Now(), false)
				}
				if scenario == "untrusted TLS" {
					return nil, errors.New("untrusted certificate")
				}
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return &platformTLSCertificate{Leaf: leaf, ValidUntil: leaf.NotAfter}, nil
			}
			receipt, err := s.observePlatformTLSReadiness(ctx, c, r, nil, p, probe)
			if scenario == "untrusted TLS" || scenario == "foreign tenant" || scenario == "missing allowlist" {
				testkit.Require(t, !(err != nil || receipt == nil || len(receipt.Facts) != 1 || receipt.Facts[0].Ready || receipt.Facts[0].Reason == ""), "failure did not remain a negative fact", err, receipt)
				testkit.Require(t, !(scenario != "untrusted TLS" && calls.Load() != 0), "unauthorized hostname was probed")
			} else if err == nil || receipt != nil {
				t.Fatal("invalid observation succeeded")
			}
			if scenario == "untrusted TLS" {
				after, _ := s.Bundle()
				encoded, _ := json.Marshal(after)
				testkit.Require(t, string(initial) == string(encoded), "failed probe changed serving")
			}
		})
	}
}

func TestTLSReadinessPlatformCertificateUsesSignedRouteOwner(t *testing.T) {
	s, _, r, p, _ := tlsReadinessFixture(t)
	b, _ := routeartifact.MaterializeForGroup(r, "edge-group-test")
	ref := p.Certificates[0]
	ref.Policy = model.EdgeRouteTLSPolicyPlatform
	ref.AppID = ""
	ref.TenantID = ""
	b.Routes[0].TLSPolicy = ref.Policy
	expected := append([]model.EdgeRouteBinding(nil), b.Routes...)
	testkit.Require(t, s.tlsReadinessHostAuthorized(ref, expected, b), "platform reference lost signed route owner")
	b.Routes[0].TenantID = "other"
	testkit.Require(t, !s.tlsReadinessHostAuthorized(ref, expected, b), "platform reference authorized another tenant")
}

func TestTLSReadinessSharedCustomHostnameRequiresExactSignedPaths(t *testing.T) {
	s, _, r, p, _ := tlsReadinessFixture(t)
	b := testkit.Must(routeartifact.MaterializeForGroup(r, "edge-group-test"))(t)
	ref := p.Certificates[0]
	api := b.Routes[0]
	api.PathPrefix = "/api"
	web := b.Routes[0]
	web.AppID, web.PathPrefix = "second-app", "/"
	b.Routes = []model.EdgeRouteBinding{web, api}
	testkit.Require(t, s.tlsReadinessHostAuthorized(ref, []model.EdgeRouteBinding{web, api}, b), "same-tenant signed paths could not use the existing certificate")
	b.Routes[0].AppID = "different-app"
	testkit.Require(t, !s.tlsReadinessHostAuthorized(ref, []model.EdgeRouteBinding{web, api}, b), "mismatched root path accepted")
	b.Routes[0] = web
	b.Routes = b.Routes[:1]
	testkit.Require(t, !s.tlsReadinessHostAuthorized(ref, []model.EdgeRouteBinding{web}, b), "hostname certificate owner no longer on any path was accepted")
}

func TestTLSReadinessProbeTimeoutIsBounded(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	mustNoErr(t, err)
	defer listener.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		conn.SetReadDeadline(time.Now().Add(time.Second))
		io.Copy(io.Discard, conn)
	}()
	started := time.Now()
	_, err = probePlatformTLS(context.Background(), listener.Addr().String(), "tls.example.test", false, 50*time.Millisecond)
	testkit.Require(t, !(err == nil || time.Since(started) > time.Second), "stalled handshake was not bounded", err)
	<-done
}

func TestTLSReadinessPartialFailureNeverClaimsAllVerified(t *testing.T) {
	s, c, r, p, leaf := tlsReadinessFixture(t)
	other := p.Certificates[0]
	other.Hostname = "second.example.test"
	p.Certificates = append(p.Certificates, other)
	rows := r.Content["routes"].([]any)
	encoded, _ := json.Marshal(rows[0])
	var second map[string]any
	json.Unmarshal(encoded, &second)
	second["hostname"] = other.Hostname
	r.Content["routes"] = append(rows, second)
	bundle := testkit.Must(routeartifact.MaterializeForGroup(r, s.Config.EdgeGroupID))(t)
	entry := bundle.TLSAllowlist[0]
	entry.Hostname = other.Hostname
	bundle.TLSAllowlist = append(bundle.TLSAllowlist, entry)
	bundle.ValidUntil = time.Now().Add(time.Minute)
	s.recordSyncSuccess(bundle, "", time.Now(), false)
	s.recordCaddyApply(bundle.Version, len(bundle.Routes), "config", nil)
	var calls atomic.Int32
	receipt := testkit.Must(s.observePlatformTLSReadiness(context.Background(), c, r, nil, p, func(context.Context, string, string, bool, time.Duration) (*platformTLSCertificate, error) {
		calls.Add(1)
		return &platformTLSCertificate{Leaf: leaf, ValidUntil: leaf.NotAfter}, nil
	}))(t)
	s.platformTLSReadiness = receipt
	s.platformTLSCandidate.State = "shadow_verified"
	status := s.Status().PlatformTLSCandidate
	testkit.Require(t, !(calls.Load() != 2 || status.TLSVerified || status.Serving || status.Readiness.Probes != 2 || status.Readiness.ReadyProbes != 1 || status.Readiness.FailedProbes != 1), "partial observations claimed success", status)
}

func TestTLSReadinessSkipsHostnamesPinnedToAnotherGroup(t *testing.T) {
	s, c, r, p, leaf := tlsReadinessFixture(t)
	other := p.Certificates[0]
	other.Hostname = "other-group.example.test"
	p.Certificates = append(p.Certificates, other)
	rows := r.Content["routes"].([]any)
	encoded, _ := json.Marshal(rows[0])
	var remote map[string]any
	json.Unmarshal(encoded, &remote)
	remote["hostname"], remote["edge_group_mode"], remote["edge_group_id"] = other.Hostname, model.PlatformRouteEdgeGroupModePinned, "edge-group-other"
	r.Content["routes"] = append(rows, remote)
	calls := 0
	receipt, err := s.observePlatformTLSReadiness(context.Background(), c, r, nil, p, func(_ context.Context, _, host string, _ bool, _ time.Duration) (*platformTLSCertificate, error) {
		calls++
		testkit.Check(t, host != other.Hostname, "foreign group hostname was probed")
		return &platformTLSCertificate{Leaf: leaf, ValidUntil: leaf.NotAfter}, nil
	})
	testkit.Require(t, !(err != nil || receipt == nil || len(receipt.Facts) != 1 || calls != 1 || !receipt.Facts[0].Ready), "group-scoped TLS requirement changed", err, receipt)
}

func TestTLSReadinessCannotOutliveVerifiedChain(t *testing.T) {
	s, c, r, p, leaf := tlsReadinessFixture(t)
	trustUntil := time.Now().Add(20 * time.Second).UTC()
	receipt, err := s.observePlatformTLSReadiness(context.Background(), c, r, nil, p, func(context.Context, string, string, bool, time.Duration) (*platformTLSCertificate, error) {
		return &platformTLSCertificate{Leaf: leaf, ValidUntil: trustUntil}, nil
	})
	testkit.Require(t, !(err != nil || receipt == nil), err)
	fact := receipt.Facts[0]
	testkit.Require(t, !(!fact.Ready || !fact.ValidUntil.Equal(trustUntil) || !fact.NotAfter.After(trustUntil)), "chain expiry was not preserved", fact)
	testkit.Require(t, summarizePlatformTLSReadiness(receipt, receipt.BundleVersion, trustUntil).ReadyProbes == 0, "expired chain remained ready")
}

func TestTLSReadinessBindsPreparedGroupBeforeReusingFacts(t *testing.T) {
	s, candidate, route, payload, leaf := tlsReadinessFixture(t)
	candidate.Assignment.ReleaseChannel = model.PlatformArtifactReleaseChannelFull
	live, _ := s.Bundle()
	binding := model.TrafficReleaseBinding{
		RouteArtifactID: route.ID, RouteArtifactSequence: route.GenerationSequence, RouteArtifactDigest: route.ContentHash,
		RouteArtifactGeneration: route.Generation, ReleaseChannel: candidate.Assignment.ReleaseChannel, FencingToken: 1,
	}
	live.TrafficRelease = &binding
	s.recordSyncSuccess(live, "", time.Now(), false)
	prepared := platformServingProjection{bundle: live}
	calls := 0
	probe := func(context.Context, string, string, bool, time.Duration) (*platformTLSCertificate, error) {
		calls++
		return &platformTLSCertificate{Leaf: leaf, ValidUntil: leaf.NotAfter}, nil
	}
	// The signed input has already been validated and projected. A second
	// compilation would require the original, no longer needed content.
	route.Content = nil
	receipt, err := s.observePlatformTLSReadiness(t.Context(), candidate, route, &prepared, payload, probe)
	if err != nil || receipt == nil || len(receipt.Facts) != 1 || !receipt.Facts[0].Ready || calls != 1 {
		t.Fatalf("prepared route did not authorize the expected certificate: %v, %+v", err, receipt)
	}
	s.platformTLSReadiness = receipt
	for _, change := range []string{"group", "digest", "sequence", "fence", "channel", "missing projection"} {
		t.Run(change, func(t *testing.T) {
			copy := prepared
			other := binding
			copy.bundle.TrafficRelease = &other
			view := &copy
			switch change {
			case "group":
				copy.bundle.EdgeGroupID = "edge-group-other"
			case "digest":
				other.RouteArtifactDigest = "other"
			case "sequence":
				other.RouteArtifactSequence++
			case "fence":
				other.FencingToken++
			case "channel":
				other.ReleaseChannel = model.PlatformArtifactReleaseChannelGray
			case "missing projection":
				view = nil
			}
			got, err := s.observePlatformTLSReadiness(t.Context(), candidate, route, view, payload, probe)
			if err == nil || got != nil || calls != 1 {
				t.Fatalf("changed %s reused readiness or probed without authority", change)
			}
		})
	}
	s.platformTLSReadiness = nil
	prepared.bundle.Routes = append([]model.EdgeRouteBinding(nil), live.Routes...)
	prepared.bundle.Routes[0].TenantID = "other"
	denied, err := s.observePlatformTLSReadiness(t.Context(), candidate, route, &prepared, payload, probe)
	if err != nil || denied == nil || len(denied.Facts) != 1 || denied.Facts[0].Ready || calls != 1 {
		t.Fatalf("unrelated tenant authorized by the live bundle alone: %v, %+v", err, denied)
	}
}
