package edge

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	_ "embed"
	"fugue/internal/model"
	"fugue/internal/originbinding"
	"fugue/internal/routeproof"
	"k8s.io/apimachinery/pkg/util/validation"
)

//go:embed event_meter.lua
var eventMeter []byte

const eventBufferBytes = 16 << 10

// Endpoint authority is independent of the route signature. A Service IP,
// generic service certificate, or caller-supplied Host is never an endpoint.
// The origin CA must issue one name per immutable workload instance.
type eventEndpoint struct {
	Node       string         `json:"node"`
	Group      string         `json:"group"`
	Proof      string         `json:"route_proof"`
	Generation string         `json:"route_generation"`
	Decision   string         `json:"decision"`
	UID        string         `json:"uid"`
	Address    netip.AddrPort `json:"address"`
	ServerName string         `json:"server_name"`
	CA         string         `json:"ca_sha256"`
	Issued     time.Time      `json:"issued"`
	Until      time.Time      `json:"until"`
}

type eventGrant struct {
	Endpoint  eventEndpoint `json:"endpoint"`
	Signature []byte        `json:"signature"`
}

func (e eventEndpoint) signingBytes() ([]byte, error) {
	return json.Marshal(struct {
		Domain   string        `json:"domain"`
		Endpoint eventEndpoint `json:"endpoint"`
	}{"fugue.edge.h2-endpoint/v1", e})
}

type eventPool struct {
	name, authority string
	route           model.EdgeRouteBinding
	endpoint        eventEndpoint
	until           time.Time
}

var eventID = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$`)

func eventHash(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

func (s *Service) eventPoolFor(route model.EdgeRouteBinding, g eventGrant, key ed25519.PublicKey, ca []byte, now time.Time) (*eventPool, error) {
	e := g.Endpoint
	raw, err := e.signingBytes()
	if err != nil || len(key) != ed25519.PublicKeySize || !ed25519.Verify(key, raw, g.Signature) ||
		e.Node == "" || e.Node != s.Config.EdgeID || e.Group == "" || e.Group != s.Config.EdgeGroupID ||
		e.CA != eventHash(ca) || len(ca) == 0 || e.Issued.After(now) || !e.Until.After(now.Add(originbinding.ClockMargin)) ||
		e.Until.Sub(e.Issued) > originbinding.MaxLifetime {
		return nil, errors.New("invalid or expired endpoint grant")
	}
	ip := e.Address.Addr()
	if !(ip.IsGlobalUnicast() || ip.IsLoopback()) || ip.Zone() != "" || ip.Is4In6() || e.Address.Port() == 0 ||
		len(validation.IsDNS1123Label(e.UID)) != 0 || len(validation.IsDNS1123Subdomain(e.ServerName)) != 0 ||
		!strings.HasPrefix(e.ServerName, e.UID+".") {
		return nil, errors.New("endpoint must have an instance-specific TLS name and exact address")
	}
	digest, err := routeproof.Digest(route)
	if err != nil || digest != e.Proof || e.Generation == "" || e.Generation != route.RouteGeneration ||
		e.Decision == "" || e.Decision != route.DecisionID ||
		route.Status != model.EdgeRouteStatusActive || route.RoutePolicy != model.EdgeRoutePolicyEnabled ||
		s.routeExcluded(route) || route.EdgeGroupID != e.Group || !route.Streaming ||
		route.CachePolicyID != "" || len(route.RequestBodyPolicies) != 0 || len(route.Upstreams) != 1 ||
		len(validation.IsDNS1123Subdomain(route.Hostname)) != 0 ||
		route.RouteKind != model.EdgeRouteKindCustomDomain && route.RouteKind != model.EdgeRouteKindPlatformDomain {
		return nil, errors.New("route is not eligible for direct streaming")
	}
	u := route.Upstreams[0]
	r := edgeRouteWithUpstream(route, u)
	target, err := url.Parse(r.UpstreamURL)
	if err != nil || target.User != nil || target.RawQuery != "" || target.ForceQuery || target.Fragment != "" ||
		target.EscapedPath() != "" && target.EscapedPath() != "/" || target.Scheme != "https" ||
		len(validation.IsDNS1123Subdomain(target.Hostname())) != 0 || target.Hostname() == "" ||
		r.UpstreamKind != model.EdgeRouteUpstreamKindMesh || r.UpstreamScope != model.EdgeRouteUpstreamScopeMesh ||
		route.UpstreamURL != "" && route.UpstreamURL != u.UpstreamURL ||
		u.OriginBinding != nil || s.originDirectApplication(r) || u.Weight <= 0 ||
		u.Status != "" && u.Status != model.EdgeRouteStatusActive ||
		r.RuntimeID == "" || r.DeploymentGeneration == "" || r.TenantID == "" ||
		!eventID.MatchString(r.AppID) || !eventID.MatchString(u.ReleaseID) || !eventID.MatchString(u.Role) {
		return nil, errors.New("origin does not have an eligible immutable release")
	}
	// Keep pool identity stable across lease refreshes, never across an
	// instance, trust root, route, deployment, address or release change.
	identity := e
	identity.Until, identity.Issued = time.Time{}, time.Time{}
	b, err := identity.signingBytes()
	if err != nil {
		return nil, err
	}
	return &eventPool{name: "p" + eventHash(b), authority: target.Host, route: r, endpoint: e,
		until: e.Until.Add(-originbinding.ClockMargin)}, nil
}

func (s *Service) newEventPlane(grants []eventGrant, key ed25519.PublicKey, ca []byte, now time.Time) (*eventPlane, error) {
	bundle, ok := s.Bundle()
	if !ok || bundle.EdgeGroupID != s.Config.EdgeGroupID || bundle.EdgeID != "" && bundle.EdgeID != s.Config.EdgeID ||
		s.verifyBundle(bundle, now) != nil || !bundle.ValidUntil.After(now) || len(grants) == 0 {
		return nil, errors.New("event plane needs signed routes and endpoint grants")
	}
	routes := map[string]model.EdgeRouteBinding{}
	for _, r := range bundle.Routes {
		digest, err := routeproof.Digest(r)
		if err != nil {
			return nil, err
		}
		if _, dup := routes[digest]; dup {
			return nil, errors.New("ambiguous route proof")
		}
		routes[digest] = r
	}
	p := &eventPlane{service: s, pools: make(map[string]*eventPool), active: make(map[string]*eventStream)}
	for _, g := range grants {
		digest := g.Endpoint.Proof
		if p.pools[digest] != nil {
			return nil, errors.New("ambiguous endpoint grant")
		}
		pool, err := s.eventPoolFor(routes[digest], g, key, ca, now)
		if err != nil {
			return nil, err
		}
		p.pools[digest] = pool
	}
	return p, nil
}

// All inputs to the HAProxy grammar are numeric, validated identifiers or
// derived hex. Files are relative to a private per-generation directory.
func (p *eventPlane) render(listener netip.AddrPort) (string, error) {
	if !listener.IsValid() || listener.Port() == 0 || listener.Addr().Zone() != "" || listener.Addr().Is4In6() {
		return "", errors.New("invalid HAProxy address")
	}
	if !listener.Addr().IsLoopback() && !p.host {
		return "", errors.New("event plane qualification requires an isolated loopback listener")
	}
	bind := "bind " + listener.String() + " ssl crt tls.pem strict-sni alpn h2,http/1.1"
	if p.quic {
		proto := "quic4@"
		if listener.Addr().Is6() {
			proto = "quic6@"
		}
		if p.host {
			bind = "option socket-stats\n  " + bind + " name edge-tcp"
		}
		bind += "\n  bind " + proto + listener.String() + " ssl crt tls.pem strict-sni alpn h3"
		if p.host {
			bind += " name edge-quic"
		}
	}
	// Keep the same request-stream credit across TLS transports. With
	// HAProxy's QUIC default, 100 long responses prevent even the next
	// request headers from reaching admission on that connection.
	const requestStreams = 200
	direct := len(p.pools) != 0
	if !direct && !p.host {
		return "", errors.New("listener requires a Worker or signed instance pools")
	}
	var b strings.Builder
	b.WriteString("global\n  nbthread 1\n")
	if direct {
		b.WriteString(`  httpclient.retries 0
  tune.lua.bool-sample-conversion normal
  lua-load meter.lua
`)
	}
	fmt.Fprintf(&b, `  tune.bufsize %d
  tune.ssl.cachesize 512
  tune.h2.be.max-concurrent-streams 200
  tune.h2.fe.max-concurrent-streams %d
  tune.quic.frontend.max-streams-bidi %d
defaults
  mode http
  retries 0
  timeout connect 3s
  timeout http-request 60s
  timeout client 140s
  timeout server 140s
  timeout queue 5s
frontend event
  %s
`, eventBufferBytes, requestStreams, requestStreams, bind)
	if direct {
		b.WriteString("  filter fugue-body\n  filter lua.meter\n")
	}
	b.WriteString(`  http-request deny unless { req.hdr_cnt(host) eq 1 }
  http-request deny if { req.hdr(early-data) -m found }
  http-request deny if { req.hdr_cnt(content-length) gt 1 }
  http-request set-var(txn.authority) req.fhdr(host),lower,regsub(:443$,)
  http-request deny deny_status 503 unless { ssl_fc_sni,lower,strcmp(txn.authority) eq 0 }
`)
	if direct {
		b.WriteString(`  http-request lua.admission
  http-request deny deny_status 503 unless { var(txn.pool) -m found }
`)
	} else {
		// Pool membership cannot change during this generation. The Worker
		// already performs full route authorization, admission and metering.
		b.WriteString("  http-request set-var(txn.pool) str(worker)\n")
	}
	b.WriteString(`  http-request del-header forwarded
  http-request del-header x-forwarded-port
  http-request del-header x-real-ip
  http-request set-header x-forwarded-for %[src]
  http-request set-header x-forwarded-proto https
  http-request set-header x-forwarded-host %[req.hdr(host)]
  http-request set-header x-fugue-edge-route-host %[ssl_fc_sni]
  http-request set-header x-fugue-edge-client-remote-addr %[src]:%[src_port]
  http-request set-header x-fugue-edge-client-protocol HTTP/1.1
  http-request set-header x-fugue-edge-client-protocol HTTP/2.0 if { ssl_fc_alpn -m str h2 }
  http-request set-header x-fugue-edge-client-protocol HTTP/3.0 if { ssl_fc_alpn -m str h3 }
`)
	if direct {
		b.WriteString(`  http-request set-header x-fugue-edge-request-id %[var(txn.token)] if { var(txn.token) -m found }
  http-request set-header x-fugue-trace-id %[var(txn.token)] if { var(txn.token) -m found }
  http-response del-header alt-svc unless { var(txn.pool) -m str worker }
  http-response lua.origin
  http-response set-header x-fugue-edge-request-id %[var(txn.token)] if { var(txn.token) -m found }
  http-response set-header x-fugue-trace-id %[var(txn.token)] if { var(txn.token) -m found }
`)
	}
	if p.host {
		// Share only the private read hop. Uploads and protocol switches
		// retain separate sockets. http-reuse never would still let successive
		// requests on the same client session reuse a private H1 connection.
		// Close that hop after each response, keeping client keep-alive.
		b.WriteString(`  acl worker_read_method method GET HEAD
  acl worker_dedicated req.hdr_cnt(upgrade) gt 0
  acl worker_dedicated req.hdr_cnt(content-length) gt 0
  acl worker_dedicated req.hdr_cnt(transfer-encoding) gt 0
  use_backend worker_read if { var(txn.pool) -m str worker } worker_read_method !worker_dedicated
`)
	}
	b.WriteString("  use_backend %[var(txn.pool)]\n")
	if p.host {
		b.WriteString(`backend worker_read
  http-reuse always
  server local unix@worker.sock proto h2
backend worker
  option http-server-close
  server local unix@worker.sock
`)
	}
	names := make([]string, 0, len(p.pools))
	for k := range p.pools {
		names = append(names, k)
	}
	slices.Sort(names)
	for _, name := range names {
		pool := p.pools[name]
		u := pool.route.Upstreams[0]
		fmt.Fprintf(&b, `backend %s
  http-reuse always
  http-request del-header x-fugue-edge-route-host
  http-request del-header x-fugue-edge-client-remote-addr
  http-request del-header x-fugue-edge-client-protocol
  http-request set-header host %s
  http-request set-header x-fugue-edge-app-id %s
  http-request set-header x-fugue-edge-route %s
  http-request set-header x-fugue-release-id %s
  http-request set-header x-fugue-release-role %s
  server origin %s ssl verify required ca-file ca.pem sni str(%s) verifyhost %s alpn h2 proto h2
`, pool.name, pool.authority, pool.route.AppID, pool.route.Hostname, u.ReleaseID, u.Role, pool.endpoint.Address, pool.endpoint.ServerName, pool.endpoint.ServerName)
	}
	return b.String(), nil
}
