package edge

import (
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"k8s.io/apimachinery/pkg/util/validation"
)

// The cluster reader owns the group MAC key. A host can verify only its
// specific, still valid projection, even when loading an offline checkpoint.
// Public traffic never selects the management origin or supplies its URL.
type routeProjection struct {
	authority string
	signer    ed25519.PrivateKey
	verifier  ed25519.PublicKey
}

func (s *Service) gatewayProjection(root string, c gatewayConfig, id tls.Certificate) (*routeProjection, error) {
	if len(validation.IsDNS1123Subdomain(c.RouteHost)) != 0 || net.ParseIP(c.RouteHost) != nil {
		return nil, errors.New("invalid route authority")
	}
	p := &routeProjection{authority: net.JoinHostPort(c.RouteHost, strconv.Itoa(int(c.Address.Port())))}
	switch c.Role {
	case "receiver":
		leaf, err := x509.ParseCertificate(id.Certificate[0])
		if err != nil || !relayCertificateName(leaf, c.RouteHost) || s.Config.Draining || s.gateway != nil || s.InventoryProducer.IdentityKeyringFile == "" {
			return nil, errors.New("incorrect route receiver certificate or role")
		}
		src, err := url.Parse(s.RouteBundleSource.URL)
		if err != nil || src.Scheme != "https" || src.Path != edgeControlBundlePath || src.User != nil || src.RawQuery != "" || src.Fragment != "" || src.Hostname() == c.RouteHost {
			return nil, errors.New("receiver requires an independent HTTPS group reader")
		}
		raw, err := readBoundedPrivateFile(filepath.Join(root, "route-signing.seed"), ed25519.SeedSize)
		if err != nil || len(raw) != ed25519.SeedSize {
			return nil, errors.New("missing private host publication signer")
		}
		p.signer = ed25519.NewKeyFromSeed(raw)
		zeroBytes(raw)
	case "sender":
		src := s.RouteBundleSource
		if src.URL != "https://"+p.authority+edgeControlBundlePath || src.BootstrapIP != c.Address.Addr().String() || c.PeerSAN != c.RouteHost || src.CandidateURL != "" {
			return nil, errors.New("host group reader and authenticated gateway differ")
		}
		tr, ok := s.RouteBundleHTTPClient.Transport.(*http.Transport)
		if !ok || tr.TLSClientConfig == nil || tr.TLSClientConfig.ServerName != c.RouteHost || tr.TLSClientConfig.RootCAs == nil || tr.TLSClientConfig.InsecureSkipVerify || tr.Proxy != nil {
			return nil, errors.New("host reader is not pinned to the gateway")
		}
		raw, err := readBoundedPrivateFile(src.VerifierKeyringFile, ed25519.PublicKeySize)
		if err != nil || len(raw) != ed25519.PublicKeySize {
			return nil, errors.New("missing host route public key")
		}
		p.verifier = ed25519.PublicKey(raw)
		// Configured once at bootstrap, before cache verification or the first fetch.
		tr.TLSClientConfig.Certificates = []tls.Certificate{id}
		// The private Service selects a receiver on connect. The old Worker
		// stays alive for existing flows, so a periodic read can otherwise
		// stay pinned to it forever. Only route and proof reads use this
		// transport. Application streams have their own connection pools.
		tr.DisableKeepAlives = true
	default:
		return nil, errors.New("invalid route gateway role")
	}
	return p, nil
}

func projectionMessage(b model.EdgeRouteBundle, recipient string) ([]byte, error) {
	b.Signature = ""
	b.Signatures = nil
	raw, err := json.Marshal(struct {
		Recipient   string
		Publication model.EdgeRouteBundle
	}{recipient, b})
	return append([]byte("fugue.edge-host-publication/v1\n"), raw...), err
}

func (p *routeProjection) verify(b model.EdgeRouteBundle, recipient string, now time.Time) error {
	if err := bundleauth.ValidateRouteEvidence(b, now); err != nil {
		return err
	}
	if recipient == "" || b.Version == "" || b.Generation == "" || b.KeyID != "host-ed25519-v1" || len(b.Signatures) != 0 || b.GeneratedAt.IsZero() || b.GeneratedAt.After(now) || !b.ValidUntil.After(now) || len(p.verifier) != ed25519.PublicKeySize {
		return bundleauth.ErrInvalidSignature
	}
	raw, err := projectionMessage(b, recipient)
	if err != nil {
		return err
	}
	sig, err := base64.RawURLEncoding.Strict().DecodeString(b.Signature)
	if err != nil || !ed25519.Verify(p.verifier, raw, sig) {
		return bundleauth.ErrInvalidSignature
	}
	return nil
}

// Only the pinned client certificate selects the reader. The gateway
// holds the scoped group signing identity. Use the same short-lived reader
// grant as an enrolled dynamic Worker. Never forward caller credentials or
// issue a projection from the receiver's own cache.
func (g *serviceGateway) serveGroupPublication(w http.ResponseWriter, r *http.Request) {
	q := url.Values{"edge_id": {g.peer}, "edge_group_id": {g.service.Config.EdgeGroupID}}
	if r.Method != http.MethodGet || r.URL.EscapedPath() != edgeControlBundlePath || r.URL.RawQuery != q.Encode() || r.ContentLength != 0 || len(r.TransferEncoding) != 0 || len(r.Header.Values("Authorization")) != 0 || len(r.Header.Values(gatewayProof)) > 0 || len(g.projection.signer) != ed25519.PrivateKeySize {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	s := g.service
	gen, active := s.cacheWarmupActivation()
	if !active || s.Config.Draining {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if r.Header.Get("Accept") == observationMedia {
		if len(r.Header.Values("Accept")) != 1 || len(r.Header.Values("If-None-Match")) != 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		g.serveHostObservation(w, r, gen)
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, s.RouteBundleSource.URL+"?"+q.Encode(), nil)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	reader := s.Config
	reader.EdgeID = g.peer
	token, err := issueBoundEdgeComponentIdentity(s.InventoryProducer.IdentityKeyringFile, reader, time.Now().UTC(), "edge-route-reader")
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	req.Header.Set("Authorization", "Bearer "+token)
	// Dispatch uses the exact predecessor ETag to hold a reader during a
	// rollout. A 304 below never replaces or extends a signed checkpoint.
	etag := r.Header.Get("If-None-Match")
	if len(r.Header.Values("If-None-Match")) > 1 || len(etag) > 256 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	previous := g.published.Load()
	res, err := s.RouteBundleHTTPClient.Do(req)
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer res.Body.Close()
	recovered := false
	if res.StatusCode == http.StatusNotModified && etag != "" && res.Header.Get("ETag") == etag {
		if current, enabled := s.cacheWarmupActivation(); !enabled || current != gen {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if !g.missingPeer(previous, res) {
			if !g.confirmPeer(previous, gen, res) {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			g.advertiseFacts(w, res, gen)
			writePublicationHeaders(w, res)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		req = req.Clone(req.Context())
		req.Header.Del("If-None-Match")
		res, err = s.RouteBundleHTTPClient.Do(req)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer res.Body.Close()
		recovered = true
	}
	if res.StatusCode != http.StatusOK {
		if res.StatusCode == http.StatusUnauthorized || res.StatusCode == http.StatusForbidden {
			g.denyPeer()
			w.WriteHeader(res.StatusCode)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	b, pub, err := s.readVerifiedPublication(res, routeSourceSelection{}, time.Now().UTC())
	current, enabled := s.cacheWarmupActivation()
	if err != nil || pub.Candidate || current != gen || !enabled || !b.ValidUntil.After(time.Now()) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	b.KeyID = "host-ed25519-v1"
	b.Signatures = nil
	raw, err := projectionMessage(b, g.peer)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	b.Signature = base64.RawURLEncoding.EncodeToString(ed25519.Sign(g.projection.signer, raw))
	if !g.publishPeer(previous, gen, res.Header.Get("ETag"), b, pub) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	g.advertiseFacts(w, res, gen)
	writePublicationHeaders(w, res)
	if recovered && res.Header.Get("ETag") == etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(b)
}

func writePublicationHeaders(w http.ResponseWriter, res *http.Response) {
	for _, key := range []string{edgeControlGroupHeader, edgeControlGenerationHeader, edgeControlPublicationHeader, edgeControlRecoveryEpochHeader} {
		w.Header().Set(key, res.Header.Get(key))
	}
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("ETag", res.Header.Get("ETag"))
}
