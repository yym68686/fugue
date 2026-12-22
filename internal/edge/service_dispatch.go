package edge

import (
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"time"

	"fugue/internal/model"
	"fugue/internal/routebinding"
	"fugue/internal/trafficbinding"
)

// One authenticated reader per receiver. Keep only its latest verified
// publication, in memory. It never supplies public routing or DNS evidence.
type peerPublication struct {
	activation uint64
	etag, seal string
	routes     *edgeRouteIndex
	denied     bool
}

// A held full reader may overlap only its signed gray successor. The
// per-route check below additionally requires the same tenant and policy.
func gatewayPredecessor(prior routePublicationMetadata, before *model.EdgeRouteBundle, pub routePublicationMetadata, after model.EdgeRouteBundle) string {
	if before == nil || prior.Candidate || pub.Candidate || prior.Source != edgeControlRouteSourceV1 ||
		prior.RecoveryEpoch != pub.RecoveryEpoch || validateRoutePublicationAdvance(prior, pub) != nil ||
		prior.Generation == "" || prior.Generation != after.PreviousGeneration || pub.Generation == prior.Generation {
		return ""
	}
	a, b := before.TrafficRelease, after.TrafficRelease
	if a == nil || b == nil || a.ScopeKey != "global" || a.ReleaseChannel != model.PlatformArtifactReleaseChannelFull ||
		b.ReleaseChannel != model.PlatformArtifactReleaseChannelGray || a.ReleaseID == b.ReleaseID ||
		trafficbinding.ValidateTransition(a, b) != nil || trafficbinding.ValidateGroup(b, pub.GroupID, true) != nil ||
		!reflect.DeepEqual(before.TLSAllowlist, after.TLSAllowlist) || !reflect.DeepEqual(before.CachePolicies, after.CachePolicies) {
		return ""
	}
	return before.Version
}

// A direct Service has no release selection. Its address must stay fixed
// across a deployment. Only an explicit stable release may move between
// Service addresses. Return the selection for an unsent buffered request.
func stableServiceSuccessor(a, b model.EdgeRouteBinding) (model.EdgeRouteUpstream, bool) {
	var selected model.EdgeRouteUpstream
	if a.TenantID == "" || a.AppID == "" || a.Status != model.EdgeRouteStatusActive || !model.EdgeRoutePolicyAllowsTraffic(a.RoutePolicy) ||
		a.UpstreamKind != model.EdgeRouteUpstreamKindKubernetesService || a.UpstreamScope != model.EdgeRouteUpstreamScopeLocalService ||
		a.RouteGeneration == "" || b.RouteGeneration == "" || a.DecisionID == "" || b.DecisionID == "" ||
		a.RouteKind == model.EdgeRouteKindControlPlaneAPI || a.RouteKind == "control-plane-mesh" {
		return selected, false
	}
	if len(a.Upstreams) == 0 && len(b.Upstreams) == 0 {
		if a.UpstreamURL == "" || a.DeploymentGeneration == "" || b.DeploymentGeneration == "" || a.DeploymentGeneration == b.DeploymentGeneration {
			return selected, false
		}
	} else {
		if !routebinding.StableUpstreamReplacement(a.Upstreams, b.Upstreams) {
			return selected, false
		}
		old, next := a.Upstreams[0], b.Upstreams[0]
		if old.Weight != 100 || old.OriginBinding != nil || (old == next && a.DeploymentGeneration == b.DeploymentGeneration) {
			return selected, false
		}
		selected = next
	}
	// Compare every other field, including the canonical Service, so new
	// policy fields fail closed by default.
	a.Upstreams, a.DeploymentGeneration, a.CacheNamespace = b.Upstreams, b.DeploymentGeneration, b.CacheNamespace
	a.RouteGeneration, a.DecisionID = b.RouteGeneration, b.DecisionID
	return selected, reflect.DeepEqual(a, b)
}

func (g *serviceGateway) publishPeer(previous *peerPublication, gen uint64, etag string, b model.EdgeRouteBundle, p routePublicationMetadata) bool {
	if previous != nil && previous.routes != nil {
		last := previous.routes.publication
		if p == last {
			if etag == "" || previous.etag != etag || previous.seal != b.Signature {
				return false
			}
		} else if validateRoutePublicationAdvance(last, p) != nil {
			return false
		}
	}
	local, before := g.service.currentRoutePublicationAndBundle()
	idx := buildEdgeRouteIndex(b, g.service.Config.EdgeGroupID, p)
	idx.gatewayPredecessor = gatewayPredecessor(local, before, p, b)
	if current, active := g.service.cacheWarmupActivation(); !active || current != gen || !idx.validUntil.After(time.Now()) {
		return false
	}
	return g.published.CompareAndSwap(previous, &peerPublication{activation: gen, etag: etag, seal: b.Signature, routes: idx})
}

func (g *serviceGateway) denyPeer() {
	for {
		current := g.published.Load()
		denied := peerPublication{}
		if current != nil {
			denied = *current
		}
		denied.denied = true
		if g.published.CompareAndSwap(current, &denied) {
			return
		}
	}
}

// Select a single decision before checking the supplied proof. Never try a
// second decision if the proof fails, even while both versions are valid.
func (g *serviceGateway) peerRoute(idx *edgeRouteIndex, item *edgeIndexedRoute, host, path string, gen uint64, now time.Time) *edgeIndexedRoute {
	peer := g.published.Load()
	if peer == nil {
		return item
	}
	if peer.denied {
		return nil
	}
	projected := peer.routes
	if projected.publication.PublicationSequence <= idx.publication.PublicationSequence {
		return item
	}
	if peer.activation != gen || !projected.validUntil.After(now) {
		return nil
	}
	next, fallback, owner := projected.match(host, path)
	if next == nil || owner != projected || fallback || next.proofDigest == "" {
		return nil
	}
	if next.proofDigest == item.proofDigest && next.route.RouteGeneration == item.route.RouteGeneration && next.route.DecisionID == item.route.DecisionID {
		return item
	}
	if projected.gatewayPredecessor == "" || projected.gatewayPredecessor != idx.bundleVersion {
		return nil
	}
	if _, ok := stableServiceSuccessor(item.route, next.route); !ok {
		return nil
	}
	return next
}

// A completed spool has never been sent. Only move its first dispatch across
// one verified stable replacement. The transport checks the selected decision
// again at the socket boundary. An attempted request never comes back here.
func (s *Service) bufferedGatewayTarget(r *http.Request, selection proxySelection, flow *edgeFlow, target *url.URL) *url.URL {
	o := selection.observed
	if r.Method != http.MethodPost || selection.candidate || selection.hosted || o.FallbackHit || o.HealthProbe || o.InternalWarmup ||
		selection.cache.Enabled || selection.cache.Status != edgeCacheStatusBypass || o.NetworkRoute == nil || o.BundleVersion == "" || r.Context().Err() != nil {
		return target
	}
	idx := s.currentRouteIndex()
	if idx == nil || idx.gatewayPredecessor != o.BundleVersion || !idx.validUntil.After(time.Now()) {
		return target
	}
	item, fallback, owner := idx.match(o.Host, r.URL.Path)
	if item == nil || owner != idx || fallback {
		return target
	}
	upstream, ok := stableServiceSuccessor(*o.NetworkRoute, item.route)
	if !ok {
		return target
	}
	next, err := s.gateway.target(o.Host, r.URL.Path, upstream.ReleaseID, time.Now())
	if err != nil || next.route.DecisionID != item.route.DecisionID || next.route.RouteGeneration != item.route.RouteGeneration {
		return target
	}
	address, err := url.Parse(next.route.UpstreamURL)
	if err != nil || !flow.moveOrigin(edgeOriginTransportKeyForRoute(next.route, next.release)) {
		return target
	}
	// Copy a single route, never keep an old complete index alive for a stream.
	route := item.route
	o.NetworkRoute, o.Route, o.BundleVersion = &route, next.route, idx.bundleVersion
	o.ReleaseID, o.ReleaseRole, o.TrafficWeight = next.release, next.role, upstream.Weight
	return address
}

// A freshly started receiver may see the host's signed successor only as
// a 304. Preserve the conditional read first: a held reader's predecessor
// must never be requested unconditionally. Reconstruct a missing newer
// index only after the authority confirms the exact host ETag.
func (g *serviceGateway) missingPeer(previous *peerPublication, res *http.Response) bool {
	idx := g.service.currentRouteIndex()
	if idx == nil || idx.publication.Candidate || idx.trafficRelease == nil || idx.trafficRelease.ReleaseChannel != model.PlatformArtifactReleaseChannelFull {
		return false
	}
	seq, err := strconv.ParseUint(res.Header.Get(edgeControlPublicationHeader), 10, 64)
	if err != nil || seq <= idx.publication.PublicationSequence {
		return false
	}
	return previous == nil || previous.routes == nil || previous.routes.publication.PublicationSequence < seq
}

// A 304 can confirm access again after a denied read. It cannot change
// the publication, extend its lifetime or mint a new serving identity.
func (g *serviceGateway) confirmPeer(previous *peerPublication, gen uint64, res *http.Response) bool {
	if previous == nil {
		return true
	}
	idx := previous.routes
	if idx == nil {
		// A held reader with a signed checkpoint is entitled to its 304
		// even if this process has no public index. Keep dispatch denied.
		idx = g.service.currentRouteIndex()
		if idx == nil || idx.publication.Candidate {
			return true
		}
	} else if res.Header.Get("ETag") != previous.etag {
		return false
	}
	b := model.EdgeRouteBundle{Version: idx.bundleVersion, Generation: idx.publication.Generation, EdgeGroupID: idx.edgeGroupID}
	if _, err := routePublicationFromResponse(res.Header, b, idx.edgeGroupID); err != nil || !idx.validUntil.After(time.Now()) {
		return false
	}
	if previous.routes == nil {
		return g.published.CompareAndSwap(previous, nil)
	}
	if !previous.denied && previous.activation == gen {
		return true
	}
	authorized := *previous
	authorized.activation, authorized.denied = gen, false
	return g.published.CompareAndSwap(previous, &authorized)
}
