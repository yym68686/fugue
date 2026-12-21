package edge

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/routeproof"
	"fugue/internal/trafficbinding"
)

// edgeRouteIndex is immutable after publication. Bundle updates build a new
// index and atomically replace the previous snapshot, so proxy requests never
// contend with bundle lifecycle or telemetry updates.
type edgeRouteIndex struct {
	trafficHeader  string
	trafficRelease *model.TrafficReleaseBinding
	bundleVersion  string
	validUntil     time.Time
	edgeGroupID    string
	publication    routePublicationMetadata
	byHost         map[string][]edgeIndexedRoute
	hosted         map[string]*edgeRouteIndex // nil entry means reserved but currently unavailable
	tlsAllowlist   []model.EdgeTLSAllowlistEntry

	// Exact full publication authorized to overlap this gray projection.
	gatewayPredecessor string
}

type edgeIndexedRoute struct {
	route                  model.EdgeRouteBinding
	pathPrefix             string
	proofDigest, appDigest string
}

func buildEdgeRouteIndex(bundle model.EdgeRouteBundle, edgeGroupID string, publication routePublicationMetadata) *edgeRouteIndex {
	index := &edgeRouteIndex{
		trafficRelease: trafficbinding.Clone(bundle.TrafficRelease),
		bundleVersion:  strings.TrimSpace(bundle.Version),
		validUntil:     trafficbinding.LimitEvidenceTime(bundle.TrafficRelease, bundle.ValidUntil),
		edgeGroupID:    strings.TrimSpace(edgeGroupID),
		publication:    publication,
		byHost:         make(map[string][]edgeIndexedRoute),
		tlsAllowlist:   append([]model.EdgeTLSAllowlistEntry(nil), bundle.TLSAllowlist...),
	}
	if index.trafficRelease != nil {
		if raw, err := json.Marshal(index.trafficRelease); err == nil {
			index.trafficHeader = base64.RawURLEncoding.EncodeToString(raw)
		}
	}
	for _, route := range bundle.Routes {
		if !model.EdgeRoutePolicyAllowsTraffic(route.RoutePolicy) {
			continue
		}
		host := normalizeRouteHost(route.Hostname)
		if host == "" {
			continue
		}
		// Only immutable facts are shared. An empty digest fails closed in the
		// proof handler. Expiry, activation, exclusion and origin grants remain live.
		proof, _ := routeproof.Digest(route)
		app, _ := routeproof.AppTrafficDigest(route)
		for _, upstream := range route.Upstreams {
			if upstream.Status != "" && upstream.Status != model.EdgeRouteStatusActive {
				app = ""
				break
			}
		}
		index.byHost[host] = append(index.byHost[host], edgeIndexedRoute{
			proofDigest: proof, appDigest: app,
			route:      route,
			pathPrefix: model.NormalizeAppRoutePathPrefix(route.PathPrefix),
		})
	}
	return index
}

func (index *edgeRouteIndex) routeForHost(host string) (model.EdgeRouteBinding, bool, bool) {
	if index == nil || (index.trafficRelease != nil && index.trafficRelease.EvidenceExpiresUnixUS != 0 && trafficbinding.EvidenceExpired(index.trafficRelease, time.Now())) {
		return model.EdgeRouteBinding{}, false, false
	}
	routes := index.byHost[normalizeRouteHost(host)]
	var fallbackActive model.EdgeRouteBinding
	var fallbackInactive model.EdgeRouteBinding
	for _, indexed := range routes {
		route := indexed.route
		if routeMatchesCurrentEdgeGroup(route, index.edgeGroupID) {
			if strings.EqualFold(strings.TrimSpace(route.Status), model.EdgeRouteStatusActive) {
				return route, true, false
			}
			if fallbackInactive.Hostname == "" {
				fallbackInactive = route
			}
			continue
		}
		if strings.EqualFold(strings.TrimSpace(route.Status), model.EdgeRouteStatusActive) {
			if fallbackActive.Hostname == "" {
				fallbackActive = route
			}
			continue
		}
		if fallbackInactive.Hostname == "" {
			fallbackInactive = route
		}
	}
	if fallbackActive.Hostname != "" {
		return fallbackActive, true, true
	}
	if fallbackInactive.Hostname != "" {
		return fallbackInactive, true, true
	}
	return model.EdgeRouteBinding{}, false, false
}

func (index *edgeRouteIndex) routeForRequest(host, requestPath string) (model.EdgeRouteBinding, bool, bool, string, routePublicationMetadata) {
	match, fallback, owner := index.match(normalizeRouteHost(host), requestPath)
	if owner == nil {
		return model.EdgeRouteBinding{}, false, false, "", routePublicationMetadata{}
	}
	if match == nil {
		return model.EdgeRouteBinding{}, false, false, owner.bundleVersion, owner.publication
	}
	return match.route, true, fallback, owner.bundleVersion, owner.publication
}

// match returns the selected immutable binding and the index that owns it.
// Prefer the longest prefix, then local active, remote active, then inactive.
// On equal priority keep the first binding in publication order.
func (index *edgeRouteIndex) match(host, requestPath string) (*edgeIndexedRoute, bool, *edgeRouteIndex) {
	if index == nil || (index.trafficRelease != nil && index.trafficRelease.EvidenceExpiresUnixUS != 0 && trafficbinding.EvidenceExpired(index.trafficRelease, time.Now())) {
		return nil, false, nil
	}
	if scoped, selected := index.hosted[host]; selected {
		if scoped == nil || !scoped.validUntil.After(time.Now()) {
			return nil, false, nil
		}
		return scoped.match(host, requestPath)
	}
	requestPath = model.NormalizeAppRoutePathPrefix(requestPath)
	routes := index.byHost[host]
	var best *edgeIndexedRoute
	var preferred, active bool
	for i := range routes {
		item := &routes[i]
		if best != nil && len(item.pathPrefix) < len(best.pathPrefix) {
			continue
		}
		if !routePathPrefixMatchesNormalized(item.pathPrefix, requestPath) {
			continue
		}
		isActive := strings.EqualFold(strings.TrimSpace(item.route.Status), model.EdgeRouteStatusActive)
		local := isActive && routeMatchesCurrentEdgeGroup(item.route, index.edgeGroupID)
		if best != nil && len(item.pathPrefix) == len(best.pathPrefix) {
			if preferred || !isActive || (active && !local) {
				continue
			}
		}
		best, preferred, active = item, local, isActive
	}
	return best, best != nil && !preferred, index
}

func routePathPrefixMatchesNormalized(prefix, requestPath string) bool {
	if prefix == "/" {
		return true
	}
	return requestPath == prefix || strings.HasPrefix(requestPath, prefix+"/")
}
