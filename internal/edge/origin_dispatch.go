package edge

import (
	"net/http"
	"time"

	"fugue/internal/model"
	"fugue/internal/routeproof"
)

const maxOriginDispatchReceipts = 4096

func originDispatchCacheKey(version, identity string) string {
	return version + "\x00" + identity
}

func (s *Service) recordOriginDispatch(obs edgeProxyObservation) {
	if obs.OriginDispatch == "" || obs.BundleVersion == "" || obs.FallbackHit || obs.PeerFallback || obs.RelayDispatched || obs.ReleaseRole != model.AppReleaseRoleStable ||
		obs.TrafficWeight != 100 || obs.InternalWarmup || obs.HealthProbe || obs.ClientCanceled ||
		obs.OriginResponseBodyErrorKind != "" || obs.ResponseWriteErrorKind != "" ||
		obs.StatusCode < 200 || obs.StatusCode >= 300 {
		return
	}
	// Use the time when the request started, not when a long-lived stream
	// finished: a request started before promotion cannot acknowledge it.
	at := obs.ReceivedAt.UTC()
	now := time.Now().UTC()
	if !(routeproof.OriginDispatch{Identity: obs.OriginDispatch, ObservedAt: at}).Valid(now, time.Time{}) {
		return
	}
	s.originDispatchMu.Lock()
	defer s.originDispatchMu.Unlock()
	if s.originDispatches == nil {
		s.originDispatches = make(map[string]time.Time)
	}
	if len(s.originDispatches) >= maxOriginDispatchReceipts && !now.Before(s.originDispatchSweepAfter) {
		s.originDispatchSweepAfter = now.Add(time.Second)
		for key, last := range s.originDispatches {
			if !last.After(now.Add(-routeproof.OriginDispatchMaxAge)) {
				delete(s.originDispatches, key)
			}
		}
	}
	cacheKey := originDispatchCacheKey(obs.BundleVersion, obs.OriginDispatch)
	previous := s.originDispatches[cacheKey]
	if (len(s.originDispatches) < maxOriginDispatchReceipts || !previous.IsZero()) && at.After(previous) {
		s.originDispatches[cacheKey] = at
	}
}

func (s *Service) originDispatchProof(r *http.Request, route model.EdgeRouteBinding, version string, now time.Time) routeproof.OriginDispatch {
	key := s.RouteBundleSource.OriginDispatchProofKey
	values := r.Header.Values(routeproof.OriginDispatchAuthorizationHeader)
	if len(values) != 1 || !routeproof.ValidOriginDispatchAuthorization(key, r.Header.Get(routeproof.NonceHeader),
		normalizeRouteHost(r.Host), r.URL.Path, values[0]) || len(route.Upstreams) != 1 {
		return routeproof.OriginDispatch{}
	}
	upstream := route.Upstreams[0]
	if upstream.Role != model.AppReleaseRoleStable || upstream.Weight != 100 {
		return routeproof.OriginDispatch{}
	}
	selected := edgeRouteWithUpstream(route, upstream)
	if _, direct, err := s.originServiceDial(selected, upstream.ReleaseID, now); !direct || err != nil {
		return routeproof.OriginDispatch{}
	}
	id := routeproof.OriginDispatchIdentity(selected, upstream)
	s.originDispatchMu.Lock()
	defer s.originDispatchMu.Unlock()
	proof := routeproof.OriginDispatch{Identity: id, ObservedAt: s.originDispatches[originDispatchCacheKey(version, id)]}
	if !proof.Valid(now, time.Time{}) {
		return routeproof.OriginDispatch{}
	}
	return proof
}
