package edge

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync/atomic"
	"time"

	"fugue/internal/model"
	"fugue/internal/originbinding"
)

type edgeOriginBindingMode string

const (
	edgeOriginBindingShadow edgeOriginBindingMode = "shadow"
	edgeOriginBindingDirect edgeOriginBindingMode = "direct"
)

type edgeOriginServiceDial struct {
	logical string
	target  netip.AddrPort
	until   time.Time
	probe   bool
}

type edgeOriginServiceDialKey struct{}

// Direct activation is a declaration of the Worker slot, not inferred from a
// temporary bundle or a Kubernetes read. For enrolled apps a missing binding
// is an error even on restart with a compatible, older signed snapshot.
func validateOriginDirectTargets(mode edgeOriginBindingMode, targets string) error {
	if mode != edgeOriginBindingDirect && targets == "" {
		return nil
	}
	if mode != edgeOriginBindingDirect || targets == "" || len(targets) > 8192 {
		return errors.New("FUGUE_EDGE_ORIGIN_DIRECT_TARGETS requires direct mode and an explicit bounded tenant/app selection")
	}
	if _, err := originbinding.SelectApplication(targets, "", ""); err != nil {
		return errors.New("FUGUE_EDGE_ORIGIN_DIRECT_TARGETS contains an invalid or duplicate tenant/app selection")
	}
	return nil
}

func (s *Service) originDirectApplication(route model.EdgeRouteBinding) bool {
	if s == nil || s.RouteBundleSource.OriginBindingMode != edgeOriginBindingDirect || route.TenantID == "" || route.AppID == "" {
		return false
	}
	for item := range strings.SplitSeq(s.RouteBundleSource.OriginDirectTargets, ",") {
		if tenant, app, ok := strings.Cut(item, "/"); ok && tenant == route.TenantID && app == route.AppID {
			return true
		}
	}
	return false
}

func selectedOriginUpstream(route model.EdgeRouteBinding, releaseID string) model.EdgeRouteUpstream {
	for _, item := range route.Upstreams {
		if item.ReleaseID == releaseID && item.UpstreamURL == route.UpstreamURL && releaseID != "" {
			return item
		}
	}
	return model.EdgeRouteUpstream{}
}

func (s *Service) originServiceDial(route model.EdgeRouteBinding, releaseID string, now time.Time) (edgeOriginServiceDial, bool, error) {
	if !s.originDirectApplication(route) {
		return edgeOriginServiceDial{}, false, nil
	}
	upstream := selectedOriginUpstream(route, releaseID)
	if upstream.OriginBinding == nil {
		// Direct mode is a deployment gate, not a per-response guess. If a
		// later snapshot drops all grants, do not reactivate DNS on restart.
		if originDirectLocalService(route) {
			return edgeOriginServiceDial{}, true, originbinding.ErrMissing
		}
		return edgeOriginServiceDial{}, false, nil
	}
	logical, target, err := originbinding.Target(route, upstream, s.RouteBundleSource.OriginClusterID, now)
	return edgeOriginServiceDial{logical: logical, target: target, until: upstream.OriginBinding.ValidUntil.Add(-originbinding.ClockMargin)}, true, err
}

func originDirectLocalService(route model.EdgeRouteBinding) bool {
	return (route.UpstreamScope == "" || route.UpstreamScope == model.EdgeRouteUpstreamScopeLocalService) && edgeOriginIsAppService(route)
}

// Route proofs do not send business traffic. They must still not assert that
// an enrolled target is selectable when dispatch would reject its dial grant.
func (s *Service) originDialProofUntil(route model.EdgeRouteBinding, now, until time.Time) (time.Time, error) {
	if !s.originDirectApplication(route) {
		return until, nil
	}
	if len(route.Upstreams) == 0 && originDirectLocalService(route) {
		return time.Time{}, originbinding.ErrMissing
	}
	for _, upstream := range route.Upstreams {
		if upstream.Weight <= 0 || (upstream.Status != "" && upstream.Status != model.EdgeRouteStatusActive) {
			continue
		}
		selected := edgeRouteWithUpstream(route, upstream)
		dial, direct, err := s.originServiceDial(selected, upstream.ReleaseID, now)
		if err != nil {
			return time.Time{}, err
		}
		if direct && dial.until.Before(until) {
			until = dial.until
		}
	}
	return until, nil
}

var (
	edgeOriginDirectDials         atomic.Uint64
	edgeOriginDirectProbes        atomic.Uint64
	edgeOriginDirectProbeFailures atomic.Uint64
	edgeOriginDirectExpired       atomic.Uint64
	edgeOriginDirectInvalid       atomic.Uint64
	edgeOriginDirectMissing       atomic.Uint64
	edgeOriginShadowProbes        atomic.Uint64
	edgeOriginShadowFailures      atomic.Uint64
)

func edgeOriginBindingError(err error) bool {
	return errors.Is(err, originbinding.ErrInvalid) || errors.Is(err, originbinding.ErrExpired) || errors.Is(err, originbinding.ErrMissing)
}

func recordEdgeOriginBindingError(err error) {
	if errors.Is(err, originbinding.ErrExpired) {
		edgeOriginDirectExpired.Add(1)
	} else if errors.Is(err, originbinding.ErrInvalid) {
		edgeOriginDirectInvalid.Add(1)
	} else if errors.Is(err, originbinding.ErrMissing) {
		edgeOriginDirectMissing.Add(1)
	}
}

func dialEdgeOriginService(ctx context.Context, dial edgeOriginDialFunc, network, address string, binding edgeOriginServiceDial) (net.Conn, error) {
	if address != binding.logical || !binding.target.IsValid() || network != "tcp" {
		return nil, originbinding.ErrInvalid
	}
	if !time.Now().Before(binding.until) {
		return nil, originbinding.ErrExpired
	}
	dialCtx, cancel := context.WithDeadline(ctx, binding.until)
	defer cancel()
	if !binding.probe {
		edgeOriginDirectDials.Add(1)
	}
	conn, err := dial(dialCtx, network, binding.target.String())
	if !time.Now().Before(binding.until) {
		if conn != nil {
			_ = conn.Close()
		}
		return nil, originbinding.ErrExpired
	}
	return conn, err
}

func prepareEdgeOriginRequest(req *http.Request, binding edgeOriginServiceDial) *http.Request {
	return req.WithContext(context.WithValue(req.Context(), edgeOriginServiceDialKey{}, binding))
}

func recordOriginProbeRejection(err error) {
	edgeOriginDirectProbes.Add(1)
	edgeOriginDirectProbeFailures.Add(1)
	recordEdgeOriginBindingError(err)
}

func probeDirectOriginService(ctx context.Context, dial edgeOriginDialFunc, logical string, binding edgeOriginServiceDial) (net.Conn, error) {
	binding.probe = true
	edgeOriginDirectProbes.Add(1)
	conn, err := dialEdgeOriginService(ctx, dial, "tcp", logical, binding)
	if err != nil || conn == nil {
		edgeOriginDirectProbeFailures.Add(1)
		if err == nil {
			err = originbinding.ErrInvalid
		}
	}
	return conn, err
}

func (s *Service) probeOriginServiceBinding(ctx context.Context, route model.EdgeRouteBinding, upstream model.EdgeRouteUpstream, dial edgeOriginDialFunc) {
	edgeOriginShadowProbes.Add(1)
	logical, target, err := originbinding.Target(route, upstream, s.RouteBundleSource.OriginClusterID, time.Now())
	if err == nil {
		probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		binding := edgeOriginServiceDial{logical: logical, target: target, until: upstream.OriginBinding.ValidUntil.Add(-originbinding.ClockMargin), probe: true}
		var conn net.Conn
		conn, err = dialEdgeOriginService(probeCtx, dial, "tcp", logical, binding)
		if conn != nil {
			_ = conn.Close()
		} else if err == nil {
			err = originbinding.ErrInvalid
		}
	}
	if err != nil {
		edgeOriginShadowFailures.Add(1)
	}
}
