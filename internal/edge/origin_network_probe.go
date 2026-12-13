package edge

import (
	"context"
	"net"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"
	"fugue/internal/routeproof"
	"fugue/internal/tcpdiag"
)

type originProbeJob struct {
	sample   model.EdgeNetworkSample
	route    model.EdgeRouteBinding
	upstream model.EdgeRouteUpstream
}

func (s *Service) originNetworkProbeEnabled() bool {
	if s.Config.OriginNetworkProbeAllRoutes {
		return s.Config.OriginNetworkProbeInterval >= 5*time.Second && s.Config.OriginNetworkProbeInterval <= 5*time.Minute && s.Config.OriginNetworkProbeBatchSize >= 1 && s.Config.OriginNetworkProbeBatchSize <= 16
	}
	return s.Config.OriginNetworkProbeInterval >= 30*time.Second && s.Config.OriginNetworkProbeInterval <= 5*time.Minute &&
		len(s.Config.OriginNetworkProbeHostnames) > 0 && len(s.Config.OriginNetworkProbeHostnames) <= 8
}

func (s *Service) runOriginNetworkProbes(ctx context.Context) {
	if !s.originNetworkProbeEnabled() {
		return
	}
	dial := edgeOriginNetworkDialer(2*time.Second, 0)
	timer := time.NewTimer(s.Config.OriginNetworkProbeInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			s.probeOriginNetworkOnce(ctx, time.Now(), dial, tcpdiag.SnapshotFromConn)
			timer.Reset(s.Config.OriginNetworkProbeInterval)
		}
	}
}

func (s *Service) probeOriginNetworkOnce(ctx context.Context, now time.Time, dial func(context.Context, string, string) (net.Conn, error), inspect func(net.Conn) tcpdiag.Snapshot) {
	if !s.originNetworkProbeEnabled() || ctx.Err() != nil || !s.originNetworkProbeMu.TryLock() {
		return
	}
	defer s.originNetworkProbeMu.Unlock()
	if !s.originNetworkProbeLast.IsZero() && now.Sub(s.originNetworkProbeLast) < s.Config.OriginNetworkProbeInterval {
		return
	}
	index := s.currentRouteIndex()
	active, known := s.servingActiveForHeartbeat()
	if !active || !known || !s.appTrafficProofApplied(index) {
		return
	}
	targets := map[string]originProbeJob{}
	hostnames := s.Config.OriginNetworkProbeHostnames
	if s.Config.OriginNetworkProbeAllRoutes {
		hostnames = make([]string, 0, len(index.byHost))
		for hostname := range index.byHost {
			hostnames = append(hostnames, hostname)
		}
	}
	for _, hostname := range hostnames {
		for _, indexed := range index.byHost[normalizeRouteHost(hostname)] {
			route, ok, fallback, _, _ := index.routeForRequest(hostname, indexed.pathPrefix)
			if !ok || fallback {
				continue
			}
			key := normalizeRouteHost(route.Hostname) + "\x00" + model.NormalizeAppRoutePathPrefix(route.PathPrefix)
			sample, single := originNetworkProbeTarget(route, index.bundleVersion, s.Config.EdgeID, s.Config.EdgeGroupID, now)
			if single {
				targets[key] = originProbeJob{sample: sample, route: route}
			}
			if !originNetworkProbeRouteAllowed(route, s.Config.EdgeID, s.Config.EdgeGroupID) {
				continue
			}
			for _, upstream := range route.Upstreams {
				selected := edgeRouteWithUpstream(route, upstream)
				if !s.shouldScheduleReleaseOriginProbe(selected, upstream, single) {
					continue
				}
				targets[key+"\x00"+upstream.ReleaseID] = originProbeJob{route: selected, upstream: upstream}
			}
		}
	}
	keys := make([]string, 0, len(targets))
	for key := range targets {
		keys = append(keys, key)
	}
	maximum := 64
	if s.Config.OriginNetworkProbeAllRoutes {
		maximum = 20000
	}
	if len(keys) == 0 || len(keys) > maximum {
		return
	}
	sort.Strings(keys)
	start := sort.SearchStrings(keys, s.originNetworkProbeCursor)
	if start < len(keys) && keys[start] == s.originNetworkProbeCursor {
		start++
	}
	batch := 1
	if s.Config.OriginNetworkProbeAllRoutes {
		batch = min(s.Config.OriginNetworkProbeBatchSize, len(keys))
	}
	s.originNetworkProbeLast = now
	queue := make(chan originProbeJob, batch)
	scheduled := make(map[string]bool)
	for offset := 0; offset < batch; offset++ {
		if ctx.Err() != nil || s.currentRouteIndex() != index {
			return
		}
		key := keys[(start+offset)%len(keys)]
		s.originNetworkProbeCursor = key
		queue <- targets[key]
		host, _, _ := net.SplitHostPort(targets[key].sample.ServiceTarget)
		scheduled[host] = true
	}
	close(queue)
	var workers sync.WaitGroup
	for worker := 0; worker < min(4, batch); worker++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for job := range queue {
				if ctx.Err() != nil || s.currentRouteIndex() != index {
					return
				}
				if job.upstream.ReleaseID == "" {
					s.probeOriginNetworkTarget(ctx, index, job.sample, dial, inspect)
				} else {
					s.probeOriginRelease(ctx, job.route, job.upstream, dial)
				}
			}
		}()
	}
	if s.Config.OriginNetworkProbeAllRoutes {
		names := s.recentOriginDNSNames(targets, scheduled, now, min(8, batch))
		if len(names) > 0 {
			workers.Add(1)
			go func() {
				defer workers.Done()
				s.warmOriginDNS(ctx, index, names)
			}()
		}
	}
	workers.Wait()
}

// Warm only local Service names that recently carried traffic and still
// have the same authorized route. A probe must not keep itself popular.
func (s *Service) recentOriginDNSNames(targets map[string]originProbeJob, scheduled map[string]bool, now time.Time, budget int) []string {
	recent := s.originNetworkSamples()
	var names []string
	for i := len(recent) - 1; i >= 0 && len(names) < budget; i-- {
		seen := recent[i]
		age := now.Sub(seen.ObservedAt)
		if seen.Source != "service_endpoint_tcp_info_v1" || age < 0 || age > time.Minute {
			continue
		}
		job, ok := targets[seen.Hostname+"\x00"+seen.PathPrefix]
		if !ok || job.sample.RouteDigest != seen.RouteDigest || job.sample.ServiceTarget != seen.ServiceTarget || s.originDirectApplication(job.route) {
			continue
		}
		host, _, err := net.SplitHostPort(job.sample.ServiceTarget)
		if err != nil || scheduled[host] || !strings.HasSuffix(host, ".svc.cluster.local") {
			continue
		}
		scheduled[host] = true
		names = append(names, host+".")
	}
	return names
}

// Ask the configured DNS cache only. No addresses or TTLs are retained
// by the Worker, and a slow upstream shares one deadline for the whole batch.
func (s *Service) warmOriginDNS(parent context.Context, index *edgeRouteIndex, names []string) {
	ctx, cancel := context.WithTimeout(parent, 500*time.Millisecond)
	defer cancel()
	resolver := net.Resolver{PreferGo: true}
	for _, name := range names {
		if ctx.Err() != nil || s.currentRouteIndex() != index {
			return
		}
		edgeOriginDNSPrefetches.Add(1)
		if _, err := resolver.LookupHost(ctx, name); err != nil {
			edgeOriginDNSPrefetchFailures.Add(1)
		}
	}
}

func (s *Service) shouldScheduleReleaseOriginProbe(route model.EdgeRouteBinding, upstream model.EdgeRouteUpstream, single bool) bool {
	if upstream.ReleaseID == "" || upstream.Weight <= 0 || (upstream.Status != "" && upstream.Status != model.EdgeRouteStatusActive) ||
		route.AppID == "" || route.UpstreamKind != model.EdgeRouteUpstreamKindKubernetesService ||
		route.UpstreamScope != model.EdgeRouteUpstreamScopeLocalService {
		return false
	}
	switch s.RouteBundleSource.OriginBindingMode {
	case edgeOriginBindingShadow:
		return upstream.OriginBinding != nil
	case edgeOriginBindingDirect:
		return !single && s.originDirectApplication(route)
	default:
		return false
	}
}

// Version-specific probes must not become the unweighted route RTT signal used
// by placement. They consume the same budget and never send application bytes.
func (s *Service) probeOriginRelease(ctx context.Context, route model.EdgeRouteBinding, upstream model.EdgeRouteUpstream, dial edgeOriginDialFunc) {
	if s.RouteBundleSource.OriginBindingMode == edgeOriginBindingShadow {
		s.probeOriginServiceBinding(ctx, route, upstream, dial)
		return
	}
	binding, direct, err := s.originServiceDial(route, upstream.ReleaseID, time.Now())
	if !direct {
		return
	}
	if err != nil {
		recordOriginProbeRejection(err)
		return
	}
	probeContext, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	conn, _ := probeDirectOriginService(probeContext, dial, binding.logical, binding)
	if conn != nil {
		_ = conn.Close()
	}
}

func (s *Service) probeOriginNetworkTarget(ctx context.Context, index *edgeRouteIndex, sample model.EdgeNetworkSample, dial func(context.Context, string, string) (net.Conn, error), inspect func(net.Conn) tcpdiag.Snapshot) {
	sample, ok := s.measureOriginNetworkTarget(ctx, index, sample, dial, inspect)
	if !ok {
		return
	}
	s.networkSampleMu.Lock()
	s.appendNetworkSampleLocked(sample)
	s.networkSampleMu.Unlock()
}

func (s *Service) measureOriginNetworkTarget(ctx context.Context, index *edgeRouteIndex, sample model.EdgeNetworkSample, dial func(context.Context, string, string) (net.Conn, error), inspect func(net.Conn) tcpdiag.Snapshot) (model.EdgeNetworkSample, bool) {
	route, ok, fallback, version, _ := index.routeForRequest(sample.Hostname, sample.PathPrefix)
	if !ok || fallback || version != sample.BundleVersion {
		return model.EdgeNetworkSample{}, false
	}
	probeContext, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var connection net.Conn
	var err error
	var releaseID string
	if len(route.Upstreams) == 1 {
		releaseID = route.Upstreams[0].ReleaseID
		probeRoute := edgeRouteWithUpstream(route, route.Upstreams[0])
		if probeRoute.UpstreamURL != route.UpstreamURL {
			return model.EdgeNetworkSample{}, false
		}
		route = probeRoute
	}
	binding, direct, bindingErr := s.originServiceDial(route, releaseID, time.Now())
	switch {
	case bindingErr != nil:
		// No point testing DNS when the selected route requires a live
		// binding. Preserve the logical Service target in the observation.
		err = bindingErr
		recordOriginProbeRejection(err)
	case direct:
		connection, err = probeDirectOriginService(probeContext, dial, sample.ServiceTarget, binding)
	default:
		connection, err = dial(probeContext, "tcp", sample.ServiceTarget)
	}
	if connection != nil {
		defer connection.Close()
	}
	if ctx.Err() != nil {
		return model.EdgeNetworkSample{}, false
	}
	failed := err != nil || connection == nil
	sample.ServiceConnectFailed = &failed
	sample.ObservedAt = time.Now().UTC()
	if !failed {
		observation := edgeProxyObservation{BundleVersion: sample.BundleVersion}
		observation.Route = route
		measured, ok := originNetworkSample(&observation, connection.RemoteAddr(), inspect(connection), s.Config.EdgeID, s.Config.EdgeGroupID, sample.ObservedAt)
		if !ok {
			return model.EdgeNetworkSample{}, false
		}
		sample.ServiceRTTMS = measured.ServiceRTTMS
	}
	active, known := s.servingActiveForHeartbeat()
	if !active || !known || s.currentRouteIndex() != index || !s.appTrafficProofApplied(index) || model.ValidateEdgeNetworkSample(sample) != nil {
		return model.EdgeNetworkSample{}, false
	}
	return sample, true
}

func originNetworkProbeRouteAllowed(route model.EdgeRouteBinding, edgeID, groupID string) bool {
	return route.Status == model.EdgeRouteStatusActive && model.EdgeRoutePolicyAllowsTraffic(route.RoutePolicy) &&
		routeMatchesCurrentEdgeGroup(route, groupID) && !slices.Contains(route.ExcludedEdgeIDs, edgeID) &&
		!slices.Contains(route.ExcludedEdgeGroupIDs, groupID)
}

func originNetworkProbeTarget(route model.EdgeRouteBinding, version, edgeID, groupID string, now time.Time) (model.EdgeNetworkSample, bool) {
	if !originNetworkProbeRouteAllowed(route, edgeID, groupID) || !singleOriginNetworkRoute(route) ||
		route.UpstreamKind != model.EdgeRouteUpstreamKindKubernetesService || route.UpstreamScope != model.EdgeRouteUpstreamScopeLocalService {
		return model.EdgeNetworkSample{}, false
	}
	upstream, err := url.Parse(route.UpstreamURL)
	if err != nil || upstream.User != nil || (upstream.Scheme != "http" && upstream.Scheme != "https") || !strings.HasSuffix(upstream.Hostname(), ".svc.cluster.local") {
		return model.EdgeNetworkSample{}, false
	}
	port := upstream.Port()
	if port == "" {
		port = "80"
		if upstream.Scheme == "https" {
			port = "443"
		}
	}
	digest, err := routeproof.Digest(route)
	if err != nil {
		return model.EdgeNetworkSample{}, false
	}
	failed := false
	sample := model.EdgeNetworkSample{ID: model.NewID("edge_origin_probe"), EdgeID: edgeID, EdgeGroupID: groupID,
		Hostname: normalizeRouteHost(route.Hostname), PathPrefix: model.NormalizeAppRoutePathPrefix(route.PathPrefix), TrafficClass: "dynamic_api",
		RouteDigest: digest, BundleVersion: version, ServiceTarget: net.JoinHostPort(upstream.Hostname(), port),
		Source: "service_endpoint_tcp_probe_v1", ServiceConnectFailed: &failed, ObservedAt: now}
	if route.Streaming {
		sample.TrafficClass = "streaming"
	}
	return sample, model.ValidateEdgeNetworkSample(sample) == nil
}
