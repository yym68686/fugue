package edge

import (
	"context"
	"errors"
	"fmt"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/tcpdiag"
	"fugue/internal/testkit"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestOriginProbeAllRoutesUsesBoundedRoundRobinWithoutBusinessBytes(t *testing.T) {
	service := originProbeService(t)
	service.Config.OriginNetworkProbeAllRoutes = true
	service.Config.OriginNetworkProbeHostnames = nil
	service.Config.OriginNetworkProbeBatchSize = 2
	service.Config.OriginNetworkProbeInterval = 10 * time.Second
	route := networkTestObservation().Route
	route.EdgeGroupID, route.Status, route.RoutePolicy = "group-a", model.EdgeRouteStatusActive, model.EdgeRoutePolicyEnabled
	routes := []model.EdgeRouteBinding{}
	for index := 0; index < 5; index++ {
		copy := route
		copy.Hostname = fmt.Sprintf("app-%d.example.test", index)
		routes = append(routes, copy)
	}
	bundle := model.EdgeRouteBundle{Version: "bundle-many", ValidUntil: time.Now().Add(time.Hour), Routes: routes}
	service.recordSyncSuccess(bundle, "", time.Now(), false)
	service.mu.Lock()
	service.snapshot.Healthy = true
	service.snapshot.CaddyAppliedVersion = bundle.Version
	service.mu.Unlock()
	var attempts atomic.Int32
	dial := func(context.Context, string, string) (net.Conn, error) {
		attempts.Add(1)
		return &originProbeConn{}, nil
	}
	now := time.Now()
	for round := 0; round < 3; round++ {
		service.probeOriginNetworkOnce(context.Background(), now.Add(time.Duration(round)*10*time.Second), dial, func(net.Conn) tcpdiag.Snapshot { return tcpdiag.Snapshot{Available: true, RTTUsec: 1000} })
		testkit.Require(t, attempts.Load() == int32((round+1)*2), "probe exceeded or ignored cycle budget", attempts.Load())
	}
	seen := map[string]bool{}
	for _, sample := range service.originNetworkSamples() {
		seen[sample.Hostname] = true
	}
	testkit.Require(t, len(seen) == 5, "quiet route never received a controlled probe", seen)
}

func TestOriginProbeSeparatesWeightedReleasesWithoutBusinessBytes(t *testing.T) {
	for _, mode := range []edgeOriginBindingMode{edgeOriginBindingShadow, edgeOriginBindingDirect} {
		t.Run(string(mode), func(t *testing.T) {
			service := originProbeService(t)
			service.RouteBundleSource.OriginBindingMode = mode
			service.RouteBundleSource.OriginClusterID = "fixture-cluster"
			if mode == edgeOriginBindingDirect {
				service.RouteBundleSource.OriginDirectTargets = "tenant/app"
			}
			service.Config.OriginNetworkProbeAllRoutes = true
			service.Config.OriginNetworkProbeBatchSize = 1
			now := time.Now()
			route := vipTestRoute("192.0.2.21", 8080, now)
			route.EdgeGroupID, route.RoutePolicy = "group-a", model.EdgeRoutePolicyEnabled
			route.Upstreams[0].Weight = 70
			candidate := route.Upstreams[0]
			candidate.Role, candidate.ReleaseID, candidate.Weight = "candidate", "candidate", 30
			candidate.UpstreamURL = "http://candidate.default.svc.cluster.local:8080"
			binding := *candidate.OriginBinding
			binding.ReleaseID, binding.ClusterIP = "candidate", "192.0.2.22"
			candidate.OriginBinding = &binding
			route.Upstreams = append(route.Upstreams, candidate)
			bundle := model.EdgeRouteBundle{Version: "weighted", ValidUntil: now.Add(time.Hour), Routes: []model.EdgeRouteBinding{route}}
			service.recordSyncSuccess(bundle, "", now, false)
			service.mu.Lock()
			service.snapshot.Healthy, service.snapshot.CaddyAppliedVersion = true, bundle.Version
			service.mu.Unlock()
			var attempts []string
			var connections []*originProbeConn
			dial := func(ctx context.Context, network, address string) (net.Conn, error) {
				attempts = append(attempts, address)
				conn := &originProbeConn{}
				connections = append(connections, conn)
				return conn, nil
			}
			for cycle := 0; cycle < 2; cycle++ {
				service.probeOriginNetworkOnce(context.Background(), now.Add(time.Duration(cycle)*30*time.Second), dial, func(net.Conn) tcpdiag.Snapshot { return tcpdiag.Snapshot{} })
				testkit.Require(t, len(attempts) == cycle+1, "version-specific probe exceeded or lost its round-robin budget", attempts)
			}
			testkit.Require(t, !(strings.Join(attempts, ",") != "192.0.2.22:8080,192.0.2.21:8080" || len(service.originNetworkSamples()) != 0), "weighted probe used the wrong address or polluted route-level metrics", attempts)
			for _, conn := range connections {
				testkit.Require(t, !(conn.writes.Load() != 0 || !conn.closed.Load()), "shadow/direct probe sent business bytes or leaked a socket")
			}
		})
	}
}

func TestOriginProbeUniversalBatchBoundsConcurrentSockets(t *testing.T) {
	service := originProbeService(t)
	service.Config.OriginNetworkProbeAllRoutes = true
	service.Config.OriginNetworkProbeHostnames = nil
	service.Config.OriginNetworkProbeBatchSize = 16
	service.Config.OriginNetworkProbeInterval = 5 * time.Second
	route := networkTestObservation().Route
	route.EdgeGroupID, route.Status, route.RoutePolicy = "group-a", model.EdgeRouteStatusActive, model.EdgeRoutePolicyEnabled
	routes := make([]model.EdgeRouteBinding, 16)
	for index := range routes {
		routes[index] = route
		routes[index].Hostname = fmt.Sprintf("route-%02d.example.test", index)
	}
	bundle := model.EdgeRouteBundle{Version: "batch-bundle", ValidUntil: time.Now().Add(time.Hour), Routes: routes}
	service.recordSyncSuccess(bundle, "", time.Now(), false)
	service.mu.Lock()
	service.snapshot.Healthy, service.snapshot.CaddyAppliedVersion = true, bundle.Version
	service.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, release, finished := make(chan struct{}, 16), make(chan struct{}), make(chan struct{})
	var inFlight, attempts, maximum atomic.Int32
	dial := func(ctx context.Context, network, address string) (net.Conn, error) {
		active := inFlight.Add(1)
		defer inFlight.Add(-1)
		for prior := maximum.Load(); active > prior; prior = maximum.Load() {
			if maximum.CompareAndSwap(prior, active) {
				break
			}
		}
		attempts.Add(1)
		started <- struct{}{}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
			return &originProbeConn{}, nil
		}
	}
	go func() {
		defer close(finished)
		service.probeOriginNetworkOnce(ctx, time.Now(), dial, func(net.Conn) tcpdiag.Snapshot { return tcpdiag.Snapshot{Available: true, RTTUsec: 1000} })
	}()
	for index := 0; index < 4; index++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("bounded batch did not issue concurrent probes")
		}
	}
	testkit.Require(t, attempts.Load() == 4, "probe sockets exceed concurrency budget", attempts.Load())
	close(release)
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("probe batch did not finish")
	}
	testkit.Require(t, !(attempts.Load() != 16 || maximum.Load() > 4 || len(service.originNetworkSamples()) != 16), "batch lost attempts or exceeded concurrency", attempts.Load(), maximum.Load(), len(service.originNetworkSamples()))
}

func originProbeService(t *testing.T) *Service {
	t.Helper()
	service := NewService(config.EdgeConfig{EdgeID: "edge-a", EdgeGroupID: "group-a", CaddyEnabled: true, OriginNetworkProbeInterval: 30 * time.Second, OriginNetworkProbeHostnames: []string{"app.example.test"}}, nil)
	route := networkTestObservation().Route
	route.EdgeGroupID, route.Status, route.RoutePolicy = "group-a", model.EdgeRouteStatusActive, model.EdgeRoutePolicyEnabled
	bundle := model.EdgeRouteBundle{Version: "bundle-one", ValidUntil: time.Now().Add(time.Hour), Routes: []model.EdgeRouteBinding{route}}
	service.recordSyncSuccess(bundle, "", time.Now(), false)
	service.mu.Lock()
	service.snapshot.Healthy, service.snapshot.CaddyAppliedVersion = true, bundle.Version
	service.mu.Unlock()
	return service
}

type originProbeConn struct {
	net.Conn
	writes atomic.Int32
	closed atomic.Bool
}

func (connection *originProbeConn) Write(payload []byte) (int, error) {
	connection.writes.Add(1)
	return len(payload), nil
}

func (connection *originProbeConn) Close() error {
	connection.closed.Store(true)
	return nil
}

func (connection *originProbeConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.ParseIP("10.43.0.20"), Port: 3000}
}

func TestOriginProbeConnectsWithoutApplicationBytes(t *testing.T) {
	service := originProbeService(t)
	connection := &originProbeConn{}
	attempts := 0
	dial := func(ctx context.Context, network, target string) (net.Conn, error) {
		attempts++
		deadline, exists := ctx.Deadline()
		testkit.Require(t, !(!exists || time.Until(deadline) > 2*time.Second || network != "tcp" || target != "app.tenant.svc.cluster.local:3000"), "unbounded or foreign target", network, target, deadline)
		return connection, nil
	}
	inspect := func(net.Conn) tcpdiag.Snapshot { return tcpdiag.Snapshot{Available: true, RTTUsec: 22000} }
	now := time.Now().UTC()
	service.probeOriginNetworkOnce(context.Background(), now, dial, inspect)
	service.probeOriginNetworkOnce(context.Background(), now.Add(time.Second), dial, inspect)
	samples := service.originNetworkSamples()
	testkit.Require(t, !(attempts != 1 || len(samples) != 1 || samples[0].Source != "service_endpoint_tcp_probe_v1" || samples[0].ServiceConnectFailed == nil || *samples[0].ServiceConnectFailed || samples[0].ServiceRTTMS == nil || *samples[0].ServiceRTTMS != 22 || connection.writes.Load() != 0 || !connection.closed.Load()), "probe sent business bytes, exceeded budget or lost raw outcome", attempts, samples)
	testkit.Require(t, !(samples[0].BundleVersion != "bundle-one" || samples[0].TrafficClass != "streaming" || model.ValidateEdgeNetworkSample(samples[0]) != nil), "immutable route identity lost", samples)
}

func TestOriginProbeScheduledCadenceDoesNotLoseTicksToWakeupJitter(t *testing.T) {
	service := originProbeService(t)
	attempts := 0
	start := time.Now().UTC()
	dial := func(context.Context, string, string) (net.Conn, error) {
		attempts++
		return &originProbeConn{}, nil
	}
	inspect := func(net.Conn) tcpdiag.Snapshot { return tcpdiag.Snapshot{Available: true, RTTUsec: 22000} }
	for tick := 0; tick < 4; tick++ {
		scheduledAt := start.Add(time.Duration(tick) * service.Config.OriginNetworkProbeInterval)
		service.probeOriginNetworkOnce(context.Background(), scheduledAt, dial, inspect)
		service.probeOriginNetworkOnce(context.Background(), scheduledAt.Add(time.Millisecond), dial, inspect)
	}
	testkit.Require(t, !(attempts != 4 || len(service.originNetworkSamples()) != 4), "scheduled cadence lost a tick or allowed an extra probe", attempts)
}

func TestOriginProbeFailuresAndUnavailableKernelRemainUnknown(t *testing.T) {
	for _, failed := range []bool{true, false} {
		service := originProbeService(t)
		dial := func(context.Context, string, string) (net.Conn, error) {
			if failed {
				return nil, errors.New("connection failed")
			}
			return &originProbeConn{}, nil
		}
		service.probeOriginNetworkOnce(context.Background(), time.Now(), dial, func(net.Conn) tcpdiag.Snapshot { return tcpdiag.Snapshot{} })
		samples := service.originNetworkSamples()
		testkit.Require(t, !(len(samples) != 1 || samples[0].ServiceRTTMS != nil || samples[0].ServiceConnectFailed == nil || *samples[0].ServiceConnectFailed != failed), "missing RTT fabricated zero or failure disappeared", samples)
	}
}

func TestOriginProbeRejectsUnservedAndUnconfiguredState(t *testing.T) {
	for _, scenario := range []string{"disabled", "small_interval", "large_interval", "no_hosts", "other_host", "candidate", "unapplied", "unhealthy", "expired", "cancelled", "busy"} {
		t.Run(scenario, func(t *testing.T) {
			service := originProbeService(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch scenario {
			case "disabled":
				service.Config.OriginNetworkProbeInterval = 0
			case "small_interval":
				service.Config.OriginNetworkProbeInterval = time.Second
			case "large_interval":
				service.Config.OriginNetworkProbeInterval = time.Hour
			case "no_hosts":
				service.Config.OriginNetworkProbeHostnames = nil
			case "other_host":
				service.Config.OriginNetworkProbeHostnames = []string{"other.example.test"}
			case "candidate":
				service.currentRouteIndex().publication.Candidate = true
			case "unapplied":
				service.snapshot.CaddyAppliedVersion = "other-bundle"
			case "unhealthy":
				service.snapshot.Healthy = false
			case "expired":
				service.currentRouteIndex().validUntil = time.Now().Add(-time.Minute)
			case "cancelled":
				cancel()
			case "busy":
				service.originNetworkProbeMu.Lock()
				defer service.originNetworkProbeMu.Unlock()
			}
			service.probeOriginNetworkOnce(ctx, time.Now(), func(context.Context, string, string) (net.Conn, error) {
				t.Fatal("unserved state contacted origin")
				return nil, nil
			}, func(net.Conn) tcpdiag.Snapshot { return tcpdiag.Snapshot{} })
			testkit.Require(t, len(service.originNetworkSamples()) == 0, "unserved evidence recorded")
		})
	}
}

func TestOriginProbeDropsResultIfServingIndexChanged(t *testing.T) {
	service := originProbeService(t)
	connection := &originProbeConn{}
	service.probeOriginNetworkOnce(context.Background(), time.Now(), func(context.Context, string, string) (net.Conn, error) {
		service.routeIndex.Store(&edgeRouteIndex{})
		return connection, nil
	}, func(net.Conn) tcpdiag.Snapshot { return tcpdiag.Snapshot{Available: true, RTTUsec: 1} })
	testkit.Require(t, !(len(service.originNetworkSamples()) != 0 || !connection.closed.Load()), "changed serving artifact inherited an old measurement")
}

func TestOriginProbeTargetRejectsExternalWeightedExcludedAndForeignRoutes(t *testing.T) {
	base := networkTestObservation().Route
	base.EdgeGroupID, base.Status, base.RoutePolicy = "group-a", model.EdgeRouteStatusActive, model.EdgeRoutePolicyEnabled
	for _, edit := range []func(*model.EdgeRouteBinding){
		func(route *model.EdgeRouteBinding) { route.UpstreamURL = "http://external.example.test" },
		func(route *model.EdgeRouteBinding) {
			route.UpstreamURL = "http://user:secret@app.tenant.svc.cluster.local"
		},
		func(route *model.EdgeRouteBinding) { route.UpstreamURL = "http://app.tenant.svc.cluster.local:0" },
		func(route *model.EdgeRouteBinding) { route.UpstreamScope = "mesh" },
		func(route *model.EdgeRouteBinding) {
			route.Upstreams = []model.EdgeRouteUpstream{{UpstreamURL: "http://canary"}}
		},
		func(route *model.EdgeRouteBinding) { route.ExcludedEdgeIDs = []string{"edge-a"} },
		func(route *model.EdgeRouteBinding) { route.ExcludedEdgeGroupIDs = []string{"group-a"} },
		func(route *model.EdgeRouteBinding) { route.Status = "disabled" },
		func(route *model.EdgeRouteBinding) { route.EdgeGroupID = "foreign" },
	} {
		route := base
		edit(&route)
		if sample, ok := originNetworkProbeTarget(route, "bundle-one", "edge-a", "group-a", time.Now()); ok {
			t.Fatal("unproved route admitted", sample)
		}
	}
	if sample, ok := originNetworkProbeTarget(base, "bundle-one", "edge-a", "group-a", time.Now()); !ok || !strings.HasPrefix(sample.RouteDigest, "sha256:") {
		t.Fatal("valid target lost", sample)
	}
}

func TestOriginDNSWarmupUsesRecentCurrentTrafficOnly(t *testing.T) {
	now := time.Now()
	s := originProbeService(t)
	sample := model.EdgeNetworkSample{Source: "service_endpoint_tcp_info_v1", Hostname: "app.example.test", PathPrefix: "/", ObservedAt: now, RouteDigest: "proof", ServiceTarget: "service.ns.svc.cluster.local:80"}
	job := originProbeJob{sample: sample, route: model.EdgeRouteBinding{TenantID: "tenant", AppID: "app"}}
	keys := map[string]originProbeJob{"app.example.test\x00/": job}
	s.networkSamples = []model.EdgeNetworkSample{sample, sample}
	names := s.recentOriginDNSNames(keys, map[string]bool{}, now, 8)
	if len(names) != 1 || names[0] != "service.ns.svc.cluster.local." {
		t.Fatalf("expected one rooted local service lookup, got %v", names)
	}
	for _, tc := range []string{"scheduled", "budget", "withdrawn", "changed", "expired", "probe", "direct", "external"} {
		t.Run(tc, func(t *testing.T) {
			obs := sample
			current := job
			scheduled := map[string]bool{}
			svc := originProbeService(t)
			budget := 8
			switch tc {
			case "scheduled":
				scheduled["service.ns.svc.cluster.local"] = true
			case "budget":
				budget = 0
			case "withdrawn":
				obs.Hostname = "withdrawn.example.test"
			case "changed":
				current.sample.RouteDigest = "other"
			case "expired":
				obs.ObservedAt = now.Add(-2 * time.Minute)
			case "probe":
				obs.Source = "service_endpoint_tcp_probe_v1"
			case "direct":
				svc.RouteBundleSource.OriginBindingMode = edgeOriginBindingDirect
				svc.RouteBundleSource.OriginDirectTargets = "tenant/app"
			case "external":
				current.sample.ServiceTarget = "outside.example.test:443"
				obs.ServiceTarget = current.sample.ServiceTarget
			}
			svc.networkSamples = []model.EdgeNetworkSample{obs}
			if names := svc.recentOriginDNSNames(map[string]originProbeJob{"app.example.test\x00/": current}, scheduled, now, budget); len(names) != 0 {
				t.Fatalf("unexpected prefetch %v", names)
			}
		})
	}
}
