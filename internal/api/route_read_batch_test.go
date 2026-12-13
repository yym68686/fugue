package api

import (
	"context"
	"fmt"
	"fugue/internal/api/internal/appproxy"
	"fugue/internal/trafficepoch"
	"io"
	"log"
	"net"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

type projectionTestResolver struct {
	delayDNSResolver
	calls, active, peak atomic.Int64
}

func (r *projectionTestResolver) LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error) {
	r.calls.Add(1)
	n := r.active.Add(1)
	defer r.active.Add(-1)
	for max := r.peak.Load(); n > max && !r.peak.CompareAndSwap(max, n); max = r.peak.Load() {
	}
	return r.delayDNSResolver.LookupIPAddr(ctx, host)
}

func projectionFixture(t testing.TB, size int, delay time.Duration) (*Server, staticEdgeRouteIntentSource, *projectionTestResolver) {
	t.Helper()
	resolver := &projectionTestResolver{delayDNSResolver: delayDNSResolver{delay: delay}}
	s := &Server{log: log.New(io.Discard, "", 0), managedAppStatusCache: newManagedAppStatusCache(time.Minute, time.Minute), dnsResolver: resolver}
	cache := managedAppStatusListData{Items: map[string]runtime.ManagedAppObject{}, Evidence: map[string]managedAppRuntimeEvidence{}, OK: true, ClusterID: "cluster-fixture", RefreshedAt: time.Now().UTC(), ExpiresAt: time.Now().Add(time.Minute)}
	source := staticEdgeRouteIntentSource{runtimes: []model.Runtime{{ID: model.DefaultManagedRuntimeID, Type: model.RuntimeTypeManagedShared, Status: model.RuntimeStatusActive}}}
	yes, one := true, 1
	for i := 0; i < size; i++ {
		id := fmt.Sprintf("app_%04d", i)
		app := model.App{ID: id, TenantID: fmt.Sprintf("tenant_%04d", i), Name: "service", Route: &model.AppRoute{Hostname: fmt.Sprintf("route-%d.example.test", i), ServicePort: 8000 + i%4}, Spec: model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1, Image: "registry.example/service:v1", Ports: []int{8000 + i%4}}, Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1}}
		obj, err := runtime.ManagedAppObjectFromMap(runtime.BuildManagedAppObject(app, runtime.SchedulingConstraints{}))
		if err != nil {
			t.Fatal(err)
		}
		obj.Metadata.Generation = 1
		obj.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, DesiredReplicas: 1, ReadyReplicas: 1, ObservedGeneration: 1}
		cache.Items[id] = obj
		cache.Evidence[id] = managedAppRuntimeEvidence{NamespacePresent: &yes, ServicePresent: &yes, EndpointPresent: &yes, EndpointReady: &yes, PhysicalReplicas: &one, ServingReplicas: &one, PhysicalDesiredReplicas: &one, ImagePresent: &yes, ImageRef: app.Spec.Image}
		source.apps = append(source.apps, app)
		source.domains = append(source.domains, model.AppDomain{AppID: id, TenantID: app.TenantID, Hostname: fmt.Sprintf("alt-%d.example.test", i), Status: model.AppDomainStatusVerified, DNSStatus: model.AppDomainDNSStatusReady, TLSStatus: model.AppDomainTLSStatusReady})
	}
	s.managedAppStatusCache.SetList(cache)
	return s, source, resolver
}

func BenchmarkManagedRouteProjection400(b *testing.B) {
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		s, source, resolver := projectionFixture(b, 400, 2*time.Millisecond)
		b.StartTimer()
		snap, err := s.deriveEdgeRouteIntentSnapshotWithCapture(context.Background(), source, nil, nil, applicationDomainConfig{AppBaseDomain: "example.test"}, true)
		if err != nil || len(snap.Routes) != 800 {
			b.Fatalf("routes=%d err=%v", len(snap.Routes), err)
		}
		b.ReportMetric(float64(resolver.calls.Load()), "lookups/op")
		b.ReportMetric(float64(resolver.peak.Load()), "peak-workers")
	}
}

type countingRouteSource struct {
	staticEdgeRouteIntentSource
	reads, clocks, appsRead int
}

func (s *countingRouteSource) ListAppsMetadata(t string, admin bool) ([]model.App, error) {
	s.appsRead++
	return s.staticEdgeRouteIntentSource.ListAppsMetadata(t, admin)
}
func (s *countingRouteSource) ListEdgeRoutePolicies() ([]model.EdgeRoutePolicy, error) {
	s.reads++
	expired := time.Now().Add(-time.Hour)
	return []model.EdgeRoutePolicy{{Hostname: "route-0.example.test", EdgeGroupID: "west", ExcludedEdgeIDs: []string{"west-1"}, ExclusionExpiresAt: &expired}}, nil
}
func (s *countingRouteSource) EdgeRoutePolicyTime() (time.Time, error) {
	s.clocks++
	return time.Now().UTC(), nil
}

func TestRouteBatchPreservesEligibilityAndDeduplicates(t *testing.T) {
	s, base, resolver := projectionFixture(t, 40, time.Millisecond)
	source := &countingRouteSource{staticEdgeRouteIntentSource: base}
	view := trafficSafetySnapshot{nodes: map[string][]string{"west": {"west-1", "west-2"}, "east": {"east-1", "west-2"}}, healthyGroups: map[string]bool{"west": true, "east": true}}
	stats := routeProjectionStats{safety: &view}
	snapshot, err := s.projectRouteSnapshot(t.Context(), source, nil, nil, applicationDomainConfig{AppBaseDomain: "example.test"}, true, &stats)
	if err != nil {
		t.Fatal(err)
	}
	view.routes = edgeRouteIntentDiagnosticBindings(snapshot.Routes)
	if n := view.eligibleNodeCount("ROUTE-0.EXAMPLE.TEST"); n != 1 {
		t.Fatalf("expired exclusions must remain closed, got %d", n)
	}
	if n := view.eligibleNodeCount("route-1.example.test"); n != 3 {
		t.Fatalf("duplicate counted across groups, got %d", n)
	}
	checks, err := view.checks(t.Context())
	if err != nil || len(checks) != 81 {
		t.Fatalf("checks=%d err=%v", len(checks), err)
	}
	if view.explain("route-1.example.test").Route == nil || source.clocks != 1 || source.reads != 1 || source.appsRead != 1 {
		t.Fatalf("unexpected source reads %d %d %d", source.clocks, source.reads, source.appsRead)
	}
	if stats.services != 40 || resolver.calls.Load() != 40 || resolver.peak.Load() > routeServiceConcurrency || resolver.peak.Load() < 2 {
		t.Fatalf("stats=%+v queries=%d peak=%d", stats, resolver.calls.Load(), resolver.peak.Load())
	}
	for _, r := range snapshot.Routes {
		if r.OriginStatus != model.EdgeRouteStatusActive || r.Generation != edgeRouteIntentGeneration(r) {
			t.Fatalf("invalid route generation or status for %s", r.Hostname)
		}
	}
}

func TestRouteBatchScopesPortsAndSkipsNonServing(t *testing.T) {
	s, source, resolver := projectionFixture(t, 2, 0)
	s.appProxy = s.newApplicationProxy(nil)
	apps := map[string]model.App{}
	var rows []model.EdgeRouteBinding
	for _, app := range source.apps {
		apps[app.ID] = app
		for _, port := range []int{8080, 8081} {
			rows = append(rows, model.EdgeRouteBinding{AppID: app.ID, TenantID: app.TenantID, Status: model.EdgeRouteStatusActive, ServicePort: port, UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService})
		}
	}
	rows = append(rows, model.EdgeRouteBinding{Status: model.EdgeRouteStatusUnavailable, UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService}, model.EdgeRouteBinding{Status: model.EdgeRouteStatusActive, UpstreamKind: model.EdgeRouteUpstreamKindMesh})
	for attempt := 0; attempt < 2; attempt++ {
		stats := routeProjectionStats{}
		if err := s.resolveRouteServices(t.Context(), rows, apps, &stats); err != nil {
			t.Fatal(err)
		}
		if stats.hits != attempt*2 || stats.services != 2 || resolver.calls.Load() != 2 {
			t.Fatalf("unexpected service reads %+v", stats)
		}
		for _, b := range rows[:4] {
			app := apps[b.AppID]
			want := fmt.Sprintf("http://%s.%s.svc.cluster.local:%d", runtime.RuntimeAppServiceName(app), runtime.NamespaceForTenant(app.TenantID), b.ServicePort)
			if b.UpstreamURL != want {
				t.Fatalf("got %s want %s", b.UpstreamURL, want)
			}
		}
		if rows[4].UpstreamURL != "" || rows[5].UpstreamURL != "" {
			t.Fatal("invented an upstream for a non-serving route")
		}
	}
	rows[0].TenantID = rows[2].TenantID
	if s.resolveRouteServices(t.Context(), rows, apps, &routeProjectionStats{}) == nil {
		t.Fatal("accepted a different tenant")
	}
}

func TestRouteBatchStopsOnCancellation(t *testing.T) {
	s, base, resolver := projectionFixture(t, 24, time.Minute)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		_, err := s.deriveEdgeRouteIntentSnapshotWithCapture(ctx, base, nil, nil, applicationDomainConfig{AppBaseDomain: "example.test"}, true)
		finished <- err
	}()
	deadline := time.After(5 * time.Second)
	for resolver.active.Load() == 0 {
		select {
		case err := <-finished:
			t.Fatalf("ended before lookup %v", err)
		case <-deadline:
			t.Fatal("lookup never started")
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	select {
	case err := <-finished:
		if err != context.Canceled {
			t.Fatalf("canceled snapshot returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("lookup did not stop")
	}
	if resolver.active.Load() != 0 || resolver.calls.Load() > routeServiceConcurrency {
		t.Fatalf("leaked active=%d queries=%d", resolver.active.Load(), resolver.calls.Load())
	}
}

type legacyRouteResolver struct {
	delayDNSResolver
	calls atomic.Int32
}

func (r *legacyRouteResolver) LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error) {
	r.calls.Add(1)
	if !strings.HasPrefix(host, runtime.RuntimeServiceName("service")+".") {
		return nil, &net.DNSError{IsNotFound: true}
	}
	return r.delayDNSResolver.LookupIPAddr(ctx, host)
}
func TestRouteBatchMatchesSerialSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, source, _ := projectionFixture(t, 3, 0)
		resolver := &legacyRouteResolver{}
		s.dnsResolver = resolver
		s.appProxy = s.newApplicationProxy(nil)
		var captured []model.App
		stats := routeProjectionStats{}
		snapshot, err := s.projectRouteSnapshot(t.Context(), source, func(apps []model.App) { captured = append(captured, apps...) }, nil, applicationDomainConfig{AppBaseDomain: "example.test"}, true, &stats)
		if err != nil || len(snapshot.Routes) != 6 || stats.legacy != 3 || stats.queries != 6 || resolver.calls.Load() != 6 {
			t.Fatalf("stats=%+v routes=%d queries=%d err=%v", stats, len(snapshot.Routes), resolver.calls.Load(), err)
		}
		expected := snapshot
		expected.Routes = nil
		runtimes := map[string]model.Runtime{model.DefaultManagedRuntimeID: source.runtimes[0]}
		for _, app := range captured {
			for _, r := range snapshot.Routes {
				if app.ID != r.AppID {
					continue
				}
				input := s.edgeRouteBindingInputWithCaptureAt(t.Context(), app, r.Hostname, r.PathPrefix, 0, r.RouteKind, r.TLSPolicy, app.CreatedAt, app.UpdatedAt, runtimes, nil, true, snapshot.GeneratedAt)
				b := trafficepoch.CompileRouteBinding(input)
				if b.Status != model.EdgeRouteStatusActive || !strings.HasPrefix(b.UpstreamURL, "http://"+runtime.RuntimeServiceName(app.Name)+".") {
					t.Fatalf("bad serial route %+v", b)
				}
				expected.Routes = append(expected.Routes, edgeRouteIntentFromBinding(applyAppReleaseTraffic(b, nil, nil), model.EdgeRoutePolicy{}, snapshot.GeneratedAt))
			}
		}
		sort.Slice(expected.Routes, func(i, j int) bool { return expected.Routes[i].Hostname < expected.Routes[j].Hostname })
		if want := edgeRouteIntentSnapshotGeneration(expected); snapshot.Generation != want || !reflect.DeepEqual(snapshot.Routes, expected.Routes) {
			t.Fatalf("serial generation=%s projected=%s routes match=%t", want, snapshot.Generation, reflect.DeepEqual(snapshot.Routes, expected.Routes))
		}
	})
}
func TestRouteServiceCanceledFollowerLeavesIndependentLookupRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, source, resolver := projectionFixture(t, 1, time.Minute)
		proxy := s.newApplicationProxy(nil)
		names := appproxy.NamesForApp(source.apps[0])
		done := make(chan error, 2)
		lookup := func(ctx context.Context) { _, _, _, err := proxy.ResolveServiceHost(ctx, names); done <- err }
		go lookup(t.Context())
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go lookup(ctx)
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			if err != context.Canceled {
				t.Fatalf("cancel returned %v", err)
			}
		default:
			t.Fatal("canceled waiter still blocked")
		}
		if resolver.calls.Load() != 1 || resolver.active.Load() != 1 {
			t.Fatal("canceled waiter changed independent owner")
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if host, queries, hit, err := proxy.ResolveServiceHost(t.Context(), names); err != nil || host != names.Primary || queries != 0 || !hit {
			t.Fatalf("shared result not available %q %d %v %v", host, queries, hit, err)
		}
	})
}

func TestRouteServiceCanceledOwnerDoesNotPoisonFollower(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, source, resolver := projectionFixture(t, 1, time.Minute)
		proxy := s.newApplicationProxy(nil)
		names := appproxy.NamesForApp(source.apps[0])
		owner, cancel := context.WithCancel(t.Context())
		defer cancel()
		exits := make(chan error, 1)
		go func() { _, _, _, err := proxy.ResolveServiceHost(owner, names); exits <- err }()
		synctest.Wait()
		result := make(chan string, 1)
		go func() {
			host, queries, hit, err := proxy.ResolveServiceHost(t.Context(), names)
			if err != nil || queries != 1 || hit {
				host = ""
			}
			result <- host
		}()
		synctest.Wait()
		cancel()
		if err := <-exits; err != context.Canceled {
			t.Fatalf("owner returned %v", err)
		}
		if host := <-result; host != names.Primary || resolver.active.Load() != 0 || resolver.calls.Load() != 2 {
			t.Fatalf("follower result %q active=%d calls=%d", host, resolver.active.Load(), resolver.calls.Load())
		}
	})
}
