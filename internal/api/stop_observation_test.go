package api

import (
	"testing"
	"time"

	"fugue/internal/api/internal/appobservation"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

func TestStopObservationFollowsLiveDeploymentAndEndpoints(t *testing.T) {
	now := time.Now().UTC()
	app := model.App{ID: "app_example", TenantID: "tenant_example", Spec: model.AppSpec{Ports: []int{8080}}}
	ns := runtime.NamespaceForTenant(app.TenantID)
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{Generation: 2, Name: runtime.ManagedAppResourceName(app), Namespace: ns},
		Status:   runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseError, ObservedGeneration: 2, Message: "replacement blocked"},
	}
	for _, tt := range []struct {
		name                       string
		target, replicas, ready    int
		endpoint, stale, candidate bool
		hold, phase                string
	}{
		{name: "retained old cohort without desired image", replicas: 1, ready: 1, phase: "stop_blocked"},
		{name: "unscheduled target", target: 1, phase: "stop_blocked"},
		{name: "previous generation error", stale: true, replicas: 1, phase: "stopping"},
		{name: "endpoint still ready", endpoint: true, phase: "stop_blocked"},
		{name: "candidate still running", candidate: true, phase: "stop_blocked"},
		{name: "billing hold with active candidate", candidate: true, hold: model.BillingWorkloadPaused, phase: "pausing"},
		{name: "billing hold with starting replica", replicas: 1, hold: model.BillingWorkloadPaused, phase: "pausing"},
		{name: "confirmed zero", phase: "disabled"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			obj := managed
			if tt.stale {
				obj.Status.ObservedGeneration--
			}
			d := kubeDeploymentRuntimeEvidence{}
			d.Metadata.Generation, d.Status.ObservedGeneration = 3, 3
			d.Spec.Replicas = &tt.target
			d.Status.Replicas, d.Status.ReadyReplicas, d.Status.AvailableReplicas = tt.replicas, tt.ready, tt.ready
			snap := managedAppKubeSnapshot{namespaces: map[string]struct{}{ns: {}}, deployments: map[string]kubeDeploymentRuntimeEvidence{kubeNamespacedKey(ns, runtime.RuntimeAppResourceName(app)): d}, endpointSlicesAvailable: true}
			if tt.candidate {
				candidate := d
				candidate.Metadata.Namespace, candidate.Metadata.Name = ns, "candidate"
				candidate.Spec.Template.Metadata.Labels = map[string]string{
					runtime.FugueLabelAppID: app.ID, runtime.FugueLabelTenantID: app.TenantID,
					runtime.FugueLabelAppWorkload: candidate.Metadata.Name,
				}
				candidate.Status.Replicas = 1
				snap.recordDeployment(candidate)
			}
			if tt.endpoint {
				snap.endpointSlices = map[string]kubeEndpointRuntimeEvidence{kubeNamespacedKey(ns, runtime.RuntimeAppServiceName(app)): {Present: true, ReadyAddresses: 1}}
			}
			server := &Server{}
			e, err := server.buildManagedAppRuntimeEvidence(app, obj, true, snap)
			if err != nil {
				t.Fatal(err)
			}
			entry := managedAppStatusCacheEntry{Managed: obj, Found: true, OK: true, ClusterID: "cluster", RefreshedAt: now, Evidence: e}
			out := server.applyManagedAppObservationWithControls(app, entry, nil, true, "", observedControls{states: map[string]store.AppRuntimeControlState{app.ID: {BillingPausePhase: tt.hold}}})
			o := out.ObservedStatus
			if o == nil || o.Phase != tt.phase || o.DesiredReplicas != 0 || o.ServingReleaseID != "" || out.Status.CurrentReplicas != tt.ready {
				t.Fatalf("phase or retained count differs: %+v", o)
			}
			if appobservation.DisableConverged(out, now) != (tt.phase == "disabled") {
				t.Fatalf("incorrect disable idempotency for %+v", o)
			}
			if route, _ := edgeRouteStatusAt(out, "runtime", true, now); route != model.EdgeRouteStatusDisabled {
				t.Fatalf("stop exposed route %q", route)
			}
		})
	}
}

func TestTenantAccessHoldFencesPreviouslyVerifiedRelease(t *testing.T) {
	now := time.Now().UTC()
	app := model.App{ID: "app", TenantID: "tenant", Spec: model.AppSpec{Replicas: 2, RuntimeID: model.DefaultManagedRuntimeID}}
	zero := 0
	entry := managedAppStatusCacheEntry{Found: true, OK: true, ClusterID: "cluster", RefreshedAt: now,
		Managed:  runtime.ManagedAppObject{Status: runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhasePausedForAccess}},
		Evidence: managedAppRuntimeEvidence{ServingReleaseReady: true, ServingReleaseID: "previous", PhysicalReplicas: &zero, PhysicalDesiredReplicas: &zero}}
	server := &Server{}
	batch := observedControls{states: map[string]store.AppRuntimeControlState{app.ID: {TenantAccessHeld: true}}}
	for _, tc := range []struct {
		name         string
		batch        observedControls
		fresh        bool
		phase, route string
	}{
		{"confirmed stop", batch, true, "paused_for_access", model.EdgeRouteStatusDisabled},
		{"expired snapshot", batch, false, "pausing_for_access", model.EdgeRouteStatusDisabled},
		{"no owner match", observedControls{states: map[string]store.AppRuntimeControlState{}}, true, "unknown", model.EdgeRouteStatusUnavailable},
		{"control read failed", observedControls{failed: true}, true, "unknown", model.EdgeRouteStatusUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := server.applyManagedAppObservationWithControls(app, entry, nil, tc.fresh, "", tc.batch)
			if got := out.ObservedStatus; got == nil || got.Phase != tc.phase || got.ServingReleaseID != "" || out.Spec.Replicas != 2 {
				t.Fatalf("invalid effective intent or inherited serving release: %+v", got)
			}
			if route, _ := edgeRouteStatusAt(out, app.Spec.RuntimeID, true, now); route != tc.route {
				t.Fatalf("route=%s want=%s", route, tc.route)
			}
		})
	}
}
