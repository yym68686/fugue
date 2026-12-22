package api

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/store"
)

type replicaIntentFixture struct {
	server    *Server
	db        *sql.DB
	input     platformconfig.CompileRequest
	app       model.App
	policy    platformproducer.Policy
	authority model.PlatformArtifactRelease
	baseline  model.PlatformArtifact
}

func setupReplicaIntent(t *testing.T) replicaIntentFixture {
	t.Helper()
	return setupReplicaIntentWithStatus(t, model.EdgeRouteStatusActive)
}

func setupReplicaIntentWithStatus(t *testing.T, status string) replicaIntentFixture {
	t.Helper()
	t.Helper()
	app, release, _ := releaseReadinessFixture(t, false)
	app.Status = model.AppStatus{Phase: "deployed", LastOperationID: "activation"}
	server, input, full, fixture := retainedTrafficAPIFixture(t, func(input *platformconfig.CompileRequest) {
		route := &input.Intent.Routes[0]
		route.UpstreamURL, route.RuntimeID, route.DeploymentGeneration = release.UpstreamURL, release.RuntimeID, "previous-deploy"
		var err error
		route.OriginRef, err = platformconfig.OriginObservationRef(route.Hostname, route.PathPrefix, route.AppID, route.RuntimeID)
		mustNoErr(t, err)
		input.RuntimeSnapshot.Origins = []platformconfig.OriginObservation{{Ref: route.OriginRef, RuntimeID: route.RuntimeID, Status: model.EdgeRouteStatusActive, ObservedAt: *input.RuntimeSnapshot.CapturedAt}}
		observation := &input.RuntimeSnapshot.Releases[0]
		observation.Status = status
		if status == model.EdgeRouteStatusUnavailable {
			observation.StatusReason = platformconfig.ManagedHandoffReleaseReason
		}
		observation.ID, observation.UpstreamURL, observation.RuntimeID = release.ID, release.UpstreamURL, release.RuntimeID
		input.Policy.TrafficConstraints[0].StableReleaseID = release.ID
		other := &input.Intent.Routes[1]
		other.RuntimeID = "runtime-b"
		other.OriginRef, err = platformconfig.OriginObservationRef(other.Hostname, other.PathPrefix, other.AppID, other.RuntimeID)
		mustNoErr(t, err)
		input.RuntimeSnapshot.Releases[1].RuntimeID = other.RuntimeID
		input.RuntimeSnapshot.Origins = append(input.RuntimeSnapshot.Origins, platformconfig.OriginObservation{Ref: other.OriginRef, RuntimeID: other.RuntimeID, Status: model.EdgeRouteStatusActive, ObservedAt: *input.RuntimeSnapshot.CapturedAt})
	})
	db := openStoreTestSQL(t, fixture)
	policy := model.AppTrafficPolicy{ID: "traffic-a", TenantID: app.TenantID, AppID: app.ID, StableReleaseID: release.ID, Mode: model.AppTrafficModeSingle, StableWeight: 100}
	other := app
	other.ID, other.Name, other.Spec.RuntimeID = input.Intent.Routes[1].AppID, "second", input.Intent.Routes[1].RuntimeID
	other.Route = &model.AppRoute{Hostname: input.Intent.Routes[1].Hostname}
	other.Spec.Replicas = 1
	b := store.RouteBusinessSnapshot{Apps: []model.App{app, other}, Releases: []model.AppRelease{release}, TrafficPolicies: []model.AppTrafficPolicy{policy}}
	persistHandoffBusiness(t, db, b)
	producer, authority := installHandoffProducer(t, server)

	return replicaIntentFixture{server, db, input, app, producer, authority, full}
}

func (f replicaIntentFixture) replicas(t *testing.T, n int) {
	t.Helper()
	_, err := f.db.Exec("UPDATE fugue_apps SET spec_json = jsonb_set(spec_json, '{replicas}', to_jsonb($1::int)) WHERE id=$2", n, f.app.ID)
	mustNoErr(t, err)
}

func (f replicaIntentFixture) shadow(t *testing.T, enabled bool, hash string) model.PlatformArtifact {
	t.Helper()
	ctx, principal := t.Context(), platformProducerPrincipal()
	input := f.input
	input.Intent.Generation, input.Policy.Generation = "intent-"+hash, "policy-"+hash
	input.Intent.Routes[0].DeploymentGeneration = f.app.Status.LastOperationID
	input.Intent.Routes[0].Enabled = enabled
	bound, err := platformproducer.BindCompilationInput(f.policy, f.authority.ID, "sha256:"+strings.Repeat(hash, 64), input)
	mustNoErr(t, err)
	compiled, err := platformconfig.Compile(bound)
	mustNoErr(t, err)
	stored, err := f.server.materializePlatformCompilation(ctx, compiled, principal, nil)
	mustNoErr(t, err)
	parent := stored.ReleaseArtifact
	_, shadow, _, _, err := f.server.store.ReleasePlatformArtifact(parent.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, principal)
	mustNoErr(t, err)
	reportServingProducerAPI(t, f.server, parent, shadow)
	return parent
}

func (f replicaIntentFixture) state(t *testing.T) producedTrafficState {
	t.Helper()
	current, err := f.server.producedTrafficState("global")
	mustNoErr(t, err)
	return current
}

func (f replicaIntentFixture) stage(t *testing.T, candidate model.PlatformArtifact) error {
	t.Helper()
	return f.server.stageProducedTraffic(t.Context(), f.policy, f.authority, candidate)
}

func TestReplicaIntentRejectsObsoleteStop(t *testing.T) {
	f := setupReplicaIntent(t)
	f.replicas(t, 0)
	candidate := f.shadow(t, false, "a")
	// Completion can update the desired replica count while keeping the
	// same operation ID. The stale shadow has a valid signature and ACKs.
	f.replicas(t, 1)
	if err := f.stage(t, candidate); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("expected stale stop to be rejected before gray, got %v", err)
	}
	if f.state(t).gray.ArtifactID == candidate.ID {
		t.Fatal("stale stop entered service")
	}
	f.replicas(t, 0)
	mustNoErr(t, f.stage(t, candidate))
	if f.state(t).gray.ArtifactID != candidate.ID {
		t.Fatal("a real stop was lost")
	}
}

func TestReplicaIntentReplacesPendingStopFromFreshShadow(t *testing.T) {
	f := setupReplicaIntent(t)
	f.replicas(t, 0)
	stopped := f.shadow(t, false, "b")
	mustNoErr(t, f.stage(t, stopped))
	before := f.state(t)
	if before.gray.ArtifactID != stopped.ID {
		t.Fatal("stop did not reach gray")
	}
	reportServingProducerAPI(t, f.server, stopped, before.gray)
	f.replicas(t, 1)
	pending, err := f.server.reconcilePendingProducedTraffic(t.Context(), f.policy, f.authority)
	mustNoErr(t, err)
	if pending {
		t.Error("waiting for a stale stop to finish instead of capturing current intent")
	}
	latest := f.state(t)
	if latest.gray.ID != before.gray.ID || latest.full.ID != before.full.ID || latest.lkg.ArtifactID != f.baseline.ID {
		t.Fatal("recapture must leave serving lanes and previous verified publication intact")
	}
	fresh := f.shadow(t, true, "c")
	f.replicas(t, 0)
	if err := f.stage(t, fresh); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("concurrent stop must prevent reactivation, got %v", err)
	}
	if f.state(t).gray.ID != before.gray.ID {
		t.Fatal("replaced a current stop")
	}
	f.replicas(t, 1)
	mustNoErr(t, f.stage(t, fresh))
	after := f.state(t)
	if after.gray.ArtifactID != fresh.ID || after.gray.FencingToken <= before.gray.FencingToken || after.full.ID != before.full.ID || after.lkg.ArtifactID != f.baseline.ID {
		t.Fatal("fresh gray must advance the fence without advancing full or LKG")
	}
	reportServingProducerAPI(t, f.server, fresh, after.gray)
	full := f.next(t, after.gray)
	if full.full.ArtifactID != fresh.ID || full.lkg.ArtifactID != f.baseline.ID {
		t.Fatal("successor did not go through the ordinary full gate")
	}
	reportServingProducerAPI(t, f.server, fresh, full.full)
	if f.next(t, full.full).lkg.ArtifactID != fresh.ID {
		t.Fatal("acknowledged successor failed to become the recovery baseline")
	}
}

func (f replicaIntentFixture) next(t *testing.T, release model.PlatformArtifactRelease) producedTrafficState {
	t.Helper()
	// Move past the minimum window in the disposable database only.
	_, err := f.db.Exec("UPDATE fugue_platform_artifact_releases SET released_at=released_at-interval '2 seconds' WHERE released_at <= (SELECT released_at FROM fugue_platform_artifact_releases WHERE id=$1)", release.ID)
	mustNoErr(t, err)
	handled, err := f.server.reconcilePendingProducedTraffic(t.Context(), f.policy, f.authority)
	mustNoErr(t, err)
	if !handled {
		t.Fatal("pending publication disappeared")
	}
	return f.state(t)
}

func TestReplicaIntentPreservesIndependentStop(t *testing.T) {
	f := setupReplicaIntent(t)
	other := &f.input.Intent.Routes[1]
	_, err := f.db.Exec("UPDATE fugue_apps SET spec_json = jsonb_set(spec_json, '{replicas}', '0') WHERE id=$1", other.AppID)
	mustNoErr(t, err)
	other.Enabled = false
	f.replicas(t, 0)
	stopped := f.shadow(t, false, "2")
	mustNoErr(t, f.stage(t, stopped))
	previous := f.state(t)
	reportServingProducerAPI(t, f.server, stopped, previous.gray)
	f.replicas(t, 1)
	// Reverting both to the verified full would accidentally restart B.
	other.Enabled = true
	stale := f.shadow(t, true, "3")
	if err := f.stage(t, stale); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("one app's recovery canceled another app's stop: %v", err)
	}
	if f.state(t).gray.ID != previous.gray.ID {
		t.Fatal("stale successor changed the serving channel")
	}
	other.Enabled = false
	fresh := f.shadow(t, true, "4")
	mustNoErr(t, f.stage(t, fresh))
	if f.state(t).gray.ArtifactID != fresh.ID {
		t.Fatal("valid mixed successor rejected")
	}
}

func TestReplicaIntentDefendsFullAndSubsequentRestart(t *testing.T) {
	f := setupReplicaIntent(t)
	f.replicas(t, 0)
	stop := f.shadow(t, false, "d")
	mustNoErr(t, f.stage(t, stop))
	current := f.state(t)
	reportServingProducerAPI(t, f.server, stop, current.gray)
	_, err := f.db.Exec("UPDATE fugue_platform_artifact_releases SET released_at=released_at-interval '2 seconds'")
	mustNoErr(t, err)
	// The API already checked the release. The replica count changes between
	// that read and the admission transaction.
	f.replicas(t, 1)
	_, _, _, _, err = f.server.store.ReleaseProducedTrafficArtifactContext(t.Context(), stop.ID, f.authority.ID, "full", current.full.ID, current.full.ID, current.lkg.ArtifactID, "", platformProducerPrincipal())
	if !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale full passed admission: %v", err)
	}
	if f.state(t).full.ID != current.full.ID {
		t.Fatal("overwrote a healthy full release")
	}
	f.replicas(t, 0)
	full := f.next(t, current.gray)
	if full.full.ArtifactID != stop.ID {
		t.Fatal("legitimate stop did not promote")
	}
	reportServingProducerAPI(t, f.server, stop, full.full)
	if f.next(t, full.full).lkg.ArtifactID != stop.ID {
		t.Fatal("legitimate stop was never verified")
	}
	f.replicas(t, 1)
	on := f.shadow(t, true, "e")
	f.replicas(t, 0)
	if err := f.stage(t, on); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale restart passed: %v", err)
	}
	f.replicas(t, 1)
	mustNoErr(t, f.stage(t, on))
	if f.state(t).gray.ArtifactID != on.ID {
		t.Fatal("current restart did not advance")
	}
}

func TestReplicaIntentPolicyDenialStaysDisabled(t *testing.T) {
	f := setupReplicaIntent(t)
	route := f.input.Intent.Routes[0]
	f.input.Policy.RouteConstraints = []platformconfig.RoutePolicyConstraint{{ID: "deny-app", Hostname: route.Hostname, AppID: route.AppID, TenantID: route.TenantID, RoutePolicy: model.EdgeRoutePolicyEnabled, Enabled: false}}
	revoked := f.shadow(t, true, "f")
	mustNoErr(t, f.stage(t, revoked))
	current := f.state(t)
	child, err := f.server.consumerAssignmentChild(current.grayArtifact, model.PlatformArtifactKindEdgeRouteBundle)
	mustNoErr(t, err)
	routes, err := platformconfig.TrafficDecisionRoutes(child)
	mustNoErr(t, err)
	var found bool
	for _, r := range routes {
		if r.AppID == route.AppID {
			found = true
			if r.Enabled || r.Status != model.EdgeRouteStatusDisabled || len(r.Upstreams) != 0 {
				t.Fatal("revoked route was enabled")
			}
		}
	}
	if !found {
		t.Fatal("missing revoked route")
	}
	handled, err := f.server.reconcilePendingProducedTraffic(t.Context(), f.policy, f.authority)
	mustNoErr(t, err)
	if !handled || f.state(t).gray.ID != current.gray.ID {
		t.Fatal("policy denial mistaken for stale stop")
	}
	reportServingProducerAPI(t, f.server, revoked, current.gray)
	if f.next(t, current.gray).full.ArtifactID != revoked.ID {
		t.Fatal("policy denial never reached full")
	}
}

func TestReplicaIntentResumesAtCaptureAndRetainsRecovery(t *testing.T) {
	f := setupReplicaIntent(t)
	f.replicas(t, 0)
	stopped := f.shadow(t, false, "b")
	mustNoErr(t, f.stage(t, stopped))
	current := f.state(t)
	f.replicas(t, 1)
	reached := errors.New("test capture reached")
	_, err := f.server.reconcilePlatformConfigurationWithCapture(t.Context(), func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
		return platformIntentProjectionResponse{}, reached
	})
	if !errors.Is(err, reached) {
		t.Fatalf("did not recapture current business intent: %v", err)
	}
	if after := f.state(t); after.gray.ID != current.gray.ID || after.full.ID != current.full.ID || after.lkg.ArtifactID != f.baseline.ID {
		t.Fatal("recapture failure rewrote serving authorities")
	}
}

func TestReplicaIntentHostedCaptureGate(t *testing.T) {
	f := setupReplicaIntent(t)
	p := f.shadow(t, true, "7")
	mustNoErr(t, f.stage(t, p))
	reportServingProducerAPI(t, f.server, p, f.state(t).gray)
	full := f.next(t, f.state(t).gray).full
	reportServingProducerAPI(t, f.server, p, full)
	f.next(t, full)
	initial, err := f.server.readHostedAddressSource(t.Context(), f.policy, f.authority, nil)
	mustNoErr(t, err)
	if initial.Publication.ReleaseSetID != p.ID {
		t.Fatal("unexpected source")
	}
	f.replicas(t, 0)
	trial := f.shadow(t, false, "8")
	mustNoErr(t, f.stage(t, trial))
	state := f.state(t)
	ok, err := f.server.replicaCohortConverged(t.Context(), state)
	mustNoErr(t, err)
	if ok {
		t.Fatal("old full receipts substituted for gray")
	}
	reportServingProducerAPI(t, f.server, trial, f.state(t).gray)
	f.replicas(t, 1)
	if result := f.server.validateReleaseSetConvergence(t.Context(), trial); !result.Pass {
		t.Fatalf("gray consumers did not converge: %v", result)
	}
	_, err = f.server.readHostedAddressSource(t.Context(), f.policy, f.authority, nil)
	if !errors.Is(err, errFullConsumerNotConverged) {
		t.Fatalf("expected stale full receipts, got %v", err)
	}
	f.input.Intent.Routes[0].Enabled = true
	src, err := f.server.readHostedAddressSourceWith(t.Context(), f.policy, f.authority, nil, f.server.observeHostedDraftBase)
	mustNoErr(t, err)
	if src.Publication.ReleaseSetID != p.ID {
		t.Fatal("mismatched full")
	}
	ok, err = f.server.replicaCohortConverged(t.Context(), state)
	mustNoErr(t, err)
	if !ok {
		t.Fatal("fresh, complete gray cohort did not qualify")
	}
	ok, err = f.server.canRefreshReplicaBaseline(t.Context(), f.policy, f.authority.ID, src.Publication)
	mustNoErr(t, err)
	if ok {
		t.Fatal("a release without a bound hosted predecessor authorized a refresh")
	}
	before, err := f.server.currentReleaseSetExpectations(state.fullArtifact)
	mustNoErr(t, err)
	after, err := f.server.currentReleaseSetExpectations(state.grayArtifact)
	mustNoErr(t, err)
	after[0].Consumers[0].NodeID = "different-node"
	if sameRequiredReaders(before, after) {
		t.Fatal("equal cardinality hid a changed reader")
	}
}

func TestReplicaIntentAppUpdateDoesNotBlockUnrelatedPublications(t *testing.T) {
	f := setupReplicaIntent(t)
	f.replicas(t, 0)
	p := f.shadow(t, false, "6")
	lock := func(id string) *sql.Tx {
		t.Helper()
		tx, err := f.db.Begin()
		mustNoErr(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		_, err = tx.Exec("UPDATE fugue_apps SET updated_at=now() WHERE id=$1", id)
		mustNoErr(t, err)
		return tx
	}
	busy := lock(f.app.ID)
	if err := f.stage(t, p); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("uncommitted replica update was ignored: %v", err)
	}
	mustNoErr(t, busy.Rollback())
	unrelated := lock(f.input.Intent.Routes[1].AppID)
	mustNoErr(t, f.stage(t, p))
	mustNoErr(t, unrelated.Rollback())
	if f.state(t).gray.ArtifactID != p.ID {
		t.Fatal("unrelated app update blocked publication")
	}
}

func TestReplicaIntentRecompilesThroughProducer(t *testing.T) {
	f := setupReplicaIntent(t)
	f.replicas(t, 0)
	old := f.shadow(t, false, "8")
	mustNoErr(t, f.stage(t, old))
	start := f.state(t)
	reportServingProducerAPI(t, f.server, old, start.gray)
	f.replicas(t, 1)
	calls := 0
	capture := func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
		calls++
		v := f.input
		v.Intent.Generation, v.Policy.Generation = "after-restart", "after-restart"
		v.Intent.Routes[0].Enabled = true
		return platformIntentProjectionResponse{Intent: v.Intent, Policy: v.Policy, RuntimeSnapshot: v.RuntimeSnapshot, CapturedAt: *v.RuntimeSnapshot.CapturedAt}, nil
	}
	_, err := f.server.reconcilePlatformConfigurationWithCapture(t.Context(), capture)
	if err != nil && store.PlatformReleaseFailureStage(err) != store.PlatformReleaseStageTrafficCapabilityPending {
		t.Fatal(err)
	}
	latest, shadow, found, err := f.server.store.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, f.policy.TargetScope, "shadow")
	mustNoErr(t, err)
	if !found || latest.ID == old.ID || calls != 1 {
		t.Fatalf("producer did not recapture obsolete stop, calls=%d", calls)
	}
	if f.state(t).gray.ID == start.gray.ID {
		reportServingProducerAPI(t, f.server, latest, shadow)
		_, err = f.server.reconcilePlatformConfigurationWithCapture(t.Context(), capture)
		mustNoErr(t, err)
	}
	current := f.state(t)
	if current.gray.ArtifactID != latest.ID || current.full.ID != start.full.ID || calls != 1 {
		t.Fatalf("producer bypassed or did not advance gray, captures=%d", calls)
	}
	reportServingProducerAPI(t, f.server, latest, current.gray)
	full := f.next(t, current.gray)
	if full.full.ArtifactID != latest.ID {
		t.Fatal("corrected route did not reach full")
	}
	reportServingProducerAPI(t, f.server, latest, full.full)
	if f.next(t, full.full).lkg.ArtifactID != latest.ID {
		t.Fatal("corrected route failed final verification")
	}
}

func (f replicaIntentFixture) selectStable(t *testing.T, id string) {
	t.Helper()
	_, r, _ := releaseReadinessFixture(t, false)
	r.ID = id
	p := model.AppTrafficPolicy{ID: "traffic-a", TenantID: f.app.TenantID, AppID: f.app.ID, StableReleaseID: r.ID, Mode: model.AppTrafficModeSingle, StableWeight: 100}
	persistHandoffBusiness(t, f.db, store.RouteBusinessSnapshot{Releases: []model.AppRelease{r}, TrafficPolicies: []model.AppTrafficPolicy{p}})
}

func TestReplicaIntentBlockedSelectionChangedBeforeGray(t *testing.T) {
	f := setupReplicaIntentWithStatus(t, model.EdgeRouteStatusUnavailable)
	candidate := f.shadow(t, true, "a")
	old := f.state(t)
	f.selectStable(t, "new-stable")
	if err := f.stage(t, candidate); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("published the previous stable release's unavailability after the stable selection changed: %v", err)
	}
	if after := f.state(t); after.gray.ID != old.gray.ID || after.full.ID != old.full.ID {
		t.Fatal("a rejected withdrawal advanced a serving lane")
	}
}

func TestReplicaIntentBlockedSelectionChangedDuringGray(t *testing.T) {
	f := setupReplicaIntentWithStatus(t, model.EdgeRouteStatusUnavailable)
	blocked := f.shadow(t, true, "b")
	mustNoErr(t, f.stage(t, blocked))
	before := f.state(t)
	reportServingProducerAPI(t, f.server, blocked, before.gray)
	f.selectStable(t, "new-stable")
	handled, err := f.server.reconcilePendingProducedTraffic(t.Context(), f.policy, f.authority)
	mustNoErr(t, err)
	if handled {
		t.Fatal("waiting for or promoting gray after a stable change instead of recapturing")
	}
	after := f.state(t)
	if after.gray.ID != before.gray.ID || after.full.ID != before.full.ID || after.lkg.ArtifactID != f.baseline.ID {
		t.Fatal("recapture changed the serving lanes")
	}
	f.input.Policy.TrafficConstraints[0].StableReleaseID = "new-stable"
	obs := &f.input.RuntimeSnapshot.Releases[0]
	obs.ID, obs.Status, obs.StatusReason = "new-stable", model.EdgeRouteStatusActive, ""
	ready := f.shadow(t, true, "c")
	mustNoErr(t, f.stage(t, ready))
	fresh := f.state(t)
	if fresh.gray.ArtifactID != ready.ID || fresh.full.ID != before.full.ID || fresh.gray.FencingToken <= before.gray.FencingToken {
		t.Fatal("expected fresh gray, not an immediate promotion or old full rollback")
	}
	reportServingProducerAPI(t, f.server, ready, fresh.gray)
	full := f.next(t, fresh.gray)
	if full.full.ArtifactID != ready.ID || full.lkg.ArtifactID != f.baseline.ID {
		t.Fatal("candidate skipped full validation")
	}
	reportServingProducerAPI(t, f.server, ready, full.full)
	if f.next(t, full.full).lkg.ArtifactID != ready.ID {
		t.Fatal("ready successor never verified")
	}
}

func TestReplicaIntentBlockedSelectionCannotBecomeFull(t *testing.T) {
	f := setupReplicaIntentWithStatus(t, model.EdgeRouteStatusUnavailable)
	stale := f.shadow(t, true, "2")
	mustNoErr(t, f.stage(t, stale))
	before := f.state(t)
	reportServingProducerAPI(t, f.server, stale, before.gray)
	_, err := f.db.Exec("UPDATE fugue_platform_artifact_releases SET released_at=released_at-interval '2 seconds' WHERE released_at <= (SELECT released_at FROM fugue_platform_artifact_releases WHERE id=$1)", before.gray.ID)
	mustNoErr(t, err)
	f.selectStable(t, "next-stable")
	_, _, _, _, err = f.server.store.ReleaseProducedTrafficArtifactContext(t.Context(), stale.ID, f.authority.ID, model.PlatformArtifactReleaseChannelFull, before.full.ID, before.full.ID, before.lkg.ArtifactID, "", platformProducerPrincipal())
	if !errors.Is(err, store.ErrConflict) {
		t.Fatalf("a signed obsolete block passed the full gate: %v", err)
	}
	if after := f.state(t); after.full.ID != before.full.ID || after.lkg.ArtifactID != before.lkg.ArtifactID {
		t.Fatal("stale block became the rollback baseline")
	}
}

func TestReplicaIntentBlockedSelectionDefersDuringPolicyUpdate(t *testing.T) {
	f := setupReplicaIntentWithStatus(t, model.EdgeRouteStatusUnavailable)
	candidate := f.shadow(t, true, "3")
	tx, err := f.db.Begin()
	mustNoErr(t, err)
	defer tx.Rollback()
	_, err = tx.Exec("UPDATE fugue_app_traffic_policies SET updated_at=now() WHERE app_id=$1", f.app.ID)
	mustNoErr(t, err)
	if err := f.stage(t, candidate); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("concurrent deployment did not defer publication: %v", err)
	}
	mustNoErr(t, tx.Rollback())
	mustNoErr(t, f.stage(t, candidate))
	current := f.state(t)
	reportServingProducerAPI(t, f.server, candidate, current.gray)
	full := f.next(t, current.gray)
	if full.full.ArtifactID != candidate.ID {
		t.Fatal("genuine unavailability should propagate")
	}
}

func TestReplicaIntentBlockedCannotReplaceWithSupersededRecovery(t *testing.T) {
	f := setupReplicaIntentWithStatus(t, model.EdgeRouteStatusUnavailable)
	blocked := f.shadow(t, true, "4")
	mustNoErr(t, f.stage(t, blocked))
	before := f.state(t)
	f.selectStable(t, "new-stable")
	f.input.Policy.TrafficConstraints[0].StableReleaseID = "new-stable"
	obs := &f.input.RuntimeSnapshot.Releases[0]
	obs.ID, obs.Status, obs.StatusReason = "new-stable", model.EdgeRouteStatusActive, ""
	ready := f.shadow(t, true, "5")
	f.selectStable(t, "another-stable")
	if err := f.stage(t, ready); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("another change did not fence recovery: %v", err)
	}
	f.replicas(t, 0)
	if err := f.stage(t, ready); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("recovery overrode explicit stop: %v", err)
	}
	if after := f.state(t); after.gray.ID != before.gray.ID || after.full.ID != before.full.ID {
		t.Fatal("obsolete recovery moved serving lanes")
	}
	f.input.Policy.TrafficConstraints[0].StableReleaseID = "another-stable"
	obs.ID = "another-stable"
	off := f.shadow(t, false, "6")
	mustNoErr(t, f.stage(t, off))
	if f.state(t).gray.ArtifactID != off.ID {
		t.Fatal("explicit stop lost while recovering gray")
	}
}

func TestReplicaIntentBlockedSelectionCannotUndoDenial(t *testing.T) {
	f := setupReplicaIntentWithStatus(t, model.EdgeRouteStatusUnavailable)
	blocked := f.shadow(t, true, "1")
	mustNoErr(t, f.stage(t, blocked))
	before := f.state(t)
	f.selectStable(t, "new-stable")
	f.input.Policy.TrafficConstraints[0].StableReleaseID = "new-stable"
	r := f.input.Intent.Routes[0]
	f.input.Policy.RouteConstraints = []platformconfig.RoutePolicyConstraint{{ID: "revoked", Hostname: r.Hostname, TenantID: r.TenantID, AppID: r.AppID, Enabled: false, RoutePolicy: model.EdgeRoutePolicyEnabled}}
	obs := &f.input.RuntimeSnapshot.Releases[0]
	obs.ID, obs.Status, obs.StatusReason = "new-stable", model.EdgeRouteStatusActive, ""
	denied := f.shadow(t, true, "2")
	mustNoErr(t, f.stage(t, denied))
	st := f.state(t)
	if st.gray.ArtifactID != denied.ID || st.full.ID != before.full.ID {
		t.Fatal("updated denial did not enter ordinary gray")
	}
	child, err := f.server.consumerAssignmentChild(st.grayArtifact, model.PlatformArtifactKindEdgeRouteBundle)
	mustNoErr(t, err)
	routes, err := platformconfig.TrafficDecisionRoutes(child)
	mustNoErr(t, err)
	for _, route := range routes {
		if route.AppID == r.AppID {
			if route.Enabled || len(route.Upstreams) != 0 || route.Status != model.EdgeRouteStatusDisabled {
				t.Fatal("new stable selection bypassed route denial")
			}
			return
		}
	}
	t.Fatal("missing blocked app")
}

func TestReplicaIntentBlockedSelectionRecapturesAcrossProducer(t *testing.T) {
	f := setupReplicaIntentWithStatus(t, model.EdgeRouteStatusUnavailable)
	blocked := f.shadow(t, true, "7")
	mustNoErr(t, f.stage(t, blocked))
	before := f.state(t)
	f.selectStable(t, "new-stable")
	reached := errors.New("fresh capture reached")
	_, err := f.server.reconcilePlatformConfigurationWithCapture(t.Context(), func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
		return platformIntentProjectionResponse{}, reached
	})
	if !errors.Is(err, reached) {
		t.Fatalf("failed to recapture across producer: %v", err)
	}
	if after := f.state(t); after.gray.ID != before.gray.ID || after.full.ID != before.full.ID || after.lkg.ArtifactID != before.lkg.ArtifactID {
		t.Fatal("failed recapture moved serving lanes")
	}
}

func TestReplicaIntentImportedBlockAlongsideManagedRoute(t *testing.T) {
	f := setupReplicaIntentWithStatus(t, model.EdgeRouteStatusUnavailable)
	// The imported app has no replica binding. Another managed app in the
	// same capture must not change how that legacy block is interpreted.
	f.input.Intent.Routes[0].OriginRef = ""
	f.input.RuntimeSnapshot.Origins = f.input.RuntimeSnapshot.Origins[1:]
	blocked := f.shadow(t, true, "8")
	mustNoErr(t, f.stage(t, blocked))
	st := f.state(t)
	f.selectStable(t, "other-stable")
	stale, err := f.server.pendingRouteIntentChange(t.Context(), f.policy, f.authority.ID, st)
	mustNoErr(t, err)
	if stale {
		t.Fatal("unbound imported route authorized early gray replacement")
	}
}
