package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/hostedpaths"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store"
)

func TestServingProducerProgressesRecoversAndDoesNotRetryFailedSource(t *testing.T) {
	for _, dynamic := range []bool{false, true} {
		t.Run(fmt.Sprintf("dynamic_quality_%t", dynamic), func(t *testing.T) {
			for _, supersede := range []bool{false, true} {
				t.Run(fmt.Sprintf("supersede_recovery_%t", supersede), func(t *testing.T) {
					testServingProducerProgressesRecovers(t, dynamic, supersede, false)
				})
			}
		})
	}
}

func TestCaptureDeferralPreservesRealPendingRecoveryAndObservation(t *testing.T) {
	testServingProducerProgressesRecovers(t, true, false, true)
}

func TestSignedInputDeferralPreservesRealPendingRecoveryAndObservation(t *testing.T) {
	testServingProducerProgressesRecovers(t, true, false, true, servingProducerTestOptions{signedInputGate: true})
}

func TestImportEraWithdrawalCannotServeOrWaitForGrayTimeout(t *testing.T) {
	app, release, _ := releaseReadinessFixture(t, false)
	app.Status = model.AppStatus{Phase: "deployed", LastOperationID: "image-import"}
	server, input, full, fixture := retainedTrafficAPIFixture(t, func(input *platformconfig.CompileRequest) {
		route := &input.Intent.Routes[0]
		route.UpstreamURL, route.RuntimeID, route.DeploymentGeneration = release.UpstreamURL, release.RuntimeID, "previous-deploy"
		observation := &input.RuntimeSnapshot.Releases[0]
		observation.ID, observation.UpstreamURL, observation.RuntimeID = release.ID, release.UpstreamURL, release.RuntimeID
		input.Policy.TrafficConstraints[0].StableReleaseID = release.ID
	})
	db := openStoreTestSQL(t, fixture)
	policy := model.AppTrafficPolicy{ID: "traffic-a", TenantID: app.TenantID, AppID: app.ID, StableReleaseID: release.ID, Mode: model.AppTrafficModeSingle, StableWeight: 100}
	b := store.RouteBusinessSnapshot{Apps: []model.App{app}, Releases: []model.AppRelease{release}, TrafficPolicies: []model.AppTrafficPolicy{policy}}
	persistHandoffBusiness(t, db, b)
	producer := platformproducer.Policy{SchemaVersion: platformproducer.Schema, Generation: "withdrawal-producer", Mode: "serving", InputSource: "business-static-intent", TargetScope: "global", IntervalSeconds: 30, RefreshSeconds: 300,
		StaticIntentArtifactID: "fixture-intent", StaticIntentDigest: full.ContentHash, DNSPolicyArtifactID: "fixture-dns", DNSPolicyDigest: full.ContentHash,
		RequireApplicationDomains: true, RequireRouteDefaults: true, RequireDNSQueryPolicy: true, Serving: &platformproducer.ServingPolicy{CanaryRuleRef: "cohort=complete", GrayMinSeconds: 60, FullMinSeconds: 10, RolloutTimeoutSeconds: 600}}
	raw, _ := json.Marshal(producer)
	var content map[string]any
	if err := json.Unmarshal(raw, &content); err != nil {
		t.Fatal(err)
	}
	state, principal, ctx := server.store, platformProducerPrincipal(), t.Context()
	a, err := state.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: platformproducer.Scope}, Generation: producer.Generation, Content: content})
	if err != nil {
		t.Fatal(err)
	}
	a, err = state.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "fixture", Pass: true}})
	if err != nil {
		t.Fatal(err)
	}
	_, authority, _, _, err := state.ReleasePlatformArtifact(a.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, principal)
	if err != nil {
		t.Fatal(err)
	}
	input.Intent.Generation, input.Policy.Generation = "import-era-intent", "import-era-policy"
	input.Intent.Routes[0].DeploymentGeneration = app.Status.LastOperationID
	input.Intent.Routes[1].Enabled = false // an unrelated explicit disable is not a readiness withdrawal
	input.RuntimeSnapshot.Releases[0].Status, input.RuntimeSnapshot.Releases[0].StatusReason = model.EdgeRouteStatusUnavailable, platformconfig.ManagedHandoffReleaseReason
	input.RuntimeSnapshot.Facts = map[string]any{"configuration_producer": map[string]any{"policy_release_id": authority.ID, "source_digest": "sha256:" + strings.Repeat("a", 64)}}
	compiled, err := platformconfig.Compile(input)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := server.materializePlatformCompilation(ctx, compiled, principal, nil)
	if err != nil {
		t.Fatal(err)
	}
	parent := stored.ReleaseArtifact
	withdrawals, err := server.trafficWithdrawals(parent, full)
	if err != nil || len(withdrawals) != 1 || len(withdrawals[app.ID].paths) != 1 {
		t.Fatalf("expected only the readiness withdrawal, got %v: %v", withdrawals, err)
	}
	// With unchanged identity and a real missing workload, withdrawal is still
	// allowed. The import operation alone must not keep an unavailable route.
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/namespaces/kube-system" {
			_, _ = w.Write([]byte(`{"metadata":{"uid":"cluster-a"}}`))
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(kube.Close)
	server.newManagedAppStatusClient = func() (*managedAppStatusClient, error) {
		return &managedAppStatusClient{client: kube.Client(), baseURL: kube.URL}, nil
	}
	if err := server.recheckTrafficWithdrawal(ctx, parent, full); err != nil {
		t.Fatal("confirmed outage must still be publishable", err)
	}
	b.Apps[0].Status.LastOperationID = "managed-deploy"
	b.Operations = []store.RouteBusinessOperation{{ID: "managed-deploy", AppID: app.ID, TenantID: app.TenantID, Type: model.OperationTypeDeploy, Status: model.OperationStatusRunning}}
	persistHandoffBusiness(t, db, b)
	before, err := server.producedTrafficState("global")
	if err != nil {
		t.Fatal(err)
	}
	if err := server.stageProducedTraffic(ctx, producer, authority, parent); !errors.Is(err, errObsoleteWithdrawal) || !strings.Contains(err.Error(), "deployment generation changed") {
		t.Fatal("stale withdrawal was not rejected before publishing gray", err)
	}
	// Seed a gray previously admitted by the old producer, with no ACKs for
	// this fence and before GrayMinSeconds; recovery must not wait for either.
	_, gray, _, _, err := state.ReleasePlatformArtifact(parent.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "gray", CanaryRuleRef: producer.Serving.CanaryRuleRef}, principal)
	if err != nil {
		t.Fatal(err)
	}
	rollback := model.PlatformArtifactRollbackRequest{ReleaseChannel: "full", ToGeneration: before.lkg.Generation, Reason: "synthetic obsolete withdrawal"}
	if _, _, _, _, err := state.RollbackProducedTraffic(parent.ID, gray.ID, authority.ID, before.full.ID, full.ID, rollback, principal); !errors.Is(err, store.ErrConflict) {
		t.Fatal("an ordinary rollback must still wait for the timeout", err)
	}
	if _, _, _, _, err := state.RollbackObsoleteProducedGray(parent.ID, full.ContentHash, gray.ID, authority.ID, before.full.ID, full.ID, rollback, principal); !errors.Is(err, store.ErrConflict) {
		t.Fatal("early rollback must be bound to exact inspected candidate", err)
	}
	if pending, err := server.reconcilePendingProducedTraffic(ctx, producer, authority); err != nil || !pending {
		t.Fatal("obsolete gray was not recovered immediately", err)
	}
	after, err := server.producedTrafficState("global")
	if err != nil || after.full.ArtifactID != full.ID || after.full.ID == before.full.ID || after.gray.VerificationState != model.PlatformArtifactVerificationStateFailed || after.lkg.ArtifactID != full.ID {
		t.Fatal("recovery did not republish the exact verified previous full", err)
	}
}

type servingProducerTestOptions struct{ signedInputGate, delayedShadow, legacyRecovery, expiredRecovery bool }

func TestServingProducerReplacesUnreachableLegacyRollbackWithFreshV38UnderSameAuthority(t *testing.T) {
	testServingProducerProgressesRecovers(t, false, false, false, servingProducerTestOptions{legacyRecovery: true})
}

func TestServingProducerReconcilesChangedInputAfterSameAuthorityRecoveryTimeout(t *testing.T) {
	testServingProducerProgressesRecovers(t, false, false, false, servingProducerTestOptions{expiredRecovery: true})
}

func TestServingProducerResumesShadowAfterDelayedReaderEvidenceWithoutRecapture(t *testing.T) {
	testServingProducerProgressesRecovers(t, false, false, false, servingProducerTestOptions{delayedShadow: true})
}

func TestDNSProducerKeepsShadowOnlyForRetryableAdmission(t *testing.T) {
	now := time.Now().UTC()
	p := platformproducer.Policy{PublicationRole: platformconfig.PublicationRoleCellDNS, Serving: &platformproducer.ServingPolicy{RolloutTimeoutSeconds: 120}}
	for _, tc := range []struct {
		name, role, stage string
		age               time.Duration
		want              bool
	}{
		{"missing capability", p.PublicationRole, store.PlatformReleaseStageTrafficCapabilityPending, time.Minute, true},
		{"upstream lock held", p.PublicationRole, store.PlatformReleaseStageDNSRoutingSourceBusy, time.Minute, true},
		{"upstream lock held after timeout", p.PublicationRole, store.PlatformReleaseStageDNSRoutingSourceBusy, 2 * time.Minute, false},
		{"expired shadow", p.PublicationRole, store.PlatformReleaseStageTrafficCapabilityPending, 2 * time.Minute, false},
		{"future shadow", p.PublicationRole, store.PlatformReleaseStageTrafficCapabilityPending, -time.Second, false},
		{"incompatible reader", p.PublicationRole, "capability_admission", time.Minute, false},
		{"source superseded", p.PublicationRole, "routing_source_selection", time.Minute, false},
		{"global producer", "", store.PlatformReleaseStageTrafficCapabilityPending, time.Minute, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := p
			policy.PublicationRole = tc.role
			release := model.PlatformArtifactRelease{ReleasedAt: now.Add(-tc.age)}
			if keepDNSShadowForRetryableAdmission(policy, release, tc.stage, now) != tc.want {
				t.Fatalf("incorrect shadow capture decision for %s", tc.name)
			}
		})
	}
}

func testServingProducerProgressesRecovers(t *testing.T, dynamic, supersede, gated bool, options ...servingProducerTestOptions) {
	signedGate := len(options) == 1 && options[0].signedInputGate
	delayedShadow := len(options) == 1 && options[0].delayedShadow
	legacyRecovery := len(options) == 1 && options[0].legacyRecovery
	expiredRecovery := len(options) == 1 && options[0].expiredRecovery
	const path = "producer-serving"
	state := newStoreTestDatabase(t, path)
	if err := state.Init(); err != nil {
		t.Fatal(err)
	}
	config := ServerConfig{BundleSigningKey: "synthetic-serving-key", BundleSigningKeyID: "key"}
	server := NewServer(state, auth.New(state, ""), nil, config)
	if legacyRecovery {
		server.compilerInputOmitOriginal = false
	}
	deferNewInput, admissions, completions := false, 0, 0
	setDeferral := func(value bool) { deferNewInput = value }
	defer func() {
		if gated && !signedGate && (admissions == 0 || admissions != completions) {
			t.Error("capture completion handle did not cover all admitted work", admissions, completions)
		}
	}()
	seedInventory := func() {
		if gated && !signedGate {
			server.testProducerCaptureAdmission = func(ctx context.Context, scope string, policy model.PlatformPublicationPrecondition) (func(context.Context) error, bool, error) {
				if scope != platformproducer.Scope || policy.ArtifactID == "" || policy.ContentHash == "" || policy.ReleaseID == "" || policy.FencingToken < 1 {
					t.Fatal("capture gate lost exact signed authority")
				}
				if deferNewInput {
					return nil, true, nil
				}
				admissions++
				return func(ctx context.Context) error {
					if ctx.Err() != nil {
						t.Fatal("capture finish inherited a canceled work context")
					}
					completions++
					return nil
				}, false, nil
			}
		}
		server.clusterNodeInventoryCache = newClusterInventory(time.Hour, nil)
		server.clusterNodeInventoryCache.Set([]clusterNodeSnapshot{
			{node: model.ClusterNode{Name: "edge-a"}, labels: map[string]string{runtimepkg.EdgeRoleLabelKey: runtimepkg.NodeRoleLabelValue}},
			{node: model.ClusterNode{Name: "dns-a"}, labels: map[string]string{runtimepkg.DNSRoleLabelKey: runtimepkg.NodeRoleLabelValue}},
		})
	}
	seedInventory()

	principal := platformProducerPrincipal()
	ctx := context.Background()
	save := func(kind, scope, gen string, value any) model.PlatformArtifact {
		t.Helper()
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		var content map[string]any
		if err = json.Unmarshal(raw, &content); err != nil {
			t.Fatal(err)
		}
		a, err := state.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: kind, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: scope}, Generation: gen, Content: content})
		if err != nil {
			t.Fatal(err)
		}
		a, err = state.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "test", Pass: true}})
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	input, consumers, nodes := pinnedDNSFixture()
	minimum, stale := 1, 120
	rules := []platformconfig.RoutePolicyConstraint{}
	states := []platformconfig.DNSRouteStateConstraint{}
	input.MinimumHealthyEdges = &minimum
	input.MaxStaleSeconds = &stale
	input.RouteConstraints = &rules
	input.DNSRouteStateConstraints = &states
	input.DNSPlacementMode = platformconfig.DNSPlacementConsumerReadiness
	input.DNSQueryPolicy = &platformconfig.DNSQueryPolicy{RankingMode: "active", PreferenceMode: "runtime_locality", MinimumTTLSeconds: 60, MaximumTTLSeconds: 120, OrderedProjection: &platformconfig.DNSOrderedProjection{DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a", "edge-b"}}, Overrides: []platformconfig.DNSOrderOverride{}}}
	source := save(model.PlatformArtifactKindPolicySnapshot, "global", input.Generation, input)
	base := save(model.PlatformArtifactKindPlatformIntent, "global", "static", platformconfig.PlatformIntent{SchemaVersion: platformconfig.SchemaVersion, Scope: "global", Generation: "static", ApplicationDomains: &platformconfig.ApplicationDomainsIntent{AppBaseDomain: "example.test", ReservedHostnames: []string{}, DefaultDNSTTL: 60}, Routes: []platformconfig.RouteIntent{{Hostname: "static.example.test", UpstreamURL: "http://origin:8080", Enabled: true}}, DNSConsumers: consumers})
	p := platformproducer.Policy{SchemaVersion: platformproducer.Schema, Generation: "producer", Mode: "serving", InputSource: "business-static-intent", TargetScope: "global", IntervalSeconds: 30, RefreshSeconds: 300, RequireApplicationDomains: true, RequireRouteDefaults: true, RequireDNSQueryPolicy: true, StaticIntentArtifactID: base.ID, StaticIntentDigest: base.ContentHash, DNSPolicyArtifactID: source.ID, DNSPolicyDigest: source.ContentHash, Serving: &platformproducer.ServingPolicy{CanaryRuleRef: "cohort=complete", GrayMinSeconds: 1, FullMinSeconds: 1, RolloutTimeoutSeconds: 60}}
	activate := func() model.PlatformArtifactRelease {
		a := save(model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, p.Generation, p)
		_, r, _, _, err := state.ReleasePlatformArtifact(a.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, principal)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	authority := activate()
	if signedGate {
		var control platformproducer.InputDeferral
		setDeferral = func(value bool) {
			t.Helper()
			if value == deferNewInput {
				return
			}
			if value {
				a, r, found, err := state.GetActivePlatformArtifact(model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, "shadow")
				if err != nil || !found {
					t.Fatal(err)
				}
				at, id := time.Now().UTC().Add(-time.Second), model.NewID("finite")
				request := platformproducer.CaptureDeferralRequest{SchemaVersion: platformproducer.CaptureDeferralSchema, OperationID: id, RequestedAt: at, ExpiresAt: at.Add(20 * time.Minute), Authorities: []platformproducer.CaptureDeferralAuthority{{Scope: a.ScopeKey, Policy: model.PlatformPublicationPrecondition{ArtifactID: a.ID, ContentHash: a.ContentHash, ReleaseID: r.ID, FencingToken: r.FencingToken}}}}
				digest, _ := request.Digest()
				control = platformproducer.InputDeferral{SchemaVersion: platformproducer.InputDeferralSchema, Generation: id, Action: "defer", Request: request, RequestDigest: digest}
			} else {
				control.Action, control.Generation = "release", control.Request.OperationID+":release"
			}
			a := save(model.PlatformArtifactKindPolicySnapshot, platformproducer.InputDeferralScope, control.Generation, control)
			if _, _, _, _, err := state.ReleasePlatformArtifact(a.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow", IdempotencyKey: control.IdempotencyKey()}, principal); err != nil {
				t.Fatal(err)
			}
			deferNewInput = value
		}
	}
	if _, _, err := state.CreateEdgeNodeToken(model.EdgeNode{ID: "edge-a", EdgeGroupID: "edge-group-a", PublicIPv4: "8.8.8.8"}); err != nil {
		t.Fatal(err)
	}
	if _, err := state.UpdateDNSHeartbeat(nodes[0]); err != nil {
		t.Fatal(err)
	}
	reconcile := func() {
		t.Helper()
		if _, err := server.reconcilePlatformConfiguration(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if gated {
		if server.producerCapture.Admission() != nil {
			t.Fatal("uninstalled durable bridge admitted work")
		}
		canceled, cancel := context.WithCancel(ctx)
		_, err := server.reconcilePlatformConfigurationWithCapture(canceled, func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
			cancel()
			return platformIntentProjectionResponse{}, context.Canceled
		})
		cancel()
		if !errors.Is(err, context.Canceled) || !signedGate && (admissions != 1 || completions != 1) {
			t.Fatal("canceled capture did not finish through independent bounded exit", admissions, completions, err)
		}
	}
	active := func(channel string) (model.PlatformArtifact, model.PlatformArtifactRelease) {
		t.Helper()
		a, r, found, err := state.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", channel)
		if err != nil || !found {
			t.Fatal("active", channel, err)
		}
		return a, r
	}
	verify := func(r model.PlatformArtifactRelease, initial bool) {
		t.Helper()
		_, _, _, _, err := state.VerifyPlatformArtifactReleaseLKG(r.ID, model.PlatformArtifactVerifyLKGRequest{FencingToken: r.FencingToken, AllowInitialLKG: initial, Reason: "explicit bootstrap", Evidence: model.PlatformArtifactVerificationEvidence{ConsumerConvergence: true, LocalProbe: true, PlatformEvidence: true, WatchWindow: true, BaselineMonotonic: true, DatabaseRollbackCompatible: true, EvidenceRefs: []string{"synthetic-bootstrap"}}}, principal)
		if err != nil {
			t.Fatal(err)
		}
	}
	db := openStoreTestSQL(t, path)
	edit := func(query string, args ...any) {
		t.Helper()
		result, err := db.Exec(query, args...)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := result.RowsAffected(); err != nil || n == 0 {
			t.Fatalf("aging fixture did not modify PostgreSQL rows: %v", err)
		}
	}
	age := func(id string, seconds int) {
		edit(`UPDATE fugue_platform_artifact_releases SET released_at=$2 WHERE id=$1`, id, time.Now().Add(-time.Duration(seconds)*time.Second))
	}
	report := func(parent model.PlatformArtifact, r model.PlatformArtifactRelease) {
		t.Helper()
		reportServingProducerAPI(t, server, parent, r)
	}
	reconcile()
	first, shadow := active("shadow")
	if lkg, err := state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global"); err != nil || lkg != nil {
		t.Fatal("producer bootstrapped LKG", err)
	}
	if _, _, found, err := state.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "gray"); err != nil || found {
		t.Fatal("producer bootstrapped serving", err)
	}
	report(first, shadow)
	_, gray, _, _, err := state.ReleasePlatformArtifact(first.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "gray", CanaryRuleRef: "cohort=complete"}, principal)
	if err != nil {
		t.Fatal(err)
	}
	report(first, gray)
	verify(gray, true)
	_, full, _, _, err := state.ReleasePlatformArtifact(first.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "full"}, principal)
	if err != nil {
		t.Fatal(err)
	}
	report(first, full)
	verify(full, false)
	// A policy revision creates a new source and starts real gray publication.
	if dynamic {
		input.Generation += "-dynamic"
		input.DNSQueryPolicy.DynamicQuality = &platformconfig.DynamicQualityPolicy{Mode: "all_dynamic", Policy: edgequality.DefaultDeliveryNetworkPolicy(), RefreshQueriesPerCycle: 128, RefreshConcurrency: 8}
		source = save(model.PlatformArtifactKindPolicySnapshot, "global", input.Generation, input)
		p.DNSPolicyArtifactID, p.DNSPolicyDigest = source.ID, source.ContentHash
	}
	p.Generation = "producer-two"
	authority = activate()
	if delayedShadow {
		edit(`UPDATE fugue_platform_consumer_instances SET last_heartbeat_at=$1`, time.Now().Add(-3*time.Minute))
		if _, err := server.reconcilePlatformConfiguration(ctx); !errors.Is(err, store.ErrConflict) {
			t.Fatal("missing reader evidence did not block gray", err)
		}
		waiting, selected := active("shadow")
		report(waiting, selected)
		if _, err := server.reconcilePlatformConfigurationWithCapture(ctx, func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
			t.Fatal("arriving shadow evidence was superseded by a new capture")
			return platformIntentProjectionResponse{}, errors.New("unexpected recapture")
		}); err != nil {
			t.Fatal(err)
		}
		_, resumed := active("gray")
		if resumed.ArtifactID != waiting.ID {
			t.Fatal("shadow was replaced instead of resumed")
		}
	} else {
		reconcile()
	}
	candidate, nextGray := active("gray")
	_, shadow = active("shadow")
	if nextGray.ArtifactID == first.ID {
		t.Fatal("new source not staged")
	}
	setDeferral(gated)
	// Observation refresh must not re-enter the publishable projection's
	// business readiness gates. Exercise the actual queue, even when its public
	// DNS evidence is unavailable, and retain every publication/LKG identity.
	beforeAttempts := server.dynamicQuality.Attempts()
	hostWakeups := 0
	_, refreshErr := server.reconcilePlatformConfigurationScope(ctx, platformproducer.Scope, func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
		t.Fatal("pending quality refresh re-entered configuration capture")
		return platformIntentProjectionResponse{}, errors.New("business publication inputs not ready")
	}, func(policy platformproducer.Policy, release model.PlatformArtifactRelease) {
		if release.ID != authority.ID || !hostedpaths.CaptureAllowed(platformproducer.Scope, policy) {
			t.Fatal("host work borrowed another producer")
		}
		hostWakeups++
	})
	if refreshErr != nil {
		t.Fatal(refreshErr)
	}
	if hostWakeups != 1 {
		t.Fatal("pending gray suppressed the independent host wakeup")
	}
	if dynamic {
		if len(beforeAttempts) == 0 {
			t.Fatal("fixture has no dynamic observation job")
		}
		for key, before := range beforeAttempts {
			if !server.dynamicQuality.Attempt(key).At.After(before) {
				t.Fatal("pending publication stopped observation refresh", key)
			}
		}
		changed := p
		changed.DNSPolicyDigest = "sha256:untrusted"
		if server.refreshPendingProducerQuality(ctx, changed) == nil {
			t.Fatal("quality refresh accepted a different pinned policy digest")
		}
		single := *p.Serving
		single.SinglePublication = true
		changed = p
		changed.Serving = &single
		if err := server.refreshPendingProducerQuality(ctx, changed); err != nil {
			t.Fatal("single publication started continuous observation", err)
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if err := server.refreshPendingProducerQuality(cancelled, p); !errors.Is(err, context.Canceled) {
			t.Fatal("cancelled refresh started observation", err)
		}
	}
	_, pendingShadow := active("shadow")
	_, pendingGray := active("gray")
	_, pendingFull := active("full")
	unchangedLKG, err := state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
	if err != nil || pendingShadow.ID != shadow.ID || pendingGray.ID != nextGray.ID || pendingFull.ID != full.ID || unchangedLKG == nil || unchangedLKG.ArtifactID != first.ID {
		t.Fatal("quality refresh changed publication or LKG", err)
	}
	age(full.ID, 10)
	age(shadow.ID, 5)
	age(nextGray.ID, 2)
	reconcile()
	_, unchanged := active("full")
	if unchanged.ID != full.ID {
		t.Fatal("shadow facts promoted full")
	}
	report(candidate, nextGray)
	server = NewServer(state, auth.New(state, ""), nil, config)
	if legacyRecovery {
		server.compilerInputOmitOriginal = false
	}
	seedInventory()
	assertProducerRejectsRetiredDNSBackend(t, server, path, authority)
	reconcile()
	_, nextFull := active("full")
	if nextFull.ArtifactID != candidate.ID {
		t.Fatal("restart lost gray cursor")
	}
	baselineProjection := platformIntentProjectionResponse{Intent: platformconfig.PlatformIntent{Scope: "global"}}
	if err := server.preservePublishedDynamicOrder(&baselineProjection, nil); err != nil {
		t.Fatal("unverified full prevented read-only access to the positive DNS LKG", err)
	}
	stillPending, pendingErr := state.GetPlatformArtifactRelease(nextFull.ID)
	if pendingErr != nil || stillPending.VerificationState == model.PlatformArtifactVerificationStateVerified {
		t.Fatal("quality capture changed pending publication authority", stillPending, pendingErr)
	}
	age(nextFull.ID, 2)
	reconcile()
	lkg, err := state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
	if err != nil || lkg.ArtifactID != first.ID {
		t.Fatal("old gray facts verified full", err)
	}
	report(candidate, nextFull)
	assertProducerRejectsRetiredDNSBackend(t, server, path, authority)
	reconcile()
	lkg, err = state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
	if err != nil || lkg.ArtifactID != candidate.ID {
		t.Fatal("full was not verified", err)
	}
	if gated {
		// With no pending safety work, the same gate now refuses the actual
		// new-input boundary. Pending progression above crossed a server restart
		// and refreshed the real no-new-input observation queue despite it.
		before, priorCompletions := admissions, completions
		if _, err := server.reconcilePlatformConfigurationWithCapture(ctx, func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
			t.Fatal("deferred producer entered new input capture")
			return platformIntentProjectionResponse{}, errors.New("unexpected capture")
		}); err != nil {
			t.Fatal(err)
		}
		_, sameShadow := active("shadow")
		_, sameFull := active("full")
		if admissions != before || completions != priorCompletions || sameShadow.ID != shadow.ID || sameFull.ID != nextFull.ID {
			t.Fatal("deferral changed a publication or admitted new input")
		}
		setDeferral(false)
	}
	// Refresh under the same source creates another candidate. A failed full
	// parent cannot prepare topology; timeout must still restore verified LKG.
	age(shadow.ID, 301)
	reconcile()
	failed, badGray := active("gray")
	setDeferral(gated)
	_, shadow = active("shadow")
	age(nextFull.ID, 10)
	age(shadow.ID, 5)
	age(badGray.ID, 2)
	report(failed, badGray)
	reconcile()
	_, badFull := active("full")
	if badFull.ArtifactID != failed.ID {
		t.Fatal("refresh did not promote")
	}
	age(badGray.ID, 120)
	age(badFull.ID, 61)
	invalid, err := state.ValidatePlatformArtifact(failed.ID, []model.PlatformArtifactValidationResult{{Name: "failed candidate validation", Pass: false}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.preparePlatformReleaseSetConsumers(ctx, principal, invalid, badFull); err == nil {
		t.Fatal("invalid parent unexpectedly prepared")
	}

	reconcile()
	_, recovered := active("full")
	if recovered.ArtifactID != candidate.ID || recovered.ID == nextFull.ID {
		t.Fatal("failed full was not recovered")
	}
	blocked, err := server.producedSourcePreviouslyFailed("global", authority.ID, failed.Metadata[platformproducer.SourceDigestMetadata])
	if err != nil || !blocked {
		t.Fatal("failed source not blocked", err)
	}
	// Invalid failed shadow should not prevent a later changed policy from
	// recovering; the same authority/source stays frozen without another rollout.
	reconcile()
	_, still := active("gray")
	if still.ID != badGray.ID {
		t.Fatal("same source retried")
	}
	_, pendingRecovery := active("full")
	if pendingRecovery.VerificationState != model.PlatformArtifactVerificationStateServingUnverified {
		t.Fatal("historical baseline facts verified a new recovery fence")
	}
	if expiredRecovery {
		captureChangedInput := func(ctx context.Context, principal model.Principal) (platformIntentProjectionResponse, error) {
			projection, err := server.capturePlatformIntentForProducer(ctx, principal, p)
			if err != nil {
				return projection, err
			}
			projection.Intent.Routes = append(projection.Intent.Routes, platformconfig.RouteIntent{
				Hostname: "new.example.test", UpstreamURL: "http://origin:8080", Enabled: true,
			})
			projection.Intent = platformconfig.NormalizePlatformIntent(projection.Intent)
			projection.Intent.Generation, err = platformconfig.PlatformIntentGeneration(projection.Intent)
			projection.RuntimeSnapshot.IntentGeneration = projection.Intent.Generation
			return projection, err
		}
		captureCalls := 0
		check := func() {
			t.Helper()
			if _, err := server.reconcilePlatformConfigurationWithCapture(ctx, func(ctx context.Context, principal model.Principal) (platformIntentProjectionResponse, error) {
				captureCalls++
				return captureChangedInput(ctx, principal)
			}); err != nil {
				t.Fatal(err)
			}
		}
		check()
		if captureCalls != 0 {
			t.Fatal("changed input interrupted the recovery verification window")
		}
		age(recovered.ID, 61)
		reconcile()
		_, unchanged := active("gray")
		if unchanged.ID != badGray.ID {
			t.Fatal("expired recovery allowed the failed source to be retried")
		}
		server = NewServer(state, auth.New(state, ""), nil, config)
		seedInventory()
		check()
		repair, fresh := active("gray")
		_, pending := active("full")
		verified, err := state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
		if captureCalls != 1 || fresh.ID == badGray.ID ||
			repair.Metadata[platformproducer.PolicyReleaseMetadata] != authority.ID ||
			repair.Metadata["compiler_version"] != platformconfig.CompactOnlyInputCompilerVersion {
			t.Fatal("changed current-compiler input remained blocked on exact same-authority recovery")
		}
		if err != nil || pending.ID != recovered.ID || pending.VerificationState != model.PlatformArtifactVerificationStateServingUnverified ||
			verified == nil || verified.VerifiedByReleaseID != nextFull.ID {
			t.Fatal("staging changed traffic or fabricated LKG evidence", err)
		}
		_, repairShadow := active("shadow")
		age(repairShadow.ID, 5)
		age(fresh.ID, 2)
		reconcile()
		_, noGrayProof := active("full")
		if noGrayProof.ID != recovered.ID {
			t.Fatal("successor bypassed the gray convergence gate")
		}
		report(repair, fresh)
		reconcile()
		_, promoted := active("full")
		if promoted.ArtifactID != repair.ID || promoted.VerificationState != model.PlatformArtifactVerificationStateServingUnverified {
			t.Fatal("fresh gray evidence did not advance the successor")
		}
		age(promoted.ID, 2)
		report(repair, promoted)
		reconcile()
		verified, err = state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
		if err != nil || verified == nil || verified.VerifiedByReleaseID != promoted.ID {
			t.Fatal("successor did not become LKG with fresh full evidence", err)
		}
		return
	}
	age(recovered.ID, 61)
	if supersede || legacyRecovery {
		// A new operator authority must be able to repair an unavailable
		// historical baseline without inventing evidence for its recovery fence.
		repairAuthority := authority
		if supersede {
			p.Generation = "producer-repair"
			repairAuthority = activate()
		}
		server = NewServer(state, auth.New(state, ""), nil, config)
		seedInventory()
		reconcile()
		repair, fresh := active("gray")
		if fresh.ID == badGray.ID || repair.Metadata[platformproducer.PolicyReleaseMetadata] != repairAuthority.ID {
			t.Fatal("new authority remained blocked on unavailable recovery")
		}
		if legacyRecovery && (repair.Metadata["compiler_version"] != platformconfig.CompactOnlyInputCompilerVersion || candidate.Metadata["compiler_version"] == platformconfig.CompactOnlyInputCompilerVersion) {
			t.Fatal("fixture did not replace a legacy rollback with actual v38 compilation")
		}
		_, repairShadow := active("shadow")
		age(repairShadow.ID, 5)
		age(fresh.ID, 2)
		reconcile()
		_, pending := active("full")
		unchangedLKG, err := state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
		if err != nil || pending.ID != recovered.ID || pending.VerificationState != model.PlatformArtifactVerificationStateServingUnverified || unchangedLKG.VerifiedByReleaseID == recovered.ID {
			t.Fatal("repair fabricated recovery evidence or promoted without fresh gray ACK", err)
		}
		report(repair, fresh)
		reconcile()
		_, repairedFull := active("full")
		if repairedFull.ArtifactID != repair.ID || repairedFull.ID == recovered.ID {
			t.Fatal("fresh gray evidence did not advance repair")
		}
		return
	}
	report(candidate, recovered)
	// The durable publication cursor survives restart and can finish after the
	// failed candidate's rollout deadline, but only with the recovery's facts.
	server = NewServer(state, auth.New(state, ""), nil, config)
	seedInventory()
	reconcile()
	_, verifiedRecovery := active("full")
	if verifiedRecovery.ID != recovered.ID || verifiedRecovery.VerificationState != model.PlatformArtifactVerificationStateVerified {
		t.Fatal("recovery publication remained unverified", verifiedRecovery.VerificationState)
	}
	lkg, err = state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
	if err != nil || lkg == nil || lkg.VerifiedByReleaseID != recovered.ID {
		t.Fatal("recovery LKG was not bound to the new publication", err)
	}
	p.Generation = "producer-three"
	activate()
	setDeferral(false)
	reconcile()
	_, fresh := active("gray")
	if fresh.ID == badGray.ID {
		t.Fatal("new authority remained blocked")
	}
}

func reportServingProducerAPI(t *testing.T, s *Server, parent model.PlatformArtifact, r model.PlatformArtifactRelease) {
	t.Helper()
	sets, err := s.preparePlatformReleaseSetConsumers(context.Background(), platformProducerPrincipal(), parent, r)
	if err != nil {
		t.Fatalf("prepare %s consumer assignments: %v", r.ReleaseChannel, err)
	}
	for _, set := range sets {
		child, err := s.store.GetPlatformArtifactByIdentity(set.ArtifactKind, set.ScopeKey, set.ExpectedGeneration)
		if err != nil {
			t.Fatalf("read %s artifact for %s reports: %v", set.ArtifactKind, r.ReleaseChannel, err)
		}
		previous, err := s.store.ListPlatformConsumers(child.ArtifactKind, "global")
		if err != nil {
			t.Fatalf("read prior %s consumers for %s reports: %v", set.ArtifactKind, r.ReleaseChannel, err)
		}
		for _, member := range platformcontrol.ProjectExpectedConsumerOwners(set).Consumers {
			seq := int64(1)
			for _, old := range previous {
				if old.ConsumerID == member.ConsumerID {
					seq = max(seq, old.Sequence+1)
				}
			}
			now := time.Now().UTC()
			keys := platformcontrol.PlatformComponentIdentityKeyring{ActiveKeyID: "key", Keys: map[string]string{"key": "synthetic-producer-identity"}}
			claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: "test", Component: member.Component, NodeID: member.NodeID, AuthorityID: member.AuthorityID, ScopeKey: "global", ArtifactKinds: []string{child.ArtifactKind}}
			if member.Component == model.PlatformConsumerComponentDNSServer && member.AuthorityID != "" {
				claims.CredentialID = "kubernetes:test-system:dns-account:fixture-pod"
			}
			token, err := platformcontrol.IssuePlatformComponentIdentity(keys, claims, now, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			claims, err = platformcontrol.ParsePlatformComponentIdentity(keys, token, now)
			if err != nil {
				t.Fatal(err)
			}
			h := platformcontrol.PlatformConsumerHeartbeatEnvelope{ConsumerID: member.ConsumerID, Component: member.Component, NodeID: member.NodeID, ArtifactKind: child.ArtifactKind, ScopeKey: "global", ReleaseSetID: parent.ID, ExpectedConsumerSetID: set.ID, FencingToken: r.FencingToken, ProtocolVersion: "v1", SchemaVersion: "v1", Sequence: seq, IssuedAt: now, Nonce: model.NewID("nonce"), GenerationSequence: child.GenerationSequence, DesiredGeneration: child.Generation, ActualGeneration: child.Generation, LKGGeneration: child.Generation, ApplyStatus: "applied", ProbeStatus: "passed", CompatibilityCapabilities: []string{platformcontrol.TrafficReleaseCapabilityV1, platformcontrol.PhysicalOrderCapabilityV1, platformcontrol.PhysicalOrderProjectionCapabilityV1}}
			h.CompatibilityCapabilities = append(h.CompatibilityCapabilities, platformcontrol.PhysicalNetworkBoundedCapabilityV3, platformcontrol.PhysicalNetworkDeliveryCapabilityV4, platformcontrol.PhysicalDynamicQualityCapabilityV1)
			if r.ReleaseChannel == "shadow" {
				h.ActualGeneration = ""
				h.LKGGeneration = ""
				h.CandidateGeneration = child.Generation
				h.ApplyStatus = "staged"
				h.ProbeStatus = "shadow_validated"
			}
			h.EvidenceHash, err = platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(h)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.store.AcceptTrustedPlatformConsumerHeartbeat(claims, set.ID, h, now, platformcontrol.PlatformConsumerHeartbeatValidationPolicy{}); err != nil {
				t.Fatalf("accept %s %s consumer report for %s: %v", member.Component, set.ArtifactKind, r.ReleaseChannel, err)
			}
		}
	}
}
