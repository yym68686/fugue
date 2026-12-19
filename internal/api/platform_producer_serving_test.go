package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/auth"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/hostedpaths"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestServingProducerProgressesRecoversAndDoesNotRetryFailedSource(t *testing.T) {
	for _, dynamic := range []bool{false, true} {
		t.Run(fmt.Sprintf("dynamic_quality_%t", dynamic), func(t *testing.T) {
			for _, supersede := range []bool{false, true} {
				t.Run(fmt.Sprintf("supersede_recovery_%t", supersede), func(t *testing.T) { testServingProducerProgressesRecovers(t, dynamic, supersede, false) })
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

func TestReboundOriginRecoversWithoutRetryingUntilTimeout(t *testing.T) {
	for _, channel := range []string{"gray", "full", "gray_missing_ack", "full_missing_ack"} {
		t.Run(channel, func(t *testing.T) {
			app, revision, _ := releaseReadinessFixture(t, false, true)
			_, canonical, _ := releaseReadinessFixture(t, false)
			revision.RevisionWorkload = &model.AppReleaseWorkload{Namespace: runtimepkg.NamespaceForTenant(app.TenantID), ServiceName: revision.ServiceName, DeploymentName: revision.DeploymentName}
			server, input, _, fixture := retainedTrafficAPIFixture(t, func(input *platformconfig.CompileRequest) {
				input.Intent.Routes[0].UpstreamURL = revision.UpstreamURL
				input.RuntimeSnapshot.Releases[0].UpstreamURL = revision.UpstreamURL
				input.RuntimeSnapshot.Releases[0].ID = revision.ID
				input.Policy.TrafficConstraints[0].StableReleaseID = revision.ID
			})
			db := openStoreTestSQL(t, fixture)
			persistHandoffBusiness(t, db, store.RouteBusinessSnapshot{Apps: []model.App{app}, Releases: []model.AppRelease{revision}})
			producer, authority := installHandoffProducer(t, server)
			state, ctx, principal := server.store, t.Context(), platformProducerPrincipal()
			publishGray := func(generation, url, digest string, ack bool) model.PlatformArtifact {
				t.Helper()
				input.Intent.Generation, input.Policy.Generation = generation, generation
				input.Intent.Routes[0].UpstreamURL, input.RuntimeSnapshot.Releases[0].UpstreamURL = url, url
				bound, err := platformproducer.BindCompilationInput(producer, authority.ID, "sha256:"+strings.Repeat(digest, 64), input)
				mustNoErr(t, err)
				compiled, err := platformconfig.Compile(bound)
				mustNoErr(t, err)
				stored, err := server.materializePlatformCompilation(ctx, compiled, principal, nil)
				mustNoErr(t, err)
				parent := stored.ReleaseArtifact
				_, shadow, _, _, err := state.ReleasePlatformArtifact(parent.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, principal)
				mustNoErr(t, err)
				reportServingProducerAPI(t, server, parent, shadow)
				mustNoErr(t, server.stageProducedTraffic(ctx, producer, authority, parent))
				current, err := server.producedTrafficState("global")
				mustNoErr(t, err)
				testkit.Equal(t, current.gray.ArtifactID, parent.ID)
				if ack {
					reportServingProducerAPI(t, server, parent, current.gray)
				}
				return parent
			}
			read := func() producedTrafficState {
				t.Helper()
				state, err := server.producedTrafficState("global")
				mustNoErr(t, err)
				return state
			}
			advance := func(id string) producedTrafficState {
				t.Helper()
				// Move the test clock past the watch window, preserving publication order.
				_, err := db.Exec("UPDATE fugue_platform_artifact_releases SET released_at=released_at-interval '2 seconds' WHERE released_at <= (SELECT released_at FROM fugue_platform_artifact_releases WHERE id=$1)", id)
				mustNoErr(t, err)
				pending, err := server.reconcilePendingProducedTraffic(ctx, producer, authority)
				mustNoErr(t, err)
				testkit.Require(t, pending, "lost pending publication")
				return read()
			}
			promote := func(parent model.PlatformArtifact, ack bool) model.PlatformArtifactRelease {
				t.Helper()
				current := advance(read().gray.ID)
				testkit.Equal(t, current.full.ArtifactID, parent.ID)
				if ack {
					reportServingProducerAPI(t, server, parent, current.full)
				}
				return current.full
			}
			verify := func(full model.PlatformArtifactRelease) {
				t.Helper()
				current := advance(full.ID)
				testkit.Equal(t, current.lkg.ArtifactID, full.ArtifactID)
				testkit.Equal(t, current.lkg.VerifiedByReleaseID, full.ID)
			}
			// The pinned baseline can itself still reference the independent Service.
			// Only exact recovery can serve it while a fresh publication is prepared.
			baseline := publishGray("baseline", revision.UpstreamURL, "c", true)
			verify(promote(baseline, true))
			candidate := publishGray("before-rebind", revision.UpstreamURL, "a", channel != "gray_missing_ack")
			pending := read().gray
			if strings.HasPrefix(channel, "full") {
				pending = promote(candidate, channel != "full_missing_ack")
			}
			// The caller cannot authorize early recovery with a reason string or
			// an inspection made before a concurrent update.
			reject := func(inspected model.PlatformArtifact) {
				t.Helper()
				current := read()
				req := model.PlatformArtifactRollbackRequest{ReleaseChannel: "full", ToGeneration: current.lkg.Generation, Reason: store.ErrReboundReleaseOrigin.Error()}
				_, _, _, _, err := state.RollbackReboundProducedTrafficContext(ctx, inspected, pending.ID, authority.ID, current.full.ID, baseline.ID, req, principal)
				testkit.Requiref(t, errors.Is(err, store.ErrConflict), "expected guarded rejection, got %v", err)
				testkit.Equal(t, read().full.ID, current.full.ID)
			}
			reject(candidate)
			if strings.HasSuffix(channel, "_missing_ack") {
				before := read()
				held := advance(pending.ID)
				testkit.Require(t, held.full.ID == before.full.ID && held.gray.ID == before.gray.ID && held.lkg.ArtifactID == baseline.ID, "missing ACK changed the verified baseline")
				empty, err := state.GetPlatformArtifactRelease(pending.ID)
				mustNoErr(t, err)
				testkit.Equal(t, empty.VerificationState, model.PlatformArtifactVerificationStateServingUnverified)
			}
			_, err := db.Exec("UPDATE fugue_app_releases SET service_name=$2,deployment_name=$3,upstream_url=$4 WHERE id=$1", revision.ID, canonical.ServiceName, canonical.DeploymentName, canonical.UpstreamURL)
			mustNoErr(t, err)
			wrong := candidate
			wrong.ContentHash = baseline.ContentHash
			reject(wrong)
			after := advance(pending.ID)
			failed, err := state.GetPlatformArtifactRelease(pending.ID)
			mustNoErr(t, err)
			testkit.Equal(t, failed.VerificationState, model.PlatformArtifactVerificationStateFailed)
			testkit.Equal(t, after.full.ArtifactID, baseline.ID)
			testkit.Require(t, after.full.ID != after.lkg.VerifiedByReleaseID && after.lkg.ArtifactID == baseline.ID, "expected unverified recovery of exact baseline")
			reportServingProducerAPI(t, server, baseline, after.full)
			verify(after.full)
			verify(promote(publishGray("after-rebind", canonical.UpstreamURL, "b", true), true))
		})
	}
}

func saveProducerFixture(t *testing.T, state *store.Store, kind, scope, gen string, value any) model.PlatformArtifact {
	t.Helper()
	raw := testkit.Must(json.Marshal(value))(t)
	var content map[string]any
	testkit.NoErr(t, json.Unmarshal(raw, &content))
	a := testkit.Must(state.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: kind, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: scope}, Generation: gen, Content: content}))(t)
	a = testkit.Must(state.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "test", Pass: true}}))(t)
	return a
}
func servingProducerInputs(input platformproducer.ProjectionPolicyInput, consumers []platformconfig.DNSConsumerIntent, save func(string, string, string, any) model.PlatformArtifact) (platformproducer.ProjectionPolicyInput, model.PlatformArtifact, platformproducer.Policy) {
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
	return input, source, p
}

func installHandoffProducer(t *testing.T, server *Server) (platformproducer.Policy, model.PlatformArtifactRelease) {
	t.Helper()
	state, principal := server.store, platformProducerPrincipal()
	input, consumers, _ := pinnedDNSFixture()
	_, _, p := servingProducerInputs(input, consumers, func(kind, scope, gen string, value any) model.PlatformArtifact {
		return saveProducerFixture(t, state, kind, scope, gen, value)
	})
	p.Serving.RolloutTimeoutSeconds = 600
	a := saveProducerFixture(t, state, model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, p.Generation, p)
	_, r, _, _, err := state.ReleasePlatformArtifact(a.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, principal)
	mustNoErr(t, err)
	return p, r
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
	producer, authority := installHandoffProducer(t, server)
	state, principal, ctx := server.store, platformProducerPrincipal(), t.Context()
	input.Intent.Generation, input.Policy.Generation = "import-era-intent", "import-era-policy"
	input.Intent.Routes[0].DeploymentGeneration = app.Status.LastOperationID
	input.Intent.Routes[1].Enabled = false // an unrelated explicit disable is not a readiness withdrawal
	input.RuntimeSnapshot.Releases[0].Status, input.RuntimeSnapshot.Releases[0].StatusReason = model.EdgeRouteStatusUnavailable, platformconfig.ManagedHandoffReleaseReason
	input.RuntimeSnapshot.Facts = map[string]any{"configuration_producer": map[string]any{"policy_release_id": authority.ID, "source_digest": "sha256:" + strings.Repeat("a", 64)}}
	compiled, err := platformconfig.Compile(input)
	mustNoErr(t, err)
	stored, err := server.materializePlatformCompilation(ctx, compiled, principal, nil)
	mustNoErr(t, err)
	parent := stored.ReleaseArtifact
	withdrawals, err := server.trafficWithdrawals(parent, full)
	testkit.Requiref(t, !(err != nil || len(withdrawals) != 1 || len(withdrawals[app.ID].paths) != 1), "expected only the readiness withdrawal, got %v: %v", withdrawals, err)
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
	mustNoErr(t, server.recheckTrafficWithdrawal(ctx, parent, full))
	b.Apps[0].Status.LastOperationID = "managed-deploy"
	b.Operations = []store.RouteBusinessOperation{{ID: "managed-deploy", AppID: app.ID, TenantID: app.TenantID, Type: model.OperationTypeDeploy, Status: model.OperationStatusRunning}}
	persistHandoffBusiness(t, db, b)
	before, err := server.producedTrafficState("global")
	mustNoErr(t, err)
	if err := server.stageProducedTraffic(ctx, producer, authority, parent); !errors.Is(err, errObsoleteWithdrawal) || !strings.Contains(err.Error(), "deployment generation changed") {
		t.Fatal("stale withdrawal was not rejected before publishing gray", err)
	}
	// Seed a gray previously admitted by the old producer, with no ACKs for
	// this fence and before GrayMinSeconds; recovery must not wait for either.
	_, gray, _, _, err := state.ReleasePlatformArtifact(parent.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "gray", CanaryRuleRef: producer.Serving.CanaryRuleRef}, principal)
	mustNoErr(t, err)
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
	testkit.Require(t, !(err != nil || after.full.ArtifactID != full.ID || after.full.ID == before.full.ID || after.gray.VerificationState != model.PlatformArtifactVerificationStateFailed || after.lkg.ArtifactID != full.ID), "recovery did not republish the exact verified previous full", err)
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

func TestCellProducerKeepsShadowOnlyForRetryableAdmission(t *testing.T) {
	now := time.Now().UTC()
	p := platformproducer.Policy{PublicationRole: platformconfig.PublicationRoleCellDNS, Serving: &platformproducer.ServingPolicy{RolloutTimeoutSeconds: 120}}
	for _, tc := range []struct {
		name, role, stage string
		age               time.Duration
		want              bool
	}{
		{"missing capability", p.PublicationRole, store.PlatformReleaseStageTrafficCapabilityPending, time.Minute, true},
		{"route capability", platformconfig.PublicationRoleCellRoutes, store.PlatformReleaseStageTrafficCapabilityPending, time.Minute, true},
		{"route expired", platformconfig.PublicationRoleCellRoutes, store.PlatformReleaseStageTrafficCapabilityPending, 2 * time.Minute, false},
		{"unrelated lock", platformconfig.PublicationRoleCellRoutes, store.PlatformReleaseStageDNSRoutingSourceBusy, time.Minute, false},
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
			testkit.Requiref(t, keepCellShadowForRetryableAdmission(policy, release, tc.stage, now) == tc.want, "incorrect shadow capture decision for %s", tc.name)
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
	config := ServerConfig{BundleSigningKey: "synthetic-serving-key", BundleSigningKeyID: "key"}
	server := NewServer(state, auth.New(state, ""), nil, config)
	if legacyRecovery {
		server.compilerInputOmitOriginal = false
	}
	deferNewInput, admissions, completions := false, 0, 0
	setDeferral := func(value bool) { deferNewInput = value }
	defer func() {
		testkit.Check(t, !(gated && !signedGate && (admissions == 0 || admissions != completions)), "capture completion handle did not cover all admitted work", admissions, completions)
	}()
	seedInventory := func() {
		if gated && !signedGate {
			server.testProducerCaptureAdmission = func(ctx context.Context, scope string, policy model.PlatformPublicationPrecondition) (func(context.Context) error, bool, error) {
				testkit.Require(t, !(scope != platformproducer.Scope || policy.ArtifactID == "" || policy.ContentHash == "" || policy.ReleaseID == "" || policy.FencingToken < 1), "capture gate lost exact signed authority")
				if deferNewInput {
					return nil, true, nil
				}
				admissions++
				return func(ctx context.Context) error {
					testkit.Require(t, ctx.Err() == nil, "capture finish inherited a canceled work context")
					completions++
					return nil
				}, false, nil
			}
		}
		server.clusterNodeInventoryCache = newClusterInventory(time.Hour, nil)
		server.clusterNodeInventoryCache.Set([]clusterNodeSnapshot{{node: model.ClusterNode{Name: "edge-a"}, labels: map[string]string{runtimepkg.EdgeRoleLabelKey: runtimepkg.NodeRoleLabelValue}}, {node: model.ClusterNode{Name: "dns-a"}, labels: map[string]string{runtimepkg.DNSRoleLabelKey: runtimepkg.NodeRoleLabelValue}}})
	}
	seedInventory()
	principal := platformProducerPrincipal()
	ctx := context.Background()
	save := func(kind, scope, gen string, value any) model.PlatformArtifact {
		return saveProducerFixture(t, state, kind, scope, gen, value)
	}
	input, consumers, nodes := pinnedDNSFixture()
	input, source, p := servingProducerInputs(input, consumers, save)
	activate := func() model.PlatformArtifactRelease {
		a := save(model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, p.Generation, p)
		_, r, _, _, err := state.ReleasePlatformArtifact(a.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, principal)
		mustNoErr(t, err)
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
				testkit.Require(t, !(err != nil || !found), err)
				at, id := time.Now().UTC().Add(-time.Second), model.NewID("finite")
				request := platformproducer.CaptureDeferralRequest{SchemaVersion: platformproducer.CaptureDeferralSchema, OperationID: id, RequestedAt: at, ExpiresAt: at.Add(20 * time.Minute), Authorities: []platformproducer.CaptureDeferralAuthority{{Scope: a.ScopeKey, Policy: model.PlatformPublicationPrecondition{ArtifactID: a.ID, ContentHash: a.ContentHash, ReleaseID: r.ID, FencingToken: r.FencingToken}}}}
				digest, _ := request.Digest()
				control = platformproducer.InputDeferral{SchemaVersion: platformproducer.InputDeferralSchema, Generation: id, Action: "defer", Request: request, RequestDigest: digest}
			} else {
				control.Action, control.Generation = "release", control.Request.OperationID+":release"
			}
			a := save(model.PlatformArtifactKindPolicySnapshot, platformproducer.InputDeferralScope, control.Generation, control)
			testkit.NoErr(t, testkit.Err4(state.ReleasePlatformArtifact(a.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow", IdempotencyKey: control.IdempotencyKey()}, principal)))
			deferNewInput = value
		}
	}
	testkit.NoErr(t, testkit.Err2(state.CreateEdgeNodeToken(model.EdgeNode{ID: "edge-a", EdgeGroupID: "edge-group-a", PublicIPv4: "8.8.8.8"})))
	testkit.NoErr(t, testkit.Err(state.UpdateDNSHeartbeat(nodes[0])))
	reconcile := func() {
		t.Helper()
		testkit.NoErr(t, testkit.Err(server.reconcilePlatformConfiguration(ctx)))
	}
	if gated {
		testkit.Require(t, server.producerCapture.Admission() == nil, "uninstalled durable bridge admitted work")
		canceled, cancel := context.WithCancel(ctx)
		_, err := server.reconcilePlatformConfigurationWithCapture(canceled, func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
			cancel()
			return platformIntentProjectionResponse{}, context.Canceled
		})
		cancel()
		testkit.Require(t, !(!errors.Is(err, context.Canceled) || !signedGate && (admissions != 1 || completions != 1)), "canceled capture did not finish through independent bounded exit", admissions, completions, err)
	}
	active := func(channel string) (model.PlatformArtifact, model.PlatformArtifactRelease) {
		t.Helper()
		a, r, found, err := state.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", channel)
		testkit.Require(t, !(err != nil || !found), "active", channel, err)
		return a, r
	}
	verify := func(r model.PlatformArtifactRelease, initial bool) {
		t.Helper()
		_, _, _, _, err := state.VerifyPlatformArtifactReleaseLKG(r.ID, model.PlatformArtifactVerifyLKGRequest{FencingToken: r.FencingToken, AllowInitialLKG: initial, Reason: "explicit bootstrap", Evidence: model.PlatformArtifactVerificationEvidence{ConsumerConvergence: true, LocalProbe: true, PlatformEvidence: true, WatchWindow: true, BaselineMonotonic: true, DatabaseRollbackCompatible: true, EvidenceRefs: []string{"synthetic-bootstrap"}}}, principal)
		mustNoErr(t, err)
	}
	db := openStoreTestSQL(t, path)
	edit := func(query string, args ...any) {
		t.Helper()
		result := testkit.Must(db.Exec(query, args...))(t)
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
	hostClaims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: "edge-host:test", Component: model.PlatformConsumerComponentEdgeWorker, NodeID: "edge-a", ScopeKey: "global", ArtifactKinds: []string{model.PlatformArtifactKindEdgeRouteBundle, model.PlatformArtifactKindCaddyRouteConfig}}
	if delayedShadow {
		if _, err := server.hostServingInputs(ctx, hostClaims, "edge-group-a", false); err == nil {
			t.Fatal("legacy reader received a candidate")
		}
		read, err := server.hostServingInputs(ctx, hostClaims, "edge-group-a", true)
		if err != nil || read.Binding == nil || read.Binding.ReleaseID != shadow.ID || read.Binding.ReleaseChannel != "shadow" || read.Route.Assignment.ArtifactReleaseID != read.TLS.Assignment.ArtifactReleaseID {
			t.Fatal("unassigned physical reader did not receive the signed candidate pair", err)
		}
	}
	report(first, shadow)
	_, gray, _, _, err := state.ReleasePlatformArtifact(first.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "gray", CanaryRuleRef: "cohort=complete"}, principal)
	mustNoErr(t, err)
	report(first, gray)
	verify(gray, true)
	_, full, _, _, err := state.ReleasePlatformArtifact(first.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "full"}, principal)
	mustNoErr(t, err)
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
		read, err := server.hostServingInputs(ctx, hostClaims, "edge-group-a", true)
		if err != nil || read.Binding == nil || read.Binding.ReleaseID != full.ID || read.Binding.ReleaseChannel != "full" {
			t.Fatal("shadow replaced a live serving assignment", err)
		}
		// Global DNS still reports its serving assignment while Edge preflights.
		report(first, full)
		report(waiting, selected)
		testkit.NoErr(t, testkit.Err(server.reconcilePlatformConfigurationWithCapture(ctx, func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
			t.Fatal("arriving shadow evidence was superseded by a new capture")
			return platformIntentProjectionResponse{}, errors.New("unexpected recapture")
		})))
		_, resumed := active("gray")
		testkit.Require(t, resumed.ArtifactID == waiting.ID, "shadow was replaced instead of resumed")
	} else {
		reconcile()
	}
	candidate, nextGray := active("gray")
	_, shadow = active("shadow")
	testkit.Require(t, nextGray.ArtifactID != first.ID, "new source not staged")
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
		testkit.Require(t, !(release.ID != authority.ID || !hostedpaths.CaptureAllowed(platformproducer.Scope, policy)), "host work borrowed another producer")
		hostWakeups++
	})
	testkit.Require(t, refreshErr == nil, refreshErr)
	testkit.Require(t, hostWakeups == 1, "pending gray suppressed the independent host wakeup")
	if dynamic {
		testkit.Require(t, len(beforeAttempts) != 0, "fixture has no dynamic observation job")
		for key, before := range beforeAttempts {
			testkit.Require(t, server.dynamicQuality.Attempt(key).At.After(before), "pending publication stopped observation refresh", key)
		}
		changed := p
		changed.DNSPolicyDigest = "sha256:untrusted"
		testkit.Require(t, server.refreshPendingProducerQuality(ctx, changed) != nil, "quality refresh accepted a different pinned policy digest")
		single := *p.Serving
		single.SinglePublication = true
		changed = p
		changed.Serving = &single
		mustNoErr(t, server.refreshPendingProducerQuality(ctx, changed))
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
	testkit.Require(t, !(err != nil || pendingShadow.ID != shadow.ID || pendingGray.ID != nextGray.ID || pendingFull.ID != full.ID || unchangedLKG == nil || unchangedLKG.ArtifactID != first.ID), "quality refresh changed publication or LKG", err)
	age(full.ID, 10)
	age(shadow.ID, 5)
	age(nextGray.ID, 2)
	reconcile()
	_, unchanged := active("full")
	testkit.Require(t, unchanged.ID == full.ID, "shadow facts promoted full")
	report(candidate, nextGray)
	server = NewServer(state, auth.New(state, ""), nil, config)
	if legacyRecovery {
		server.compilerInputOmitOriginal = false
	}
	seedInventory()
	assertProducerRejectsRetiredDNSBackend(t, server, path, authority)
	reconcile()
	_, nextFull := active("full")
	testkit.Require(t, nextFull.ArtifactID == candidate.ID, "restart lost gray cursor")
	baselineProjection := platformIntentProjectionResponse{Intent: platformconfig.PlatformIntent{Scope: "global"}}
	mustNoErr(t, server.preservePublishedDynamicOrder(&baselineProjection, nil))
	stillPending, pendingErr := state.GetPlatformArtifactRelease(nextFull.ID)
	testkit.Require(t, !(pendingErr != nil || stillPending.VerificationState == model.PlatformArtifactVerificationStateVerified), "quality capture changed pending publication authority", stillPending, pendingErr)
	age(nextFull.ID, 2)
	reconcile()
	lkg, err := state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
	testkit.Require(t, !(err != nil || lkg.ArtifactID != first.ID), "old gray facts verified full", err)
	previousLKG := lkg
	report(candidate, nextFull)
	assertProducerRejectsRetiredDNSBackend(t, server, path, authority)
	reconcile()
	lkg, err = state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
	testkit.Require(t, !(err != nil || lkg.ArtifactID != candidate.ID), "full was not verified", err)
	assertDiscoverySelectionChange(t, server, previousLKG)
	if gated {
		// With no pending safety work, the same gate now refuses the actual
		// new-input boundary. Pending progression above crossed a server restart
		// and refreshed the real no-new-input observation queue despite it.
		before, priorCompletions := admissions, completions
		testkit.NoErr(t, testkit.Err(server.reconcilePlatformConfigurationWithCapture(ctx, func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
			t.Fatal("deferred producer entered new input capture")
			return platformIntentProjectionResponse{}, errors.New("unexpected capture")
		})))
		_, sameShadow := active("shadow")
		_, sameFull := active("full")
		testkit.Require(t, !(admissions != before || completions != priorCompletions || sameShadow.ID != shadow.ID || sameFull.ID != nextFull.ID), "deferral changed a publication or admitted new input")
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
	testkit.Require(t, badFull.ArtifactID == failed.ID, "refresh did not promote")
	age(badGray.ID, 120)
	age(badFull.ID, 61)
	invalid, err := state.ValidatePlatformArtifact(failed.ID, []model.PlatformArtifactValidationResult{{Name: "failed candidate validation", Pass: false}})
	mustNoErr(t, err)
	testkit.WantErr(t, testkit.Err(server.preparePlatformReleaseSetConsumers(ctx, principal, invalid, badFull)), "invalid parent unexpectedly prepared")
	reconcile()
	_, recovered := active("full")
	testkit.Require(t, !(recovered.ArtifactID != candidate.ID || recovered.ID == nextFull.ID), "failed full was not recovered")
	blocked, err := server.producedSourcePreviouslyFailed("global", authority.ID, failed.Metadata[platformproducer.SourceDigestMetadata])
	testkit.Require(t, !(err != nil || !blocked), "failed source not blocked", err)
	// Invalid failed shadow should not prevent a later changed policy from
	// recovering; the same authority/source stays frozen without another rollout.
	reconcile()
	_, still := active("gray")
	testkit.Require(t, still.ID == badGray.ID, "same source retried")
	_, pendingRecovery := active("full")
	testkit.Require(t, pendingRecovery.VerificationState == model.PlatformArtifactVerificationStateServingUnverified, "historical baseline facts verified a new recovery fence")
	if expiredRecovery {
		captureChangedInput := func(ctx context.Context, principal model.Principal) (platformIntentProjectionResponse, error) {
			projection, err := server.capturePlatformIntentForProducer(ctx, principal, p)
			if err != nil {
				return projection, err
			}
			projection.Intent.Routes = append(projection.Intent.Routes, platformconfig.RouteIntent{Hostname: "new.example.test", UpstreamURL: "http://origin:8080", Enabled: true})
			projection.Intent = platformconfig.NormalizePlatformIntent(projection.Intent)
			projection.Intent.Generation, err = platformconfig.PlatformIntentGeneration(projection.Intent)
			projection.RuntimeSnapshot.IntentGeneration = projection.Intent.Generation
			return projection, err
		}
		captureCalls := 0
		check := func() {
			t.Helper()
			testkit.NoErr(t, testkit.Err(server.reconcilePlatformConfigurationWithCapture(ctx, func(ctx context.Context, principal model.Principal) (platformIntentProjectionResponse, error) {
				captureCalls++
				return captureChangedInput(ctx, principal)
			})))
		}
		check()
		testkit.Require(t, captureCalls == 0, "changed input interrupted the recovery verification window")
		age(recovered.ID, 61)
		reconcile()
		_, unchanged := active("gray")
		testkit.Require(t, unchanged.ID == badGray.ID, "expired recovery allowed the failed source to be retried")
		server = NewServer(state, auth.New(state, ""), nil, config)
		seedInventory()
		check()
		repair, fresh := active("gray")
		_, pending := active("full")
		verified, err := state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
		testkit.Require(t, !(captureCalls != 1 || fresh.ID == badGray.ID || repair.Metadata[platformproducer.PolicyReleaseMetadata] != authority.ID || repair.Metadata["compiler_version"] != platformconfig.CompactOnlyInputCompilerVersion), "changed current-compiler input remained blocked on exact same-authority recovery")
		testkit.Require(t, !(err != nil || pending.ID != recovered.ID || pending.VerificationState != model.PlatformArtifactVerificationStateServingUnverified || verified == nil || verified.VerifiedByReleaseID != nextFull.ID), "staging changed traffic or fabricated LKG evidence", err)
		_, repairShadow := active("shadow")
		age(repairShadow.ID, 5)
		age(fresh.ID, 2)
		reconcile()
		_, noGrayProof := active("full")
		testkit.Require(t, noGrayProof.ID == recovered.ID, "successor bypassed the gray convergence gate")
		report(repair, fresh)
		reconcile()
		_, promoted := active("full")
		testkit.Require(t, !(promoted.ArtifactID != repair.ID || promoted.VerificationState != model.PlatformArtifactVerificationStateServingUnverified), "fresh gray evidence did not advance the successor")
		age(promoted.ID, 2)
		report(repair, promoted)
		reconcile()
		verified, err = state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
		testkit.Require(t, !(err != nil || verified == nil || verified.VerifiedByReleaseID != promoted.ID), "successor did not become LKG with fresh full evidence", err)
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
		testkit.Require(t, !(fresh.ID == badGray.ID || repair.Metadata[platformproducer.PolicyReleaseMetadata] != repairAuthority.ID), "new authority remained blocked on unavailable recovery")
		testkit.Require(t, !(legacyRecovery && (repair.Metadata["compiler_version"] != platformconfig.CompactOnlyInputCompilerVersion || candidate.Metadata["compiler_version"] == platformconfig.CompactOnlyInputCompilerVersion)), "fixture did not replace a legacy rollback with actual v38 compilation")
		_, repairShadow := active("shadow")
		age(repairShadow.ID, 5)
		age(fresh.ID, 2)
		reconcile()
		_, pending := active("full")
		unchangedLKG, err := state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
		testkit.Require(t, !(err != nil || pending.ID != recovered.ID || pending.VerificationState != model.PlatformArtifactVerificationStateServingUnverified || unchangedLKG.VerifiedByReleaseID == recovered.ID), "repair fabricated recovery evidence or promoted without fresh gray ACK", err)
		report(repair, fresh)
		reconcile()
		_, repairedFull := active("full")
		testkit.Require(t, !(repairedFull.ArtifactID != repair.ID || repairedFull.ID == recovered.ID), "fresh gray evidence did not advance repair")
		return
	}
	report(candidate, recovered)
	// The durable publication cursor survives restart and can finish after the
	// failed candidate's rollout deadline, but only with the recovery's facts.
	server = NewServer(state, auth.New(state, ""), nil, config)
	seedInventory()
	reconcile()
	_, verifiedRecovery := active("full")
	testkit.Require(t, !(verifiedRecovery.ID != recovered.ID || verifiedRecovery.VerificationState != model.PlatformArtifactVerificationStateVerified), "recovery publication remained unverified", verifiedRecovery.VerificationState)
	lkg, err = state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
	testkit.Require(t, !(err != nil || lkg == nil || lkg.VerifiedByReleaseID != recovered.ID), "recovery LKG was not bound to the new publication", err)
	p.Generation = "producer-three"
	activate()
	setDeferral(false)
	reconcile()
	_, fresh := active("gray")
	testkit.Require(t, fresh.ID != badGray.ID, "new authority remained blocked")
}

func reportServingProducerAPI(t *testing.T, s *Server, parent model.PlatformArtifact, r model.PlatformArtifactRelease) {
	t.Helper()
	sets, err := s.preparePlatformReleaseSetConsumers(context.Background(), platformProducerPrincipal(), parent, r)
	mustNoErr(t, err)
	for _, set := range sets {
		child, err := s.store.GetPlatformArtifactByIdentity(set.ArtifactKind, set.ScopeKey, set.ExpectedGeneration)
		mustNoErr(t, err)
		// Edge preflight uses its own cursor and must not overwrite serving
		// evidence. Global DNS stages only when it has no serving assignment.
		shadowEdge := r.ReleaseChannel == "shadow" && (set.ArtifactKind == model.PlatformArtifactKindEdgeRouteBundle || set.ArtifactKind == model.PlatformArtifactKindCaddyRouteConfig)
		list := s.store.ListPlatformConsumers
		if shadowEdge {
			list = s.store.ListPlatformShadowConsumers
		}
		previous, err := list(child.ArtifactKind, set.ScopeKey)
		mustNoErr(t, err)
		byID := make(map[string]model.PlatformConsumerInstance, len(previous))
		for _, old := range previous {
			byID[old.ConsumerID] = old
		}
		for _, member := range platformcontrol.ProjectExpectedConsumerOwners(set).Consumers {
			old := byID[member.ConsumerID]
			if r.ReleaseChannel == "shadow" && member.Component == model.PlatformConsumerComponentDNSServer && set.ScopeKey == "global" && old.ActualGeneration != "" {
				continue
			}
			seq := old.Sequence + 1
			now := time.Now().UTC()
			keys := platformcontrol.PlatformComponentIdentityKeyring{ActiveKeyID: "key", Keys: map[string]string{"key": "synthetic-producer-identity"}}
			claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: "test", Component: member.Component, NodeID: member.NodeID, AuthorityID: member.AuthorityID, ScopeKey: "global", ArtifactKinds: []string{child.ArtifactKind}}
			if member.Component == model.PlatformConsumerComponentDNSServer && member.AuthorityID != "" {
				claims.CredentialID = "kubernetes:test-system:dns-account:fixture-pod"
			}
			token, err := platformcontrol.IssuePlatformComponentIdentity(keys, claims, now, time.Minute)
			mustNoErr(t, err)
			claims, err = platformcontrol.ParsePlatformComponentIdentity(keys, token, now)
			mustNoErr(t, err)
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
			mustNoErr(t, err)
			if shadowEdge {
				_, err = s.store.AcceptPlatformShadowConsumerHeartbeat(claims, h, now, trustedHeartbeatAuditTestKeyring())
			} else {
				_, err = s.store.AcceptTrustedPlatformConsumerHeartbeat(claims, set.ID, h, now, platformcontrol.PlatformConsumerHeartbeatValidationPolicy{})
			}
			if err != nil {
				t.Fatalf("accept %s %s consumer report for %s: %v", member.Component, set.ArtifactKind, r.ReleaseChannel, err)
			}
		}
	}
}
