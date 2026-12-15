package api

import (
	"context"
	"database/sql"
	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformproducer"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
	"k8s.io/utils/ptr"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestLiveDNSConvergenceRejectsHistoricalBackendWithoutChangingFacts(t *testing.T) {
	const fixture = "live-dns-convergence"
	state := newStoreTestDatabase(t, fixture)
	s := NewServer(state, auth.New(state, "backend-admin"), nil, ServerConfig{BundleSigningKey: "synthetic-convergence", BundleSigningKeyID: "key"})
	f := newDNSBackendFixture(t)
	testkit.NoErr(t, testkit.Err(state.UpdateDNSHeartbeat(model.DNSNode{ID: f.claims.NodeID, EdgeGroupID: "edge-group-a", Zone: "example.test", PublicIPv4: "8.8.8.8"})))
	seedVerifiedDNSDelegationFixture(t, s, "example.test", platformconfig.RouteIntent{Hostname: "app.example.test", UpstreamURL: "http://origin:8080", Enabled: true})
	s.clusterNodeInventoryCache = newClusterInventory(time.Hour, nil)
	s.clusterNodeInventoryCache.Set([]clusterNodeSnapshot{{node: model.ClusterNode{Name: f.claims.NodeID}, labels: map[string]string{runtimepkg.DNSRoleLabelKey: runtimepkg.NodeRoleLabelValue}}, {node: model.ClusterNode{Name: "delegation-edge-0"}, labels: map[string]string{runtimepkg.EdgeRoleLabelKey: runtimepkg.NodeRoleLabelValue}}})
	parent, release, found, err := state.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "gray")
	testkit.Require(t, !(err != nil || !found), err)
	sets, err := s.currentReleaseSetExpectations(parent)
	mustNoErr(t, err)
	var set model.PlatformExpectedConsumerSet
	for _, item := range sets {
		if item.ArtifactKind == model.PlatformArtifactKindDNSAnswerBundle {
			set = item
		}
	}
	child, err := state.GetPlatformArtifactByIdentity(set.ArtifactKind, set.ScopeKey, set.ExpectedGeneration)
	mustNoErr(t, err)
	now := time.Now().UTC()
	ring := platformcontrol.PlatformComponentIdentityKeyring{ActiveKeyID: "test", Keys: map[string]string{"test": "synthetic-identity"}}
	token, err := platformcontrol.IssuePlatformComponentIdentity(ring, f.claims, now, time.Minute)
	mustNoErr(t, err)
	claims, err := platformcontrol.ParsePlatformComponentIdentity(ring, token, now)
	mustNoErr(t, err)
	h := trustedPlatformHeartbeatRequest(t, claims, set, now, 20, child.GenerationSequence, release.FencingToken, "current-pod-receipt-nonce")
	h.LKGGeneration = child.Generation
	h.CompatibilityCapabilities = []string{platformcontrol.TrafficReleaseCapabilityV1}
	h.EvidenceHash, _ = platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(h)
	testkit.NoErr(t, testkit.Err(state.AcceptTrustedPlatformConsumerHeartbeat(claims, set.ID, h, now, platformcontrol.PlatformConsumerHeartbeatValidationPolicy{})))
	f.install(t, s)
	consumers, err := state.ListPlatformConsumers(set.ArtifactKind, set.ScopeKey)
	mustNoErr(t, err)
	binding := s.platformConvergenceBinding(set)
	dispatchBinding := &model.TrafficReleaseBinding{ReleaseID: release.ID, ReleaseSetID: parent.ID, ReleaseChannel: release.ReleaseChannel, FencingToken: release.FencingToken}
	checkDispatch := func(want bool) {
		t.Helper()
		got, err := s.routeDNSConverged(t.Context(), set.ID, dispatchBinding, child, newConsumerArtifactReader(state.GetPlatformArtifactReadOnly))
		if err != nil || got != want {
			t.Fatalf("DNS handoff authorization = %v, want %v, error %v", got, want, err)
		}
	}
	checkDispatch(true)
	dispatchBinding.FencingToken++
	if ok, err := s.routeDNSConverged(t.Context(), set.ID, dispatchBinding, child, state.GetPlatformArtifactReadOnly); ok || err == nil {
		t.Fatal("wrong gray fence authorized handoff")
	}
	dispatchBinding.FencingToken--
	if got := s.evaluateLiveConsumerConvergence(context.Background(), set, consumers, binding); !got.Pass {
		t.Fatal(got)
	}
	db := openStoreTestSQL(t, fixture)
	before := convergenceStoreFacts(t, db)
	baseline := *f.slices.DeepCopy()
	for _, scenario := range []string{"replaced", "unready", "unavailable", "canceled"} {
		t.Run(scenario, func(t *testing.T) {
			f.slices = *baseline.DeepCopy()
			f.failPath = ""
			ctx := context.Background()
			reason, wantState := "dns_public_backend_mismatch", model.InvariantEvidenceStateFail
			switch scenario {
			case "replaced":
				f.slices.Items[0].Endpoints[0].TargetRef.UID = "replacement-pod"
			case "unready":
				f.slices.Items[0].Endpoints[0].Conditions.Ready = ptr.To(false)
			case "unavailable":
				f.failPath = "/endpointslices"
				reason, wantState = "dns_public_backend_unavailable", model.InvariantEvidenceStateUnknown
			case "canceled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
				reason, wantState = "dns_public_backend_unavailable", model.InvariantEvidenceStateUnknown
			}
			// Same exact stored receipt is still fresh and valid for the release.
			if got := platformcontrol.EvaluateConsumerConvergence(set, consumers, time.Now(), binding); !got.Pass {
				t.Fatal("fixture no longer has a fresh positive receipt", got)
			}
			got := s.evaluateLiveConsumerConvergence(ctx, set, consumers, binding)
			testkit.Require(t, !(got.Pass || got.State != wantState || got.RequiredObserved != 1 || got.RequiredPassing != 0 || len(got.Assessments) != 1 || !strings.Contains(strings.Join(got.Assessments[0].Reasons, ","), reason)), got)
			testkit.Require(t, reflect.DeepEqual(got.Assessments[0].Observed, &consumers[0]), "live assessment rewrote original evidence")
			if scenario != "canceled" {
				checkDispatch(false)
				response := performJSONRequest(t, s, "GET", "/v1/admin/platform-state/convergence?release_set_id="+parent.ID+"&artifact_kind=dns_answer_bundle", "backend-admin", nil)
				testkit.Require(t, !(response.Code != 200 || !strings.Contains(response.Body.String(), reason)), response.Code, response.Body.String())
				_, healthy, err := s.publishedRouteDiagnostics(ctx, "edge-group-a")
				testkit.Require(t, !(err != nil || healthy["edge-group-a"]), "route diagnostics accepted historical backend", healthy, err)
				testkit.WantErr(t, testkit.Err(s.inspectPublishedTrafficArtifacts(ctx, "example.test", map[string]string{f.claims.NodeID: "edge-group-a"})), "traffic diagnostics accepted historical backend")
				mustJSONRequest(t, s, "POST", "/v1/admin/artifacts/"+parent.ID+"/release", "backend-admin", model.PlatformArtifactReleaseRequest{ReleaseChannel: "full", Reason: "must retain baseline"}, http.StatusConflict)
				mustJSONRequest(t, s, "POST", "/v1/admin/artifact-releases/"+release.ID+"/verify-lkg", "backend-admin", platformArtifactVerifyLKGHTTPRequest{FencingToken: release.FencingToken, Reason: "must retain LKG", AllowInitialLKG: true, Evidence: passingPlatformVerificationEvidenceHTTPRequest()}, http.StatusConflict)
			}
			for table, after := range convergenceStoreFacts(t, db) {
				testkit.Require(t, before[table] == after, "convergence changed persistent facts in", table)
			}
		})
	}
	f.slices = baseline
	f.failPath = ""
	if got := s.evaluateLiveConsumerConvergence(context.Background(), set, consumers, binding); !got.Pass {
		t.Fatal("recovered observation remained cached as failed", got)
	}
	full := mustJSONRequest(t, s, "POST", "/v1/admin/artifacts/"+parent.ID+"/release", "backend-admin", model.PlatformArtifactReleaseRequest{ReleaseChannel: "full", Reason: "current backend passed"}, http.StatusOK)
	var promoted model.PlatformArtifactReleaseResponse
	mustDecodeJSON(t, full, &promoted)
	reportServingProducerAPI(t, s, parent, promoted.Release)
	currentSets := testkit.Must(s.currentReleaseSetExpectations(parent))(t)
	for _, current := range currentSets {
		if current.ArtifactKind != model.PlatformArtifactKindDNSAnswerBundle {
			continue
		}
		at := time.Now().UTC()
		h := trustedPlatformHeartbeatRequest(t, claims, current, at, 40, child.GenerationSequence, promoted.Release.FencingToken, "current-full-backend-nonce")
		h.LKGGeneration = child.Generation
		h.CompatibilityCapabilities = []string{platformcontrol.TrafficReleaseCapabilityV1}
		h.EvidenceHash, _ = platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(h)
		testkit.NoErr(t, testkit.Err(state.AcceptTrustedPlatformConsumerHeartbeat(claims, current.ID, h, at, platformcontrol.PlatformConsumerHeartbeatValidationPolicy{})))
	}
	verifyPlatformArtifactReleaseAPI(t, s, "backend-admin", promoted.Release, false)
	// A matching backend cannot renew an old heartbeat while metadata is read.
	set.Consumers[0].HeartbeatFreshnessSeconds = 1
	consumers[0].LastHeartbeatAt = time.Now().Add(-800 * time.Millisecond)
	f.podListDelay = 400 * time.Millisecond
	if got := s.evaluateLiveConsumerConvergence(context.Background(), set, consumers, binding); got.Pass || got.State != model.InvariantEvidenceStateStale {
		t.Fatal("lookup extended heartbeat freshness", got)
	}
}

func convergenceStoreFacts(t *testing.T, db *sql.DB) map[string]string {
	t.Helper()
	facts := make(map[string]string)
	for _, table := range []string{"fugue_platform_artifacts", "fugue_platform_artifact_releases", "fugue_platform_release_lanes", "fugue_platform_release_messages", "fugue_platform_lkg_snapshots", "fugue_platform_lkg_snapshot_history", "fugue_platform_consumer_instances", "fugue_platform_expected_consumer_sets", "fugue_dns_nodes", "fugue_audit_events", "fugue_platform_input_manifests", "fugue_platform_input_hot_chunks"} {
		var value string
		mustNoErr(t, db.QueryRow(`SELECT coalesce(jsonb_agg(to_jsonb(f) ORDER BY to_jsonb(f)), '[]')::text FROM `+table+` f`).Scan(&value))
		facts[table] = value
	}
	return facts
}

// Used in the actual producer state-machine regression, at gray->full and at
// full->verified. Only a disposable fixture's credential is changed; original
// artifact lineage, fresh apply/probe evidence and producer policy remain valid.
func assertProducerRejectsRetiredDNSBackend(t *testing.T, s *Server, fixture string, policyAuthority model.PlatformArtifactRelease) {
	t.Helper()
	db := openStoreTestSQL(t, fixture)
	rows := testkit.Must(db.Query(`SELECT id, credential_id FROM fugue_platform_consumer_instances WHERE component=$1`, model.PlatformConsumerComponentDNSServer))(t)
	defer rows.Close()
	credentials := make(map[string]string)
	for rows.Next() {
		var id, credential string
		mustNoErr(t, rows.Scan(&id, &credential))
		credentials[id] = credential
	}
	mustNoErr(t, rows.Err())
	testkit.Require(t, len(credentials) != 0, "missing stored DNS consumer evidence")
	f := newDNSBackendFixture(t)
	f.claims.NodeID = "dns-a"
	f.pod.Spec.NodeName = "dns-a"
	f.node.Name = "dns-a"
	f.slices.Items[0].Endpoints = nil
	factory, namespace := s.newClusterNodeClient, s.controlPlaneNamespace
	f.install(t, s)
	defer func() {
		s.newClusterNodeClient = factory
		s.controlPlaneNamespace = namespace
		for id, credential := range credentials {
			testkit.CheckNoErr(t, testkit.Err(db.Exec(`UPDATE fugue_platform_consumer_instances SET credential_id=$2 WHERE id=$1`, id, credential)))
		}
	}()
	testkit.NoErr(t, testkit.Err(db.Exec(`UPDATE fugue_platform_consumer_instances SET credential_id=$2 WHERE component=$1`, model.PlatformConsumerComponentDNSServer, f.claims.CredentialID)))
	before := convergenceStoreFacts(t, db)
	policyArtifact := testkit.Must(s.store.GetPlatformArtifact(policyAuthority.ArtifactID))(t)
	policy := testkit.Must(platformproducer.Decode(policyArtifact))(t)
	if handled, err := s.reconcilePendingProducedTraffic(context.Background(), policy, policyAuthority); err != nil || !handled {
		t.Fatal(handled, err)
	}
	after := convergenceStoreFacts(t, db)
	testkit.Require(t, !(before["fugue_platform_artifact_releases"] != after["fugue_platform_artifact_releases"] || before["fugue_platform_lkg_snapshots"] != after["fugue_platform_lkg_snapshots"]), "producer advanced with retired DNS backend")
}
