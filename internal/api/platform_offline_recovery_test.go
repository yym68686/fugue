package api

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/materialization"
	"fugue/internal/platformproducer/offlinerecovery"
	"fugue/internal/routeprobe"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func offlineRecoveryFixture(t *testing.T) (*Server, platformproducer.Policy, platformproducer.OfflineEdge, platformproducer.ProjectionPolicyInput) {
	t.Helper()
	state, s, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	create := func(kind, generation string, value any) model.PlatformArtifact {
		raw := testkit.Must(json.Marshal(value))(t)
		var content map[string]any
		testkit.NoErr(t, json.Unmarshal(raw, &content))
		a := testkit.Must(state.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: kind, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: "global"}, Generation: generation, Content: content}))(t)
		a = testkit.Must(state.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "fixture", Pass: true}}))(t)
		return a
	}
	input, consumers, _ := pinnedDNSFixture()
	_, _, strategy, _ := directQueryFixture()
	input.DNSQueryPolicy = &strategy
	input.DNSPlacementMode = platformconfig.DNSPlacementConsumerReadiness
	hold := platformproducer.OfflineEdge{EdgeID: "edge-a", EdgeGroupID: "edge-group-a", PublicIPv4: "1.1.1.1", Reason: "quota_exhausted", Recovery: &platformproducer.OfflineEdgeRecoveryPolicy{Hostname: "api.example.test", Path: "/", ProbeIntervalSeconds: 300, ProbeTimeoutSeconds: 5, SuccessThreshold: 3, FailureThreshold: 1, FreshnessSeconds: 1800}}
	input.OfflineEdges = []platformproducer.OfflineEdge{hold}
	static := create(model.PlatformArtifactKindPlatformIntent, "static", platformconfig.PlatformIntent{SchemaVersion: platformconfig.SchemaVersion, Scope: "global", Generation: "static", DNSConsumers: consumers, Routes: []platformconfig.RouteIntent{{Hostname: hold.Recovery.Hostname, Kind: model.EdgeRouteKindPlatform, UpstreamURL: "http://127.0.0.1:8080", RoutePolicy: model.EdgeRoutePolicyEnabled, Enabled: true}}})
	source := create(model.PlatformArtifactKindPolicySnapshot, input.Generation, input)
	testkit.NoErr(t, testkit.Err2(state.UpdateEdgeHeartbeat(model.EdgeNode{ID: hold.EdgeID, EdgeGroupID: hold.EdgeGroupID, PublicIPv4: hold.PublicIPv4, Healthy: true, Status: model.EdgeHealthHealthy})))
	return s, platformproducer.Policy{TargetScope: "global", StaticIntentArtifactID: static.ID, StaticIntentDigest: static.ContentHash, DNSPolicyArtifactID: source.ID, DNSPolicyDigest: source.ContentHash}, hold, input
}

func TestOfflineRecoveryProjectionVerifiesPinnedInputsAndRejectsReplay(t *testing.T) {
	s, policy, hold, _ := offlineRecoveryFixture(t)
	policy.SchemaVersion = platformproducer.Schema
	policy.Generation = "policy-v1"
	policy.Mode = "shadow"
	policy.InputSource = "business-static-intent"
	policy.IntervalSeconds, policy.RefreshSeconds = 30, 120
	body, err := json.Marshal(policy)
	mustNoErr(t, err)
	var content map[string]any
	mustNoErr(t, json.Unmarshal(body, &content))
	gate, err := s.store.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: platformproducer.Scope}, Generation: policy.Generation, Content: content})
	mustNoErr(t, err)
	gate, err = s.store.ValidatePlatformArtifact(gate.ID, []model.PlatformArtifactValidationResult{{Name: "fixture", Pass: true}})
	mustNoErr(t, err)
	dns, err := s.store.GetPlatformArtifact(policy.DNSPolicyArtifactID)
	mustNoErr(t, err)
	static, err := s.store.GetPlatformArtifact(policy.StaticIntentArtifactID)
	mustNoErr(t, err)
	release := model.PlatformArtifactRelease{ID: "fixture-release", ArtifactID: gate.ID, ArtifactKind: gate.ArtifactKind, ScopeKey: gate.ScopeKey, Generation: gate.Generation, ReleaseChannel: "shadow", Status: model.PlatformArtifactReleaseStatusActive, Version: 4, FencingToken: 6}
	current := offlinerecovery.ReleaseBinding{ReleaseID: release.ID, ReleaseVersion: release.Version, ReleaseFence: release.FencingToken, PolicyID: gate.ID, PolicyDigest: gate.ContentHash, DNSPolicyDigest: dns.ContentHash, StaticIntentDigest: static.ContentHash}
	public, private, err := ed25519.GenerateKey(nil)
	mustNoErr(t, err)
	now := time.Now().UTC()
	verifyArtifact := s.offlineRecoveryReconciler().VerifyArtifact
	raw, signature, err := offlinerecovery.SignRouteProjection(private, now, release, gate, dns, static, verifyArtifact)
	mustNoErr(t, err)
	got, err := offlinerecovery.VerifyRouteProjection(public, now, current, raw, signature)
	testkit.Requiref(t, !(err != nil || len(got.RouteHolds) != 1 || platformproducer.OfflineRecoveryDigest(got.RouteHolds[0]) != platformproducer.OfflineRecoveryDigest(hold)), "Guardian projection differs from API inputs: %+v, %v", got, err)
	testkit.Requiref(t, !(len(got.RouteKeys) != 1 || got.RouteKeys[0] != platformproducer.OfflineRecoveryDigest(hold)), "Guardian checkpoint scope differs from API inputs: %v", got.RouteKeys)
	baselineReconciler := s.offlineRecoveryReconciler()
	baselineReconciler.ExternalCapacity = true
	baselineReconciler.Checkpoints = nil
	baseline, err := baselineReconciler.PreviewAPIRoutes(t.Context(), policy, now, func(_ context.Context, key string) ([]byte, error) {
		testkit.Require(t, key == platformproducer.OfflineRecoveryKey(hold), "unexpected checkpoint read")
		return json.Marshal(platformproducer.OfflineRecoveryObservation{LastAttempt: now.Add(-5 * time.Minute)})
	})
	preview, previewErr := offlinerecovery.PreviewVerifiedRoutes(t.Context(), now, got.RouteHolds, func(context.Context, string) (time.Time, error) { return now.Add(-5 * time.Minute), nil })
	testkit.Requiref(t, !(err != nil || previewErr != nil || preview.Due != 1 || baseline != preview), "API and Guardian schedule differ: %+v/%v vs %+v/%v", baseline, err, preview, previewErr)
	_, err = baselineReconciler.PreviewAPIRoutes(t.Context(), policy, now, func(context.Context, string) ([]byte, error) { return []byte(`{"last_attempt":"bad"}`), nil })
	testkit.Require(t, err != nil, "accepted a corrupt API checkpoint as usable evidence")
	baselineReconciler.ExternalCapacity = false
	_, err = baselineReconciler.PreviewAPIRoutes(t.Context(), policy, now, func(context.Context, string) ([]byte, error) {
		t.Fatal("must not read checkpoints if capacity is still bundled")
		return nil, nil
	})
	testkit.Require(t, err != nil, "compared a scheduler still sharing its budget with capacity work")
	testkit.Require(t, !strings.Contains(string(raw), "127.0.0.1"), "projected a static route origin")
	superseded := current
	superseded.ReleaseFence++
	testkit.WantErr(t, testkit.Err(offlinerecovery.VerifyRouteProjection(public, now, superseded, raw, signature)), "replayed a signed projection after its release was superseded")
	testkit.WantErr(t, testkit.Err(offlinerecovery.VerifyRouteProjection(public, now.Add(-time.Second), current, raw, signature)), "accepted a projection from the future")
	testkit.NoErr(t, testkit.Err(offlinerecovery.VerifyRouteProjection(public, now.Add(time.Hour), current, raw, signature)), "unchanged active intent must not depend on a signer heartbeat")
	raw[1] ^= 1
	testkit.WantErr(t, testkit.Err(offlinerecovery.VerifyRouteProjection(public, now, current, raw, signature)), "accepted tampered scheduling input")
	static.Content["routes"] = []any{}
	testkit.WantErr(t, testkit.Err2(offlinerecovery.SignRouteProjection(private, now, release, gate, dns, static, verifyArtifact)), "signed input after artifact validation no longer matched")
}

func TestOfflineRecoveryProbeBudgetAndConcurrentReplicas(t *testing.T) {
	s, policy, hold, _ := offlineRecoveryFixture(t)
	var calls atomic.Int32
	entered := make(chan struct{})
	release := make(chan struct{})
	s.offlineEdgeRecoveryProbe = func(ctx context.Context, host, path, address, state string, timeout time.Duration) (routeprobe.Proof, error) {
		calls.Add(1)
		close(entered)
		<-release
		testkit.Check(t, !(host != hold.Recovery.Hostname || path != "/" || address != hold.PublicIPv4 || state != "" || timeout != 5*time.Second), "probe lost pinned target")
		now := time.Now().UTC()
		return routeprobe.Proof{EdgeID: hold.EdgeID, GroupID: hold.EdgeGroupID, Digest: "sha256:" + strings.Repeat("a", 64), CheckedAt: now, ValidUntil: now.Add(time.Hour)}, nil
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		testkit.CheckNoErr(t, s.reconcileOfflineEdgeRecovery(context.Background(), policy))
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("recovery never reached probe")
	}
	mustNoErr(t, s.reconcileOfflineEdgeRecovery(context.Background(), policy))
	close(release)
	wg.Wait()
	mustNoErr(t, s.reconcileOfflineEdgeRecovery(context.Background(), policy))
	o, err := s.readOfflineRecovery(context.Background(), hold)
	testkit.Require(t, !(err != nil || calls.Load() != 1 || o.Successes != 1 || o.Admitted), "replicas or retries inflated recovery", calls.Load(), o, err)
}

func TestOfflineRecoveryReplacementResumesPersistedClaim(t *testing.T) {
	s, policy, hold, _ := offlineRecoveryFixture(t)
	key := platformproducer.OfflineRecoveryKey(hold)
	now := time.Now().UTC()
	prior := platformproducer.OfflineRecoveryObservation{EdgeID: hold.EdgeID, DeclarationDigest: platformproducer.OfflineRecoveryDigest(hold), LastAttempt: now.Add(-time.Minute), LastSuccess: now.Add(-7 * time.Minute), ProofValidUntil: now.Add(time.Hour), Successes: 1}
	save := func(o platformproducer.OfflineRecoveryObservation) {
		t.Helper()
		locked, err := s.store.UpdateObservationCheckpoint(t.Context(), key, func([]byte) ([]byte, error) { return json.Marshal(o) })
		testkit.Requiref(t, !(err != nil || !locked), "persist recovery checkpoint: locked=%v err=%v", locked, err)
	}
	// A departed scheduler recorded a claim but no result. The replacement
	// sees no in-memory state, only the original Postgres checkpoint.
	save(prior)
	replacement := s.offlineRecoveryReconciler()
	probes := 0
	replacement.ProbeRoute = func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error) {
		probes++
		at := time.Now().UTC()
		return routeprobe.Proof{EdgeID: hold.EdgeID, GroupID: hold.EdgeGroupID, CheckedAt: at, ValidUntil: at.Add(time.Hour)}, nil
	}
	if err := replacement.Reconcile(t.Context(), policy); err != nil || probes != 0 {
		t.Fatalf("replacement retried a live claim: probes=%d err=%v", probes, err)
	}
	prior.LastAttempt = now.Add(-6 * time.Minute)
	save(prior)
	mustNoErr(t, replacement.Reconcile(t.Context(), policy))
	result, err := offlinerecovery.ReadObservation(t.Context(), s.store.ReadObservationCheckpoint, hold)
	testkit.Requiref(t, !(err != nil || probes != 1 || result.Successes != 2 || result.Admitted || !result.LastAttempt.After(now)), "replacement did not continue from the original checkpoint: probes=%d result=%+v err=%v", probes, result, err)
}

func TestEnrolledRouteRecoveryRequiresCurrentExactCode(t *testing.T) {
	s, _, h, _ := offlineRecoveryFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()
	node, _ := testkit.Must2(s.store.GetEdgeNode(h.EdgeID))(t)
	code := testCapacityCode()
	h.WorkerEnrollment = &platformproducer.OfflineWorkerEnrollment{NodeUID: code.NodeUID}
	o := platformproducer.OfflineRecoveryObservation{EdgeID: h.EdgeID, DeclarationDigest: platformproducer.OfflineRecoveryDigest(h), Admitted: true, LastAttempt: now, LastSuccess: now, ProofValidUntil: now.Add(time.Minute), Successes: h.Recovery.SuccessThreshold}
	reads := 0
	live := code
	s.offlineCapacityCode = func(_ context.Context, seen model.EdgeNode) (platformproducer.CapacityCodeIdentity, error) {
		testkit.Require(t, seen.ID == h.EdgeID, "verified a different node")
		reads++
		return live, nil
	}
	testkit.Require(t, !(!o.Ready(h, now) || s.offlineRecoveryReady(ctx, h, o, node, now) || reads != 0), "a legacy route-only sample readmitted the enrolled Worker")
	o.RouteCode, o.LastResult = &code, "route_code_verified"
	testkit.Require(t, !(!s.offlineRecoveryReady(ctx, h, o, node, now) || reads != 1), "matching fresh executable and route evidence did not allow recovery", reads)
	live.WorkerPodUID = "new-worker"
	testkit.Require(t, !s.offlineRecoveryReady(ctx, h, o, node, now), "a replaced Worker inherited a previous Pod's route evidence")
	live = code
	live.NodeUID = "different-node"
	testkit.Require(t, !s.offlineRecoveryReady(ctx, h, o, node, now), "a replacement Node inherited the enrolled Node's route evidence")
}

func TestPinnedWorkerRecoveryRejectsOldCodeAndDoesNotObserveOfflineNode(t *testing.T) {
	s, _, h, _ := offlineRecoveryFixture(t)
	now := time.Now().UTC()
	node, _ := testkit.Must2(s.store.GetEdgeNode(h.EdgeID))(t)
	code := testCapacityCode()
	code.NodeUID = "11111111-1111-1111-1111-111111111111"
	code.ServiceUID = "22222222-2222-2222-2222-222222222222"
	code.WorkerReleaseDigest = "sha256:" + strings.Repeat("a", 64)
	h.Recovery.WorkerTarget = &platformproducer.OfflineWorkerTarget{NodeUID: code.NodeUID, ServiceUID: code.ServiceUID, ReleaseDigest: code.WorkerReleaseDigest, WorkerSourceSHA: code.WorkerSourceSHA, WorkerImage: code.WorkerImageDigest}
	o := platformproducer.OfflineRecoveryObservation{EdgeID: h.EdgeID, DeclarationDigest: platformproducer.OfflineRecoveryDigest(h), Admitted: true, LastAttempt: now, LastSuccess: now, ProofValidUntil: now.Add(time.Minute), Successes: h.Recovery.SuccessThreshold, LastResult: "route_code_verified", RouteCode: &code}
	live, reads := code, 0
	s.offlineCapacityCode = func(context.Context, model.EdgeNode) (platformproducer.CapacityCodeIdentity, error) {
		reads++
		return live, nil
	}
	stale := node
	old := now.Add(-time.Hour)
	stale.LastSeenAt, stale.LastHeartbeatAt = &old, &old
	testkit.Require(t, !(s.offlineRecoveryReady(t.Context(), h, o, stale, now) || reads != 0), "offline node was probed or admitted")
	live.WorkerReleaseDigest = "sha256:" + strings.Repeat("b", 64)
	testkit.Require(t, !(s.offlineRecoveryReady(t.Context(), h, o, node, now) || reads != 1), "historical executable receipt admitted the node")
	live = code
	testkit.Require(t, !(!s.offlineRecoveryReady(t.Context(), h, o, node, now) || reads != 2), "exact current Worker and prior verification did not authorize readiness")
}

func TestOfflineRecoveryRestoresCandidatesAndRetractsOnFailedProof(t *testing.T) {
	s, policy, hold, input := offlineRecoveryFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()
	o := platformproducer.OfflineRecoveryObservation{EdgeID: hold.EdgeID, DeclarationDigest: platformproducer.OfflineRecoveryDigest(hold), LastAttempt: now.Add(-6 * time.Minute), LastSuccess: now.Add(-6 * time.Minute), ProofValidUntil: now.Add(time.Hour), Successes: 2}
	write := func(o platformproducer.OfflineRecoveryObservation) {
		t.Helper()
		testkit.NoErr(t, testkit.Err(s.store.UpdateObservationCheckpoint(ctx, platformproducer.OfflineRecoveryKey(hold), func([]byte) ([]byte, error) { return json.Marshal(o) })))
	}
	write(o)
	s.offlineEdgeRecoveryProbe = func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error) {
		now := time.Now().UTC()
		return routeprobe.Proof{EdgeID: hold.EdgeID, GroupID: hold.EdgeGroupID, CheckedAt: now, ValidUntil: now.Add(time.Hour)}, nil
	}
	mustNoErr(t, s.reconcileOfflineEdgeRecovery(ctx, policy))
	o, err := s.readOfflineRecovery(ctx, hold)
	testkit.Require(t, !(err != nil || !o.Ready(hold, time.Now().UTC())), "third success did not recover", o, err)
	nodes := []model.EdgeNode{{ID: hold.EdgeID, EdgeGroupID: hold.EdgeGroupID, PublicIPv4: hold.PublicIPv4}, {ID: "edge-b", EdgeGroupID: hold.EdgeGroupID, PublicIPv4: "9.9.9.9"}}
	projection := platformIntentProjectionResponse{Policy: platformconfig.PolicySnapshot{Generation: "old", Scope: "global"}}
	if err := s.projectDNSReadinessWithRecovery(ctx, &projection, nodes, time.Now().UTC(), &input); err != nil || len(projection.RuntimeSnapshot.DNSEdgeEndpoints) != 2 {
		t.Fatal("candidate not restored", projection, err)
	}
	before, err := platformProducerSourceDigest(projection, "authority")
	mustNoErr(t, err)
	parent := model.PlatformArtifact{Metadata: map[string]string{}, Provenance: model.PlatformArtifactProvenance{SignedAt: time.Now().UTC()}}
	mustNoErr(t, materialization.PinOfflineRecoveryEvidence(&parent, projection.RuntimeSnapshot))
	frozen, err := platformproducer.PublicationOfflineHolds(parent, []platformproducer.OfflineEdge{hold})
	testkit.Require(t, !(err != nil || len(frozen) != 0), "recovery not frozen in parent", err)
	o.LastAttempt = now.Add(-6 * time.Minute)
	o.LastSuccess = o.LastAttempt
	write(o)
	s.offlineEdgeRecoveryProbe = func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error) {
		return routeprobe.Proof{}, errors.New("transport down")
	}
	mustNoErr(t, s.reconcileOfflineEdgeRecovery(ctx, policy))
	projection = platformIntentProjectionResponse{Policy: platformconfig.PolicySnapshot{Generation: "old", Scope: "global"}}
	if err := s.projectDNSReadinessWithRecovery(ctx, &projection, nodes, time.Now().UTC(), &input); err != nil || len(projection.RuntimeSnapshot.DNSEdgeEndpoints) != 1 {
		t.Fatal("failed proof retained candidate", projection, err)
	}
	after, err := platformProducerSourceDigest(projection, "authority")
	testkit.Require(t, !(err != nil || before == after), "recovery state change did not trigger compilation", err)
	frozen, err = platformproducer.PublicationOfflineHolds(parent, []platformproducer.OfflineEdge{hold})
	testkit.Require(t, !(err != nil || len(frozen) != 0), "live failure rewrote historical membership", err)
}

func TestOfflineRecoveryRetainsSignedHoldForRetiredRouteEnrollment(t *testing.T) {
	s, _, retiredHold, input := offlineRecoveryFixture(t)
	at := time.Now().UTC()
	otherHold := retiredHold
	otherHold.EdgeID, otherHold.PublicIPv4 = "edge-b", "9.9.9.9"
	input.OfflineEdges = []platformproducer.OfflineEdge{retiredHold, otherHold}
	nodes := []model.EdgeNode{{ID: retiredHold.EdgeID, EdgeGroupID: retiredHold.EdgeGroupID, PublicIPv4: retiredHold.PublicIPv4}, {ID: otherHold.EdgeID, EdgeGroupID: otherHold.EdgeGroupID, PublicIPv4: otherHold.PublicIPv4}, {ID: "edge-c", EdgeGroupID: retiredHold.EdgeGroupID, PublicIPv4: "8.8.4.4"}}
	for _, hold := range input.OfflineEdges {
		o := platformproducer.OfflineRecoveryObservation{EdgeID: hold.EdgeID, DeclarationDigest: platformproducer.OfflineRecoveryDigest(hold), LastAttempt: at, LastSuccess: at, ProofValidUntil: at.Add(time.Hour), Successes: 3, Admitted: true}
		testkit.NoErr(t, testkit.Err(s.store.UpdateObservationCheckpoint(t.Context(), platformproducer.OfflineRecoveryKey(hold), func([]byte) ([]byte, error) { return json.Marshal(o) })))
	}
	for _, kind := range []string{model.PlatformArtifactKindEdgeRouteBundle, model.PlatformArtifactKindCaddyRouteConfig} {
		t.Run(kind, func(t *testing.T) {
			key := store.PlatformConsumerRetirementTarget{ConsumerID: "edge-worker:" + retiredHold.EdgeID, ArtifactKind: kind, ScopeKey: "global"}
			calls := 0
			lookup := func(_ context.Context, targets []store.PlatformConsumerRetirementTarget) (map[store.PlatformConsumerRetirementTarget]bool, error) {
				calls++
				matches := map[store.PlatformConsumerRetirementTarget]bool{}
				for _, target := range targets {
					if target == key {
						matches[target] = true
					}
				}
				return matches, nil
			}
			intent := model.EdgeDNSAdmissionIntent{State: "suspended", Reason: retiredHold.Reason}
			s.observeOfflineRecoveryChecked(nodes[0], &intent, input.OfflineEdges, at, lookup)
			testkit.Require(t, !(intent.State != "suspended" || intent.RecoveryState != "enrollment_retired" || calls != 1), "inventory reported a retired enrollment as eligible", intent)
			calls = 0
			batchLookup := func(ctx context.Context, targets []store.PlatformConsumerRetirementTarget) (map[store.PlatformConsumerRetirementTarget]bool, error) {
				matches, err := lookup(ctx, targets)
				testkit.Require(t, !(len(targets) != 4 || len(matches) != 1), "expected one batch with both exact route enrollments per recovered edge", targets)
				return matches, err
			}
			projection := platformIntentProjectionResponse{Policy: platformconfig.PolicySnapshot{Generation: "old", Scope: "global"}}
			mustNoErr(t, s.projectDNSReadinessWithRecoveryChecked(t.Context(), &projection, nodes, at, &input, nil, batchLookup))
			testkit.Require(t, !(calls != 1 || len(projection.RuntimeSnapshot.DNSEdgeEndpoints) != 2), "retired enrollment blocked independent recovery or serving membership", calls, projection.RuntimeSnapshot.DNSEdgeEndpoints)
			for _, e := range projection.RuntimeSnapshot.DNSEdgeEndpoints {
				testkit.Require(t, e.EdgeID != retiredHold.EdgeID, "retired enrollment returned to DNS candidates")
			}
			parent := model.PlatformArtifact{Metadata: map[string]string{}, Provenance: model.PlatformArtifactProvenance{SignedAt: at}}
			mustNoErr(t, materialization.PinOfflineRecoveryEvidence(&parent, projection.RuntimeSnapshot))
			holds, err := platformproducer.PublicationOfflineHolds(parent, input.OfflineEdges)
			testkit.Require(t, !(err != nil || len(holds) != 1 || holds[0].EdgeID != retiredHold.EdgeID), "publication replay did not retain exactly the retired enrollment's hold", holds, err)
		})
	}
	unavailable := errors.New("retirement lookup unavailable")
	projection := platformIntentProjectionResponse{Policy: platformconfig.PolicySnapshot{Generation: "old", Scope: "global"}}
	err := s.projectDNSReadinessWithRecoveryChecked(t.Context(), &projection, nodes, at, &input, nil, func(context.Context, []store.PlatformConsumerRetirementTarget) (map[store.PlatformConsumerRetirementTarget]bool, error) {
		return nil, unavailable
	})
	testkit.Require(t, !(!errors.Is(err, unavailable) || len(projection.RuntimeSnapshot.DNSEdgeEndpoints) != 0 || len(projection.RuntimeSnapshot.Facts) != 0), "unavailable ledger did not stop candidate publication", err)
}

func TestOfflineRecoveryRejectsForeignAndExpiredProofs(t *testing.T) {
	for _, scenario := range []string{"foreign_edge", "foreign_group", "old_observation", "future_observation", "expired", "excluded"} {
		t.Run(scenario, func(t *testing.T) {
			s, policy, hold, _ := offlineRecoveryFixture(t)
			s.offlineEdgeRecoveryProbe = func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error) {
				now := time.Now().UTC()
				proof := routeprobe.Proof{EdgeID: hold.EdgeID, GroupID: hold.EdgeGroupID, CheckedAt: now, ValidUntil: now.Add(time.Hour)}
				switch scenario {
				case "foreign_edge":
					proof.EdgeID = "edge-other"
				case "foreign_group":
					proof.GroupID = "edge-group-other"
				case "old_observation":
					proof.CheckedAt = now.Add(-time.Minute)
				case "future_observation":
					proof.CheckedAt = now.Add(time.Minute)
				case "expired":
					proof.ValidUntil = now.Add(-time.Second)
				case "excluded":
					proof.State = "excluded"
				}
				return proof, nil
			}
			mustNoErr(t, s.reconcileOfflineEdgeRecovery(context.Background(), policy))
			o, err := s.readOfflineRecovery(context.Background(), hold)
			testkit.Require(t, !(err != nil || o.Successes != 0 || o.Failures != 1 || o.Admitted), "invalid proof contributed recovery success", o, err)
		})
	}
}

func TestOfflineRecoveryDoesNotProbeExplicitlyDisabledStaticRoute(t *testing.T) {
	s, policy, _, _ := offlineRecoveryFixture(t)
	static := testkit.Must(s.store.GetPlatformArtifact(policy.StaticIntentArtifactID))(t)
	var intent platformconfig.PlatformIntent
	raw := testkit.Must(json.Marshal(static.Content))(t)
	testkit.NoErr(t, json.Unmarshal(raw, &intent))
	intent.Generation = "disabled-probe-route"
	intent.Routes[0].Enabled = false
	raw = testkit.Must(json.Marshal(intent))(t)
	var content map[string]any
	testkit.NoErr(t, json.Unmarshal(raw, &content))
	static = testkit.Must(s.store.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPlatformIntent, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: "global"}, Generation: intent.Generation, Content: content}))(t)
	static = testkit.Must(s.store.ValidatePlatformArtifact(static.ID, []model.PlatformArtifactValidationResult{{Name: "fixture", Pass: true}}))(t)
	policy.StaticIntentArtifactID, policy.StaticIntentDigest = static.ID, static.ContentHash
	s.offlineEdgeRecoveryProbe = func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error) {
		t.Error("disabled route was probed")
		return routeprobe.Proof{}, nil
	}
	testkit.Require(t, s.reconcileOfflineEdgeRecovery(context.Background(), policy) != nil, "disabled route authorized recovery")
}

func (s *Server) projectDNSReadinessWithRecovery(ctx context.Context, result *platformIntentProjectionResponse, nodes []model.EdgeNode, at time.Time, input *platformproducer.ProjectionPolicyInput) error {
	return s.projectDNSReadinessWithRecoveryChecked(ctx, result, nodes, at, input, nil, s.store.RetiredPlatformConsumerTargets)
}
func TestHostedPolicyHandoffDefersPassiveTrialWithoutChangingCheckpoint(t *testing.T) {
	s, _, old, input := offlineRecoveryFixture(t)
	at := time.Now().UTC().Truncate(time.Second)
	old.Recovery = &platformproducer.OfflineEdgeRecoveryPolicy{PassiveSince: at.Add(-time.Hour), SuccessThreshold: 1, FailureThreshold: 1}
	next := old
	policy := *old.Recovery
	policy.QuotaReset = &platformproducer.QuotaReset{Mode: "scheduled_reset", ResetAt: at.Add(-time.Minute)}
	next.Recovery = &policy
	other := platformproducer.OfflineEdge{EdgeID: "edge-c", EdgeGroupID: old.EdgeGroupID, PublicIPv4: "8.8.4.4", Reason: "maintenance"}
	input.OfflineEdges = []platformproducer.OfflineEdge{next, other}
	_, required, err := platformproducer.OfflineHandoffHolds(model.PlatformArtifact{}, []platformproducer.OfflineEdge{old, other}, input.OfflineEdges)
	mustNoErr(t, err)
	node, _ := testkit.Must2(s.store.GetEdgeNode(old.EdgeID))(t)
	nodes := []model.EdgeNode{node, {ID: "edge-b", EdgeGroupID: old.EdgeGroupID, PublicIPv4: "9.9.9.9"}, {ID: other.EdgeID, EdgeGroupID: other.EdgeGroupID, PublicIPv4: other.PublicIPv4}}
	live := testCapacityCode()
	s.offlineCapacityCode = func(context.Context, model.EdgeNode) (platformproducer.CapacityCodeIdentity, error) { return live, nil }
	o := (platformproducer.OfflineRecoveryObservation{}).RecordPassive(next, live, time.Time{}, time.Time{}, at.Add(-time.Second))
	testkit.NoErr(t, testkit.Err(s.store.UpdateObservationCheckpoint(t.Context(), platformproducer.OfflineRecoveryKey(next), func([]byte) ([]byte, error) { return json.Marshal(o) })))
	capture := func(held []platformproducer.OfflineEdge, want int) string {
		t.Helper()
		p := platformIntentProjectionResponse{Policy: platformconfig.PolicySnapshot{Generation: "old", Scope: "global"}}
		mustNoErr(t, s.projectDNSReadinessWithRecoveryChecked(t.Context(), &p, nodes, at, &input, held, s.store.RetiredPlatformConsumerTargets))
		testkit.Require(t, len(p.RuntimeSnapshot.DNSEdgeEndpoints) == want, "wrong DNS trial membership", p.RuntimeSnapshot.DNSEdgeEndpoints)
		parent := model.PlatformArtifact{Metadata: map[string]string{}, Provenance: model.PlatformArtifactProvenance{SignedAt: at}}
		mustNoErr(t, materialization.PinOfflineRecoveryEvidence(&parent, p.RuntimeSnapshot))
		frozen := testkit.Must(platformproducer.PublicationOfflineHolds(parent, input.OfflineEdges))(t)
		testkit.Require(t, len(frozen) == len(nodes)-want && frozen[len(frozen)-1].EdgeID == other.EdgeID, "signed evidence and captured membership disagree", frozen)
		return testkit.Must(platformProducerSourceDigest(p, "authority"))(t)
	}
	handoff := capture(required, 1)
	saved := testkit.Must(s.readOfflineRecovery(t.Context(), next))(t)
	testkit.Require(t, saved.ForPublication(next, at).Ready(next, at), "handoff consumed trial checkpoint")
	ordinary := capture(nil, 2)
	testkit.Require(t, handoff != ordinary, "separate recovery must be actionable after handoff")
	live.WorkerPodUID = "replacement"
	capture(nil, 1)
}
