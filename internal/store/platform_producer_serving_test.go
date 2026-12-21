package store

import (
	"context"
	"encoding/json"
	"errors"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformproducer"
	"fugue/internal/testkit"
	"reflect"
	"strings"
	"testing"
	"time"
)

type servingFixture struct {
	s           *Store
	policy      platformproducer.Policy
	authority   model.PlatformArtifactRelease
	input       platformconfig.PolicySnapshot
	base        model.PlatformArtifact
	coldDigest  string
	coldObjects *archiveTestObjects
}

func newServingFixture(t *testing.T, legacyPolicyInput bool) servingFixture {
	t.Helper()
	db, isolated, _ := hotInventoryTestDatabase(t)
	s := &Store{db: db, databaseURL: isolated}
	configureTestPlatformArtifactSigning(s)
	var coldDigest string
	var coldObjects *archiveTestObjects
	if legacyPolicyInput {
		t.Setenv("FUGUE_COMPILER_INPUT_ARCHIVE_MIGRATION_ENABLED", "true")
		testkit.Require(t, s.db != nil, "cold producer fixture requires isolated PostgreSQL")
		prepareCompilerInputTestSchema(t, s)
		snapshot := platformconfig.RuntimeSnapshot{Facts: map[string]any{"neutral_policy_source": true}}
		var err error
		coldDigest, err = platformconfig.RuntimeSnapshotDigest(snapshot)
		mustNoErr(t, err)
		testkit.NoErr(t, s.ensureLegacyCompilerInputFixture(snapshot, coldDigest))
		coldObjects = &archiveTestObjects{}
		backend := "sha256:" + strings.Repeat("b", 64)
		testkit.NoErr(t, testkit.Err(copyCompilerInputArchive(t.Context(), s.db, coldObjects, backend, CompilerInputArchiveMigrationOptions{Digest: coldDigest, Apply: true})))
		testkit.NoErr(t, testkit.Err(copyCompilerInputArchiveHot(t.Context(), s.db, coldObjects, backend, CompilerInputArchiveHotOptions{Digest: coldDigest, Apply: true, MaxStoredBytes: 1 << 20})))
		if pin, err := RunCompilerInputLocalPin(t.Context(), s.databaseURL, CompilerInputLocalPinOptions{Key: "fixture/producer/source", Digest: coldDigest, MaxRawBytes: 1 << 20, Apply: true}); err != nil || !pin.Verified {
			t.Fatal(pin, err)
		}
	}
	save := func(kind, scope, generation string, content any) model.PlatformArtifact {
		t.Helper()
		raw := testkit.Must(json.Marshal(content))(t)
		var value map[string]any
		json.Unmarshal(raw, &value)
		metadata := map[string]string{}
		if coldDigest != "" && kind == model.PlatformArtifactKindPolicySnapshot && platformproducer.IsPolicyScope(scope) {
			metadata["input_snapshot_digest"] = coldDigest
		}
		a := testkit.Must(s.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: kind, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: scope}, Generation: generation, Content: value, Metadata: metadata}))(t)
		a = testkit.Must(s.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "fixture", Pass: true}}))(t)
		return a
	}
	generation := model.NewID("base-input")
	intent := platformconfig.PlatformIntent{SchemaVersion: platformconfig.SchemaVersion, Generation: generation, Scope: "global", ApplicationDomains: &platformconfig.ApplicationDomainsIntent{AppBaseDomain: "example.test", ReservedHostnames: []string{}, DefaultDNSTTL: 60}, DNSConsumers: []platformconfig.DNSConsumerIntent{{NodeID: "dns-a", EdgeGroupID: "edge-group-a", Zones: []string{"example.test"}, ProbeLabel: "probe", ProbeTTL: 60}}}
	base := save(model.PlatformArtifactKindPlatformIntent, "global", generation, intent)
	probe := &platformconfig.ReadinessProbePolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 1, FactFreshnessSeconds: 60, MaxConcurrency: 2, MaxProbes: 10}
	input := platformconfig.PolicySnapshot{SchemaVersion: platformconfig.SchemaVersion, Generation: model.NewID("input"), Scope: "global", MinimumHealthyEdges: 1, MaxStaleSeconds: 120, DNSPlacementMode: platformconfig.DNSPlacementConsumerReadiness, DNSQueryPolicy: &platformconfig.DNSQueryPolicy{RankingMode: "disabled", PreferenceMode: "runtime_locality", MinimumTTLSeconds: 60, MaximumTTLSeconds: 120}, DNSReadiness: probe, TLSReadiness: probe, DNSAuthorities: []platformconfig.DNSAuthorityPolicy{{NodeID: "dns-a", Zone: "example.test", Nameservers: []string{"ns.example.test"}, TTLSeconds: 60, RefreshSeconds: 300, RetrySeconds: 60, ExpireSeconds: 3600}}, DNSClientPolicies: []platformconfig.DNSClientPolicy{{NodeID: "dns-a"}}, TrafficRolloutCohorts: []platformconfig.TrafficRolloutCohort{{ID: "test", EdgeGroupIDs: []string{"edge-group-a"}}}}
	rules := []platformconfig.RoutePolicyConstraint{}
	states := []platformconfig.DNSRouteStateConstraint{}
	source := platformproducer.ProjectionPolicyInput{SchemaVersion: input.SchemaVersion, Generation: input.Generation, Scope: "global", MinimumHealthyEdges: &input.MinimumHealthyEdges, MaxStaleSeconds: &input.MaxStaleSeconds, RouteConstraints: &rules, DNSRouteStateConstraints: &states, DNSPlacementMode: input.DNSPlacementMode, DNSQueryPolicy: input.DNSQueryPolicy, DNSReadiness: probe, TLSReadiness: probe, Authorities: input.DNSAuthorities, Clients: input.DNSClientPolicies, Cohorts: input.TrafficRolloutCohorts}
	sourceArtifact := save(model.PlatformArtifactKindPolicySnapshot, "global", source.Generation, source)
	p := platformproducer.Policy{SchemaVersion: platformproducer.Schema, Generation: model.NewID("producer"), Mode: "serving", InputSource: "business-static-intent", TargetScope: "global", IntervalSeconds: 30, RefreshSeconds: 300, RequireApplicationDomains: true, RequireDNSQueryPolicy: true, RequireRouteDefaults: true, StaticIntentArtifactID: base.ID, StaticIntentDigest: base.ContentHash, DNSPolicyArtifactID: sourceArtifact.ID, DNSPolicyDigest: sourceArtifact.ContentHash, Serving: &platformproducer.ServingPolicy{CanaryRuleRef: "cohort=test", GrayMinSeconds: 1, FullMinSeconds: 1, RolloutTimeoutSeconds: 60}}
	owner := save(model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, p.Generation, p)
	_, authority, _, _, err := s.ReleasePlatformArtifact(owner.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, testPlatformPrincipal())
	mustNoErr(t, err)
	return servingFixture{s: s, policy: p, authority: authority, input: input, base: base, coldDigest: coldDigest, coldObjects: coldObjects}
}

func (f servingFixture) candidate(t *testing.T) model.PlatformArtifact {
	return f.compileCandidate(t, false)
}

func (f servingFixture) compileCandidate(t *testing.T, dynamicDNS bool) model.PlatformArtifact {
	t.Helper()
	now := time.Now().UTC()
	generation := model.NewID("candidate")
	request := platformconfig.CompileRequest{Intent: platformconfig.PlatformIntent{Generation: generation, Scope: "global", Routes: []platformconfig.RouteIntent{{Hostname: "app.example.test", UpstreamURL: "http://origin:8080", Enabled: true}}, DNSConsumers: []platformconfig.DNSConsumerIntent{{NodeID: "dns-a", EdgeGroupID: "edge-group-a", Zones: []string{"example.test"}, ProbeLabel: "probe", ProbeTTL: 60}}}, Policy: f.input, RuntimeSnapshot: platformconfig.RuntimeSnapshot{CapturedAt: &now, DNSConsumers: []platformconfig.DNSConsumerObservation{{NodeID: "dns-a", EdgeGroupID: "edge-group-a", ObservedAt: now, A: []string{"8.8.8.8"}}}}}
	if dynamicDNS {
		addServingDNSSelection(&request, now)
	}
	request.Policy.Generation = generation
	compiled := testkit.Must(platformconfig.Compile(request))(t)
	prepareCompiledInputPin(t, f.s, compiled)
	save := func(a model.PlatformArtifact) model.PlatformArtifact {
		t.Helper()
		a = testkit.Must(f.s.CreatePlatformArtifact(a))(t)
		a = testkit.Must(f.s.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "fixture", Pass: true}}))(t)
		return a
	}
	// Serving admission reads the producer's original signed intent and policy.
	testkit.NoErr(t, testkit.Err(f.s.EnsurePlatformProducerInputs(t.Context(), compiled, producerTestPrincipal())))
	ids := []string{}
	for _, a := range []model.PlatformArtifact{compiled.RouteArtifact, compiled.DNSArtifact, compiled.TLSArtifact} {
		ids = append(ids, save(a).ID)
	}
	parent := platformconfig.BuildReleaseSetArtifact(compiled.ReleaseSet, ids, now)
	parent.Metadata[platformproducer.PolicyReleaseMetadata] = f.authority.ID
	parent.Metadata[platformproducer.SourceDigestMetadata] = "source-" + generation
	parent.Metadata[platformproducer.StaticIntentIDMetadata] = f.policy.StaticIntentArtifactID
	parent.Metadata[platformproducer.StaticIntentDigestMetadata] = f.policy.StaticIntentDigest
	parent.Metadata[platformproducer.DNSPolicyIDMetadata] = f.policy.DNSPolicyArtifactID
	parent.Metadata[platformproducer.DNSPolicyDigestMetadata] = f.policy.DNSPolicyDigest
	if dynamicDNS {
		// Include the previous publication reference before the parent is
		// signed, so recovery exercises hosted policy inheritance.
		digest := testkit.Must(f.s.GetPlatformArtifact(ids[1]))(t).ContentHash
		ref := platformconfig.PreviousTrafficPublicationReference{
			ReleaseSetID: "prior-set", ReleaseID: "prior-release", FencingToken: 1, ReleaseSetDigest: digest,
			RouteArtifactID: "prior-route", RouteArtifactDigest: digest,
			TLSArtifactID: "prior-tls", TLSArtifactDigest: digest,
			DNSArtifactID: "prior-dns", DNSArtifactDigest: digest,
		}
		parent.Metadata[platformconfig.HostedAddressSourceMetadata] = string(testkit.Must(json.Marshal(ref))(t))
		parent.Metadata[platformconfig.HostedAddressReservationsDigestMetadata] = digest
	}
	return save(parent)
}

func producerTestPrincipal() model.Principal {
	return model.Principal{ActorType: model.ActorTypeBootstrap, ActorID: platformproducer.Actor, Scopes: map[string]struct{}{"platform.admin": {}}}
}

func reportProducedPublication(t *testing.T, s *Store, parent model.PlatformArtifact, r model.PlatformArtifactRelease, positive bool) {
	t.Helper()
	prepareProducedPublication(t, s, parent, r, positive, true)
}
func prepareProducedPublication(t *testing.T, s *Store, parent model.PlatformArtifact, r model.PlatformArtifactRelease, positive, report bool) {
	t.Helper()
	now := time.Now().UTC()
	topology := platformcontrol.ExpectedConsumerTopology{EdgeNodes: []model.EdgeNode{{ID: "edge-a", EdgeGroupID: "edge-group-a"}}, DNSNodes: []model.DNSNode{{ID: "dns-a", PhysicalNodeID: "dns-a", EdgeGroupID: "edge-group-a", Zone: "example.test"}}}
	for n, id := range parent.Content["artifact_ids"].([]any) {
		child := testkit.Must(s.GetPlatformArtifact(id.(string)))(t)
		set := testkit.Must(platformcontrol.BuildExpectedConsumerSet(platformcontrol.ExpectedConsumerSetBuildRequest{ReleaseSetID: parent.ID, ArtifactReleaseID: r.ID, ArtifactKind: child.ArtifactKind, Scope: child.Scope, ScopeKey: "global", Generation: child.Generation, Revision: now.UnixNano() + int64(n), PreparedAt: now, Topology: topology}))(t)
		set = testkit.Must(s.CreatePlatformExpectedConsumerSet(set))(t)
		if !report {
			continue
		}
		previous := testkit.Must(s.ListPlatformConsumers(child.ArtifactKind, "global"))(t)
		for _, c := range platformcontrol.ProjectExpectedConsumerOwners(set).Consumers {
			seq := int64(1)
			for _, old := range previous {
				if old.ConsumerID == c.ConsumerID {
					seq = max(seq, old.Sequence+1)
				}
			}
			keys := platformcontrol.PlatformComponentIdentityKeyring{ActiveKeyID: "key", Keys: map[string]string{"key": "synthetic-serving-producer-identity"}}
			claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: "credential", TokenID: "token", Component: c.Component, NodeID: c.NodeID, ScopeKey: "global", ArtifactKinds: []string{child.ArtifactKind}}
			token := testkit.Must(platformcontrol.IssuePlatformComponentIdentity(keys, claims, now, time.Minute))(t)
			claims = testkit.Must(platformcontrol.ParsePlatformComponentIdentity(keys, token, now))(t)
			h := platformcontrol.PlatformConsumerHeartbeatEnvelope{ConsumerID: c.ConsumerID, Component: c.Component, NodeID: c.NodeID, ArtifactKind: child.ArtifactKind, ScopeKey: "global", ReleaseSetID: parent.ID, ExpectedConsumerSetID: set.ID, FencingToken: r.FencingToken, ProtocolVersion: "v1", SchemaVersion: "v1", Sequence: seq, IssuedAt: time.Now().UTC(), Nonce: model.NewID("nonce"), GenerationSequence: child.GenerationSequence, DesiredGeneration: child.Generation, ApplyStatus: "applied", ProbeStatus: "passed", ActualGeneration: child.Generation, LKGGeneration: child.Generation, CompatibilityCapabilities: []string{platformcontrol.TrafficReleaseCapabilityV1}}
			if r.ReleaseChannel == "shadow" {
				h.ActualGeneration = ""
				h.LKGGeneration = ""
				h.CandidateGeneration = child.Generation
				h.ApplyStatus = "staged"
				h.ProbeStatus = "shadow_validated"
			} else if !positive {
				h.ProbeStatus = "failed"
			}
			h.EvidenceHash = testkit.Must(platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(h))(t)
			testkit.NoErr(t, testkit.Err(s.AcceptTrustedPlatformConsumerHeartbeat(claims, set.ID, h, time.Now().UTC(), platformcontrol.PlatformConsumerHeartbeatValidationPolicy{})))
		}
	}
}

func ageProducerPublication(t *testing.T, s *Store, id string, age time.Duration) {
	t.Helper()
	when := time.Now().Add(-age)
	testkit.NoErr(t, testkit.Err(s.db.Exec(`UPDATE fugue_platform_artifact_releases SET released_at=$2 WHERE id=$1`, id, when)))
	return
}

func assertProducedExpectationsPublished(t *testing.T, s *Store, parent model.PlatformArtifact, release model.PlatformArtifactRelease) {
	t.Helper()
	kinds, err := platformconfig.ValidateReleaseComposition(parent)
	mustNoErr(t, err)
	sets, err := s.ListPlatformExpectedConsumerSets(model.PlatformExpectedConsumerSetFilter{ReleaseSetID: parent.ID, ArtifactReleaseID: release.ID})
	testkit.Require(t, !(err != nil || len(sets) != len(kinds)), "active release exposed incomplete topology", len(sets), len(kinds), err)
	seen := map[string]bool{}
	for _, set := range sets {
		testkit.Require(t, !(seen[set.ArtifactKind] || set.ScopeKey != parent.ScopeKey || set.CreatedAt.Before(release.ReleasedAt.Add(-time.Millisecond)) || !set.ConvergenceDeadline.After(release.ReleasedAt) || platformcontrol.ValidateDeclaredTrafficConsumerSet(parent, set) != nil), "publication expectation identity or observation window differs", set)
		seen[set.ArtifactKind] = true
		observed := testkit.Must(s.ListPlatformConsumers(set.ArtifactKind, set.ScopeKey))(t)
		for _, fact := range observed {
			testkit.Require(t, fact.ExpectedConsumerSetID != set.ID, "promotion fabricated evidence for its new expectation")
		}
	}
}

func TestProducedTrafficLifecyclePostgres(t *testing.T) {
	f := newServingFixture(t, false)
	s := f.s
	p := producerTestPrincipal()
	candidate := f.candidate(t)
	_, shadow, _, _, err := s.ReleaseProducedPlatformArtifact(candidate.ID, f.authority.ID, "", p)
	mustNoErr(t, err)
	if _, _, _, _, err = s.ReleaseProducedTrafficArtifact(candidate.ID, f.authority.ID, "gray", "", "", "missing", "cohort=test", p); !errors.Is(err, ErrConflict) {
		t.Fatal("automatic bootstrap accepted", err)
	}
	// Seed the explicit operator baseline through real gray/full verification.
	baseline := prepareTrafficLKGFixture(t, s, "global", "gray", true)
	_, full, _, _, err := s.ReleasePlatformArtifact(baseline.parent.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "full"}, testPlatformPrincipal())
	mustNoErr(t, err)
	reportProducedPublication(t, s, baseline.parent, full, true)
	_, full, _, lkg, err := s.VerifyPlatformArtifactReleaseLKG(full.ID, completePlatformVerificationRequest(full.FencingToken, false), testPlatformPrincipal())
	mustNoErr(t, err)
	candidate = f.candidate(t)
	_, shadow, _, _, err = s.ReleaseProducedPlatformArtifact(candidate.ID, f.authority.ID, shadow.ID, p)
	mustNoErr(t, err)
	reportProducedPublication(t, s, candidate, shadow, true)
	// Failure to persist even one expectation must roll back the release,
	// its supersession and lane pointer in the same PostgreSQL transaction.
	testkit.NoErr(t, testkit.Err(s.db.Exec(`CREATE FUNCTION fugue_test_reject_expectation() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected expectation failure'; END $$`)))
	testkit.NoErr(t, testkit.Err(s.db.Exec(`CREATE TRIGGER fugue_test_reject_expectation BEFORE INSERT ON fugue_platform_expected_consumer_sets FOR EACH ROW EXECUTE FUNCTION fugue_test_reject_expectation()`)))
	_, _, _, _, failed := s.ReleaseProducedTrafficArtifact(candidate.ID, f.authority.ID, "gray", baseline.release.ID, full.ID, lkg.ArtifactID, "cohort=test", p)
	testkit.NoErr(t, testkit.Err(s.db.Exec(`DROP TRIGGER fugue_test_reject_expectation ON fugue_platform_expected_consumer_sets; DROP FUNCTION fugue_test_reject_expectation()`)))
	_, unchanged, found, err := s.GetActivePlatformArtifact(candidate.ArtifactKind, candidate.ScopeKey, "gray")
	testkit.Require(t, !(failed == nil || err != nil || !found || unchanged.ID != baseline.release.ID), "failed expectation insert exposed a new release", failed, unchanged, err)
	_, gray, _, _, err := s.ReleaseProducedTrafficArtifact(candidate.ID, f.authority.ID, "gray", baseline.release.ID, full.ID, lkg.ArtifactID, "cohort=test", p)
	mustNoErr(t, err)
	assertProducedExpectationsPublished(t, s, candidate, gray)
	if _, _, _, _, err = s.ReleaseProducedTrafficArtifact(candidate.ID, f.authority.ID, "full", full.ID, full.ID, lkg.ArtifactID, "", p); !errors.Is(err, ErrConflict) {
		t.Fatal("gray age or missing applied facts accepted", err)
	}
	reportProducedPublication(t, s, candidate, gray, true)
	// Keep ordering relative to the baseline full publication while aging gray.
	ageProducerPublication(t, s, full.ID, 10*time.Second)
	ageProducerPublication(t, s, shadow.ID, 5*time.Second)
	ageProducerPublication(t, s, gray.ID, 2*time.Second)
	_, next, _, _, err := s.ReleaseProducedTrafficArtifact(candidate.ID, f.authority.ID, "full", full.ID, full.ID, lkg.ArtifactID, "", p)
	mustNoErr(t, err)
	assertProducedExpectationsPublished(t, s, candidate, next)
	request := completePlatformVerificationRequest(next.FencingToken, false)
	if _, _, _, _, err = s.VerifyProducedTrafficLKG(next.ID, f.authority.ID, lkg.ArtifactID, request, p); !errors.Is(err, ErrConflict) {
		t.Fatal("old gray facts verified full", err)
	}
	reportProducedPublication(t, s, candidate, next, true)
	ageProducerPublication(t, s, next.ID, 2*time.Second)
	// The policy is revoked while a verification transaction waits for its
	// scope lock: the guard must read the committed revocation, not a
	// preflight snapshot. No serving or recovery pointer may change.
	tx, err := s.db.BeginTx(context.Background(), nil)
	mustNoErr(t, err)
	defer tx.Rollback()
	testkit.NoErr(t, pgLockPromotionScope(context.Background(), tx, platformproducer.Scope, true))
	done := make(chan error, 1)
	go func() {
		_, _, _, _, err := s.VerifyProducedTrafficLKG(next.ID, f.authority.ID, lkg.ArtifactID, completePlatformVerificationRequest(next.FencingToken, false), p)
		done <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var n int
		testkit.NoErr(t, s.db.QueryRow(`SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND wait_event='advisory'`).Scan(&n))
		if n > 0 {
			break
		}
		testkit.Require(t, !time.Now().After(deadline), "verification did not acquire policy scope before mutable reads")
		time.Sleep(10 * time.Millisecond)
	}
	testkit.NoErr(t, testkit.Err(tx.Exec(`UPDATE fugue_platform_release_lanes SET frozen=true WHERE scope_key=$1`, platformproducer.Scope)))
	testkit.NoErr(t, tx.Commit())
	select {
	case err := <-done:
		testkit.Require(t, errors.Is(err, ErrConflict), "queued verification ignored revocation", err)
	case <-time.After(10 * time.Second):
		t.Fatal("verification deadlocked")
	}
	testkit.NoErr(t, testkit.Err(s.db.Exec(`UPDATE fugue_platform_release_lanes SET frozen=false WHERE scope_key=$1`, platformproducer.Scope)))
	_, next, _, positive, err := s.VerifyProducedTrafficLKG(next.ID, f.authority.ID, lkg.ArtifactID, request, p)
	mustNoErr(t, err)
	testkit.Require(t, positive.ArtifactID == candidate.ID, "wrong LKG")
	// Both gray and full failures recover without revalidating their revoked
	// inputs, while preserving all five positive recovery pointers.
	for _, phase := range []string{"gray", "full", "policy revision"} {
		testkit.NoErr(t, testkit.Err(s.ValidatePlatformArtifact(f.policy.DNSPolicyArtifactID, []model.PlatformArtifactValidationResult{{Name: "restored input", Pass: true}})))
		failed := f.candidate(t)
		_, freshShadow, _, _, err := s.ReleaseProducedPlatformArtifact(failed.ID, f.authority.ID, shadow.ID, p)
		mustNoErr(t, err)
		shadow = freshShadow
		prepareProducedPublication(t, s, failed, freshShadow, false, false)
		for _, bad := range []struct{ previous, baseline, cohort string }{{"stale-full", positive.ArtifactID, "cohort=test"}, {next.ID, "wrong-baseline", "cohort=test"}, {next.ID, positive.ArtifactID, "cohort=absent"}} {
			if _, _, _, _, err := s.ReleaseProducedTrafficArtifact(failed.ID, f.authority.ID, "gray", gray.ID, bad.previous, bad.baseline, bad.cohort, p); !errors.Is(err, ErrConflict) {
				t.Fatal("stale authority or invalid cohort accepted", err)
			}
		}
		_, badGray, _, _, err := s.ReleaseProducedTrafficArtifact(failed.ID, f.authority.ID, "gray", gray.ID, next.ID, positive.ArtifactID, "cohort=test", p)
		mustNoErr(t, err)
		gray = badGray
		badRelease := badGray
		if phase == "full" {
			reportProducedPublication(t, s, failed, badGray, true)
			ageProducerPublication(t, s, next.ID, 120*time.Second)
			ageProducerPublication(t, s, freshShadow.ID, 5*time.Second)
			ageProducerPublication(t, s, badGray.ID, 2*time.Second)
			_, badRelease, _, _, err = s.ReleaseProducedTrafficArtifact(failed.ID, f.authority.ID, "full", next.ID, next.ID, positive.ArtifactID, "", p)
			mustNoErr(t, err)
			next = badRelease
		}
		reportProducedPublication(t, s, failed, badRelease, false)
		rollback := func(authority string) (model.PlatformArtifactRelease, error) {
			_, restored, _, _, err := s.RollbackProducedTraffic(failed.ID, badRelease.ID, authority, next.ID, positive.ArtifactID, model.PlatformArtifactRollbackRequest{ReleaseChannel: "full", ToGeneration: positive.Generation, Reason: "recover candidate"}, p)
			return restored, err
		}
		if _, err := rollback(f.authority.ID); !errors.Is(err, ErrConflict) {
			t.Fatal("premature automatic rollback", err)
		}
		recoveryPreviousAuthority := f.authority
		if phase == "policy revision" {
			oldAuthority := f.authority
			f.policy.Generation = model.NewID("revised-producer")
			raw, _ := json.Marshal(f.policy)
			var content map[string]any
			json.Unmarshal(raw, &content)
			a, err := s.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: platformproducer.Scope}, Generation: f.policy.Generation, Content: content})
			mustNoErr(t, err)
			a, err = s.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "policy", Pass: true}})
			mustNoErr(t, err)
			_, f.authority, _, _, err = s.ReleasePlatformArtifact(a.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, testPlatformPrincipal())
			mustNoErr(t, err)
			if _, err := rollback(oldAuthority.ID); !errors.Is(err, ErrConflict) {
				t.Fatal("superseded authority mutated serving", err)
			}
		} else {
			if phase == "gray" {
				ageProducerPublication(t, s, next.ID, 120*time.Second)
			}
			if phase == "full" {
				ageProducerPublication(t, s, badGray.ID, 120*time.Second)
			}
			ageProducerPublication(t, s, badRelease.ID, 61*time.Second)
		}
		testkit.NoErr(t, testkit.Err(s.ValidatePlatformArtifact(f.policy.DNSPolicyArtifactID, []model.PlatformArtifactValidationResult{{Name: "revoked input", Pass: false}})))
		before := trafficLKGState(t, s, "global")
		testkit.NoErr(t, testkit.Err(s.db.Exec(`UPDATE fugue_platform_consumer_instances SET last_heartbeat_at=now()-interval '1 hour' WHERE scope_key='global'`)))
		restored, err := rollback(f.authority.ID)
		mustNoErr(t, err)
		testkit.Require(t, !(restored.ArtifactID != positive.ArtifactID || !reflect.DeepEqual(before, trafficLKGState(t, s, "global"))), "rollback changed verified recovery pointers")
		for _, id := range []string{badGray.ID, badRelease.ID} {
			rejected, err := s.GetPlatformArtifactRelease(id)
			testkit.Require(t, !(err != nil || rejected.VerificationState != "failed" || rejected.VerificationEvidence["failed_source_digest"] != failed.Metadata[platformproducer.SourceDigestMetadata] || rejected.VerificationEvidence["recovered_by_release_id"] != restored.ID), "failed candidate not recorded", phase, err)
		}
		if _, err = rollback(f.authority.ID); !errors.Is(err, ErrConflict) {
			t.Fatal("stale rollback duplicated mutation", err)
		}
		// A recovered full is a new fence. Historical positive facts cannot
		// verify it, including when the source policy has since been revoked.
		request := completePlatformVerificationRequest(restored.FencingToken, false)
		ageProducerPublication(t, s, badGray.ID, 121*time.Second)
		ageProducerPublication(t, s, badRelease.ID, 120*time.Second)
		ageProducerPublication(t, s, restored.ID, 61*time.Second)
		if _, _, _, _, err := s.VerifyProducedTrafficRecoveryLKG(restored.ID, f.authority.ID, positive.ArtifactID, request, p); !errors.Is(err, ErrConflict) {
			t.Fatal("recovery accepted historical facts", phase, err)
		}
		reportProducedPublication(t, s, candidate, restored, true)
		if recoveryPreviousAuthority.ID != f.authority.ID {
			if _, _, _, _, err := s.VerifyProducedTrafficRecoveryLKG(restored.ID, recoveryPreviousAuthority.ID, positive.ArtifactID, request, p); !errors.Is(err, ErrConflict) {
				t.Fatal("recovery accepted superseded policy authority", phase, err)
			}
		}
		_, restored, _, recoveredLKG, err := s.VerifyProducedTrafficRecoveryLKG(restored.ID, f.authority.ID, positive.ArtifactID, request, p)
		testkit.Require(t, !(err != nil || recoveredLKG == nil || restored.VerificationState != "verified" || recoveredLKG.VerifiedByReleaseID != restored.ID || recoveredLKG.ArtifactID != positive.ArtifactID), "recovery did not verify exact positive baseline", phase, err)
		positive = recoveredLKG
		next = restored
	}
}
