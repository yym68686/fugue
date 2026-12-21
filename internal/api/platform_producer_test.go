package api

import (
	"context"
	"encoding/json"
	"errors"
	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"log"
	"net/http"
	"strings"
	"testing"
	"time"
)

func activateTestProducer(t *testing.T, s *Server, generation, mode string) model.PlatformArtifactRelease {
	t.Helper()
	base, err := s.store.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPlatformIntent, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: "global"}, Generation: generation + "-base", Content: mustPlatformIntentContent(platformconfig.PlatformIntent{SchemaVersion: platformconfig.SchemaVersion, Scope: "global", Generation: generation + "-base"})})
	mustNoErr(t, err)
	base, err = s.store.ValidatePlatformArtifact(base.ID, []model.PlatformArtifactValidationResult{{Name: "pinned", Pass: true}})
	mustNoErr(t, err)
	a := createTestProjectionPolicy(t, s, base, generation, mode)
	_, r, _, _, err := s.store.ReleasePlatformArtifact(a.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, platformProducerPrincipal())
	mustNoErr(t, err)
	return r
}

func createTestProjectionPolicy(t *testing.T, s *Server, base model.PlatformArtifact, generation, mode string) model.PlatformArtifact {
	t.Helper()
	raw, _ := json.Marshal(platformproducer.Policy{SchemaVersion: platformproducer.Schema, Generation: generation, Mode: mode, InputSource: "business-static-intent", StaticIntentArtifactID: base.ID, StaticIntentDigest: base.ContentHash, TargetScope: "global", IntervalSeconds: 30, RefreshSeconds: 300})
	var content map[string]any
	json.Unmarshal(raw, &content)
	a := testkit.Must(s.store.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: platformproducer.Scope}, Generation: generation, Content: content}))(t)
	testkit.NoErr(t, validatePlatformPolicyArtifact(a))
	a = testkit.Must(s.store.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "producer-policy", Pass: true}}))(t)
	return a
}

func TestPlatformProducerPublishesAndReusesShadow(t *testing.T) {
	state, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	// This historical compatibility fixture asserts exact full-input replay.
	// Production compact-only compilations intentionally do not promise it.
	server.compilerInputOmitOriginal = false
	testkit.NoErr(t, testkit.Err2(state.CreateEdgeNodeToken(model.EdgeNode{ID: "edge-a", EdgeGroupID: "group-a"})))
	testkit.NoErr(t, testkit.Err(state.UpdateDNSHeartbeat(model.DNSNode{ID: "dns-a", PhysicalNodeID: "dns-a", EdgeGroupID: "group-a", Zone: "example.test"})))
	count := 0
	desired := "one"
	available := false
	capture := func(ctx context.Context, p model.Principal) (platformIntentProjectionResponse, error) {
		count++
		now := time.Now().UTC()
		return platformIntentProjectionResponse{Intent: platformconfig.PlatformIntent{Generation: "intent-" + desired, Scope: "global", Routes: []platformconfig.RouteIntent{{Hostname: "app.example.test", UpstreamURL: "http://" + desired + ":8080", Enabled: true, OriginRef: "origin", RuntimeID: "runtime-a"}}}, Policy: platformconfig.PolicySnapshot{Generation: "policy", Scope: "global"}, RuntimeSnapshot: platformconfig.RuntimeSnapshot{CapturedAt: &now, Origins: []platformconfig.OriginObservation{{Ref: "origin", ObservedAt: now, RuntimeID: "runtime-a", Status: map[bool]string{false: "unavailable", true: "active"}[available]}}}, BusinessSnapshotRevision: desired}, nil
	}
	if _, err := server.reconcilePlatformConfigurationWithCapture(context.Background(), capture); err != nil || count != 0 {
		t.Fatal("missing policy activated producer", err)
	}
	authority := activateTestProducer(t, server, "producer-one", "shadow")
	testkit.NoErr(t, testkit.Err(server.reconcilePlatformConfigurationWithCapture(context.Background(), capture)))
	parent, first, found, err := state.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "shadow")
	testkit.Require(t, !(err != nil || !found || parent.Metadata[platformproducer.PolicyReleaseMetadata] != authority.ID), "no authorized shadow produced", err)
	sets, err := state.ListPlatformExpectedConsumerSets(model.PlatformExpectedConsumerSetFilter{ArtifactReleaseID: first.ID})
	testkit.Require(t, !(err != nil || len(sets) != 3), "consumer preparation missing", err)
	for _, set := range sets {
		testkit.Require(t, set.RequiredCardinality == 1, "consumer ownership not declared", set)
	}
	server = NewServer(state, auth.New(state, ""), nil, ServerConfig{BundleSigningKey: server.bundleSigningKey, BundleSigningKeyID: server.bundleSigningKeyID})
	server.compilerInputOmitOriginal = false
	testkit.NoErr(t, testkit.Err(server.reconcilePlatformConfigurationWithCapture(context.Background(), capture)))
	_, repeated, _, _ := state.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "shadow")
	testkit.Require(t, repeated.ID == first.ID, "timestamp-only recapture advanced shadow")
	// With unchanged intent, an origin becoming ready must publish before the
	// five-minute refresh. It must not mutate intent or promote serving/LKG.
	available = true
	testkit.NoErr(t, testkit.Err(server.reconcilePlatformConfigurationWithCapture(context.Background(), capture)))
	readyParent, readyRelease, _, err := state.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "shadow")
	testkit.Require(t, !(err != nil || readyRelease.ID == first.ID), "runtime recovery waited for periodic refresh", err)
	route, err := server.consumerAssignmentChild(readyParent, model.PlatformArtifactKindEdgeRouteBundle)
	mustNoErr(t, err)
	projected, err := projectPlatformRouteArtifact(route)
	testkit.Require(t, !(err != nil || len(projected.Routes) != 1 || projected.Routes[0].OriginStatus != "active"), "recovered route was not active", projected, err)
	testkit.NoErr(t, testkit.Err(server.reconcilePlatformConfigurationWithCapture(context.Background(), capture)))
	_, unchangedReady, _, _ := state.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "shadow")
	testkit.Require(t, unchangedReady.ID == readyRelease.ID, "heartbeat-only recapture republished recovered route")
	first = readyRelease
	desired = "two"
	testkit.NoErr(t, testkit.Err(server.reconcilePlatformConfigurationWithCapture(context.Background(), capture)))
	_, second, _, _ := state.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "shadow")
	testkit.Require(t, !(second.ID == first.ID || second.FencingToken != first.FencingToken+1), "business change was not published")
	produced, err := state.GetPlatformArtifact(second.ArtifactID)
	mustNoErr(t, err)
	content, err := state.GetPlatformArtifactContent(produced.Metadata["input_snapshot_digest"])
	mustNoErr(t, err)
	snapshot, err := platformconfig.DecodeRuntimeSnapshotContent(content.Content)
	mustNoErr(t, err)
	intent, err := state.GetPlatformArtifact(produced.Metadata["intent_generation"])
	mustNoErr(t, err)
	policy, err := state.GetPlatformArtifact(produced.Metadata["policy_generation"])
	mustNoErr(t, err)
	var desiredIntent platformconfig.PlatformIntent
	var desiredPolicy platformconfig.PolicySnapshot
	testkit.Require(t, !(decodeCompilerArtifactContent(intent, &desiredIntent) != nil || decodeCompilerArtifactContent(policy, &desiredPolicy) != nil), "cannot decode stored input")
	compiled, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: desiredIntent, Policy: desiredPolicy, RuntimeSnapshot: snapshot})
	mustNoErr(t, err)
	operator := platformProducerPrincipal()
	operator.ActorID = "operator-replay"
	replay, err := server.materializePlatformCompilation(context.Background(), compiled, operator, &platformConfigStoredInputs{Intent: intent, Policy: policy})
	testkit.Require(t, !(err != nil || replay.ReleaseArtifact.ID != produced.ID || replay.ReleaseArtifact.CreatedByID != platformproducer.Actor), "operator replay altered producer identity", err)
	testkit.WantErr(t, testkit.Err(server.reconcilePlatformConfigurationWithCapture(context.Background(), func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
		return platformIntentProjectionResponse{}, errors.New("capture unavailable")
	})), "capture failure hidden")
	_, held, _, _ := state.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "shadow")
	testkit.Require(t, held.ID == second.ID, "capture failure replaced shadow")
	activateTestProducer(t, server, "producer-paused", "paused")
	before := count
	if _, err := server.reconcilePlatformConfigurationWithCapture(context.Background(), capture); err != nil || count != before {
		t.Fatal("paused producer captured inputs", err)
	}
	for _, kind := range []string{model.PlatformArtifactKindReleaseSet, model.PlatformArtifactKindEdgeRouteBundle, model.PlatformArtifactKindDNSAnswerBundle, model.PlatformArtifactKindCaddyRouteConfig, model.PlatformArtifactKindPolicySnapshot} {
		if lkg, err := state.GetPlatformLKG(kind, "global"); err != nil || lkg != nil {
			t.Fatal("shadow producer changed LKG", kind, err)
		}
		for _, channel := range []string{"gray", "full"} {
			if _, _, found, err := state.GetActivePlatformArtifact(kind, "global", channel); err != nil || found {
				t.Fatal("producer activated serving", kind, channel, err)
			}
		}
	}
}

func TestProducerPreservesInputAuthorsAndRejectsConflictingContent(t *testing.T) {
	state, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	request := platformconfig.CompileRequest{Intent: platformconfig.PlatformIntent{Generation: "authored-intent", Scope: "global", Routes: []platformconfig.RouteIntent{{Hostname: "app.example.test", UpstreamURL: "http://origin:8080", Enabled: true}}}, Policy: platformconfig.PolicySnapshot{Generation: "authored-policy", Scope: "global"}}
	compiled, err := platformconfig.Compile(request)
	mustNoErr(t, err)
	creator := platformProducerPrincipal()
	creator.ActorID = "operator"
	original, err := server.materializePlatformCompilation(context.Background(), compiled, creator, nil)
	mustNoErr(t, err)
	inputs, err := state.EnsurePlatformProducerInputs(t.Context(), compiled, platformProducerPrincipal())
	mustNoErr(t, err)
	testkit.Require(t, !(inputs.Intent.ID != original.IntentArtifact.ID || inputs.Policy.ID != original.PolicyArtifact.ID || inputs.Intent.CreatedByID != creator.ActorID || inputs.Policy.CreatedByID != creator.ActorID), "producer replaced immutable authors")
	request.Intent.Routes[0].UpstreamURL = "http://changed:8080"
	changed, err := platformconfig.Compile(request)
	mustNoErr(t, err)
	if _, err = state.EnsurePlatformProducerInputs(t.Context(), changed, platformProducerPrincipal()); !errors.Is(err, store.ErrConflict) {
		t.Fatal("same input generation accepted other content", err)
	}
	a, err := state.GetPlatformArtifact(original.IntentArtifact.ID)
	testkit.Require(t, !(err != nil || a.ContentHash != original.IntentArtifact.ContentHash || a.CreatedByID != creator.ActorID), "rejected producer changed input", err)
}

func TestPlatformProducerRechecksPolicyAfterCapture(t *testing.T) {
	for _, change := range []string{"paused", "manual target", "invalid compile", "canceled"} {
		t.Run(change, func(t *testing.T) {
			state, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
			activateTestProducer(t, server, "producer-enabled", "shadow")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			capture := func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
				if change == "paused" {
					activateTestProducer(t, server, "producer-pause", "paused")
				}
				if change == "canceled" {
					cancel()
				}
				if change == "manual target" {
					compiled, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: platformconfig.PlatformIntent{Generation: "manual", Scope: "global"}, Policy: platformconfig.PolicySnapshot{Generation: "manual", Scope: "global"}})
					mustNoErr(t, err)
					result, err := server.materializePlatformCompilation(context.Background(), compiled, platformProducerPrincipal(), nil)
					mustNoErr(t, err)
					if _, _, _, _, err = state.ReleasePlatformArtifact(result.ReleaseArtifact.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, platformProducerPrincipal()); err != nil {
						t.Fatal(err)
					}
				}
				now := time.Now().UTC()
				p := platformIntentProjectionResponse{Intent: platformconfig.PlatformIntent{Generation: "capture", Scope: "global"}, Policy: platformconfig.PolicySnapshot{Generation: "capture-policy", Scope: "global"}, RuntimeSnapshot: platformconfig.RuntimeSnapshot{CapturedAt: &now}}
				if change == "invalid compile" {
					p.Intent.Routes = []platformconfig.RouteIntent{{Hostname: "bad", Enabled: true}}
				}
				return p, nil
			}
			testkit.WantErr(t, testkit.Err(server.reconcilePlatformConfigurationWithCapture(ctx, capture)), "changed authority or failed capture published")
			a, _, found, _ := state.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "shadow")
			if change == "manual target" {
				testkit.Require(t, !(!found || a.Metadata[platformproducer.PolicyReleaseMetadata] != ""), "manual publication overwritten")
			} else if found {
				t.Fatal("rejected producer changed target")
			}
		})
	}
}

func TestProducerPolicyAPIRejectsInvalidModes(t *testing.T) {
	_, server, _, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	for _, mode := range []string{"full", "shadow"} {
		r := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", admin, model.PlatformArtifactCreateRequest{ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: platformproducer.Scope}, Generation: "policy-" + mode, Content: map[string]any{"schema_version": platformproducer.Schema, "generation": "policy-" + mode, "mode": mode, "input_source": "business-static-intent", "static_intent_artifact_id": "synthetic-base", "static_intent_digest": "sha256:" + strings.Repeat("a", 64), "target_scope": "global", "interval_seconds": 30, "refresh_seconds": 300}})
		if r.Code != 201 {
			t.Fatal(r.Body.String())
		}
		var created model.PlatformArtifactResponse
		mustDecodeJSON(t, r, &created)
		r = performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+created.Artifact.ID+"/validate", admin, model.PlatformArtifactValidateRequest{DryRun: false})
		if mode == "full" && r.Code != 409 || mode == "shadow" && r.Code != 200 {
			t.Fatal(r.Code, r.Body.String())
		}
		if mode == "shadow" {
			if _, _, _, _, err := server.store.ReleasePlatformArtifact(created.Artifact.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "full", SoftOverride: true, Reason: "unsupported producer mode"}, platformProducerPrincipal()); !errors.Is(err, store.ErrConflict) {
				t.Fatal("producer policy entered serving", err)
			}
		}
	}
}

func TestPlatformProducerBackgroundCancellationAndIndependentWriter(t *testing.T) {
	const fixture = "producer-leadership"
	state, server, _, _, _, _ := setupAppDomainTestServerWithDatabase(t, "example.test", newStoreTestDatabase(t, fixture))
	observer := openStoreTestSQL(t, fixture)
	started := make(chan struct{}, 1)
	server.log = log.New(producerLeadershipLog{started}, "", 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { server.StartBackgroundPlatformConfiguration(ctx); close(done) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("producer never acquired leadership")
	}
	if acquired, err := state.WithAdvisoryLock(context.Background(), "unrelated-config-writer", nil); !acquired || err != nil {
		t.Fatal("producer blocked unrelated writer", err)
	}
	var free bool
	mustNoErr(t, observer.QueryRowContext(t.Context(), `SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))`, platformproducer.Actor).Scan(&free))
	if free {
		t.Fatal("running producer did not hold leadership")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("canceled background producer did not stop")
	}
	// Canceling a pgx ping can close its socket asynchronously. Require
	// PostgreSQL to release the lock to an independent session within 1s.
	drain, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if _, err := observer.ExecContext(drain, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, platformproducer.Actor); err != nil {
		t.Fatal("canceled producer still holds the database lock", err)
	}
	if acquired, err := state.WithAdvisoryLock(context.Background(), platformproducer.Actor, nil); !acquired || err != nil {
		t.Fatal("canceled producer retained leadership", err)
	}
}

type producerLeadershipLog struct{ started chan struct{} }

func (w producerLeadershipLog) Write(p []byte) (int, error) {
	if strings.Contains(string(p), "leadership acquired") {
		select {
		case w.started <- struct{}{}:
		default:
		}
	}
	return len(p), nil
}
