package api

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/testkit"
)

func createTestStaticIntent(t *testing.T, s *Server, gen, upstream string) model.PlatformArtifact {
	t.Helper()
	intent := platformconfig.PlatformIntent{SchemaVersion: platformconfig.SchemaVersion, Scope: "global", Generation: gen, Routes: []platformconfig.RouteIntent{{Hostname: "static.example", UpstreamURL: upstream, Enabled: true}}, DNS: []platformconfig.DNSIntent{{Hostname: "text.example", Type: "TXT", Values: []string{"stable"}, TTL: 60, ValueExpirations: map[string]time.Time{"stable": time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)}}}}
	a, err := s.store.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPlatformIntent, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: "global"}, Generation: gen, Content: mustPlatformIntentContent(intent)})
	mustNoErr(t, err)
	a, err = s.store.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "static", Pass: true}})
	mustNoErr(t, err)
	return a
}

func TestStaticIntentCaptureIgnoresAmbientRoutesAndDNS(t *testing.T) {
	_, s, tenant, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	base := createTestStaticIntent(t, s, "base", "http://static:8080")
	input, err := s.loadStaticPlatformIntent(base.ID, base.ContentHash)
	mustNoErr(t, err)
	principal := platformProducerPrincipal()
	first, err := s.capturePlatformIntentWithStatic(context.Background(), principal, input)
	mustNoErr(t, err)
	s.platformRoutes = []model.PlatformRoute{{Hostname: "ambient.example", UpstreamURL: "http://wrong:9999"}}
	s.dnsStaticRecords = []model.EdgeDNSRecord{{Name: "text.example", Type: "TXT", Values: []string{"wrong"}, TTL: 1}}
	second, err := s.capturePlatformIntentWithStatic(context.Background(), principal, input)
	mustNoErr(t, err)
	testkit.Require(t, !(!reflect.DeepEqual(first.Intent, second.Intent) || !reflect.DeepEqual(first.Policy, second.Policy)), "ambient configuration changed pinned input")
	for _, r := range second.Intent.Routes {
		testkit.Require(t, r.Hostname != "ambient.example", "ambient route imported")
	}
	for _, r := range second.Intent.DNS {
		testkit.Require(t, !(r.Hostname == "text.example" && (len(r.Values) != 1 || r.Values[0] != "stable" || len(r.ValueExpirations) != 1)), "static value or expiration lost")
	}
	policy := createTestProjectionPolicy(t, s, base, "preview-static", "shadow")
	path := "/v1/admin/platform-config/routes/project?producer_policy_artifact_id=" + policy.ID + "&view=runtime"
	r := performJSONRequest(t, s, http.MethodGet, path, admin, nil)
	if r.Code != 200 {
		t.Fatal(r.Body.String())
	}
	var projection platformIntentProjectionResponse
	mustDecodeJSON(t, r, &projection)
	testkit.Require(t, reflect.DeepEqual(projection.Intent, second.Intent), "HTTP projection differs from pinned capture")
	if r = performJSONRequest(t, s, http.MethodGet, path, tenant, nil); r.Code != 403 {
		t.Fatal("tenant read platform input")
	}
	for _, ref := range []string{"missing", policy.Generation, policy.ID + "&producer_policy_artifact_id=" + policy.ID} {
		r = performJSONRequest(t, s, http.MethodGet, "/v1/admin/platform-config/routes/project?producer_policy_artifact_id="+ref, admin, nil)
		testkit.Require(t, r.Code != 200, "invalid exact ref fell back to environment", ref)
	}
	if _, err = s.loadStaticPlatformIntent(base.ID, "sha256:wrong"); err == nil {
		t.Fatal("wrong static digest accepted")
	}
	s.bundleRevokedKeyIDs = append(s.bundleRevokedKeyIDs, base.Provenance.KeyID)
	if _, err = s.loadStaticPlatformIntent(base.ID, base.ContentHash); err == nil {
		t.Fatal("revoked static intent accepted")
	}
}

func TestProducerUsesPinnedStaticIntentAndSwitchesVersions(t *testing.T) {
	state := newStoreTestDatabase(t, "")
	s := NewServer(state, auth.New(state, ""), nil, ServerConfig{BundleSigningKey: "static-intent-test-key", BundleSigningKeyID: "static-key"})
	// Retained legacy full-input replay is a reader compatibility fixture.
	s.compilerInputOmitOriginal = false
	s.platformRoutes = []model.PlatformRoute{{Hostname: "ambient.example", UpstreamURL: "http://ambient:8080"}}
	first := createTestStaticIntent(t, s, "base-one", "http://first:8080")
	second := createTestStaticIntent(t, s, "base-two", "http://second:8080")
	var previous model.PlatformArtifactRelease
	for i, base := range []model.PlatformArtifact{first, second} {
		p := platformproducer.Policy{SchemaVersion: platformproducer.Schema, Generation: base.Generation + "-control", Mode: "shadow", InputSource: "business-static-intent", StaticIntentArtifactID: base.ID, StaticIntentDigest: base.ContentHash, TargetScope: "global", IntervalSeconds: 30, RefreshSeconds: 300}
		raw, _ := json.Marshal(p)
		var content map[string]any
		json.Unmarshal(raw, &content)
		a, err := state.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: platformproducer.Scope}, Generation: p.Generation, Content: content})
		mustNoErr(t, err)
		a, err = state.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "policy", Pass: true}})
		mustNoErr(t, err)
		if _, _, _, _, err = state.ReleasePlatformArtifact(a.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, platformProducerPrincipal()); err != nil {
			t.Fatal(err)
		}
		if _, err = s.reconcilePlatformConfiguration(context.Background()); err != nil {
			t.Fatal(err)
		}
		parent, release, found, err := state.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "shadow")
		testkit.Require(t, !(err != nil || !found || parent.Metadata[platformproducer.StaticIntentIDMetadata] != base.ID || parent.Metadata[platformproducer.StaticIntentDigestMetadata] != base.ContentHash), "pinned source not bound", err)
		testkit.Require(t, !(i > 0 && (release.ID == previous.ID || release.FencingToken != previous.FencingToken+1)), "new base did not publish")
		previous = release
		intent, err := state.GetPlatformArtifactByIdentity(model.PlatformArtifactKindPlatformIntent, "global", parent.Metadata["intent_generation"])
		mustNoErr(t, err)
		var desired platformconfig.PlatformIntent
		testkit.Require(t, !(decodeCompilerArtifactContent(intent, &desired) != nil || len(desired.Routes) != 1 || desired.Routes[0].Hostname != "static.example"), "producer used ambient route")
		frozen, err := state.GetPlatformArtifactContent(parent.Metadata["input_snapshot_digest"])
		mustNoErr(t, err)
		snapshot, err := platformconfig.DecodeRuntimeSnapshotContent(frozen.Content)
		mustNoErr(t, err)
		binding := snapshot.Facts["configuration_producer"].(map[string]any)
		testkit.Require(t, !(binding["static_intent_artifact_id"] != base.ID || binding["static_intent_digest"] != base.ContentHash), "replay lost source reference")
		policy, err := state.GetPlatformArtifactByIdentity(model.PlatformArtifactKindPolicySnapshot, "global", parent.Metadata["policy_generation"])
		mustNoErr(t, err)
		var typedPolicy platformconfig.PolicySnapshot
		decodeCompilerArtifactContent(policy, &typedPolicy)
		compiled, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: desired, Policy: typedPolicy, RuntimeSnapshot: snapshot})
		mustNoErr(t, err)
		replay, err := s.materializePlatformCompilation(context.Background(), compiled, platformProducerPrincipal(), &platformConfigStoredInputs{Intent: intent, Policy: policy})
		testkit.Require(t, !(err != nil || replay.ReleaseArtifact.ID != parent.ID), "static binding not replayable", err)
	}
	if lkg, err := state.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global"); err != nil || lkg != nil {
		t.Fatal("static source changed LKG")
	}
}
