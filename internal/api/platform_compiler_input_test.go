package api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestCompactOnlyCompileNeverStoresFullInputAndReportsNotRetained(t *testing.T) {
	st, server, tenant, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	testkit.Require(t, server.compilerInputOmitOriginal, "production server did not default to compact-only compilation")
	at := time.Now().UTC().Add(-time.Minute)
	req := platformConfigCompileRequest{Intent: platformconfig.PlatformIntent{Generation: "compact-intent"}, Policy: platformconfig.PolicySnapshot{Generation: "compact-policy"},
		RuntimeSnapshot: platformconfig.RuntimeSnapshot{CapturedAt: &at, Facts: map[string]any{"raw": "never persist this full snapshot"}}}
	r := mustJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile", admin, req, http.StatusCreated)
	var compiled platformConfigCompileResponse
	mustDecodeJSON(t, r, &compiled)
	testkit.Require(t, compiled.Lineage.CompilerVersion == platformconfig.CompactOnlyInputCompilerVersion, "wrong contract")
	if _, err := st.GetPlatformCompilerInput(compiled.Lineage.InputSnapshotDigest); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("full original persisted", err)
	}
	path := "/v1/admin/artifacts/" + compiled.ReleaseArtifact.ID + "/compiler-input"
	for _, suffix := range []string{"", "?view=full"} {
		r := performJSONRequest(t, server, http.MethodGet, path+suffix, admin, nil)
		if r.Code != http.StatusGone || !strings.Contains(r.Body.String(), "not retained") {
			t.Fatal("absence misreported", r.Code, r.Body.String())
		}
	}
	if r := performJSONRequest(t, server, http.MethodGet, path, tenant, nil); r.Code != http.StatusForbidden {
		t.Fatal("retention state disclosed to tenant")
	}
	r = performJSONRequest(t, server, http.MethodGet, path+"?view=dns_configuration", admin, nil)
	if r.Code != http.StatusOK || strings.Contains(r.Body.String(), "never persist") {
		t.Fatal("operational view unavailable or contains replay", r.Code, r.Body.String())
	}
	mustNoErr(t, st.CheckPlatformInputRead(t.Context(), []store.PlatformInputReadSelection{{ArtifactID: compiled.ReleaseArtifact.ID, ContentHash: compiled.ReleaseArtifact.ContentHash}}))
}

func TestCompilerInputIsFrozenReplayableAndAdminOnly(t *testing.T) {
	state, server, tenant, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	// Historical reader compatibility fixture; production no longer selects
	// the v36 writer through environment or ServerConfig.
	server.compilerInputOmitOriginal = false
	now := time.Now().UTC()
	request := platformConfigCompileRequest{Intent: platformconfig.PlatformIntent{Generation: "intent", Scope: "global", Routes: []platformconfig.RouteIntent{{Hostname: "app.example.test", UpstreamURL: "http://origin:8080", Enabled: true}}}, Policy: platformconfig.PolicySnapshot{Generation: "policy", Scope: "global"}, RuntimeSnapshot: platformconfig.RuntimeSnapshot{CapturedAt: &now, Facts: map[string]any{"source_revision": "original"}}}
	r := performJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile", admin, request)
	if r.Code != 201 {
		t.Fatal(r.Body.String())
	}
	var first platformConfigCompileResponse
	mustDecodeJSON(t, r, &first)
	path := "/v1/admin/artifacts/" + first.ReleaseArtifact.ID + "/compiler-input"
	if r := performJSONRequest(t, server, http.MethodGet, path, tenant, nil); r.Code != 403 {
		t.Fatal("tenant read compiler input", r.Code)
	}
	r = performJSONRequest(t, server, http.MethodGet, path, admin, nil)
	if r.Code != 200 {
		t.Fatal(r.Body.String())
	}
	var input struct {
		Digest   string                         `json:"input_snapshot_digest"`
		Snapshot platformconfig.RuntimeSnapshot `json:"runtime_snapshot"`
	}
	mustDecodeJSON(t, r, &input)
	testkit.Require(t, !(input.Digest != first.Lineage.InputSnapshotDigest || input.Snapshot.CapturedAt == nil || !input.Snapshot.CapturedAt.Equal(now) || input.Snapshot.Facts["source_revision"] != "original"), "frozen input differs")
	r = performJSONRequest(t, server, http.MethodGet, path+"?view=dns_configuration", admin, nil)
	if r.Code != 200 {
		t.Fatal(r.Body.String())
	}
	var projected struct {
		Original   string                         `json:"input_snapshot_digest"`
		Projection string                         `json:"projection"`
		Digest     string                         `json:"projection_digest"`
		Snapshot   platformconfig.RuntimeSnapshot `json:"runtime_snapshot"`
	}
	mustDecodeJSON(t, r, &projected)
	wantDigest, _ := platformconfig.RuntimeSnapshotDigest(projected.Snapshot)
	testkit.Require(t, !(projected.Original != input.Digest || projected.Projection != "dns_configuration" || projected.Digest != wantDigest || projected.Digest == input.Digest || projected.Snapshot.Facts != nil || projected.Snapshot.CapturedAt == nil || !projected.Snapshot.CapturedAt.Equal(now)), "projection renewed observations or misrepresented original bytes")
	for _, query := range []string{"?view=future", "?view=full&view=dns_configuration"} {
		if r := performJSONRequest(t, server, http.MethodGet, path+query, admin, nil); r.Code != 400 {
			t.Fatal("ambiguous projection accepted", r.Code)
		}
	}
	if r := performJSONRequest(t, server, http.MethodGet, path+"?view=dns_configuration", tenant, nil); r.Code != 403 {
		t.Fatal("projection bypassed administrative authorization")
	}
	r = performJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile-from-artifacts", admin, platformConfigCompileArtifactsRequest{IntentArtifactID: first.IntentArtifact.ID, PolicyArtifactID: first.PolicyArtifact.ID, RuntimeSnapshot: input.Snapshot})
	if r.Code != 201 {
		t.Fatal("retained input cannot be replayed", r.Body.String())
	}
	var replay platformConfigCompileResponse
	mustDecodeJSON(t, r, &replay)
	testkit.Require(t, !(replay.ReleaseArtifact.ID != first.ReleaseArtifact.ID || replay.RouteArtifact.ContentHash != first.RouteArtifact.ContentHash), "retained input produced different output")
	// A malformed normalized snapshot must not be persisted under another digest.
	bad := input.Snapshot
	bad.PolicyGeneration = "different"
	if err := state.EnsurePlatformCompilerInput(bad, input.Digest); err == nil {
		t.Fatal("mismatched input digest stored")
	}
	if _, err := server.reconcilePlatformConfigurationWithCapture(context.Background(), nil); err != nil {
		t.Fatal("missing producer policy should remain inert", err)
	}
	for _, kind := range []string{model.PlatformArtifactKindReleaseSet, model.PlatformArtifactKindPolicySnapshot} {
		if lkg, err := state.GetPlatformLKG(kind, "global"); err != nil || lkg != nil {
			t.Fatal("input retention activated LKG")
		}
	}
}

func TestDNSConfigurationProjectionRetainsSelectionAndDoesNotMutateReplay(t *testing.T) {
	now := time.Now().UTC()
	selection := &model.DNSPhysicalSelection{PrimaryEdgeID: "edge-a", CapturedAt: now}
	original := platformconfig.RuntimeSnapshot{CapturedAt: &now, IntentGeneration: "intent", PolicyGeneration: "policy",
		Facts:         map[string]any{"bulky_replay": "kept in full snapshot"},
		DNSSelections: []platformconfig.DNSSelectionObservation{{NodeID: "dns-a", ObservedAt: now, PhysicalSelection: selection, PhysicalEvidence: []byte(`{"replay":"retained"}`)}}}
	projected := dnsConfigurationInput(original)
	testkit.Require(t, !(len(original.DNSSelections[0].PhysicalEvidence) == 0 || len(projected.DNSSelections[0].PhysicalEvidence) != 0 || projected.Facts != nil || projected.DNSSelections[0].PhysicalSelection != selection || !projected.DNSSelections[0].ObservedAt.Equal(now)), "projection changed authority, observation time or stored replay")
}

func TestCompilerInputViewUsesExplicitSignedRuntimeContract(t *testing.T) {
	_, server, _, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	// Exercise the retained v37 signed read contract, not writer selection.
	server.compilerInputOmitOriginal = false
	at := time.Now().UTC().Add(-time.Minute)
	req := platformConfigCompileRequest{Intent: platformconfig.PlatformIntent{Generation: "independent-intent"},
		Policy:          platformconfig.PolicySnapshot{Generation: "independent-policy", RuntimeInputMode: platformconfig.RuntimeInputConfigurationV1},
		RuntimeSnapshot: platformconfig.RuntimeSnapshot{CapturedAt: &at, Facts: map[string]any{"audit": "full-only"}}}
	r := mustJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile", admin, req, http.StatusCreated)
	var compiled platformConfigCompileResponse
	mustDecodeJSON(t, r, &compiled)
	path := "/v1/admin/artifacts/" + compiled.ReleaseArtifact.ID + "/compiler-input"
	for _, view := range []string{"full", "dns_configuration"} {
		r = mustJSONRequest(t, server, http.MethodGet, path+"?view="+view, admin, nil, http.StatusOK)
		var body struct {
			Original string                         `json:"input_snapshot_digest"`
			Runtime  string                         `json:"runtime_input_digest"`
			Snapshot platformconfig.RuntimeSnapshot `json:"runtime_snapshot"`
		}
		mustDecodeJSON(t, r, &body)
		testkit.Require(t, !(body.Original != compiled.Lineage.InputSnapshotDigest || body.Snapshot.CapturedAt == nil || !body.Snapshot.CapturedAt.Equal(at)), "view changed provenance or original time")
		if view == "full" {
			testkit.Require(t, !(body.Runtime != "" || body.Snapshot.Facts["audit"] != "full-only"), "full view stopped reading original")
		} else if body.Runtime != compiled.Lineage.RuntimeInputDigest || body.Runtime == body.Original || body.Snapshot.Facts != nil {
			t.Fatal("DNS view did not disclose its distinct signed input")
		}
	}
}
