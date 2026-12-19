package store

import (
	"encoding/json"
	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/testfixture/celldns"
	"fugue/internal/testkit"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func testShadowObservationIsolation(t *testing.T, s *Store, parent model.PlatformArtifact, release model.PlatformArtifactRelease) func() {
	t.Helper()
	ids := parent.Content["artifact_ids"].([]any)
	child, err := s.GetPlatformArtifact(ids[0].(string))
	mustNoErr(t, err)
	topology, _, err := platformcontrol.DeclaredTrafficConsumerTopology(parent)
	mustNoErr(t, err)
	set, err := platformcontrol.BuildExpectedConsumerSet(platformcontrol.ExpectedConsumerSetBuildRequest{ReleaseSetID: parent.ID, ArtifactReleaseID: release.ID, ArtifactKind: child.ArtifactKind, Scope: parent.Scope, ScopeKey: parent.ScopeKey, Generation: child.Generation, Revision: 1, PreparedAt: time.Now().UTC(), Topology: topology})
	mustNoErr(t, err)
	set, err = s.CreatePlatformExpectedConsumerSet(set)
	mustNoErr(t, err)
	before, err := s.ListPlatformConsumers(child.ArtifactKind, parent.ScopeKey)
	testkit.Require(t, !(err != nil || len(before) != 1), "missing real serving baseline", err)
	lkg, err := s.GetPlatformLKG(parent.ArtifactKind, parent.ScopeKey)
	mustNoErr(t, err)
	member := set.Consumers[0]
	claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: before[0].CredentialID, TokenID: "isolated-shadow-token", Component: member.Component, NodeID: member.NodeID, AuthorityID: member.AuthorityID, ScopeKey: parent.ScopeKey, ArtifactKinds: []string{child.ArtifactKind}, IssuedAtUnix: time.Now().Add(-time.Minute).Unix(), ExpiresAtUnix: time.Now().Add(time.Hour).Unix()}
	ring := platformcontrol.PlatformComponentIdentityKeyring{ActiveKeyID: "identity", Keys: map[string]string{"identity": "synthetic-shadow-identity"}}
	token, e := platformcontrol.IssuePlatformComponentIdentity(ring, claims, time.Now().Add(-time.Second), time.Minute)
	testkit.Require(t, e == nil, e)
	claims, e = platformcontrol.ParsePlatformComponentIdentity(ring, token, time.Now())
	testkit.Require(t, e == nil, e)
	h := platformcontrol.PlatformConsumerHeartbeatEnvelope{ConsumerID: member.ConsumerID, Component: member.Component, NodeID: member.NodeID, ArtifactKind: child.ArtifactKind, ScopeKey: parent.ScopeKey, ReleaseSetID: parent.ID, ExpectedConsumerSetID: set.ID, FencingToken: release.FencingToken, ProtocolVersion: "v1", SchemaVersion: "v1", Sequence: 1, IssuedAt: time.Now().UTC(), Nonce: model.NewID("nonce"), GenerationSequence: child.GenerationSequence, DesiredGeneration: child.Generation, CandidateGeneration: child.Generation, CompatibilityCapabilities: before[0].CompatibilityCapabilities, ApplyStatus: "staged", ProbeStatus: "shadow_validated"}
	seal := func(h *platformcontrol.PlatformConsumerHeartbeatEnvelope) {
		h.EvidenceHash = testkit.Must(platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(*h))(t)
	}
	preserve := func() {
		t.Helper()
		current, e := s.ListPlatformConsumers(child.ArtifactKind, parent.ScopeKey)
		testkit.Require(t, !(e != nil || !reflect.DeepEqual(before, current)), "shadow changed serving observations", e)
		currentLKG, e := s.GetPlatformLKG(parent.ArtifactKind, parent.ScopeKey)
		testkit.Require(t, !(e != nil || !reflect.DeepEqual(lkg, currentLKG)), "shadow changed positive LKG", e)
	}
	for _, mode := range []string{"serving", "wrong-fence", "wrong-generation", "wrong-set", "foreign-node", "stale", "tampered-evidence"} {
		bad := h
		switch mode {
		case "serving":
			bad.ApplyStatus = "applied"
			bad.ProbeStatus = "passed"
		case "wrong-fence":
			bad.FencingToken++
		case "wrong-generation":
			bad.GenerationSequence++
		case "wrong-set":
			bad.ExpectedConsumerSetID = "foreign"
		case "foreign-node":
			bad.NodeID = "other"
		case "stale":
			bad.IssuedAt = time.Now().Add(-time.Hour)
		}
		seal(&bad)
		if mode == "tampered-evidence" {
			bad.EvidenceHash = "sha256:bad"
		}
		if _, e := s.AcceptPlatformShadowConsumerHeartbeat(claims, bad, time.Now().UTC(), celldns.Keys()); e == nil {
			t.Fatal("invalid shadow accepted", mode)
		}
		preserve()
	}
	seal(&h)
	other := claims
	other.HostShadowReleaseID = "superseded"
	if _, e := s.AcceptPlatformShadowConsumerHeartbeat(other, h, time.Now().UTC(), celldns.Keys()); e == nil {
		t.Fatal("credential scoped to another release was accepted")
	}
	preserve()
	proof, _, err := s.prepareCompilerInputConsumer(t.Context(), compilerInputConsumerIntent{expectedID: set.ID, heartbeat: &h})
	testkit.Require(t, !(err != nil || len(proof.inputs) == 0), "shadow input closure unavailable", err)
	digest := proof.inputs[0]
	counts := consumerInputCounts(t, s)
	testkit.NoErr(t, testkit.Err(s.db.Exec(`UPDATE fugue_platform_input_local_pins SET state='pending',verified_at=NULL WHERE content_hash=$1 AND state='verified'`, digest)))
	if _, err := s.AcceptPlatformShadowConsumerHeartbeat(claims, h, time.Now().UTC(), celldns.Keys()); err == nil || consumerInputCounts(t, s) != counts {
		t.Fatal("cold shadow advanced observation/audit", err)
	}
	plan, err := s.planConsumerInputPreparation(t.Context(), ConsumerInputPreparationContract{Version: 1, Mode: "shadow", ExpectedSetID: set.ID, Heartbeat: &h, OperationKey: "neutral-shadow-preparation", CompilerInputPreparationBudget: CompilerInputPreparationBudget{MaxInputs: 32, MaxRawBytes: 128 << 20, MaxStoredBytes: 128 << 20, MaxGetBytes: 448 << 20, MaxGetRequests: 32768, MaxSeconds: 30}}, "sha256:"+strings.Repeat("b", 64))
	mustNoErr(t, err)
	objects := &archiveTestObjects{failGet: true}
	if restored, err := restoreConsumerInputs(t.Context(), s.db, plan.Ticket, plan.VerificationKey, objects); err != nil || restored.Prepared || restored.ConsumerActivated || restored.Usage.GetRequests != 0 || consumerInputCounts(t, s) != counts {
		t.Fatal("shadow local full-readback changed business", restored, err)
	}
	if confirmed, err := s.confirmConsumerInputPreparation(t.Context(), plan.Ticket); err != nil || !confirmed.Prepared || confirmed.ConsumerActivated || consumerInputCounts(t, s) != counts {
		t.Fatal("shadow fresh trusted confirmation", confirmed, err)
	}
	// No objects or archive reader are configured. The original full DNS
	// fixture now proceeds from a new pool using only durable local pins.
	db, err := openPostgresDatabase(s.databaseURL)
	mustNoErr(t, err)
	t.Cleanup(func() { db.Close() })
	fresh := &Store{db: db, databaseURL: s.databaseURL}
	fresh.ConfigurePlatformArtifactSigning(s.platformArtifactSigningKeyring())
	s = fresh
	if _, e := s.AcceptPlatformShadowConsumerHeartbeat(claims, h, time.Now().UTC(), bundleauth.Keyring{}); e == nil {
		t.Fatal("shadow committed without signed audit")
	}
	empty, e := s.ListPlatformShadowConsumers(child.ArtifactKind, parent.ScopeKey)
	testkit.Require(t, !(e != nil || len(empty) != 0), "failed audit left shadow state", e)
	preserve()
	testkit.NoErr(t, testkit.Err(s.AcceptPlatformShadowConsumerHeartbeat(claims, h, time.Now().UTC(), celldns.Keys())), "valid independent observation rejected")
	preserve()
	testkit.WantErr(t, testkit.Err(s.AcceptPlatformShadowConsumerHeartbeat(claims, h, time.Now().UTC(), celldns.Keys())), "shadow replay accepted")
	h.Sequence++
	h.Nonce = model.NewID("nonce")
	h.IssuedAt = time.Now().UTC()
	seal(&h)
	var wg sync.WaitGroup
	failures := make([]error, 2)
	for i := range failures {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, failures[i] = s.AcceptPlatformShadowConsumerHeartbeat(claims, h, time.Now().UTC(), celldns.Keys())
		}(i)
	}
	wg.Wait()
	testkit.Require(t, (failures[0] == nil) != (failures[1] == nil), "concurrent duplicate shadow did not have exactly one winner", failures)
	preserve()
	shadow, err := s.ListPlatformShadowConsumers(child.ArtifactKind, parent.ScopeKey)
	testkit.Require(t, !(err != nil || len(shadow) != 1 || shadow[0].Sequence != h.Sequence || shadow[0].ID == before[0].ID), "isolated bounded slot invalid", shadow, err)
	// Older serving generation keeps advancing in its own replay domain.
	raw, _ := json.Marshal(before[0])
	var old platformcontrol.PlatformConsumerHeartbeatEnvelope
	testkit.Require(t, json.Unmarshal(raw, &old) == nil, "invalid serving fixture")
	old.Sequence++
	old.Nonce = model.NewID("nonce")
	old.IssuedAt = time.Now().UTC()
	seal(&old)
	h.Sequence++
	h.Nonce = model.NewID("nonce")
	h.IssuedAt = time.Now().UTC()
	seal(&h)
	var concurrent sync.WaitGroup
	results := make([]error, 2)
	concurrent.Add(2)
	go func() {
		defer concurrent.Done()
		_, results[0] = s.AcceptTrustedPlatformConsumerHeartbeat(claims, old.ExpectedConsumerSetID, old, time.Now().UTC(), platformcontrol.PlatformConsumerHeartbeatValidationPolicy{})
	}()
	go func() {
		defer concurrent.Done()
		_, results[1] = s.AcceptPlatformShadowConsumerHeartbeat(claims, h, time.Now().UTC(), celldns.Keys())
	}()
	concurrent.Wait()
	testkit.Require(t, !(results[0] != nil || results[1] != nil), "shadow and serving could not advance independently", results)
	before = testkit.Must(s.ListPlatformConsumers(child.ArtifactKind, parent.ScopeKey))(t)
	preserve()
	// No shadow facts may satisfy serving convergence, even after a capability read.
	return func() {
		h.Sequence++
		h.Nonce = model.NewID("nonce")
		h.IssuedAt = time.Now().UTC()
		seal(&h)
		previous, e := s.ListPlatformShadowConsumers(child.ArtifactKind, parent.ScopeKey)
		testkit.Require(t, e == nil, e)
		if _, e = s.AcceptPlatformShadowConsumerHeartbeat(claims, h, time.Now().UTC(), celldns.Keys()); e == nil {
			t.Fatal("superseded shadow observation accepted")
		}
		after, e := s.ListPlatformShadowConsumers(child.ArtifactKind, parent.ScopeKey)
		testkit.Require(t, !(e != nil || !reflect.DeepEqual(previous, after)), "rejected superseded shadow changed cursor", e)
		preserve()
	}
}
