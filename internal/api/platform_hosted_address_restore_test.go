package api

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	pc "fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

func TestHostedRestoreIgnoresOnlyAnExactRollbackOfTheVerifiedParent(t *testing.T) {
	const historyFence = 3
	now := time.Now()
	parent := model.PlatformArtifact{ID: "signed-parent", Generation: "generation-1", Status: model.PlatformArtifactStatusValidated}
	verified := model.PlatformArtifactRelease{
		ID: "verified-full", ArtifactID: parent.ID, ArtifactKind: model.PlatformArtifactKindReleaseSet,
		ScopeKey: pc.GlobalScopeKey, Generation: parent.Generation, ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		Status: model.PlatformArtifactReleaseStatusSuperseded, FencingToken: 10,
		VerificationState: model.PlatformArtifactVerificationStateVerified, VerifiedAt: &now, VerifiedLKGGeneration: parent.Generation,
	}
	rollback := verified
	rollback.ID, rollback.Status, rollback.FencingToken = "rollback-full", model.PlatformArtifactReleaseStatusActive, 12
	rollback.VerificationState, rollback.VerifiedAt = model.PlatformArtifactVerificationStateServingUnverified, nil
	rollback.PinnedRollbackGeneration, rollback.RollbackTargetGeneration = parent.Generation, parent.Generation
	rollback.ReleasedByType, rollback.ReleasedByID = model.ActorTypeBootstrap, platformproducer.Actor
	if !hostedRestoreExactRollback(parent, rollback, verified, historyFence) {
		t.Fatal("exact producer rollback of the verified artifact did not qualify for the no-op check")
	}
	for _, test := range []struct {
		name string
		edit func(*model.PlatformArtifactRelease, *model.PlatformArtifactRelease)
	}{
		{"different artifact", func(r, v *model.PlatformArtifactRelease) { r.ArtifactID = "candidate" }},
		{"not a rollback", func(r, v *model.PlatformArtifactRelease) { r.RollbackTargetGeneration = "" }},
		{"another producer", func(r, v *model.PlatformArtifactRelease) { r.ReleasedByID = "operator" }},
		{"wrong scope", func(r, v *model.PlatformArtifactRelease) { r.ScopeKey = "cell" }},
		{"wrong channel", func(r, v *model.PlatformArtifactRelease) { r.ReleaseChannel = "gray" }},
		{"replayed head", func(r, v *model.PlatformArtifactRelease) { r.FencingToken = v.FencingToken }},
		{"history is not superseded", func(r, v *model.PlatformArtifactRelease) { v.Status = model.PlatformArtifactReleaseStatusActive }},
		{"before the restore history", func(r, v *model.PlatformArtifactRelease) { v.FencingToken = historyFence }},
		{"historical verification missing", func(r, v *model.PlatformArtifactRelease) { v.VerifiedAt = nil }},
		{"historical verification bypassed", func(r, v *model.PlatformArtifactRelease) { v.BypassedInvariants = []string{"convergence"} }},
	} {
		t.Run(test.name, func(t *testing.T) {
			r, v := rollback, verified
			test.edit(&r, &v)
			if hostedRestoreExactRollback(parent, r, v, historyFence) {
				t.Fatal("different or unverified evidence admitted")
			}
		})
	}
}

func TestHostedRestoreNoOpRequiresExactDeclaration(t *testing.T) {
	const target = "alias.example.test"
	plan := pc.HostedDeclarationRestorePlan{Target: target, Family: "A", Held: pc.HostedAddressHold{Address: "192.0.2.2"}}
	payload := pc.DNSArtifactPayload{Records: []pc.DNSIntent{
		{Hostname: "other.example.test", Type: "A", Values: []string{"192.0.2.2"}},
		{Hostname: target, Type: "AAAA", Values: []string{"2001:db8::2"}},
		{Hostname: target, Type: "A", Values: []string{"192.0.2.1"}},
	}}
	if hostedRestoreDeclarationPresent(payload, target, plan) {
		t.Fatal("a different name, family, or address is not the requested declaration")
	}
	payload.Records[2].Values = append(payload.Records[2].Values, plan.Held.Address)
	if !hostedRestoreDeclarationPresent(payload, target, plan) {
		t.Fatal("the exact retained declaration was not recognized")
	}
}

func TestHostedRestoreDiscoveryAfterExactRollback(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		declared, rollback, ok bool
	}{
		{"same signed declaration", true, true, true},
		{"declaration absent", false, true, false},
		{"no exact rollback message", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const fixture, target, held = "restore-discovery", "alias.example.test", "9.9.9.9"
			const previous, selected = "verified-full", "rollback-full"
			digest := "sha256:" + strings.Repeat("a", 64)
			st := newStoreTestDatabase(t, fixture)
			s := NewServer(st, auth.New(st, ""), nil, ServerConfig{BundleSigningKey: "synthetic-restore-signing", BundleSigningKeyID: "key"})
			policy := pc.NormalizePolicySnapshot(pc.PolicySnapshot{Scope: pc.GlobalScopeKey, Generation: "policy", DNSReadiness: &pc.DNSReadinessPolicy{
				ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 5, FactFreshnessSeconds: 120, MaxConcurrency: 1, MaxProbes: 10,
			}})
			policyDigest, err := pc.Digest(policy)
			if err != nil {
				t.Fatal(err)
			}
			probe := pc.DNSReadinessProbe{EdgeID: "edge-a", EdgeGroupID: "cell-a", Address: "8.8.8.8", Hostname: "app.example.test", Path: "/", RouteDigest: digest}
			probe.ID, err = pc.DNSReadinessProbeID(probe)
			if err != nil {
				t.Fatal(err)
			}
			lineage := pc.Lineage{IntentGeneration: "intent", PolicyGeneration: policy.Generation, IntentDigest: digest, PolicyDigest: policyDigest, InputSnapshotDigest: digest, CompilerVersion: pc.CompilerVersion}
			record := pc.DNSIntent{Hostname: target, Type: "A", TTL: 60, Values: []string{probe.Address}, RecordKind: model.EdgeDNSRecordKindCustomDomainTarget, AppID: "app-a", TenantID: "tenant-a"}
			if tc.declared {
				record.Values = append(record.Values, held)
			}
			payload := pc.DNSArtifactPayload{Schema: pc.SchemaVersion, Generation: lineage.IntentGeneration, Policy: policy, Lineage: lineage, Records: []pc.DNSIntent{record},
				ReadinessPlan: &pc.DNSReadinessPlan{Probes: []pc.DNSReadinessProbe{probe}, Records: []pc.DNSReadinessRecord{{Hostname: target, MinimumHealthyEdges: 1,
					Targets: []pc.DNSReadinessTarget{{EdgeID: probe.EdgeID, EdgeGroupID: probe.EdgeGroupID, Address: probe.Address, Family: "A", ProbeIDs: []string{probe.ID}}},
				}}}}
			asJSON := func(v any) string {
				t.Helper()
				raw, err := json.Marshal(v)
				if err != nil {
					t.Fatal(err)
				}
				return string(raw)
			}
			var content map[string]any
			if err := json.Unmarshal([]byte(asJSON(payload)), &content); err != nil {
				t.Fatal(err)
			}
			child, err := st.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindDNSAnswerBundle,
				Generation: "dns", Status: model.PlatformArtifactStatusValidated, Content: content, Metadata: pc.LineageMetadata(lineage)})
			if err != nil {
				t.Fatal(err)
			}
			parent, err := st.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindReleaseSet,
				Generation: "publication", Status: model.PlatformArtifactStatusValidated,
				Content: map[string]any{"artifact_ids": []string{child.ID}, "artifact_kinds": []string{child.ArtifactKind}}})
			if err != nil {
				t.Fatal(err)
			}
			at := time.Now().UTC().Truncate(time.Microsecond)
			lkg, err := platformsafety.SignPlatformLKGSnapshot(model.PlatformLKGSnapshot{ID: "signed-lkg", ArtifactID: parent.ID,
				ArtifactKind: parent.ArtifactKind, Scope: parent.Scope, ScopeKey: parent.ScopeKey, SchemaVersion: parent.SchemaVersion,
				Generation: parent.Generation, GenerationSequence: parent.GenerationSequence, ContentHash: parent.ContentHash, ArtifactProvenance: parent.Provenance,
				VerifiedByReleaseID: previous, VerificationEvidenceHash: digest, ExpiresAt: at.Add(time.Hour), CreatedAt: at, UpdatedAt: at}, s.bundleKeyring())
			if err != nil {
				t.Fatal(err)
			}
			// Seed the durable state left by an earlier verification and a later
			// rollback. Do not create any converged consumer receipts for the new fence.
			db := openStoreTestSQL(t, fixture)
			insert := func(query string, args ...any) {
				t.Helper()
				if _, err := db.ExecContext(t.Context(), query, args...); err != nil {
					t.Fatal(err)
				}
			}
			lane := platformsafety.ReleaseLaneKey(parent.ArtifactKind, parent.ScopeKey, "full")
			insert(`INSERT INTO fugue_platform_artifact_releases
				(id,artifact_id,artifact_kind,scope_key,scope_json,generation,release_channel,status,lane_key,fencing_token,
				 verification_state,verified_lkg_generation,verified_at,rollback_target_generation,pinned_rollback_generation,released_by_type,released_by_id,released_at,created_at,updated_at)
				VALUES($1,$3,$4,$5,$6,$7,'full','superseded',$8,10,'verified',$7,$9,'','',$11,$12,$9,$9,$9),
				      ($2,$3,$4,$5,$6,$7,'full','active',$8,12,'serving_unverified','',NULL,$7,$7,$11,$12,$10,$10,$10)`,
				previous, selected, parent.ID, parent.ArtifactKind, parent.ScopeKey, asJSON(parent.Scope), parent.Generation, lane, at.Add(-time.Minute), at,
				model.ActorTypeBootstrap, platformproducer.Actor)
			insert(`INSERT INTO fugue_platform_release_lanes(lane_key,artifact_kind,scope_key,release_channel,fencing_token,version,active_release_id,updated_at)
				VALUES($1,$2,$3,'full',12,1,$4,$5)`, lane, parent.ArtifactKind, parent.ScopeKey, selected, at)
			insert(`INSERT INTO fugue_platform_lkg_snapshots
				(id,artifact_id,artifact_kind,scope_key,scope_json,schema_version,generation,generation_sequence,content_hash,
				 artifact_provenance_json,verified_by_release_id,verification_evidence_hash,snapshot_provenance_json,expires_at,created_at,updated_at)
				VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$15)`,
				lkg.ID, lkg.ArtifactID, lkg.ArtifactKind, lkg.ScopeKey, asJSON(lkg.Scope), lkg.SchemaVersion, lkg.Generation, lkg.GenerationSequence,
				lkg.ContentHash, asJSON(lkg.ArtifactProvenance), lkg.VerifiedByReleaseID, lkg.VerificationEvidenceHash, asJSON(lkg.SnapshotProvenance), lkg.ExpiresAt, at)
			if tc.rollback {
				insert(`INSERT INTO fugue_platform_release_messages
					(id,release_id,artifact_id,artifact_kind,scope_key,scope_json,generation,release_channel,message_type,created_at)
					VALUES('rollback-message',$1,$2,$3,$4,$5,$6,'full','rollback',$7)`,
					selected, parent.ID, parent.ArtifactKind, parent.ScopeKey, asJSON(parent.Scope), parent.Generation, at)
			}
			s.hostedDeclarationRestore = &pc.HostedDeclarationRestorePlan{Target: target, Family: "A", Held: pc.HostedAddressHold{EdgeID: "edge-b", EdgeGroupID: "cell-b", Address: held},
				History: pc.PreviousTrafficPublicationReference{FencingToken: 8}}
			plan, base, err := s.discoverHostedDeclarationRestore(t.Context(), platformproducer.Policy{Mode: "serving", InputSource: "business-static-intent", TargetScope: pc.GlobalScopeKey})
			if plan != nil || base.ID != "" || (tc.ok && err != nil) || (!tc.ok && (err == nil || !strings.Contains(err.Error(), "needs a newer verified full"))) {
				t.Fatalf("unexpected discovery: plan=%+v base=%+v err=%v", plan, base, err)
			}
			_, current, found, err := st.GetActivePlatformArtifactWithReaderContext(t.Context(), parent.ArtifactKind, parent.ScopeKey, "full", nil)
			if err != nil || !found || current.ID != selected || current.FencingToken != 12 || current.VerifiedAt != nil || current.VerificationState != model.PlatformArtifactVerificationStateServingUnverified {
				t.Fatalf("discovery changed rollback verification: %+v %v", current, err)
			}
			currentLKG, err := st.GetPlatformLKGContext(t.Context(), parent.ArtifactKind, parent.ScopeKey)
			if err != nil || currentLKG == nil || currentLKG.ID != lkg.ID || currentLKG.VerifiedByReleaseID != previous {
				t.Fatalf("discovery changed the last verified release: %+v %v", currentLKG, err)
			}
		})
	}
}
