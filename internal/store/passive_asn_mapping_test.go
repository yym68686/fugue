package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/schemamigrate"
)

func TestPostgresPassiveASNProjectsOnlyCurrentSignedClientMappings(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := newStoreTestDatabase(t, "passive-asn-mapping")
	configureTestPlatformArtifactSigning(s)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := s.db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(schemamigrate.PassiveASNWorkerSQL)
	create := func(scope, generation string, content map[string]any) model.PlatformArtifact {
		t.Helper()
		a, err := s.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPolicySnapshot,
			Scope: model.PlatformArtifactScope{Key: scope}, Generation: generation,
			Status: model.PlatformArtifactStatusValidated, Content: content})
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	want := []platformconfig.DNSClientPolicy{{NodeID: "dns-a", Rules: []platformconfig.DNSClientRule{{CIDR: "198.51.100.0/24", ASN: "64496"}}}}
	source := create("global", "mapping-input", map[string]any{"dns_client_policies": want})
	activate := func(generation, mode string) model.PlatformArtifact {
		t.Helper()
		policy := platformproducer.Policy{SchemaVersion: platformproducer.Schema, Generation: generation,
			Mode: mode, TargetScope: "global", InputSource: "business-static-intent",
			StaticIntentArtifactID: "fixture-static", StaticIntentDigest: "sha256:" + strings.Repeat("a", 64),
			DNSPolicyArtifactID: source.ID, DNSPolicyDigest: source.ContentHash, IntervalSeconds: 60, RefreshSeconds: 300}
		body, err := json.Marshal(policy)
		if err != nil {
			t.Fatal(err)
		}
		var content map[string]any
		if err := json.Unmarshal(body, &content); err != nil {
			t.Fatal(err)
		}
		gate := create(platformproducer.Scope, generation, content)
		exec(`UPDATE fugue_platform_artifact_releases SET status='superseded' WHERE status='active'`)
		now := time.Now().UTC()
		if _, err := pgInsertPlatformArtifactRelease(ctx, s.db, model.PlatformArtifactRelease{
			ID: "release-" + generation, ArtifactID: gate.ID, ArtifactKind: gate.ArtifactKind,
			ScopeKey: gate.ScopeKey, Scope: gate.Scope, Generation: gate.Generation,
			ReleaseChannel: model.PlatformArtifactReleaseChannelShadow, Status: model.PlatformArtifactReleaseStatusActive,
			Version: 1, FencingToken: 2, ReleasedAt: now, CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
		return gate
	}
	read := func() ([]platformconfig.DNSClientPolicy, error) {
		var raw []byte
		if err := s.db.QueryRowContext(ctx, `SELECT policies FROM fugue_passive_asn.client_mapping_v1()`).Scan(&raw); err != nil {
			return nil, err
		}
		var policies []platformconfig.DNSClientPolicy
		err := json.Unmarshal(raw, &policies)
		return policies, err
	}
	assertUnavailable := func(reason string) {
		t.Helper()
		if policies, err := read(); !errors.Is(err, sql.ErrNoRows) || policies != nil {
			t.Fatalf("%s: old projection still visible: %v, %v", reason, policies, err)
		}
	}
	refresh := func(expected []platformconfig.DNSClientPolicy) {
		t.Helper()
		if err := s.RefreshPassiveASNClientMapping(ctx); err != nil {
			t.Fatal(err)
		}
		if actual, err := read(); err != nil || !reflect.DeepEqual(actual, expected) {
			t.Fatalf("projected mappings %v, want %v: %v", actual, expected, err)
		}
	}
	if err := s.RefreshPassiveASNClientMapping(ctx); err != nil {
		t.Fatal(err)
	}
	assertUnavailable("no gate")
	activate("mapped", "shadow")
	refresh(want)
	exec(`UPDATE fugue_passive_asn.client_mapping SET observed_at=now()-interval '1 minute'`)
	assertUnavailable("expired")
	refresh(want)
	exec(`UPDATE fugue_platform_artifact_releases SET version=2 WHERE id='release-mapped'`)
	assertUnavailable("version changed")
	refresh(want)
	exec(`UPDATE fugue_platform_artifacts SET provenance_json=jsonb_set(provenance_json,'{signature}','"invalid"') WHERE id=$1`, source.ID)
	assertUnavailable("pinned signature changed")
	if err := s.RefreshPassiveASNClientMapping(ctx); err == nil {
		t.Fatal("publisher accepted invalid input signature")
	}
	assertUnavailable("publisher refused invalid input")
	gate := activate("paused", "paused")
	assertUnavailable("active release changed")
	refresh([]platformconfig.DNSClientPolicy{}) // Paused gates intentionally do not read the pinned input.
	exec(`UPDATE fugue_platform_artifacts SET provenance_json=jsonb_set(provenance_json,'{signature}','"invalid"') WHERE id=$1`, gate.ID)
	assertUnavailable("gate signature changed")
	if err := s.RefreshPassiveASNClientMapping(ctx); err == nil {
		t.Fatal("publisher accepted invalid gate signature")
	}
}
