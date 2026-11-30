package hostedpaths

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
)

func TestPendingPathsCachesOnlyVerifiedLineageAndReturnsIndependentSlices(t *testing.T) {
	const host = "app.example.test"
	before := platformconfig.PlatformIntent{
		Generation: "old-generation", Scope: platformconfig.GlobalScopeKey,
		DNS: []platformconfig.DNSIntent{{Hostname: "target.example.test", Type: "FUGUE_ROUTE", RecordKind: model.EdgeDNSRecordKindCustomDomainTarget,
			AppID: "app", TenantID: "tenant", Route: &platformconfig.DNSRouteIntent{Hostnames: []string{host}}}},
		Routes: []platformconfig.RouteIntent{{Hostname: host, PathPrefix: "/", AppID: "app", TenantID: "tenant"}},
		TLS:    []platformconfig.TLSIntent{{Hostname: host, AppID: "app", TenantID: "tenant", DomainRef: "certificate"}},
	}
	after := before
	after.Generation = "new-generation"
	after.Routes = append(slices.Clone(before.Routes), platformconfig.RouteIntent{Hostname: host, PathPrefix: "/docs", AppID: "app", TenantID: "tenant"})
	digest, err := platformconfig.Digest(before)
	if err != nil {
		t.Fatal(err)
	}
	parent := model.PlatformArtifact{ContentHash: "first-full", Metadata: map[string]string{"intent_generation": before.Generation, "intent_digest": digest}}
	artifact := model.PlatformArtifact{Status: model.PlatformArtifactStatusValidated}
	raw, err := json.Marshal(before)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &artifact.Content); err != nil {
		t.Fatal(err)
	}
	var loads, verifications int
	load := func(generation string) (model.PlatformArtifact, error) {
		loads++
		if generation != before.Generation {
			t.Fatalf("load generation = %s", generation)
		}
		return artifact, nil
	}
	verify := func(model.PlatformArtifact) error {
		verifications++
		return nil
	}
	var discovery Discovery
	first, err := discovery.Pending(parent, after, load, verify)
	if err != nil || !slices.Equal(first.External, []string{host}) || len(first.Managed) != 0 {
		t.Fatalf("paths = %+v, error = %v", first, err)
	}
	first.External[0] = "changed-by-caller"
	second, err := discovery.Pending(parent, after, load, verify)
	if err != nil || !slices.Equal(second.External, []string{host}) || loads != 1 || verifications != 1 {
		t.Fatalf("cached paths = %+v, lookup calls = %d, integrity checks = %d, error = %v", second, loads, verifications, err)
	}
	parent.ContentHash = "replacement-full"
	if _, err := discovery.Pending(parent, after, load, func(model.PlatformArtifact) error { return errors.New("invalid signature") }); err == nil {
		t.Fatal("a new parent reused the old validated hint")
	}
	parent.Metadata["intent_digest"] = "wrong-digest"
	if _, err := discovery.Pending(parent, after, load, verify); err == nil {
		t.Fatal("a lineage mismatch was accepted")
	}
}
