package evidence

import (
	"encoding/json"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
)

func TestMappingPolicyAndClientsBindExactTrustedInput(t *testing.T) {
	const sourceID = "policy-input"
	digest := "sha256:" + strings.Repeat("b", 64)
	policy := platformproducer.Policy{
		SchemaVersion: platformproducer.Schema, Generation: "policy", Mode: "shadow", InputSource: "business-static-intent",
		StaticIntentArtifactID: "base", StaticIntentDigest: "sha256:" + strings.Repeat("a", 64), TargetScope: "global",
		IntervalSeconds: 60, RefreshSeconds: 300, DNSPolicyArtifactID: sourceID, DNSPolicyDigest: digest,
	}
	gate := model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindPolicySnapshot, ScopeKey: platformproducer.Scope,
		Status: model.PlatformArtifactStatusValidated, Generation: policy.Generation,
	}
	setPolicy := func() {
		t.Helper()
		raw, err := json.Marshal(policy)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &gate.Content); err != nil {
			t.Fatal(err)
		}
	}
	setPolicy()
	trusted := func(model.PlatformArtifact) bool { return true }
	untrusted := func(model.PlatformArtifact) bool { return false }
	if _, err := MappingPolicy(gate, untrusted); err == nil {
		t.Fatal("untrusted gate was accepted")
	}
	pinned, err := MappingPolicy(gate, trusted)
	if err != nil || pinned.DNSPolicyArtifactID != sourceID {
		t.Fatalf("valid gate: %v", err)
	}
	source := model.PlatformArtifact{
		ID: sourceID, ArtifactKind: model.PlatformArtifactKindPolicySnapshot, ScopeKey: "global",
		ContentHash: digest, Status: model.PlatformArtifactStatusValidated,
		Content: map[string]any{"dns_client_policies": []platformconfig.DNSClientPolicy{{NodeID: "dns-a"}}},
	}
	if clients, err := MappingClients(pinned, source, trusted); err != nil || len(clients) != 1 || clients[0].NodeID != "dns-a" {
		t.Fatalf("valid input: clients=%+v err=%v", clients, err)
	}
	if _, err := MappingClients(pinned, source, untrusted); err == nil {
		t.Fatal("untrusted source was accepted")
	}
	for name, corrupt := range map[string]func(*model.PlatformArtifact){
		"different ID":     func(a *model.PlatformArtifact) { a.ID = "replacement" },
		"different scope":  func(a *model.PlatformArtifact) { a.ScopeKey = "another-scope" },
		"different digest": func(a *model.PlatformArtifact) { a.ContentHash = "sha256:" + strings.Repeat("c", 64) },
		"unvalidated":      func(a *model.PlatformArtifact) { a.Status = "" },
		"unknown field":    func(a *model.PlatformArtifact) { a.Content = map[string]any{"unrecognized": true} },
	} {
		t.Run(name, func(t *testing.T) {
			changed := source
			corrupt(&changed)
			if _, err := MappingClients(pinned, changed, trusted); err == nil {
				t.Fatal("invalid source was accepted")
			}
		})
	}
	policy.Mode = "paused"
	setPolicy()
	if p, err := MappingPolicy(gate, trusted); err != nil || p.DNSPolicyArtifactID != "" {
		t.Fatalf("paused gate requested an artifact: %v", err)
	}
}
