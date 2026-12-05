package store

import (
	"encoding/json"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/testfixture/celldns"
)

func TestHostedCapacityHandoffChecksSignedDNSChild(t *testing.T) {
	const kind = model.PlatformArtifactKindDNSAnswerBundle
	held := []platformproducer.OfflineEdge{{EdgeID: "held-edge", EdgeGroupID: "edge-group-a", PublicIPv4: "8.8.8.8", Reason: "quota_exhausted"}}
	parent := model.PlatformArtifact{ID: "parent", ArtifactKind: model.PlatformArtifactKindReleaseSet, ScopeKey: "global", Content: map[string]any{
		"artifact_ids":   []any{"route", "dns", "tls"},
		"artifact_kinds": []any{model.PlatformArtifactKindEdgeRouteBundle, kind, model.PlatformArtifactKindCaddyRouteConfig},
	}}
	for _, scenario := range []string{"valid", "held in probe", "held by address", "unsigned child", "foreign child"} {
		t.Run(scenario, func(t *testing.T) {
			p := platformconfig.DNSReadinessPlan{
				Probes:  []platformconfig.DNSReadinessProbe{{EdgeID: "retained-edge", Address: "9.9.9.9:443"}},
				Records: []platformconfig.DNSReadinessRecord{{Targets: []platformconfig.DNSReadinessTarget{{EdgeID: "retained-edge", Address: "9.9.9.9"}}}},
			}
			if scenario == "held in probe" {
				p.Probes[0].EdgeID = held[0].EdgeID
			}
			if scenario == "held by address" {
				p.Records[0].Targets[0].Address = held[0].PublicIPv4
			}
			raw, err := json.Marshal(map[string]any{"readiness_plan": p})
			if err != nil {
				t.Fatal(err)
			}
			child := model.PlatformArtifact{ArtifactKind: kind, SchemaVersion: model.PlatformArtifactSchemaVersionV1,
				Scope: model.PlatformArtifactScope{ScopeType: "global", Key: "global"}, Generation: "fixture-dns"}
			if err = json.Unmarshal(raw, &child.Content); err != nil {
				t.Fatal(err)
			}
			child = celldns.Sign(t, child, "dns", 1)
			if scenario == "unsigned child" {
				child.Content["unexpected"] = true
			}
			if scenario == "foreign child" {
				child.ID = "different-dns"
			}
			read := dnsRouteSourceReader{artifact: func(id string) (model.PlatformArtifact, error) {
				if id != "dns" {
					t.Fatalf("unexpected artifact lookup: %s", id)
				}
				return child, nil
			}}
			if err = requireHostedHandoffDNSExclusion(read, parent, held, celldns.Keys()); (err == nil) != (scenario == "valid") {
				t.Fatalf("unexpected DNS exclusion result: %v", err)
			}
		})
	}
}

func TestHostedCustodyHandoffRequiresExactActivationBinding(t *testing.T) {
	digest := func(c string) string { return "sha256:" + strings.Repeat(c, 64) }
	artifact := model.PlatformArtifact{ID: "next", ContentHash: digest("a")}
	pre := model.PlatformProducerReconfiguration{
		PreviousPolicy:           model.PlatformPublicationPrecondition{ArtifactID: "previous", ContentHash: digest("b"), ReleaseID: "previous-release", FencingToken: 7},
		ServingFull:              model.PlatformPublicationPrecondition{ArtifactID: "parent", ContentHash: digest("c"), ReleaseID: "full-release", FencingToken: 29},
		VerificationEvidenceHash: digest("d"),
	}
	for _, operation := range []string{"edge_offline", "dynamic_quality", "physical_dns"} {
		t.Run(operation, func(t *testing.T) {
			activation := pre
			activation.Operation = operation
			key, err := producerReconfigurationKey(artifact, activation)
			if err != nil {
				t.Fatal(err)
			}
			got, err := hostedFleetHandoffOperation(artifact, pre, key)
			if operation == "physical_dns" {
				if err == nil {
					t.Fatal("unrelated DNS activation authorized a custody transfer")
				}
				return
			}
			if err != nil || got != operation {
				t.Fatalf("wrong operation: %q %v", got, err)
			}
			for _, edit := range []func(*model.PlatformProducerReconfiguration){
				func(p *model.PlatformProducerReconfiguration) { p.PreviousPolicy.FencingToken++ },
				func(p *model.PlatformProducerReconfiguration) { p.ServingFull.ReleaseID = "different-full" },
				func(p *model.PlatformProducerReconfiguration) { p.VerificationEvidenceHash = digest("e") },
			} {
				changed := pre
				edit(&changed)
				if _, err := hostedFleetHandoffOperation(artifact, changed, key); err == nil {
					t.Fatal("changed predecessor, full, or positive verification evidence accepted")
				}
			}
		})
	}
}
