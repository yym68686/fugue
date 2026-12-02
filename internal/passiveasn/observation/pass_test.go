package observation

import (
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"testing"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/passiveasn/checkpoint"
	"fugue/internal/platformconfig"
)

func TestPassCommitsOnlyClosedSamplesAndStopsWhenFenced(t *testing.T) {
	for _, deny := range []bool{false, true} {
		name := "allowed"
		if deny {
			name = "fenced"
		}
		t.Run(name, func(t *testing.T) {
			now := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
			var reads, writes, checkpoints int
			p := Pass{
				SignedMappings: func(context.Context) ([]platformconfig.DNSClientPolicy, error) {
					return []platformconfig.DNSClientPolicy{{NodeID: "dns-a", Rules: []platformconfig.DNSClientRule{{CIDR: "198.51.100.0/24", ASN: "64496"}}}}, nil
				},
				Mapping: func() (func(netip.Prefix) uint32, time.Time) { return nil, time.Time{} },
				ListNodes: func(context.Context) ([]model.EdgeNode, error) {
					return []model.EdgeNode{{ID: "edge-a", EdgeGroupID: "group-a", PublicIPv4: "192.0.2.1", Healthy: true, RouteBundleVersion: "active"}}, nil
				},
				HeartbeatFresh: func(model.EdgeNode, time.Time) bool { return true },
				ReadFronts: func(_ context.Context, nodes []model.EdgeNode) []FrontRead {
					return []FrontRead{{Node: nodes[0].ID, Status: "ready", Samples: []model.EdgeNetworkSample{
						{ID: "open", ObservedAt: now}, {ID: "closed", ObservedAt: now.Add(-time.Second)},
					}}}
				},
				WriteSamples: func(_ context.Context, batch []model.EdgeNetworkSample) (bool, error) {
					writes++
					if len(batch) != 1 || batch[0].ID != "closed" {
						t.Fatalf("sample outside closed bucket written: %+v", batch)
					}
					return !deny, nil
				},
				ReadSamples: func(_ context.Context, _ []string, since, end time.Time, limit int) ([]model.EdgeNetworkSample, error) {
					reads++
					if end.Sub(since) != edgequality.PassiveASNWindow || limit != 1024 {
						t.Fatal("unbounded sample read")
					}
					return nil, nil
				},
				ReadDNS: func(context.Context, string) (DNSRead, error) { return DNSRead{}, errors.New("DNS not available") },
				UpdateCheckpoint: func(_ context.Context, update func([]byte) ([]byte, error)) (bool, error) {
					checkpoints++
					raw, err := update(nil)
					if err != nil {
						return false, err
					}
					var next checkpoint.State
					if err := json.Unmarshal(raw, &next); err != nil || !next.ObservedAt.Equal(now) || len(next.ExplorationHolds) != 1 {
						t.Fatalf("unexpected durable checkpoint: %s, err=%v", raw, err)
					}
					return true, nil
				},
			}
			got, err := p.Run(t.Context(), now)
			if deny {
				if err == nil || reads != 0 || writes != 1 || checkpoints != 0 || !got.ObservedAt.IsZero() {
					t.Fatalf("stale executor advanced: reads=%d writes=%d checkpoints=%d window=%+v err=%v", reads, writes, checkpoints, got, err)
				}
				return
			}
			if err != nil || reads != 2 || writes != 1 || checkpoints != 1 || len(got.Fleet) != 1 || got.Fleet[0].Samples != 1 {
				t.Fatalf("unexpected pass: reads=%d writes=%d checkpoints=%d window=%+v err=%v", reads, writes, checkpoints, got, err)
			}
		})
	}
}
