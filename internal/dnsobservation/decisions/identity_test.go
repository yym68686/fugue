package decisions

import (
	"context"
	"net/http"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformcontrol"
)

func TestSelectBackendRequiresUniqueLiveVerifiedConsumer(t *testing.T) {
	const node = "node-a"
	component := model.PlatformConsumerComponentDNSServer
	consumerID := component + ":" + node
	now := time.Now().UTC()
	consumer := func(uid string, heartbeat time.Time) model.PlatformConsumerInstance {
		return model.PlatformConsumerInstance{
			ConsumerID: consumerID, Component: component, NodeID: node, ScopeKey: "global",
			CredentialID: "kubernetes:system:dns:" + uid, IdentityVerified: true,
			ExpectedConsumerSetID: "selected-set", LastHeartbeatAt: heartbeat,
		}
	}
	first, second := consumer("first", now), consumer("second", now)
	stale := consumer("stale", now.Add(-time.Minute))
	set := model.PlatformExpectedConsumerSet{ArtifactKind: model.PlatformArtifactKindDNSAnswerBundle,
		Consumers: []model.PlatformExpectedConsumer{{ConsumerID: consumerID, Component: component, NodeID: node, HeartbeatFreshnessSeconds: 30}}}
	for _, tc := range []struct {
		name      string
		status    int
		candidate model.PlatformConsumerInstance
		want      string
		inspected int
	}{
		{"two serving consumers", http.StatusOK, second, "", 2},
		{"verified standby", http.StatusConflict, second, first.CredentialID, 2},
		{"transport unavailable", http.StatusServiceUnavailable, second, "", 2},
		{"expired receipt", http.StatusOK, stale, first.CredentialID, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checked := 0
			got, err := SelectBackend(t.Context(), node,
				func(_ context.Context, requested string) ([]model.PlatformConsumerInstance, error) {
					if requested != node {
						t.Fatalf("unexpected node %q", requested)
					}
					return []model.PlatformConsumerInstance{first, tc.candidate}, nil
				}, func(_ context.Context, id string) (model.PlatformExpectedConsumerSet, error) {
					if id != first.ExpectedConsumerSetID {
						t.Fatalf("unexpected expected set %q", id)
					}
					return set, nil
				}, func(_ context.Context, claims platformcontrol.PlatformComponentIdentityClaims) int {
					checked++
					if claims.CredentialID == first.CredentialID {
						return http.StatusOK
					}
					return tc.status
				})
			if (err != nil) != (tc.want == "") || got.CredentialID != tc.want || checked != tc.inspected {
				t.Fatalf("selected %q error=%v inspections=%d", got.CredentialID, err, checked)
			}
		})
	}
}
