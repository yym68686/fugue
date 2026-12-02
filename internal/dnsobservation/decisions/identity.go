package decisions

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformcontrol"
)

// SelectBackend admits only one fresh, verified expected consumer whose
// Kubernetes transport currently serves the node. The state reads and live
// transport check remain separate so an observer needs neither API credentials
// nor an unrestricted database client.
func SelectBackend(ctx context.Context, node string,
	list func(context.Context, string) ([]model.PlatformConsumerInstance, error),
	get func(context.Context, string) (model.PlatformExpectedConsumerSet, error),
	inspect func(context.Context, platformcontrol.PlatformComponentIdentityClaims) int,
) (platformcontrol.PlatformComponentIdentityClaims, error) {
	var empty platformcontrol.PlatformComponentIdentityClaims
	consumers, err := list(ctx, node)
	if err != nil {
		return empty, err
	}
	return selectBackend(ctx, node, consumers, func(ctx context.Context, consumer model.PlatformConsumerInstance) (model.PlatformExpectedConsumerSet, error) {
		return get(ctx, consumer.ExpectedConsumerSetID)
	}, inspect)
}

// Candidate carries the authority facts from one bounded database snapshot.
// A missing expectation is different from a verified empty expectation.
type Candidate struct {
	Consumer model.PlatformConsumerInstance     `json:"consumer"`
	Expected *model.PlatformExpectedConsumerSet `json:"expected"`
}

func SelectCandidates(ctx context.Context, node string, candidates []Candidate, inspect func(context.Context, platformcontrol.PlatformComponentIdentityClaims) int) (platformcontrol.PlatformComponentIdentityClaims, error) {
	if len(candidates) > 64 {
		return platformcontrol.PlatformComponentIdentityClaims{}, errors.New("DNS backend inventory exceeds bound")
	}
	consumers := make([]model.PlatformConsumerInstance, len(candidates))
	expected := make(map[string]*model.PlatformExpectedConsumerSet, len(candidates))
	for i, candidate := range candidates {
		consumers[i] = candidate.Consumer
		key := candidate.Consumer.ConsumerID + "\x00" + candidate.Consumer.ScopeKey
		if _, duplicate := expected[key]; duplicate {
			return platformcontrol.PlatformComponentIdentityClaims{}, errors.New("duplicate DNS consumer identity")
		}
		expected[key] = candidate.Expected
	}
	return selectBackend(ctx, node, consumers, func(_ context.Context, consumer model.PlatformConsumerInstance) (model.PlatformExpectedConsumerSet, error) {
		set := expected[consumer.ConsumerID+"\x00"+consumer.ScopeKey]
		if set == nil || set.ID != consumer.ExpectedConsumerSetID || set.ArtifactKind != model.PlatformArtifactKindDNSAnswerBundle {
			return model.PlatformExpectedConsumerSet{}, errors.New("DNS consumer expectation unavailable")
		}
		return *set, nil
	}, inspect)
}

func selectBackend(ctx context.Context, node string, consumers []model.PlatformConsumerInstance,
	get func(context.Context, model.PlatformConsumerInstance) (model.PlatformExpectedConsumerSet, error),
	inspect func(context.Context, platformcontrol.PlatformComponentIdentityClaims) int,
) (platformcontrol.PlatformComponentIdentityClaims, error) {
	var empty platformcontrol.PlatformComponentIdentityClaims
	var selected *platformcontrol.PlatformComponentIdentityClaims
	for _, consumer := range consumers {
		if !consumer.IdentityVerified || consumer.NodeID != node || consumer.Component != model.PlatformConsumerComponentDNSServer || !strings.HasPrefix(consumer.CredentialID, "kubernetes:") {
			continue
		}
		set, err := get(ctx, consumer)
		if err != nil {
			return empty, err
		}
		for _, member := range platformcontrol.ProjectExpectedConsumerOwners(set).Consumers {
			if member.ConsumerID != consumer.ConsumerID {
				continue
			}
			claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: consumer.CredentialID, Component: consumer.Component, NodeID: node, ScopeKey: consumer.ScopeKey, ArtifactKinds: consumer.SupportedKinds, AuthorityID: member.AuthorityID}
			if !platformcontrol.ExpectedConsumerIdentityMatches(member, claims) || member.HeartbeatFreshnessSeconds <= 0 || !consumer.LastHeartbeatAt.Add(time.Duration(member.HeartbeatFreshnessSeconds)*time.Second).After(time.Now().UTC()) {
				continue
			}
			switch inspect(ctx, claims) {
			case http.StatusForbidden, http.StatusConflict:
				continue
			case http.StatusOK:
				if selected == nil {
					selected = &claims
					continue
				}
			}
			return empty, errors.New("DNS backend unavailable or ambiguous")
		}
	}
	if selected == nil {
		return empty, errors.New("DNS backend identity unavailable")
	}
	return *selected, nil
}
