package observation

import (
	"context"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/passiveasn"
)

// StandbyInputs reports input availability, not a completed or committed pass.
// Counts remain separate so an empty inventory cannot masquerade as a verified
// Front or DNS observation.
type StandbyInputs struct {
	ObservedAt                                      time.Time
	Inventory, Mappings, MappingReady               bool
	EligibleFronts, ReadyFronts, DNSNodes, ReadyDNS int
}

// CheckStandbyInputs uses only the input side of the observation adapters. It
// must never invoke a sample writer, acquire a scheduler lock or advance a checkpoint.
func (p Pass) CheckStandbyInputs(ctx context.Context, now time.Time) (StandbyInputs, error) {
	result := StandbyInputs{ObservedAt: now}
	if p.SignedMappings == nil || p.Mapping == nil || p.ListNodes == nil || p.ReadFronts == nil || p.ReadDNS == nil {
		return result, errors.New("passive ASN standby input adapters incomplete")
	}
	policies, err := p.SignedMappings(ctx)
	if err != nil {
		return result, err
	}
	result.Mappings = true
	result.DNSNodes = len(policies)
	useRIS := len(policies) > 0
	for _, policy := range policies {
		useRIS = useRIS && len(policy.Rules) == 0
	}
	lookup, at := p.Mapping()
	result.MappingReady = !useRIS || lookup != nil && !at.IsZero() && !at.After(now) && now.Sub(at) <= passiveasn.MaxSourceAge
	nodes, err := p.ListNodes(ctx)
	if err != nil {
		return result, err
	}
	if len(nodes) > 32 {
		return result, errors.New("passive ASN edge inventory exceeds observation bound")
	}
	result.Inventory = true
	eligible := make([]model.EdgeNode, 0, len(nodes))
	seen := make(map[string]bool, len(nodes))
	for _, node := range nodes {
		if !EligibleNode(node, now) {
			continue
		}
		if seen[node.ID] {
			return result, errors.New("ambiguous physical edge identity for passive ASN")
		}
		seen[node.ID] = true
		eligible = append(eligible, node)
	}
	result.EligibleFronts = len(eligible)
	for _, read := range p.ReadFronts(ctx, eligible) {
		if seen[read.Node] && read.Status == "ready" && read.Identity != nil {
			result.ReadyFronts++
			delete(seen, read.Node)
		}
	}
	dnsCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for _, policy := range policies {
		if dnsCtx.Err() != nil {
			break
		}
		nodeCtx, done := context.WithTimeout(dnsCtx, 4*time.Second)
		read, err := p.ReadDNS(nodeCtx, policy.NodeID)
		done()
		if err == nil && read.PodUID != "" && read.Snapshot.ProcessID != "" {
			result.ReadyDNS++
		}
	}
	return result, ctx.Err()
}

func EligibleNode(node model.EdgeNode, now time.Time) bool {
	return node.Healthy && model.PlatformNodeHeartbeatFresh(node.LastHeartbeatAt, node.LastSeenAt, now) && !node.Draining && node.RouteBundleVersion != "" &&
		(node.PublicIPv4 != "" || node.PublicIPv6 != "")
}
