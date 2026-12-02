package api

import (
	"strings"
	"time"

	"fugue/internal/model"
)

const platformNodeHeartbeatStaleAfter = model.PlatformNodeHeartbeatStaleAfter

func edgeNodeHeartbeatFresh(node model.EdgeNode, now time.Time) bool {
	return nodeHeartbeatFresh(node.LastHeartbeatAt, node.LastSeenAt, now)
}

func edgeNodeRouteServingCapable(node model.EdgeNode, now time.Time) bool {
	if node.Draining || !node.Healthy || !edgeNodeHeartbeatFresh(node, now) {
		return false
	}
	status := model.NormalizeEdgeHealthStatus(strings.TrimSpace(node.Status))
	switch status {
	case model.EdgeHealthHealthy:
		return true
	case model.EdgeHealthDegraded:
		return strings.TrimSpace(node.CaddyLastError) == "" && node.CaddyRouteCount > 0
	default:
		return false
	}
}

func edgeNodeRouteBootstrapCapable(node model.EdgeNode, now time.Time) bool {
	if node.Draining || !node.Healthy || !edgeNodeHeartbeatFresh(node, now) {
		return false
	}
	if edgeNodeRouteServingCapable(node, now) {
		return false
	}
	return edgeNodeHasRouteState(node)
}

func dnsNodeHeartbeatFresh(node model.DNSNode, now time.Time) bool {
	return nodeHeartbeatFresh(node.LastHeartbeatAt, node.LastSeenAt, now)
}

func freshEdgeNodes(nodes []model.EdgeNode, now time.Time) []model.EdgeNode {
	if len(nodes) == 0 {
		return nodes
	}
	out := make([]model.EdgeNode, 0, len(nodes))
	for _, node := range nodes {
		if edgeNodeHeartbeatFresh(node, now) {
			out = append(out, node)
		}
	}
	return out
}

func freshDNSNodes(nodes []model.DNSNode, now time.Time) []model.DNSNode {
	if len(nodes) == 0 {
		return nodes
	}
	out := make([]model.DNSNode, 0, len(nodes))
	for _, node := range nodes {
		// An unavailable enrolled backend remains a required member and an
		// explicit unknown result, never disappears due to old inventory age.
		if node.ServingObservation != nil || dnsNodeHeartbeatFresh(node, now) {
			out = append(out, node)
		}
	}
	return out
}

func nodeHeartbeatFresh(lastHeartbeatAt, lastSeenAt *time.Time, now time.Time) bool {
	return model.PlatformNodeHeartbeatFresh(lastHeartbeatAt, lastSeenAt, now)
}

func latestNodeActivity(values ...*time.Time) *time.Time {
	return model.LatestPlatformNodeActivity(values...)
}
