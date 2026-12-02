package evidence

import (
	"time"

	"fugue/internal/model"
)

// RouteNode is the allowlisted observation projection, not a credential or
// routing input. Do not marshal the underlying inventory model into this port.
type RouteNode struct {
	ID                 string     `json:"id"`
	GroupID            string     `json:"edge_group_id"`
	IPv4               string     `json:"public_ipv4,omitempty"`
	IPv6               string     `json:"public_ipv6,omitempty"`
	RouteBundleVersion string     `json:"route_bundle_version,omitempty"`
	Healthy            bool       `json:"healthy"`
	Draining           bool       `json:"draining"`
	LastSeenAt         *time.Time `json:"last_seen_at,omitempty"`
	LastHeartbeatAt    *time.Time `json:"last_heartbeat_at,omitempty"`
}

func ProjectRouteNode(node model.EdgeNode) RouteNode {
	return RouteNode{ID: node.ID, GroupID: node.EdgeGroupID, IPv4: node.PublicIPv4, IPv6: node.PublicIPv6,
		RouteBundleVersion: node.RouteBundleVersion, Healthy: node.Healthy, Draining: node.Draining,
		LastSeenAt: node.LastSeenAt, LastHeartbeatAt: node.LastHeartbeatAt}
}

func (node RouteNode) ObservationNode() model.EdgeNode {
	return model.EdgeNode{ID: node.ID, EdgeGroupID: node.GroupID, PublicIPv4: node.IPv4, PublicIPv6: node.IPv6,
		RouteBundleVersion: node.RouteBundleVersion, Healthy: node.Healthy, Draining: node.Draining,
		LastSeenAt: node.LastSeenAt, LastHeartbeatAt: node.LastHeartbeatAt}
}
