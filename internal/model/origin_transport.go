package model

import "strings"

// FreshAppServiceOrigin is shared by the Worker dial strategy and the
// controller's RTT model. Mesh, peer and control-plane transports differ.
func FreshAppServiceOrigin(routeKind, upstreamKind, scope, appID string) bool {
	return !strings.EqualFold(strings.TrimSpace(routeKind), EdgeRouteKindControlPlaneAPI) &&
		strings.TrimSpace(upstreamKind) == EdgeRouteUpstreamKindKubernetesService &&
		(strings.TrimSpace(scope) == EdgeRouteUpstreamScopeLocalService || strings.TrimSpace(appID) != "")
}
