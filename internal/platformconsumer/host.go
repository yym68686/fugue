package platformconsumer

import (
	"context"
	"errors"
	"net/url"
	"reflect"
	"slices"
	"time"

	"fugue/internal/hostenrollment"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/routeartifact"
	"fugue/internal/trafficbinding"
)

type HostObservation struct {
	Identity Identity                     `json:"identity"`
	Receiver hostenrollment.Receiver      `json:"receiver"`
	Binding  *model.TrafficReleaseBinding `json:"traffic_release"`
	Parent   model.PlatformArtifact       `json:"release_set"`
	Route    routeartifact.Member         `json:"route"`
	TLS      routeartifact.Member         `json:"tls"`
}

// Only the authenticated, pinned Core connection may supply this response.
// Core verifies all three signatures. Independently rederive the projection
// and compare it to the live group authority's Ed25519-signed publication.
func (c Client) BeginHostObservation(ctx context.Context, node, group, secret string, receiver hostenrollment.Receiver, live *model.TrafficReleaseBinding) (HostObservation, model.EdgeRouteIntentSnapshot, routeartifact.TLSCandidatePayload, error) {
	var h HostObservation
	var projection model.EdgeRouteIntentSnapshot
	var tls routeartifact.TLSCandidatePayload
	err := c.PostJSON(ctx, "/v1/edge/nodes/"+url.PathEscape(node)+"/host-serving", secret, receiver, &h)
	if err != nil {
		return h, projection, tls, err
	}
	id := h.Identity
	if h.Receiver != receiver || id.NodeID != node || id.Token == "" || id.ScopeKey != "global" || id.AuthorityID != "" ||
		id.Component != model.PlatformConsumerComponentEdgeWorker || id.BoundConsumerID() != id.Component+":"+node ||
		len(id.ArtifactKinds) != 2 || !slices.Contains(id.ArtifactKinds, model.PlatformArtifactKindEdgeRouteBundle) ||
		!slices.Contains(id.ArtifactKinds, model.PlatformArtifactKindCaddyRouteConfig) || !id.ExpiresAt.After(time.Now().Add(30*time.Second)) {
		return h, projection, tls, errors.New("standalone serving identity differs")
	}
	if trafficbinding.ValidateGroup(live, group, true) != nil || !reflect.DeepEqual(h.Binding, live) ||
		h.Parent.ID != live.ReleaseSetID || h.Parent.ContentHash != live.ReleaseSetDigest ||
		h.Route.Artifact.ID != live.RouteArtifactID || h.Route.Artifact.ContentHash != live.RouteArtifactDigest ||
		h.Route.Assignment.ArtifactReleaseID != live.ReleaseID || h.Route.Assignment.FencingToken != live.FencingToken ||
		h.TLS.Assignment.ArtifactReleaseID != live.ReleaseID || h.TLS.Assignment.FencingToken != live.FencingToken ||
		!routeartifact.ReleaseContainsTLS(h.Parent, h.TLS.Artifact) {
		return h, projection, tls, ErrAssignmentChanged
	}
	projection, err = platformconfig.ProjectRouteArtifactOnce(h.Route.Artifact)
	if err != nil || trafficbinding.ProjectionDigest(projection) != live.ProjectionDigest {
		return h, projection, tls, errors.New("standalone route projection rejected")
	}
	projection.TrafficRelease = h.Binding
	tls, err = routeartifact.DecodeTLSCandidate(h.TLS.Artifact)
	if err != nil || tls.Lineage.PolicyDigest != live.PolicyDigest || tls.Lineage.IntentDigest != live.IntentDigest {
		return h, projection, tls, errors.New("standalone TLS projection rejected")
	}
	return h, projection, tls, nil
}
