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

type HostObservationRequest struct {
	hostenrollment.Receiver
	AcceptShadow bool `json:"accept_shadow,omitempty"`
}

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
// and require the live group authority signature for serving observations.
func (c Client) BeginHostObservation(ctx context.Context, node, group, secret string, receiver hostenrollment.Receiver, live *model.TrafficReleaseBinding) (HostObservation, model.EdgeRouteIntentSnapshot, routeartifact.TLSCandidatePayload, error) {
	var h HostObservation
	var projection model.EdgeRouteIntentSnapshot
	var tls routeartifact.TLSCandidatePayload
	err := c.PostJSON(ctx, "/v1/edge/nodes/"+url.PathEscape(node)+"/host-serving", secret, HostObservationRequest{Receiver: receiver, AcceptShadow: true}, &h)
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
	binding := h.Binding
	if binding == nil || trafficbinding.ValidateGroup(binding, group, false) != nil || trafficbinding.EvidenceExpired(binding, time.Now()) {
		return h, projection, tls, ErrAssignmentChanged
	}
	// A shadow is validated in isolation and has no installed identity.
	// A serving report must still match the independent, applied bundle.
	if binding.ReleaseChannel != model.PlatformArtifactReleaseChannelShadow && !reflect.DeepEqual(binding, live) {
		return h, projection, tls, ErrAssignmentChanged
	}
	for _, m := range []routeartifact.Member{h.Route, h.TLS} {
		a, r, v := m.Assignment, m.Release, m.Artifact
		if a.ScopeKey != id.ScopeKey || a.ReleaseSetID != binding.ReleaseSetID || a.ArtifactReleaseID != binding.ReleaseID ||
			a.ReleaseChannel != binding.ReleaseChannel || a.FencingToken != binding.FencingToken ||
			a.ExpectedConsumerSetID == "" || a.ArtifactKind != v.ArtifactKind || a.ArtifactID != v.ID || a.ContentHash != v.ContentHash ||
			a.ExpectedGeneration != v.Generation || a.GenerationSequence != v.GenerationSequence ||
			r.ID != binding.ReleaseID || r.ArtifactID != binding.ReleaseSetID || r.FencingToken != a.FencingToken || r.ReleaseChannel != a.ReleaseChannel {
			return h, projection, tls, ErrAssignmentChanged
		}
	}
	if h.Parent.ID != binding.ReleaseSetID || h.Parent.ContentHash != binding.ReleaseSetDigest ||
		h.Route.Artifact.ID != binding.RouteArtifactID || h.Route.Artifact.ContentHash != binding.RouteArtifactDigest ||
		!routeartifact.ReleaseContainsTLS(h.Parent, h.TLS.Artifact) {
		return h, projection, tls, ErrAssignmentChanged
	}
	projection, err = platformconfig.ProjectRouteArtifactOnce(h.Route.Artifact)
	if err != nil || trafficbinding.ProjectionDigest(projection) != binding.ProjectionDigest {
		return h, projection, tls, errors.New("standalone route projection rejected")
	}
	projection.TrafficRelease = h.Binding
	tls, err = routeartifact.DecodeTLSCandidate(h.TLS.Artifact)
	if err != nil || tls.Lineage.PolicyDigest != binding.PolicyDigest || tls.Lineage.IntentDigest != binding.IntentDigest {
		return h, projection, tls, errors.New("standalone TLS projection rejected")
	}
	return h, projection, tls, nil
}
