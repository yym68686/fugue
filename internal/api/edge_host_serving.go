package api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"fugue/internal/hostenrollment"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/platformconsumer"
	"fugue/internal/platformcontrol"
	"fugue/internal/routeartifact"
	"fugue/internal/trafficbinding"
)

func (s *Server) handleBeginEdgeHostServingObservation(w http.ResponseWriter, r *http.Request) {
	if r.URL.RawQuery != "" || len(r.Header.Values("Authorization")) != 1 {
		httpx.WriteError(w, http.StatusForbidden, "a single scoped Edge bearer credential is required")
		return
	}
	scope, ok := s.authorizeEdgeRequest(w, r)
	if !ok {
		return
	}
	node := r.PathValue("edge_id")
	_, pinned := s.workerFrontBindings[node]
	if !scope.IsScoped() || node == "" || scope.EdgeID() != node || pinned || platformcontrol.ConsumerAuthorityID(scope.GroupID()) != "" {
		httpx.WriteError(w, http.StatusForbidden, "not authorized for this host receiver")
		return
	}
	var request hostenrollment.Receiver
	if httpx.DecodeJSON(r, &request) != nil || request.Invocation == "" || request.Epoch == "" || !strings.HasPrefix(request.Instance, "host-") {
		httpx.WriteError(w, http.StatusBadRequest, "host receiver identity required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	selection, err := s.store.EdgeHostSelection(ctx, node)
	if err != nil || selection.Receiver != request || selection.Group != scope.GroupID() {
		httpx.WriteError(w, http.StatusConflict, "standalone receiver is not the confirmed selection")
		return
	}
	registered, _, err := s.store.GetEdgeNode(node)
	if err != nil || registered.ID != node || registered.EdgeGroupID != selection.Group ||
		registered.PublicIPv4 != selection.Address && registered.PublicIPv6 != selection.Address {
		httpx.WriteError(w, http.StatusConflict, "selection differs from the registered endpoint")
		return
	}
	previous, err := s.store.ReadWorkerReporterPredecessor(ctx, node)
	if err != nil || previous.Fenced() {
		httpx.WriteError(w, http.StatusConflict, "physical reporter belongs to another transport")
		return
	}
	claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: selection.Credential,
		Component: model.PlatformConsumerComponentEdgeWorker, NodeID: node, ScopeKey: "global",
		ArtifactKinds: []string{model.PlatformArtifactKindEdgeRouteBundle, model.PlatformArtifactKindCaddyRouteConfig}}
	response, err := s.hostServingInputs(ctx, claims, selection.Group)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "verified host serving release unavailable")
		return
	}
	now := time.Now().UTC()
	token, err := platformcontrol.IssuePlatformComponentIdentity(s.auth.PlatformComponentIdentityKeyring, claims, now, platformConsumerIdentityTTL)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "host identity unavailable")
		return
	}
	response.Receiver = selection.Receiver
	response.Identity = platformconsumer.Identity{Token: token, ExpiresAt: now.Add(platformConsumerIdentityTTL).Truncate(time.Second),
		Component: claims.Component, NodeID: node, ConsumerID: claims.ConsumerID(), ScopeKey: claims.ScopeKey, ArtifactKinds: claims.ArtifactKinds}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, http.StatusOK, response)
}

func (s *Server) hostServingInputs(ctx context.Context, claims platformcontrol.PlatformComponentIdentityClaims, group string) (platformconsumer.HostObservation, error) {
	var h platformconsumer.HostObservation
	members, _, err := s.readCheckedConsumerAssignments(ctx, claims, true, time.Now().UTC(), s.store.NewPlatformArtifactReadOnlySession)
	if err != nil {
		return h, err
	}
	for _, m := range members {
		switch m.Assignment.ArtifactKind {
		case model.PlatformArtifactKindEdgeRouteBundle:
			h.Route = m
		case model.PlatformArtifactKindCaddyRouteConfig:
			h.TLS = m
		}
	}
	if len(members) != 2 || h.Route.Assignment.ReleaseSetID == "" || h.Route.Assignment.ReleaseSetID != h.TLS.Assignment.ReleaseSetID {
		return h, errors.New("no single route and TLS release")
	}
	h.Parent, err = s.store.NewPlatformArtifactReadOnlySessionContext(ctx)(h.Route.Assignment.ReleaseSetID)
	if err != nil {
		return h, err
	}
	keys := s.bundleKeyring()
	route, err := routeartifact.ProjectRelease(h.Parent, h.Route.Artifact, h.Route.Assignment, h.Route.Release, keys)
	if err != nil {
		return h, err
	}
	if !routeartifact.ReleaseContainsTLS(h.Parent, h.TLS.Artifact) || trafficbinding.ValidateGroup(route.TrafficRelease, group, true) != nil {
		return h, errors.New("invalid host serving membership")
	}
	if _, err = routeartifact.VerifyTLSCandidate(h.TLS, h.Route, claims.ScopeKey, group, keys); err != nil {
		return h, err
	}
	h.Binding = route.TrafficRelease
	return h, nil
}
