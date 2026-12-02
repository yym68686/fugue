package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"time"

	"fugue/internal/frontnetwork"
	"fugue/internal/frontobservation"
	"fugue/internal/httpx"
	"fugue/internal/kubeauth"
	"fugue/internal/model"
)

var errPublicFrontConnectionMissing = errors.New("connection_missing")

func classifyPublicFrontObservation(response *http.Response) error {
	if response.StatusCode != http.StatusNotFound {
		return nil
	}
	// The Kubernetes pod proxy also emits 404s for missing Pods. Only accept
	// the exact, bounded response from the indexed Front handler.
	body, err := io.ReadAll(io.LimitReader(response.Body, 128))
	if err == nil {
		switch string(body) {
		case "exact indexed connection unavailable\n", "indexed connection changed during observation\n":
			return errPublicFrontConnectionMissing
		}
	}
	return nil
}

func (s *Server) handleReadEdgePublicNetworkObservation(writer http.ResponseWriter, request *http.Request) {
	authority, ok := s.authorizeEdgeRequest(writer, request)
	if !ok {
		return
	}
	request.Body = http.MaxBytesReader(writer, request.Body, 2048)
	var query frontnetwork.Request
	if httpx.DecodeJSON(request, &query) != nil || frontnetwork.ValidateRequest(query) != nil {
		httpx.WriteError(writer, http.StatusBadRequest, "invalid bounded Front observation request")
		return
	}
	if !authority.IsScoped() || query.EdgeID != authority.EdgeID() || query.GroupID != authority.GroupID() {
		httpx.WriteError(writer, http.StatusForbidden, "exact node-scoped Edge identity required")
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), 2*time.Second)
	defer cancel()
	if !s.frontNetworkObservation.Wait(ctx, query.EdgeID) {
		if s.log != nil {
			s.log.Printf("public Front network observation rejected; edge_id=%s slot=%s reason=rate_limited", query.EdgeID, query.Slot)
		}
		writer.Header().Set("Retry-After", "1")
		httpx.WriteError(writer, http.StatusTooManyRequests, "Front observation budget exhausted")
		return
	}
	node, _, err := s.store.GetEdgeNode(query.EdgeID)
	if err != nil || node.EdgeGroupID != query.GroupID {
		httpx.WriteError(writer, http.StatusServiceUnavailable, "Front node identity unavailable")
		return
	}
	response, err := s.readPublicFrontNetwork(ctx, node, query)
	if err != nil {
		if s.log != nil {
			s.log.Printf("public Front network observation rejected; edge_id=%s slot=%s reason=%s", query.EdgeID, query.Slot, err.Error())
		}
		if errors.Is(err, errPublicFrontConnectionMissing) {
			httpx.WriteError(writer, http.StatusNotFound, "selected public Front connection is no longer present")
		} else {
			httpx.WriteError(writer, http.StatusServiceUnavailable, "selected public Front connection evidence unavailable")
		}
		return
	}
	writer.Header().Set("Cache-Control", "private, no-store")
	httpx.WriteJSON(writer, http.StatusOK, response)
}

func frontJSON(client *clusterNodeClient) frontobservation.ReadJSON {
	return func(ctx context.Context, path string, out any) error {
		return client.doJSON(ctx, http.MethodGet, path, out)
	}
}

func (s *Server) resolvePublicFrontBinding(ctx context.Context, client *clusterNodeClient, node model.EdgeNode) (frontobservation.Binding, error) {
	return frontobservation.Resolve(ctx, frontJSON(client), s.controlPlaneNamespace, node)
}

func (s *Server) readPublicFrontNetwork(ctx context.Context, node model.EdgeNode, query frontnetwork.Request) (frontnetwork.Response, error) {
	ctx = kubeauth.WithObservationSite(ctx, kubeauth.ObservePublicFront)
	client, err := s.newClusterNodeClient()
	if err != nil {
		return frontnetwork.Response{}, err
	}
	defer client.closeIdleConnections()
	fail := func(reason string) (frontnetwork.Response, error) {
		return frontnetwork.Response{}, frontobservation.BindingError(reason)
	}
	binding, err := s.resolvePublicFrontBinding(ctx, client, node)
	if err != nil {
		return frontnetwork.Response{}, err
	}
	queryJSON, err := json.Marshal(query)
	if err != nil {
		return fail("socket_query_invalid")
	}
	var observation frontnetwork.Response
	path := binding.ProxyPath + "/edge/tcp-connections?" + url.Values{"request": {string(queryJSON)}}.Encode()
	if err := readPodObservation(ctx, client, path, &observation, 4096, classifyPublicFrontObservation); err != nil {
		if errors.Is(err, errPublicFrontConnectionMissing) {
			return frontnetwork.Response{}, err
		}
		return fail("socket_inventory_unavailable")
	}
	peer, err := frontnetwork.ParseRemote(query.RemoteAddr)
	now := time.Now().UTC()
	if err != nil || observation.Schema != frontnetwork.Schema || observation.Nonce != query.Nonce || observation.EdgeID != query.EdgeID || observation.GroupID != query.GroupID ||
		observation.Sample.Slot != query.Slot || observation.Sample.Scope != frontnetwork.Scope(peer.Addr()) || observation.Sample.ObservedAt.After(now.Add(5*time.Second)) ||
		now.Sub(observation.Sample.ObservedAt) > 5*time.Second || model.ValidateEdgeClientNetworkSample(&observation.Sample) != nil {
		return fail("socket_observation_binding")
	}
	sample := observation.Sample
	sample.Backend, err = binding.VerifiedBackend(ctx, frontJSON(client), node)
	if err != nil {
		return frontnetwork.Response{}, err
	}
	if model.ValidateEdgeClientNetworkSample(&sample) != nil {
		return fail("sample_validation_failed")
	}
	return frontnetwork.Response{Schema: frontnetwork.Schema, Nonce: query.Nonce, EdgeID: node.ID, GroupID: node.EdgeGroupID, Sample: sample}, nil
}
