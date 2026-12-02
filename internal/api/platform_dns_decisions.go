package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"fugue/internal/dnsobservation/decisions"
	"fugue/internal/dnsserver"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

type platformDNSDecisionResponse struct {
	Backend     dnsRuntimeBackend             `json:"backend"`
	Snapshot    dnsserver.DNSDecisionSnapshot `json:"snapshot"`
	EvaluatedAt time.Time                     `json:"evaluated_at"`
	scopeKey    string
}

func (s *Server) handleGetPlatformDNSDecisions(writer http.ResponseWriter, request *http.Request) {
	principal := mustPrincipal(request)
	if !principal.IsPlatformAdmin() || !principal.HasScope("artifact.read") {
		httpx.WriteError(writer, http.StatusForbidden, "platform admin with artifact.read scope required")
		return
	}
	node := request.PathValue("node_id")
	query := request.URL.Query()
	limit := 5
	if raw := query.Get("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			httpx.WriteError(writer, http.StatusBadRequest, "invalid limit")
			return
		}
		limit = parsed
	}
	if len(validation.IsDNS1123Subdomain(node)) != 0 || dnsserver.ValidateDNSDecisionFilter(query.Get("hostname"), query.Get("decision_id"), limit) != nil {
		httpx.WriteError(writer, http.StatusBadRequest, "invalid DNS decision filter or node")
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), 10*time.Second)
	defer cancel()
	response, err := s.readPlatformDNSDecisions(ctx, node, query.Get("hostname"), query.Get("decision_id"), limit)
	if err != nil {
		httpx.WriteError(writer, http.StatusServiceUnavailable, "selected DNS decision backend changed or unavailable")
		return
	}
	writer.Header().Set("Cache-Control", "private, no-store")
	httpx.WriteJSON(writer, http.StatusOK, response)
}

func (s *Server) readPlatformDNSDecisions(ctx context.Context, node, hostname, decisionID string, limit int) (platformDNSDecisionResponse, error) {
	if len(validation.IsDNS1123Subdomain(node)) != 0 || dnsserver.ValidateDNSDecisionFilter(hostname, decisionID, limit) != nil {
		return platformDNSDecisionResponse{}, errors.New("invalid DNS decision query")
	}
	claims, err := s.dnsDecisionBackendIdentity(ctx, node)
	if err != nil {
		return platformDNSDecisionResponse{}, err
	}
	var response platformDNSDecisionResponse
	status := s.inspectDNSBackend(ctx, claims, platformcontrol.PlatformConsumerHeartbeatEnvelope{}, func(ctx context.Context, client *clusterNodeClient, pod corev1.Pod, service corev1.Service, ready bool) int {
		snapshot, err := decisions.Read(ctx, func(ctx context.Context, path string, out any, maximum int64) error {
			return readDNSPodObservation(ctx, client, path, out, maximum)
		}, pod, service, node, hostname, decisionID, limit)
		if err != nil {
			return http.StatusServiceUnavailable
		}
		response.Snapshot = snapshot
		response.Backend = dnsRuntimeBackend{Namespace: pod.Namespace, PodName: pod.Name, PodUID: string(pod.UID), ServiceName: service.Name, ServiceUID: string(service.UID)}
		return http.StatusOK
	})
	if status != http.StatusOK {
		return platformDNSDecisionResponse{}, errors.New("selected DNS decision backend changed or unavailable")
	}
	response.EvaluatedAt = time.Now().UTC()
	response.scopeKey = claims.ScopeKey
	return response, nil
}

func (s *Server) dnsDecisionBackendIdentity(ctx context.Context, node string) (platformcontrol.PlatformComponentIdentityClaims, error) {
	return decisions.SelectBackend(ctx, node,
		func(ctx context.Context, node string) ([]model.PlatformConsumerInstance, error) {
			return s.store.ListPlatformAuthorityConsumersContext(ctx, model.PlatformArtifactKindDNSAnswerBundle, node)
		}, s.store.GetPlatformExpectedConsumerSetContext,
		func(ctx context.Context, claims platformcontrol.PlatformComponentIdentityClaims) int {
			return s.inspectDNSBackend(ctx, claims, platformcontrol.PlatformConsumerHeartbeatEnvelope{}, nil)
		})
}
