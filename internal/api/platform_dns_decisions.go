package api

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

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
	query := url.Values{"limit": {strconv.Itoa(limit)}, "hostname": {hostname}, "decision_id": {decisionID}}
	readFromBackend := func(claims platformcontrol.PlatformComponentIdentityClaims) (platformDNSDecisionResponse, int) {
		var response platformDNSDecisionResponse
		status := s.inspectDNSBackend(ctx, claims, platformcontrol.PlatformConsumerHeartbeatEnvelope{}, func(ctx context.Context, client *clusterNodeClient, pod corev1.Pod, service corev1.Service, ready bool) int {
			port, ok := dnsBackendObservationPort(pod, service)
			if !ok {
				return http.StatusServiceUnavailable
			}
			path := "/api/v1/namespaces/" + url.PathEscape(pod.Namespace) + "/pods/" + url.PathEscape(pod.Name+":"+strconv.Itoa(int(port))) + "/proxy/decisions?" + query.Encode()
			if readDNSPodObservation(ctx, client, path, &response.Snapshot, 8<<20) != nil || response.Snapshot.NodeID != node || response.Snapshot.ProcessID == "" || len(response.Snapshot.Receipts) > limit {
				return http.StatusServiceUnavailable
			}
			for _, receipt := range response.Snapshot.Receipts {
				if receipt.NodeID != node || receipt.Schema != dnsserver.DNSDecisionSchema || len(receipt.ReplayInput) > dnsserver.DNSDecisionMaxBytes {
					return http.StatusServiceUnavailable
				}
			}
			response.Backend = dnsRuntimeBackend{Namespace: pod.Namespace, PodName: pod.Name, PodUID: string(pod.UID), ServiceName: service.Name, ServiceUID: string(service.UID)}
			return http.StatusOK
		})
		if status == http.StatusOK {
			response.EvaluatedAt = time.Now().UTC()
			response.scopeKey = claims.ScopeKey
		}
		return response, status
	}

	if batchSnap, _ := ctx.Value(physicalQualityBatchSnapshotKey{}).(*physicalQualityBatchSnapshot); batchSnap != nil {
		claims, err := batchSnap.readDNSBackendIdentity(ctx, node, s.dnsDecisionBackendIdentity)
		if err != nil {
			return platformDNSDecisionResponse{}, err
		}
		response, status := readFromBackend(claims)
		if status == http.StatusOK {
			return response, nil
		}
		// If the cached identity was replaced mid-batch, evict so the next
		// attempt re-discovers the active consumer identity.
		if status == http.StatusForbidden || status == http.StatusConflict {
			batchSnap.evictDNSBackendIdentity(node)
		}
		return platformDNSDecisionResponse{}, errors.New("selected DNS decision backend changed or unavailable")
	}

	candidates, err := s.dnsDecisionBackendCandidates(node)
	if err != nil {
		return platformDNSDecisionResponse{}, err
	}
	// When there is a single eligible consumer, read directly inside one
	// inspectDNSBackend transaction instead of validating twice.
	if len(candidates) == 1 {
		response, status := readFromBackend(candidates[0])
		if status != http.StatusOK {
			return platformDNSDecisionResponse{}, errors.New("selected DNS decision backend changed or unavailable")
		}
		return response, nil
	}
	claims, err := s.dnsDecisionBackendIdentityFromCandidates(ctx, candidates)
	if err != nil {
		return platformDNSDecisionResponse{}, err
	}
	response, status := readFromBackend(claims)
	if status != http.StatusOK {
		return platformDNSDecisionResponse{}, errors.New("selected DNS decision backend changed or unavailable")
	}
	return response, nil
}

func (s *Server) dnsDecisionBackendCandidates(node string) ([]platformcontrol.PlatformComponentIdentityClaims, error) {
	consumers, err := s.store.ListPlatformAuthorityConsumers(model.PlatformArtifactKindDNSAnswerBundle, node)
	if err != nil {
		return nil, err
	}
	var candidates []platformcontrol.PlatformComponentIdentityClaims
	now := time.Now().UTC()
	for _, consumer := range consumers {
		if !consumer.IdentityVerified || consumer.NodeID != node || consumer.Component != model.PlatformConsumerComponentDNSServer || !strings.HasPrefix(consumer.CredentialID, "kubernetes:") {
			continue
		}
		set, err := s.store.GetPlatformExpectedConsumerSet(consumer.ExpectedConsumerSetID)
		if err != nil {
			return nil, err
		}
		for _, member := range platformcontrol.ProjectExpectedConsumerOwners(set).Consumers {
			if member.ConsumerID != consumer.ConsumerID {
				continue
			}
			claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: consumer.CredentialID, Component: consumer.Component, NodeID: node, ScopeKey: consumer.ScopeKey, ArtifactKinds: consumer.SupportedKinds, AuthorityID: member.AuthorityID}
			if !platformcontrol.ExpectedConsumerIdentityMatches(member, claims) || member.HeartbeatFreshnessSeconds <= 0 || !consumer.LastHeartbeatAt.Add(time.Duration(member.HeartbeatFreshnessSeconds)*time.Second).After(now) {
				continue
			}
			candidates = append(candidates, claims)
		}
	}
	return candidates, nil
}

func (s *Server) dnsDecisionBackendIdentity(ctx context.Context, node string) (platformcontrol.PlatformComponentIdentityClaims, error) {
	candidates, err := s.dnsDecisionBackendCandidates(node)
	if err != nil {
		return platformcontrol.PlatformComponentIdentityClaims{}, err
	}
	return s.dnsDecisionBackendIdentityFromCandidates(ctx, candidates)
}

func (s *Server) dnsDecisionBackendIdentityFromCandidates(ctx context.Context, candidates []platformcontrol.PlatformComponentIdentityClaims) (platformcontrol.PlatformComponentIdentityClaims, error) {
	var selected *platformcontrol.PlatformComponentIdentityClaims
	for _, claims := range candidates {
		status := s.inspectDNSBackend(ctx, claims, platformcontrol.PlatformConsumerHeartbeatEnvelope{}, nil)
		if status == http.StatusForbidden || status == http.StatusConflict {
			continue
		}
		if status != http.StatusOK || selected != nil {
			return platformcontrol.PlatformComponentIdentityClaims{}, errors.New("DNS backend unavailable or ambiguous")
		}
		copyClaims := claims
		selected = &copyClaims
	}
	if selected == nil {
		return platformcontrol.PlatformComponentIdentityClaims{}, errors.New("DNS backend identity unavailable")
	}
	return *selected, nil
}
