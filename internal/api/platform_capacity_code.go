package api

import (
	"context"

	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/offlinerecovery/edgecode"
	corev1 "k8s.io/api/core/v1"
)

func (s *Server) readCapacityCode(ctx context.Context, edge model.EdgeNode) (platformproducer.CapacityCodeIdentity, error) {
	return s.readCapacityCodeIdentity(ctx, edge, false)
}

func (s *Server) readCapacityCodeIdentity(ctx context.Context, edge model.EdgeNode, requireRelease bool) (platformproducer.CapacityCodeIdentity, error) {
	client, err := s.edgeEnrollmentClusterClient()
	if err != nil {
		return platformproducer.CapacityCodeIdentity{}, codeObservationError("code_observation_unavailable", "cluster_client")
	}
	defer client.closeIdleConnections()
	return capacityCodeReader(client, s.controlPlaneNamespace).Observe(ctx, edge, requireRelease)
}

func edgeAuthorityTransitionPending(ctx context.Context, client *clusterNodeClient, namespace, group string, node *corev1.Node) (bool, error) {
	return capacityCodeReader(client, namespace).TransitionPending(ctx, group, node)
}

func capacityCodeReader(client *clusterNodeClient, namespace string) edgecode.Reader {
	return edgecode.Reader{Client: client.client, BaseURL: client.baseURL, Token: client.bearerToken, Namespace: namespace}
}
