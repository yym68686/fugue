package api

import (
	"context"

	"fugue/internal/frontobservation"
	"fugue/internal/model"
	"fugue/internal/passiveasn/observation"
)

func frontProxy(client *clusterNodeClient) frontobservation.ReadProxy {
	return func(ctx context.Context, path string, out any, maximum int64) error {
		return readDNSPodObservation(ctx, client, path, out, maximum)
	}
}

func (s *Server) collectPassiveFronts(ctx context.Context, nodes []model.EdgeNode) []observation.FrontRead {
	client, err := s.newClusterNodeClient()
	if err != nil {
		return nil
	}
	defer client.closeIdleConnections()
	return frontobservation.CollectPassive(ctx, frontJSON(client), frontProxy(client), s.controlPlaneNamespace, nodes)
}

func (s *Server) readPassiveFront(ctx context.Context, client *clusterNodeClient, node model.EdgeNode) observation.FrontRead {
	return frontobservation.ReadPassive(ctx, frontJSON(client), frontProxy(client), s.controlPlaneNamespace, node)
}
