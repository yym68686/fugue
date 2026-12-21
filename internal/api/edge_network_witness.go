package api

import (
	"context"
	"time"

	"fugue/internal/api/internal/networkwitness"
	"fugue/internal/model"
)

func (s *Server) observeNetworkRouteWitness(node model.EdgeNode, samples []model.EdgeNetworkSample, now time.Time) {
	// The samples are already recorded. Do not turn them into fresh public
	// connections while the node is waiting for existing traffic to drain.
	if edgeNodeDraining(node) {
		return
	}
	ports := networkwitness.Ports{
		ReadCapacity:    s.readNetworkWitnessCapacity,
		RecordWitnesses: s.store.RecordEdgeNetworkRouteWitnesses,
	}
	if s.log != nil {
		ports.Logf = s.log.Printf
	}
	s.networkRouteWitness.Observe(node, samples, now, ports)
}

func (s *Server) readNetworkWitnessCapacity(ctx context.Context, nodeID, address string) (*model.EdgeNetworkNodeCapacity, error) {
	client, err := s.newClusterNodeClient()
	if err != nil {
		return nil, nil
	}
	defer client.closeIdleConnections()
	capacityContext, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return readNetworkNodeCapacity(capacityContext, client, nodeID, address, time.Now)
}
