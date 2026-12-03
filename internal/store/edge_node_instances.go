package store

import (
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/edgeactivation"
)

var ErrEdgeInstanceFencingNotReady = edgeactivation.ErrNotReady

func (s *Store) PutEdgeActiveEpoch(model.EdgeActiveEpoch) (model.EdgeActiveEpoch, error) {
	// Active epochs can move only through the signed activation transaction.
	return model.EdgeActiveEpoch{}, ErrConflict
}

func (s *Store) ListEdgeNodeInstances(edgeGroupID string) ([]model.EdgeNodeInstance, []model.EdgeActiveEpoch, error) {
	edgeGroupID = edgeactivation.NormalizeGroupID(edgeGroupID)
	return s.pgListEdgeNodeInstances(edgeGroupID)
}

func (s *Store) GetLatestEdgeNodeInstance(edgeID string) (model.EdgeNodeInstance, error) {
	edgeID = edgeactivation.NormalizeID(edgeID)
	if edgeID == "" {
		return model.EdgeNodeInstance{}, ErrInvalidInput
	}
	instances, _, err := s.ListEdgeNodeInstances("")
	if err != nil {
		return model.EdgeNodeInstance{}, err
	}
	var latest model.EdgeNodeInstance
	found := false
	for _, instance := range instances {
		if instance.EdgeID != edgeID || instance.Slot == edgeactivation.LegacySlot {
			continue
		}
		if !found || instance.LastHeartbeatAt.After(latest.LastHeartbeatAt) ||
			(instance.LastHeartbeatAt.Equal(latest.LastHeartbeatAt) && edgeactivation.InstanceKey(instance) > edgeactivation.InstanceKey(latest)) {
			latest = instance
			found = true
		}
	}
	if !found {
		return model.EdgeNodeInstance{}, ErrNotFound
	}
	latest.Node = edgeactivation.RedactNode(latest.Node)
	return latest, nil
}

func (s *Store) UpdateEdgeInstanceHeartbeat(instance model.EdgeNodeInstance) (model.EdgeNodeInstance, error) {
	return s.updateEdgeInstanceHeartbeatAt(instance, time.Now().UTC())
}

func (s *Store) updateEdgeInstanceHeartbeatAt(instance model.EdgeNodeInstance, now time.Time) (model.EdgeNodeInstance, error) {
	instance, err := edgeactivation.NormalizeInstance(instance)
	if err != nil {
		return model.EdgeNodeInstance{}, err
	}
	now = now.UTC()
	if now.IsZero() {
		return model.EdgeNodeInstance{}, ErrInvalidInput
	}
	return s.pgUpdateEdgeInstanceHeartbeatAt(instance, now)
}

// ListActiveEdgeNodes is the only health inventory suitable for route and DNS
// selection. It reads legacy heartbeats only when legacy is the selected
// authority, never as a fallback when the active epoch is unavailable.
func (s *Store) ListActiveEdgeNodes(edgeGroupID string) ([]model.EdgeNode, []model.EdgeGroup, error) {
	edgeGroupID = edgeactivation.NormalizeGroupID(edgeGroupID)
	return s.pgListRouteEdgeNodes(edgeGroupID)
}
