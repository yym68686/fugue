package store

import (
	"context"
	"strings"
	"time"

	"fugue/internal/hostenrollment"
	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/store/internal/edgeactivation"
	"fugue/internal/store/internal/edgecredentials"
)

func (s *Store) ListEdgeNodes(edgeGroupID string) ([]model.EdgeNode, []model.EdgeGroup, error) {
	edgeGroupID = edgeactivation.NormalizeGroupID(edgeGroupID)
	return s.pgListEdgeNodes(edgeGroupID)
}

// EdgeGroupExists validates control-plane group identity without loading the
// complete edge-node inventory.
func (s *Store) EdgeGroupExists(edgeGroupID string) (bool, error) {
	edgeGroupID = edgeactivation.NormalizeGroupID(edgeGroupID)
	if edgeGroupID == "" {
		return false, ErrInvalidInput
	}
	return s.pgEdgeGroupExists(edgeGroupID)
}

func (s *Store) GetEdgeNode(edgeID string) (model.EdgeNode, model.EdgeGroup, error) {
	edgeID = edgeactivation.NormalizeID(edgeID)
	if edgeID == "" {
		return model.EdgeNode{}, model.EdgeGroup{}, ErrInvalidInput
	}
	return s.pgGetEdgeNode(edgeID)
}

func (s *Store) CreateEdgeNodeToken(node model.EdgeNode) (model.EdgeNode, string, error) {
	node, err := edgeactivation.NormalizeNode(node)
	if err != nil {
		return model.EdgeNode{}, "", err
	}
	return s.pgCreateEdgeNodeToken(node)
}

func (s *Store) IssueNodeUpdaterEdgeToken(ctx context.Context, request contract.NodeUpdaterEdgeToken) (string, string, error) {
	request.EdgeID = edgeactivation.NormalizeID(request.EdgeID)
	request.GroupID = edgeactivation.NormalizeGroupID(request.GroupID)
	if request.EdgeID == "" || request.GroupID == "" {
		return "", "", ErrInvalidInput
	}
	request.Region = normalizeEdgeMetadataValue(request.Region)
	request.Country = normalizeEdgeMetadataValue(request.Country)
	request.PublicIPv4 = strings.TrimSpace(request.PublicIPv4)
	request.PublicIPv6 = strings.TrimSpace(request.PublicIPv6)
	request.ObservedTokenPrefix = strings.TrimSpace(request.ObservedTokenPrefix)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	prefix, token, err := edgecredentials.IssueForUpdater(ctx, s.db, request)
	return prefix, token, mapDBErr(err)
}

func (s *Store) LookupEdgeNodeCredential(secret string) (edgeID, groupID string, found bool, err error) {
	secret = strings.TrimSpace(secret)
	if secret == "" {
		return "", "", false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	edgeID, groupID, found, err = edgecredentials.Lookup(ctx, s.db, secret)
	return edgeID, groupID, found, mapDBErr(err)
}

// RecordEdgeRouteSync records freshness only after route-bundle validation.
// Authentication is intentionally read-only so failed sync attempts cannot
// keep a stale edge in the serving inventory.
func (s *Store) RecordEdgeRouteSync(edgeID string) error {
	edgeID = edgeactivation.NormalizeID(edgeID)
	if edgeID == "" {
		return ErrInvalidInput
	}
	return s.pgRecordEdgeRouteSync(edgeID)
}

func (s *Store) UpdateEdgeHeartbeat(node model.EdgeNode) (model.EdgeNode, model.EdgeGroup, error) {
	node, err := edgeactivation.NormalizeNode(node)
	if err != nil {
		return model.EdgeNode{}, model.EdgeGroup{}, err
	}
	return s.pgUpdateEdgeHeartbeat(node)
}

func (s *Store) UpdateEdgeNodeControlState(edgeID string, patch model.EdgeNode) (model.EdgeNode, model.EdgeGroup, error) {
	edgeID = edgeactivation.NormalizeID(edgeID)
	if edgeID == "" {
		return model.EdgeNode{}, model.EdgeGroup{}, ErrInvalidInput
	}
	return s.pgUpdateEdgeNodeControlState(edgeID, patch, hostenrollment.FleetGrant{})
}

// SetFleetHostDrain can only withdraw the enrolled sender or restore its
// original canary. Check the signed selection inside the control transaction.
func (s *Store) SetFleetHostDrain(grant hostenrollment.FleetGrant, draining bool) (model.EdgeNode, model.EdgeGroup, error) {
	if !grant.Active() || grant.Sender == "" {
		return model.EdgeNode{}, model.EdgeGroup{}, ErrInvalidInput
	}
	patch := model.EdgeNode{Draining: draining, CanaryState: model.EdgeCanaryStateDrained}
	if !draining {
		patch.CanaryState = model.EdgeCanaryStateCanary
		patch.CanaryWeight = 1
	}
	return s.pgUpdateEdgeNodeControlState(grant.Sender, patch, grant)
}

func normalizeEdgeMetadataValue(value string) string {
	return strings.TrimSpace(strings.ToLower(value))
}
