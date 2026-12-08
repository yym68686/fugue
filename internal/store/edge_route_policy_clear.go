package store

import (
	"context"
	"database/sql"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/store/internal/edgeactivation"
	"fugue/internal/store/internal/edgeactivationpg"
	"strings"
	"time"
)

func validateEdgeExclusionClearMaterial(activation model.EdgeActivationState, instances []model.EdgeNodeInstance, epochs []model.EdgeActiveEpoch, edgeIDs, edgeGroupIDs []string, now time.Time) error {
	if activation.RouteAuthority != model.EdgeRouteAuthorityActiveEpoch || activation.Phase != model.EdgeActivationPhaseEnforced {
		return fmt.Errorf("%w: edge exclusion clear requires fully enforced active-epoch route authority with no release transition", ErrConflict)
	}
	if activation.Remediation != nil && activation.Remediation.Phase != model.EdgeRemediationPhaseVerified {
		return fmt.Errorf("%w: edge exclusion clear conflicts with active remediation", ErrConflict)
	}
	epochByGroup := make(map[string]model.EdgeActiveEpoch, len(epochs))
	for _, epoch := range epochs {
		groupID := edgeactivation.NormalizeGroupID(epoch.EdgeGroupID)
		if groupID == "" {
			return fmt.Errorf("%w: edge exclusion clear active epoch identity is incomplete", ErrConflict)
		}
		if _, exists := epochByGroup[groupID]; exists {
			return fmt.Errorf("%w: edge exclusion clear active epoch identity is ambiguous", ErrConflict)
		}
		epochByGroup[groupID] = epoch
	}
	requestedEdges := edgeExclusionIDSet(edgeIDs, false)
	requestedGroups := edgeExclusionIDSet(edgeGroupIDs, true)
	matchedEdges := make(map[string]struct{}, len(requestedEdges))
	matchedGroups := make(map[string]int, len(requestedGroups))
	for _, instance := range instances {
		groupID := edgeactivation.NormalizeGroupID(instance.EdgeGroupID)
		epoch, ok := epochByGroup[groupID]
		if !ok || instance.Slot != epoch.Slot || instance.ReleaseEpoch != epoch.ReleaseEpoch || !edgeExclusionInstanceClearEligible(instance, now) {
			continue
		}
		edgeID := edgeactivation.NormalizeID(instance.EdgeID)
		if _, ok := requestedEdges[edgeID]; ok {
			matchedEdges[edgeID] = struct{}{}
		}
		if _, ok := requestedGroups[groupID]; ok {
			matchedGroups[groupID]++
		}
	}
	for edgeID := range requestedEdges {
		if _, ok := matchedEdges[edgeID]; !ok {
			return fmt.Errorf("%w: edge exclusion clear lacks fresh TLS-ready active identity for edge %s", ErrConflict, edgeID)
		}
	}
	for groupID := range requestedGroups {
		epoch, ok := epochByGroup[groupID]
		minimum := 1
		if ok && epoch.MinHealthyInstances > minimum {
			minimum = epoch.MinHealthyInstances
		}
		if !ok || matchedGroups[groupID] < minimum {
			return fmt.Errorf("%w: edge exclusion clear lacks fresh healthy active epoch for group %s", ErrConflict, groupID)
		}
	}
	return nil
}

func edgeExclusionInstanceClearEligible(instance model.EdgeNodeInstance, now time.Time) bool {
	return instance.EffectiveHealthy && instance.ConsecutiveHealthy >= 2 && strings.TrimSpace(instance.FailureClass) == "" && !instance.Node.Draining && model.NormalizeEdgeTLSStatus(instance.Node.TLSStatus) == model.EdgeTLSStatusReady && !instance.LastHeartbeatAt.IsZero() && !instance.LastHeartbeatAt.After(now.Add(5*time.Second)) && now.Sub(instance.LastHeartbeatAt) <= time.Minute
}

func edgeExclusionIDSet(values []string, group bool) map[string]struct{} {
	out := make(map[string]struct{}, len(values))
	for _, value := range values {
		if group {
			value = edgeactivation.NormalizeGroupID(value)
		} else {
			value = edgeactivation.NormalizeID(value)
		}
		if value != "" {
			out[value] = struct{}{}
		}
	}
	return out
}

func removedEdgeExclusionIDs(before, after []string, group bool) []string {
	remaining := edgeExclusionIDSet(after, group)
	removed := make([]string, 0)
	for value := range edgeExclusionIDSet(before, group) {
		if _, ok := remaining[value]; !ok {
			removed = append(removed, value)
		}
	}
	return removed
}

// CheckEdgeRoutePolicyClearEvidence returns a point-in-time read-only view. The
// mutation paths repeat this check under the same durable transaction as CAS.
func (s *Store) CheckEdgeRoutePolicyClearEvidence(hostname string, edgeIDs, edgeGroupIDs []string) error {
	hostname = normalizeEdgeRoutePolicyHostname(hostname)
	if hostname == "" {
		return ErrInvalidInput
	}
	return s.withTimeout(10*time.Second, func(ctx context.Context) error {
		tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		if err != nil {
			return fmt.Errorf("begin edge exclusion evidence snapshot: %w", err)
		}
		defer tx.Rollback()
		if _, err := scanEdgeRoutePolicy(tx.QueryRowContext(ctx, `SELECT `+edgeRoutePolicySelectColumns+` FROM fugue_edge_route_policies WHERE lower(hostname)=lower($1)`, hostname)); err != nil {
			return mapDBErr(err)
		}
		if err := s.pgValidateEdgeExclusionClearTx(ctx, tx, edgeIDs, edgeGroupIDs, false); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit edge exclusion evidence snapshot: %w", err)
		}
		return nil
	})
}

func (s *Store) pgValidateEdgeExclusionClearTx(ctx context.Context, tx *sql.Tx, edgeIDs, edgeGroupIDs []string, lock bool) error {
	evidence, err := edgeactivationpg.ReadExclusionEvidence(ctx, tx, lock)
	if err != nil {
		return err
	}
	return validateEdgeExclusionClearMaterial(evidence.Activation, evidence.Instances, evidence.Epochs, edgeIDs, edgeGroupIDs, evidence.ObservedAt)
}
