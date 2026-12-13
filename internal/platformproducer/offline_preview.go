package platformproducer

import (
	"fmt"
	"time"
)

// OfflinePreview explains a declaration at a supplied observation time. It
// cannot establish inventory membership, sign a candidate or authorize a write.
type OfflinePreview struct {
	EdgeID          string    `json:"edge_id"`
	Digest          string    `json:"declaration_digest"`
	MonthlyBoundary time.Time `json:"monthly_boundary,omitzero"`
	TrialAuthorized bool      `json:"trial_authorized"`
	Ready           bool      `json:"ready"`
}

func offlineObservationsByEdge(observations []OfflineRecoveryObservation) (map[string]OfflineRecoveryObservation, error) {
	byID := make(map[string]OfflineRecoveryObservation, len(observations))
	for _, o := range observations {
		if _, ok := byID[o.EdgeID]; ok {
			return nil, fmt.Errorf("duplicate recovery observation")
		}
		byID[o.EdgeID] = o
	}
	return byID, nil
}

func PreviewOfflineRecovery(holds []OfflineEdge, observations []OfflineRecoveryObservation, at time.Time) ([]OfflinePreview, error) {
	if err := ValidateOfflineEdges(holds); err != nil {
		return nil, err
	}
	facts, err := offlineObservationsByEdge(observations)
	if err != nil {
		return nil, err
	}
	if len(facts) > 0 && at.IsZero() {
		return nil, fmt.Errorf("missing recovery capture time")
	}
	out := make([]OfflinePreview, 0, len(holds))
	for _, h := range holds {
		result := OfflinePreview{EdgeID: h.EdgeID, Digest: OfflineRecoveryDigest(h), TrialAuthorized: h.TrialAuthorized(at)}
		if p := h.Recovery; p != nil && p.QuotaReset != nil {
			result.MonthlyBoundary, _ = p.QuotaReset.monthlyBoundary(p.PassiveSince)
		}
		if observation, ok := facts[h.EdgeID]; ok {
			result.Ready = observation.Ready(h, at)
			if h.Recovery != nil && !h.Recovery.PassiveSince.IsZero() {
				result.Ready = result.Ready && result.TrialAuthorized
			}
		}
		out = append(out, result)
	}
	return out, nil
}
