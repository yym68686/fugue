package offlinerecovery

import (
	"strings"
	"time"

	"fugue/internal/model"
)

const HeartbeatStaleAfter = 90 * time.Second

// EdgeRouteServingCapable is the same admission check for API route reads and
// independent probes. A bootstrap candidate is not proof of existing service.
func EdgeRouteServingCapable(node model.EdgeNode, now time.Time) bool {
	if node.Draining || !node.Healthy || !HeartbeatFresh(node.LastHeartbeatAt, node.LastSeenAt, now) {
		return false
	}
	switch model.NormalizeEdgeHealthStatus(strings.TrimSpace(node.Status)) {
	case model.EdgeHealthHealthy:
		return true
	case model.EdgeHealthDegraded:
		return strings.TrimSpace(node.CaddyLastError) == "" && node.CaddyRouteCount > 0
	default:
		return false
	}
}

func HeartbeatFresh(lastHeartbeatAt, lastSeenAt *time.Time, now time.Time) bool {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	// last_seen_at advances only after successful retrieval of a valid bundle.
	seen := LatestNodeActivity(lastHeartbeatAt, lastSeenAt)
	return seen != nil && now.Sub(*seen) <= HeartbeatStaleAfter
}

func LatestNodeActivity(values ...*time.Time) *time.Time {
	var latest *time.Time
	for _, value := range values {
		if value == nil || value.IsZero() {
			continue
		}
		candidate := value.UTC()
		if latest == nil || candidate.After(*latest) {
			latest = &candidate
		}
	}
	return latest
}
