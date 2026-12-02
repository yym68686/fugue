package model

import "time"

const PlatformNodeHeartbeatStaleAfter = 90 * time.Second

// PlatformNodeHeartbeatFresh accepts either a heartbeat or a successful route
// sync. Failed authentication and failed route fetches are not activity.
func PlatformNodeHeartbeatFresh(lastHeartbeatAt, lastSeenAt *time.Time, now time.Time) bool {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	seen := LatestPlatformNodeActivity(lastHeartbeatAt, lastSeenAt)
	return seen != nil && now.Sub(*seen) <= PlatformNodeHeartbeatStaleAfter
}

func LatestPlatformNodeActivity(values ...*time.Time) *time.Time {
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
