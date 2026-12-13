package model

import "strings"

// IsOnlineRolloutIntent recognizes the intent only. Workload eligibility and
// writer safety are checked separately at planning and rendering time.
func IsOnlineRolloutIntent(intent string) bool {
	switch strings.TrimSpace(intent) {
	case AppRolloutIntentOnlineLifecycleUpdate,
		AppRolloutIntentOnlineImageUpdate,
		AppRolloutIntentOnlineEnvironmentUpdate,
		AppRolloutIntentOnlineConfigUpdate,
		AppRolloutIntentOnlineRestart,
		AppRolloutIntentOnlineResourceUpdate:
		return true
	default:
		return false
	}
}
