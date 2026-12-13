package runtime

import "strings"

const OrphanWorkloadZero = "OrphanWorkloadZero"

// OrphanCondition rejects duplicate facts. A legacy message without a
// condition must be reconciled again before storage can be adopted.
func (s ManagedAppStatus) OrphanCondition() (ManagedAppCondition, bool) {
	var fact ManagedAppCondition
	found := false
	for _, c := range s.Conditions {
		if !strings.EqualFold(strings.TrimSpace(c.Type), OrphanWorkloadZero) {
			continue
		}
		if found {
			return ManagedAppCondition{}, false
		}
		fact, found = c, true
	}
	return fact, found
}

func (s ManagedAppStatus) OrphanZeroVerified() bool {
	c, ok := s.OrphanCondition()
	return ok && strings.EqualFold(strings.TrimSpace(c.Status), "True") && strings.EqualFold(strings.TrimSpace(c.Reason), "Verified")
}

func (s ManagedAppStatus) OrphanDisabled() bool {
	return strings.EqualFold(strings.TrimSpace(s.Phase), ManagedAppPhaseDisabled) && s.ReadyReplicas == 0 && s.OrphanZeroVerified()
}

func (s ManagedAppStatus) OrphanShuttingDown() bool {
	c, ok := s.OrphanCondition()
	return ok && strings.EqualFold(strings.TrimSpace(s.Phase), ManagedAppPhaseProgressing) &&
		strings.EqualFold(strings.TrimSpace(c.Status), "False") && strings.EqualFold(strings.TrimSpace(c.Reason), "ShuttingDown")
}
