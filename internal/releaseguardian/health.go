package releaseguardian

import (
	"regexp"
	"strings"
)

var secondaryIdentityDrift = regexp.MustCompile(`^health (?:Deployment|DaemonSet)/[a-z0-9](?:[a-z0-9.-]*[a-z0-9])? release identity differs from the stable record$`)

type Decision struct {
	State            ReleaseState
	Reason           string
	RolloutEligible  bool
	RepairEligible   bool
	RollbackEligible bool
}

// Classify keeps attribution component-scoped. Dependency-only and
// route-only failures remain visible but cannot roll back a locally healthy
// component. Unknown evidence always fails closed.
func Classify(currentRecordDigest, targetRecordDigest string, health HealthSnapshot) Decision {
	if currentRecordDigest != targetRecordDigest {
		if health.Local.State == HealthUnknown || health.Dependency.State == HealthUnknown || health.Route.State == HealthUnknown {
			return Decision{State: StateRolloutPending, Reason: joinedReason("desired release is waiting for complete health evidence", health)}
		}
		if health.Local.State == HealthDegraded {
			return Decision{State: StateRecoveryRequired, Reason: joinedReason("desired rollout is fenced because the current component is degraded", health)}
		}
		if health.Dependency.State == HealthDegraded || health.Route.State == HealthDegraded {
			return Decision{State: StateDegraded, Reason: joinedReason("desired rollout is fenced because the current release dependencies are degraded", health)}
		}
		return Decision{State: StateRolloutPending, Reason: "desired release differs from the current component record", RolloutEligible: true}
	}
	if health.Local.State == HealthUnknown || health.Dependency.State == HealthUnknown || health.Route.State == HealthUnknown {
		return Decision{State: StateRecoveryRequired, Reason: joinedReason("health evidence is incomplete", health)}
	}
	if currentRecordDigest == targetRecordDigest && inactiveDaemonSetRollout(health.Local.Reason) {
		if health.Dependency.State == HealthHealthy && health.Route.State == HealthHealthy {
			return Decision{State: StateStable, Reason: "serving LKG authority is healthy; inactive candidate rollout remains fenced"}
		}
		// The inactive candidate is not the serving workload. Keep the stable
		// LKG selected while exposing an independent dependency/route failure;
		// rolling back the stable monitor here would incorrectly walk its older
		// LKG and create a false predecessor mismatch.
		return Decision{State: StateDegraded, Reason: joinedReason("serving LKG authority is degraded; inactive candidate rollout remains fenced", health)}
	}
	if health.Local.State == HealthDegraded {
		return Decision{
			State: StateRollbackPending, Reason: joinedReason("component-local health is degraded", health),
			RepairEligible: stableIdentityDrift(health.Local.Reason), RollbackEligible: true,
		}
	}
	if health.Dependency.State == HealthDegraded {
		return Decision{State: StateDegraded, Reason: joinedReason("component dependency is degraded", health)}
	}
	if health.Route.State == HealthDegraded {
		return Decision{State: StateDegraded, Reason: joinedReason("independent route canary is degraded", health)}
	}
	return Decision{State: StateStable, Reason: "local, dependency, and route health are verified"}
}

func inactiveDaemonSetRollout(reason string) bool {
	reason = strings.TrimSpace(reason)
	return (strings.HasPrefix(reason, "health daemonset/") && strings.Contains(reason, " rollout is incomplete ")) ||
		strings.HasPrefix(reason, "rollout is incomplete ")
}

func stableIdentityDrift(reason string) bool {
	reason = strings.TrimSpace(reason)
	return reason == "Deployment release identity differs from the stable record" ||
		reason == "required Edge Pod release identity differs from the stable record" ||
		reason == "DaemonSet release identity differs from the stable record" ||
		reason == "workload image differs from the stable record" || secondaryIdentityDrift.MatchString(reason)
}

func joinedReason(prefix string, health HealthSnapshot) string {
	parts := []string{prefix}
	for _, layer := range []struct {
		name string
		data LayerHealth
	}{{"local", health.Local}, {"dependency", health.Dependency}, {"route", health.Route}} {
		if layer.data.State == HealthHealthy || strings.TrimSpace(layer.data.Reason) == "" {
			continue
		}
		parts = append(parts, layer.name+"="+strings.TrimSpace(layer.data.Reason))
	}
	return strings.Join(parts, "; ")
}
