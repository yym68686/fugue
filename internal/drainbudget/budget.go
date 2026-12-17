package drainbudget

import "time"

// Only the controller writes a budget, after verifying traffic withdrawal.
// The downward API projects both the Pod UID and its annotation read-only.
const (
	VolumeName   = "fugue-drain-budget"
	MountPath    = "/var/run/fugue-drain-budget"
	Annotation   = "fugue.io/canonical-drain-deadline"
	UIDFile      = "uid"
	DeadlineFile = "deadline"

	// The controller caps deletion grace before the handoff deadline.
	// The hook must return earlier still, reserving time for its bounded
	// Event write, whole-second grace rounding, and delivery of TERM.
	KubernetesStopBuffer  = 4 * time.Second
	HookCompletionReserve = 5 * time.Second
)

func PodBudget(uid string, deadline time.Time) string {
	return uid + "/" + deadline.UTC().Format(time.RFC3339Nano)
}
