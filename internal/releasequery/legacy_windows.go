package releasequery

import (
	"context"
	"errors"

	"k8s.io/client-go/kubernetes"
)

// Historical Guardian bundles require the Unix-only rollout validator. A
// serving status alone cannot establish which revision was rejected.
func (ActionsRepo) explainLegacy(_ context.Context, _ actionsRun, _, _, _ string, _ []byte, view Explanation) Explanation {
	view.Attempt.Next = "use macOS or Linux to verify this legacy Guardian bundle"
	return view
}

func (v *Explanation) verifyGuardian(_ map[string][]byte) bool {
	v.MonitorError = "use macOS or Linux to verify the Guardian monitor and execution bundle"
	return false
}

func (ActionsRepo) explainHandoff(_ context.Context, _ actionsRun, _, _, _ string) (Explanation, error) {
	return Explanation{}, errors.New("use macOS or Linux to verify the Guardian handoff")
}

func (Explanation) ReadGuardian(context.Context, kubernetes.Interface, string) (Explanation, error) {
	return Explanation{}, errors.New("use macOS or Linux to verify the Guardian handoff")
}

// The Unix-only journal validator cannot run here. Keep the Fleet observation
// separate from the unavailable independent Guardian receipt.
func (*FleetNode) readWorkerEvidence(string, fleetAttempt) error { return nil }
