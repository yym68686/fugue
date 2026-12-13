package releasequery

import "context"

// Historical Guardian bundles require the Unix-only rollout validator. A
// serving status alone cannot establish which revision was rejected.
func (ActionsRepo) explainLegacy(_ context.Context, _ actionsRun, _, _, _ string, _ []byte, view Explanation) Explanation {
	view.Attempt.Next = "use macOS or Linux to verify this legacy Guardian bundle"
	return view
}
