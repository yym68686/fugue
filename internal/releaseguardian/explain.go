package releaseguardian

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"fugue/internal/declarativerelease"
)

// Attempt describes the requested revision independently of the current monitor.
// It is diagnostic only. Writers require the original receipts, never this view.
type Attempt struct {
	Key
	Revision         string `json:"revision,omitempty"`
	IntentGeneration int    `json:"intentGeneration,omitempty"`
	Generation       int64  `json:"desiredGeneration,omitempty"`
	RecordDigest     string `json:"recordDigest,omitempty"`
	PlanDigest       string `json:"executionPlanDigest,omitempty"`
	Predecessor      string `json:"predecessor,omitempty"`
	Receipt          string `json:"receiptDigest,omitempty"`
	Outcome          string `json:"outcome"`
	CommitState      string `json:"commitState"`
	Reason           string `json:"reason,omitempty"`
	Next             string `json:"next,omitempty"`
	ObservedAt       string `json:"observedAt,omitempty"`
}

type Explanation struct {
	Attempt          Attempt        `json:"attempt"`
	InitialAttempt   *Attempt       `json:"initialAttempt,omitempty"`
	ObservedRevision string         `json:"observedRevision,omitempty"`
	Monitor          *ReleaseRecord `json:"currentMonitor,omitempty"`
	MonitorError     string         `json:"monitorError,omitempty"`
	Status           *ReleaseStatus `json:"guardianStatus,omitempty"`
}

func (f *failedCandidate) Error() string {
	return fmt.Sprintf("Guardian release restored its LKG; candidate %s failed (%s): %s", f.Candidate.RecordDigest, f.Receipt, f.Reason)
}

func (a *Attempt) blocked(reason string) {
	if reason == "" {
		reason = "no matching terminal observation is available for this attempt"
	}
	a.Reason, a.Next = reason, BlockedNext(reason)
}

func BlockedNext(reason string) string {
	if strings.Contains(reason, ErrNodeWorkerGroupMode.Error()) {
		return "declare a node-scoped Worker candidate with its public Front and exact predecessor; do not retry a group write"
	}
	return "reconcile the exact desired generation and monitor before retrying"
}

// Preflight has no authority to change the desired record or serving state.
func PreflightAttempt(revision string, release declarativerelease.PlanRelease, err error) Attempt {
	a := Attempt{Key: Key{Component: release.ComponentID}, Revision: revision, IntentGeneration: release.IntentGeneration,
		Predecessor: release.ExpectedPreviousConfigSHA, Outcome: "preflight_passed", CommitState: "not_committed",
		Next: "check the build and terminal receipt for this revision"}
	if release.Delivery != nil {
		a.Group = release.Delivery.Group
	}
	if err != nil {
		a.Outcome = "preflight_blocked"
		a.blocked(err.Error())
	}
	return a
}

// DescribeAttempt accepts an error returned by WaitForTerminal. A returned
// stable status may belong to the predecessor after a failed publication.
func DescribeAttempt(bundle ExecutionBundle, desired DesiredRelease, status ReleaseStatus, err error) Attempt {
	key := Key{Component: bundle.Release.ComponentID}
	if bundle.Release.Delivery != nil {
		key.Group = bundle.Release.Delivery.Group
	}
	a := Attempt{Key: key, Revision: bundle.Plan.HeadSHA, IntentGeneration: bundle.Release.IntentGeneration,
		Generation: desired.Generation, RecordDigest: desired.RecordDigest, PlanDigest: bundle.Prepared.PlanDigest,
		Predecessor: bundle.Release.ExpectedPreviousConfigSHA, Outcome: "unknown", CommitState: "unknown"}
	var failure *failedCandidate
	if errors.As(err, &failure) {
		if failure.Candidate != desired || failure.Restored != status.CurrentRecordDigest || status.TargetRecordDigest != failure.Restored ||
			(failure.PlanDigest != "" && failure.PlanDigest != a.PlanDigest) {
			a.blocked("failed attempt does not match the desired generation, monitor and plan")
			return a
		}
	} else if err != nil {
		a.blocked(err.Error())
	}
	if desired.Key() != key || desired.Validate() != nil || status.Key() != a.Key || status.Validate(time.Now().UTC()) != nil {
		if a.Reason == "" {
			a.blocked("missing or invalid desired record or Guardian observation")
		}
		return a
	}
	a.ObservedAt = status.ObservedAt
	switch {
	case failure != nil:
		a.Outcome, a.Receipt = "restored", failure.Receipt
		a.blocked(failure.Reason)
		if failure.ObservedAt != "" {
			a.ObservedAt = failure.ObservedAt
		}
		switch failure.Outcome {
		case "failed-no-write":
			a.Outcome, a.CommitState = "rejected", "not_committed"
		case "compensated":
			a.Outcome = "compensated"
		}
	case status.TargetRecordDigest != desired.RecordDigest:
		if a.Reason == "" {
			a.blocked("Guardian observed a different target record")
		}
	case stableTargetTerminal(status, desired) || degradedRouteTargetTerminal(status, desired):
		a.CommitState, a.Outcome, a.Receipt = "committed", string(status.State), status.RolloutReceiptDigest
	case status.State == StateStable:
		a.blocked(errStableTargetUnproven.Error())
	case status.State == StateRolloutPending && status.WorkerDrainPlanDigest != "" && status.WorkerDrainPlanDigest == a.PlanDigest:
		a.Outcome, a.CommitState, a.Receipt = "draining", "not_committed", status.RolloutReceiptDigest
		a.Reason, a.Next = status.Reason, "wait for retained connections to drain; Guardian owns resumption"
	case status.WorkerDrainPlanDigest != "":
		a.blocked("drain evidence belongs to a different execution plan")
	default:
		a.Outcome, a.Receipt = string(status.State), status.RolloutReceiptDigest
		a.blocked(status.Reason)
	}
	return a
}

// Explain joins the latest observation with the same immutable execution
// snapshot used by the writer. It neither acquires leases nor runs probes.
func (store *KubeStore) Explain(ctx context.Context, key Key) (Explanation, error) {
	target, ok := store.targets[key]
	if !ok {
		return Explanation{}, errors.New("unknown Guardian target")
	}
	s, err := store.loadRelease(ctx, target)
	if err != nil {
		return Explanation{}, err
	}
	view := Explanation{Monitor: &s.currentRecord, Status: s.previousStatus}
	status := ReleaseStatus{}
	if view.Status != nil {
		status = *view.Status
		if err := status.Validate(store.now().UTC()); err != nil {
			return view, err
		}
	}
	if !s.managed || s.desiredRecordMissing {
		view.Attempt = Attempt{Key: key, Outcome: "unknown", CommitState: "unknown"}
		view.Attempt.blocked("managed desired pointer or immutable candidate is unavailable")
		return view, nil
	}
	desired, bundle := s.desired, s.bundle
	if f := s.failed; f != nil && f.Restored == s.currentRecordDigest {
		desired = f.Candidate
		candidate, failedBundle, _, readErr := store.loadCandidate(ctx, target, desired)
		if readErr != nil || candidate.LKGRecordDigest != f.Restored || f.PlanDigest != "" && f.PlanDigest != failedBundle.Prepared.PlanDigest {
			view.Attempt = Attempt{Key: key, Generation: desired.Generation, RecordDigest: desired.RecordDigest, Receipt: f.Receipt, Outcome: "unknown", CommitState: "unknown"}
			view.Attempt.blocked("failed attempt has no matching immutable candidate and execution plan")
			return view, nil
		}
		bundle, err = failedBundle, f
	} else if status.CurrentRecordDigest != s.currentRecordDigest || status.TargetRecordDigest != desired.RecordDigest {
		status = ReleaseStatus{}
		err = errors.New("await a Guardian observation matching the current and desired records")
	}
	view.Attempt = DescribeAttempt(bundle, desired, status, err)
	return view, nil
}

func validFailureTime(value, observed string) bool {
	if value == "" {
		return true
	}
	at, err := time.Parse(time.RFC3339Nano, value)
	statusTime, statusErr := time.Parse(time.RFC3339Nano, observed)
	return err == nil && statusErr == nil && !at.IsZero() && !at.After(statusTime)
}
