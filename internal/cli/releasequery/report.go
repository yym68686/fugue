// Package releasequery reads the historical Actions artifact contract. It never
// loads a cluster configuration or submits a candidate.
package releasequery

import "fugue/internal/declarativerelease"

type Attempt struct {
	Component        string `json:"component"`
	Group            string `json:"group,omitempty"`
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
	Monitor          map[string]any `json:"currentMonitor,omitempty"`
	MonitorError     string         `json:"monitorError,omitempty"`
	Status           map[string]any `json:"guardianStatus,omitempty"`
}

func direct(r declarativerelease.ExecutionResult) Explanation {
	a := Attempt{Component: r.Component, Revision: r.ConfigSHA,
		PlanDigest: r.ExecutionPlanDigest, Outcome: r.Status, CommitState: "unknown", Receipt: r.ReceiptDigest, Reason: r.Reason}
	if r.FailureDetail != "" {
		a.Reason += ": " + r.FailureDetail
	}
	switch r.Status {
	case "verified":
		a.CommitState = "committed"
	case "failed-no-write":
		a.CommitState = "not_committed"
		a.Next = "correct the failed precondition before submitting a new plan"
	default:
		a.Next = "compare the bound execution receipt and the current workload before retrying"
	}
	return Explanation{Attempt: a, ObservedRevision: r.Final.ConfigSHA}
}
