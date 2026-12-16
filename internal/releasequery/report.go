// Package releasequery reads the historical Actions artifact contract. It never
// loads a cluster configuration or submits a candidate.
package releasequery

import (
	"strings"

	"fugue/internal/declarativerelease"
)

type Attempt struct {
	Component         string `json:"component"`
	Group             string `json:"group,omitempty"`
	Revision          string `json:"revision,omitempty"`
	IntentGeneration  int    `json:"intentGeneration,omitempty"`
	Generation        int64  `json:"desiredGeneration,omitempty"`
	RecordDigest      string `json:"recordDigest,omitempty"`
	DeclarationDigest string `json:"declarationDigest,omitempty"`
	PlanDigest        string `json:"executionPlanDigest,omitempty"`
	Predecessor       string `json:"predecessor,omitempty"`
	Receipt           string `json:"receiptDigest,omitempty"`
	Outcome           string `json:"outcome"`
	CommitState       string `json:"commitState"`
	ReasonCode        string `json:"reasonCode,omitempty"`
	Reason            string `json:"reason,omitempty"`
	Next              string `json:"next,omitempty"`
	ObservedAt        string `json:"observedAt,omitempty"`
}

type Explanation struct {
	DrainDeadline      string `json:"drainDeadline,omitempty"`
	DrainStart         string `json:"drainStart,omitempty"`
	nodeUID            string
	workerDigest       string
	node               string
	handoffResult      []byte
	handoffDrain       []byte
	guardianConfirmed  bool
	buildPackage       string
	LastConfirmed      string         `json:"lastConfirmed,omitempty"`
	Category           string         `json:"category,omitempty"`
	EvidenceSource     string         `json:"evidenceSource,omitempty"`
	Stages             []Stage        `json:"stages"`
	FirstUnmet         string         `json:"firstUnmet,omitempty"`
	BuildReceipt       string         `json:"buildReceiptDigest,omitempty"`
	Attempt            Attempt        `json:"attempt"`
	InitialAttempt     *Attempt       `json:"initialAttempt,omitempty"`
	ObservedGeneration uint64         `json:"observedGeneration,omitempty"`
	ObservedRevision   string         `json:"observedRevision,omitempty"`
	Monitor            map[string]any `json:"currentMonitor,omitempty"`
	MonitorError       string         `json:"monitorError,omitempty"`
	Status             map[string]any `json:"guardianStatus,omitempty"`
}

// Direct interprets the receipt for one component. The live monitor and the
// historical Actions reader use the same commit and compensation semantics.
func Direct(r declarativerelease.ExecutionResult) Explanation {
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

// Stage describes evidence retained at release time. No downstream stage
// follows from a successful predecessor alone.
type Stage struct {
	Name     string `json:"name"`
	State    string `json:"state"`
	Evidence string `json:"evidence"`
}

func (v *Explanation) describeStages(buildReceipt string) {
	a := v.Attempt
	v.BuildReceipt = buildReceipt
	v.EvidenceSource = "github_actions_release_artifacts"
	intent := Stage{"intent", "unverified", "need a revision-bound release plan or preflight report"}
	build := Stage{"build", "unverified", "need the selected attempt's immutable image receipt and execution plan"}
	rollout := Stage{"rollout", "unverified", "need a terminal receipt for this revision and plan"}
	selection := Stage{"consumer_selection", "unverified", "check which revision the intended consumers selected"}
	dispatch := Stage{"traffic", "unverified", "check actual dispatch or withdrawal for that revision"}
	drain := Stage{"connection_drain", "unverified", "check retained connections for the previous revision"}
	if a.IntentGeneration > 0 || buildReceipt != "" {
		intent = Stage{"intent", "confirmed", "selected revision in the release plan"}
	}
	if buildReceipt != "" {
		build = Stage{"build", "confirmed", "immutable image bound to the execution plan"}
	}
	switch a.Outcome {
	case "preflight_blocked":
		intent = Stage{"intent", "blocked", "preflight rejected the requested change"}
	case "draining":
		rollout = Stage{"rollout", "waiting", "Guardian has not committed the candidate"}
		drain = Stage{"connection_drain", "waiting", "retained connections still pending at observation time"}
	case "failed-no-write", "rejected", "restored", "compensated", "recovery-required":
		rollout = Stage{"rollout", "blocked", "candidate did not reach a verified terminal result"}
	case "stable", "degraded":
		if v.guardianConfirmed {
			rollout = Stage{"rollout", "confirmed", "Guardian record, monitor and terminal status match the selected plan"}
		}
	case "verified":
		if a.CommitState == "committed" && a.Receipt != "" && a.PlanDigest != "" && v.ObservedRevision == a.Revision {
			rollout = Stage{"rollout", "confirmed", "terminal receipt at release time"}
		}
	}
	v.Stages = []Stage{intent, build, rollout}
	switch {
	case a.Component == "controller":
		v.Stages = append(v.Stages, Stage{"execution_progress", "unverified", "check the current leader lease and a reconciliation or operation completed by this revision"})
	case a.Component == "release-guardian":
		v.Stages = append(v.Stages, Stage{"reconciliation", "unverified", "check a fresh managed target status and canary bound to the current monitor"})
	case a.Component == "schema":
		v.Stages = append(v.Stages, Stage{"schema_adoption", "unverified", "verify the installed schema revision and a reader using that revision"})
	case v.buildPackage == "./cmd/fugue-dns", v.buildPackage == "" && strings.HasPrefix(a.Component, "edge-client-dns-"):
		v.Stages = append(v.Stages, selection, Stage{"dns_adoption", "unverified", "check selected backend and adopted bundle identity"}, Stage{"dns_answer", "unverified", "verify a live answer separately from backend readiness"}, drain)
	case v.buildPackage == "./cmd/fugue-edge", v.buildPackage == "./cmd/fugue-edge-control", v.buildPackage == "" && (strings.HasPrefix(a.Component, "edge-worker-") || strings.HasPrefix(a.Component, "edge-control-")):
		v.Stages = append(v.Stages, selection, Stage{"dns_adoption", "unverified", "check the adopted DNS bundle independently of Worker selection"}, dispatch, drain)
	case strings.HasSuffix(a.Component, "-worker"), a.Component == "tls-issuer", a.Component == "edge-image-gc":
		v.Stages = append(v.Stages, Stage{"execution_progress", "unverified", "verify writer ownership or standby role and a recent task or observation for this revision"})
	case a.Component == "direct-observation", a.Component == "observation-identity", a.Component == "telemetry":
		v.Stages = append(v.Stages, selection, Stage{"observation", "unverified", "verify a fresh observation from the intended producer and reader"})
	case a.Component == "runtime-agent-canary":
		v.Stages = append(v.Stages, Stage{"agent_heartbeat", "unverified", "verify the intended node reports this revision in its latest heartbeat"})
	case a.Component == "api":
		v.Stages = append(v.Stages, Stage{"consumer_selection", "unverified", "verify live API endpoints select this revision"}, Stage{"traffic", "unverified", "correlate a successful API response with a serving pod of this revision"})
	default:
		v.Stages = append(v.Stages, selection, dispatch, drain)
	}
	v.describeProgress()
}

func (v *Explanation) describeProgress() {
	v.FirstUnmet, v.LastConfirmed, v.Category = "", "", ""
	for _, stage := range v.Stages {
		if stage.State != "confirmed" {
			v.FirstUnmet = stage.Name
			v.Category = "insufficient_evidence"
			if stage.State == "waiting" {
				v.Category = "waiting"
			}
			if stage.State == "blocked" {
				v.Category = "blocked"
			}
			if v.Attempt.Next == "" || v.LastConfirmed == "rollout" {
				v.Attempt.Next = stage.Evidence
			}
			break
		}
		v.LastConfirmed = stage.Name
	}
}
