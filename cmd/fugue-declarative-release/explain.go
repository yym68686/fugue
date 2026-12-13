package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/releaseguardian"
)

func writeReport(path string, report releaseguardian.Explanation) error {
	if secret := os.Getenv("FUGUE_REGISTRY_PASSWORD"); secret != "" {
		report.Attempt.Reason = strings.ReplaceAll(report.Attempt.Reason, secret, "[redacted]")
		report.MonitorError = strings.ReplaceAll(report.MonitorError, secret, "[redacted]")
	}
	raw, err := declarativerelease.CanonicalJSON(report)
	if err != nil {
		return err
	}
	return writeExclusive(path, append(raw, '\n'))
}

// Recovery is a narrow continuation of an interrupted publication. The status
// only authorizes a read. The original writer rechecks the proof under Lease.
func canCheckCommittedEdge(b releaseguardian.ExecutionBundle, desired releaseguardian.DesiredRelease, status releaseguardian.ReleaseStatus) bool {
	t := b.Release.Transition
	return t != nil && t.Type == "edge-group-ab" && t.EdgeGroupAB != nil &&
		b.Release.Delivery != nil && b.Release.Delivery.Writer == "guardian" && b.Release.ComponentID == desired.Component && b.Release.Delivery.Group == desired.Group &&
		desired.Validate() == nil && status.Validate(time.Now().UTC()) == nil && status.Key() == desired.Key() &&
		status.State == releaseguardian.StateRecoveryRequired && status.WorkerDrainPlanDigest == "" &&
		status.TargetRecordDigest == desired.RecordDigest && status.CurrentRecordDigest != desired.RecordDigest &&
		status.LastSuccessfulLKG == status.CurrentRecordDigest && status.RollbackReceiptDigest == ""
}

func recoverVerifiedEdge(parent context.Context, store *releaseguardian.KubeStore, bundle releaseguardian.ExecutionBundle, desired releaseguardian.DesiredRelease, dir string, out io.Writer) error {
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	s, err := store.Load(ctx, desired.Key())
	if err != nil {
		return err
	}
	if s.Desired != desired || s.Bundle.Prepared.PlanDigest != bundle.Prepared.PlanDigest ||
		s.Bundle.Artifact.ReceiptDigest != bundle.Artifact.ReceiptDigest || !committedGuardianCandidateFenced(s, desired.Key(), s.Record) {
		return errors.New("exact Guardian candidate is no longer fenced for reconciliation")
	}
	cluster, err := newKubectlCluster()
	if err != nil {
		return err
	}
	result := declarativerelease.ReconcileExecution(ctx, cluster, bundle.Plan, bundle.Prepared, bundle.Forward, bundle.LKG)
	if result.Status != "verified" {
		return fmt.Errorf("no proof of the exact committed Worker switch: %s %s", result.Reason, result.FailureDetail)
	}
	return runAdoptCommittedMonitorContext(parent, []string{"adopt-committed-monitor", dir}, out)
}

func runExplain(parent context.Context, args []string, out io.Writer) error {
	if len(args) != 2 && (len(args) != 4 || args[2] != "--run") {
		return errors.New("usage: fugue-declarative-release explain COMPONENT [--run RUN_ID]")
	}
	key := releaseguardian.Key{Component: args[1]}
	if err := key.Validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	var view releaseguardian.Explanation
	var err error
	if len(args) == 4 {
		view, err = explainRun(ctx, key, args[3])
	} else {
		view, err = explainCurrent(ctx, key)
	}
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(view)
}

func explainCurrent(ctx context.Context, key releaseguardian.Key) (releaseguardian.Explanation, error) {
	registry, err := loadProductionRegistry("deploy/releases/components.json")
	if err != nil {
		return releaseguardian.Explanation{}, err
	}
	for _, c := range registry.Components {
		if c.ID != key.Component {
			continue
		}
		if c.Delivery != nil {
			key.Group = c.Delivery.Group
			store, err := newGuardianStore(key, c.Workload.Namespace, c.Delivery.DependencyService)
			if err != nil {
				return releaseguardian.Explanation{}, err
			}
			return store.Explain(ctx, key)
		}
		store, err := newMonitorStore()
		if err != nil {
			return releaseguardian.Explanation{}, err
		}
		s, err := store.load(ctx, c.Workload.Namespace, c.ID)
		if err != nil {
			return releaseguardian.Explanation{}, fmt.Errorf("current monitor unavailable, use --run RUN_ID for a direct attempt: %w", err)
		}
		view := directExplanation(s.Bundle.Terminal)
		view.Attempt.Next = "current monitored release only, use --run RUN_ID for a specific attempt"
		return view, nil
	}
	return releaseguardian.Explanation{}, fmt.Errorf("unknown component %q", key.Component)
}

func directExplanation(r declarativerelease.ExecutionResult) releaseguardian.Explanation {
	a := releaseguardian.Attempt{Key: releaseguardian.Key{Component: r.Component}, Revision: r.ConfigSHA,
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
	return releaseguardian.Explanation{Attempt: a, ObservedRevision: r.Final.ConfigSHA}
}

func explainRun(ctx context.Context, key releaseguardian.Key, id string) (releaseguardian.Explanation, error) {
	var view releaseguardian.Explanation
	if n, err := strconv.ParseUint(id, 10, 64); err != nil || n == 0 || strconv.FormatUint(n, 10) != id {
		return view, errors.New("expected numeric Actions run ID")
	}
	var run actionsRun
	metadata, err := exec.CommandContext(ctx, "gh", "run", "view", id, "--json", "headSha,attempt,jobs").Output()
	if err != nil || json.Unmarshal(metadata, &run) != nil || len(run.HeadSHA) != 40 || run.Attempt <= 0 {
		return view, fmt.Errorf("cannot resolve Actions run %s and attempt, check gh access in the release repository", id)
	}
	dir, err := os.MkdirTemp("", "fugue-explain-")
	if err != nil {
		return view, err
	}
	defer os.RemoveAll(dir)
	prefix := "fugue-" + key.Component
	suffix := fmt.Sprintf("-%s-%d", id, run.Attempt)
	for _, phase := range []string{"terminal", "preflight"} {
		name := prefix + "-terminal" + suffix
		if phase == "preflight" {
			name = "fugue-preflight" + suffix
		}
		if err := exec.CommandContext(ctx, "gh", "run", "download", id, "--name", name, "--dir", dir).Run(); err != nil {
			continue
		}
		raw, readErr := os.ReadFile(filepath.Join(dir, prefix+"-"+phase+"-report.json"))
		if readErr == nil {
			if json.Unmarshal(raw, &view) != nil || view.Attempt.Component != key.Component || view.Attempt.Revision != run.HeadSHA || view.Attempt.Outcome == "" || view.Attempt.CommitState == "" {
				return view, errors.New("attempt report does not match the requested component and run revision")
			}
			if view.Attempt.Outcome == "preflight_passed" {
				view.Attempt.CommitState = "unknown"
				view.Attempt.Reason = "preflight passed, no terminal evidence available for this run"
			}
			return view, nil
		}
		raw, err = os.ReadFile(filepath.Join(dir, prefix+"-execution-result.json"))
		if err == nil {
			if r, err := declarativerelease.DecodeExecutionResult(bytes.NewReader(raw)); err == nil && r.Component == key.Component && r.ConfigSHA == run.HeadSHA {
				view = directExplanation(r)
				if first, err := os.ReadFile(filepath.Join(dir, prefix+"-execution-result.json.initial")); err == nil {
					initial, err := declarativerelease.DecodeExecutionResult(bytes.NewReader(first))
					if err != nil || initial.Component != r.Component || initial.ConfigSHA != r.ConfigSHA || initial.ExecutionPlanDigest != r.ExecutionPlanDigest {
						return view, errors.New("original execution receipt does not match reconciled component, revision and plan")
					}
					a := directExplanation(initial).Attempt
					view.InitialAttempt = &a
				}
				return view, nil
			}
			// Legacy Guardian artifacts contain only the serving status. They
			// cannot establish the requested revision's outcome.
			var s releaseguardian.ReleaseStatus
			if json.Unmarshal(raw, &s) == nil && s.Component == key.Component && s.Validate(time.Now().UTC()) == nil {
				view = releaseguardian.Explanation{Status: &s, Attempt: releaseguardian.Attempt{Key: s.Key(), Revision: run.HeadSHA,
					Outcome: "unknown", CommitState: "unknown", Reason: "legacy status has no candidate-bound outcome", Next: "inspect the retained Guardian failed candidate and job log"}}
				return explainLegacy(ctx, run, id, dir, prefix+"-execution"+suffix, view), nil
			}
		}
	}
	return view, fmt.Errorf("no matching release evidence for %s at %s (run %s attempt %d)", key.Component, run.HeadSHA, id, run.Attempt)
}

type actionsRun struct {
	HeadSHA string
	Attempt int
	Jobs    []struct {
		Name, Conclusion string
		DatabaseID       int64
	}
}

// Earlier runs retained a serving status and the immutable execution bundle,
// but only the submitter's error bound the failed candidate to its receipt.
// A log alone cannot establish either the candidate or a committed change.
func explainLegacy(ctx context.Context, run actionsRun, id, dir, name string, view releaseguardian.Explanation) releaseguardian.Explanation {
	s := view.Status
	if s.State != releaseguardian.StateStable || s.CurrentRecordDigest != s.LastSuccessfulLKG || s.TargetRecordDigest != s.CurrentRecordDigest {
		return view
	}
	var job int64
	for _, j := range run.Jobs {
		if j.Conclusion == "failure" && strings.HasPrefix(j.Name, "deploy_") && strings.Contains(j.Name, " ("+s.Component+", ") {
			if job != 0 {
				return view
			}
			job = j.DatabaseID
		}
	}
	if job <= 0 {
		return view
	}
	execution := filepath.Join(dir, "execution")
	if exec.CommandContext(ctx, "gh", "run", "download", id, "--name", name, "--dir", execution).Run() != nil {
		return view
	}
	files := make(map[string][]byte)
	for _, file := range []string{"release-plan.json", "execution-plan.json", "artifact-receipt.json", "forward.json", "lkg.json"} {
		raw, err := os.ReadFile(filepath.Join(execution, file))
		if err != nil || len(raw) > 4<<20 {
			return view
		}
		files[file] = bytes.TrimSpace(raw)
	}
	b, err := releaseguardian.DecodeExecutionBundle(files, s.Key())
	if err != nil || b.Plan.HeadSHA != run.HeadSHA || !b.Prepared.LKG.Present {
		return view
	}
	candidate, err := b.ReleaseRecord(s.Key(), s.CurrentRecordDigest)
	if err != nil {
		return view
	}
	view.Attempt.IntentGeneration = b.Release.IntentGeneration
	view.Attempt.PlanDigest = b.Prepared.PlanDigest
	view.Attempt.Predecessor = b.Prepared.LKG.ConfigSHA
	log, err := boundedExternal(ctx, nil, 8<<20, "gh", "run", "view", id, "--job", strconv.FormatInt(job, 10), "--log-failed")
	if err != nil {
		return view
	}
	return legacyFailure(view, candidate.RecordDigest, log)
}

var legacyRejection = regexp.MustCompile(`(?m) declarative-release: Guardian release restored its LKG; candidate (sha256:[a-f0-9]{64}) failed \((sha256:[a-f0-9]{64})\): (forward-apply-rejected-before-commit: [^\r\n]{1,512})\r?$`)

func legacyFailure(view releaseguardian.Explanation, digest string, log []byte) releaseguardian.Explanation {
	matches := legacyRejection.FindAllSubmatch(log, 2)
	if len(matches) != 1 || string(matches[0][1]) != digest {
		return view
	}
	view.Attempt.RecordDigest, view.Attempt.Receipt = digest, string(matches[0][2])
	view.Attempt.Outcome, view.Attempt.CommitState = "rejected", "not_committed"
	view.Attempt.Reason = string(matches[0][3])
	view.Attempt.Next = releaseguardian.BlockedNext(view.Attempt.Reason)
	view.ObservedRevision = view.Attempt.Predecessor
	return view
}
