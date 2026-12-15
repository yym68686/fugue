package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/releaseguardian"
	"fugue/internal/releasequery"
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
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	if len(args) == 4 {
		view, err := releasequery.ExplainCheckoutRun(ctx, key.Component, args[3])
		if err != nil {
			return err
		}
		return encoder.Encode(view)
	}
	return writeCurrentExplanation(ctx, key, encoder)
}

func writeCurrentExplanation(ctx context.Context, key releaseguardian.Key, encoder *json.Encoder) error {
	registry, err := loadProductionRegistry("deploy/releases/components.json")
	if err != nil {
		return err
	}
	for _, c := range registry.Components {
		if c.ID != key.Component {
			continue
		}
		if c.Delivery != nil {
			key.Group = c.Delivery.Group
			store, err := newGuardianStore(key, c.Workload.Namespace, c.Delivery.DependencyService)
			if err != nil {
				return err
			}
			view, err := store.Explain(ctx, key)
			if err != nil {
				return err
			}
			return encoder.Encode(view)
		}
		store, err := newMonitorStore()
		if err != nil {
			return err
		}
		s, err := store.load(ctx, c.Workload.Namespace, c.ID)
		if err != nil {
			return fmt.Errorf("current monitor unavailable, use --run RUN_ID for a direct attempt: %w", err)
		}
		view := releasequery.Direct(s.Bundle.Terminal)
		view.Attempt.Next = "current monitored release only, use --run RUN_ID for a specific attempt"
		return encoder.Encode(view)
	}
	return fmt.Errorf("unknown component %q", key.Component)
}
