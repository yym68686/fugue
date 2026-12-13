package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/releaseguardian"
)

// Preflight is a read-only rejection filter. A successful report is never an
// input to prepare, execute or the Guardian and grants no write authority.
func runPreflight(parent context.Context, args []string, out io.Writer) error {
	if len(args) != 4 {
		return errors.New("usage: fugue-declarative-release preflight PLAN REVISION REPORT_DIR")
	}
	plan, err := readPlan(args[1])
	if err != nil {
		return err
	}
	if plan.HeadSHA != args[2] {
		return errors.New("preflight plan does not match checkout revision")
	}
	if err := verifyReleaseCheckout(plan.HeadSHA); err != nil {
		return err
	}
	if err := os.Mkdir(args[3], 0700); err != nil {
		return err
	}
	cluster, clusterErr := newKubectlCluster()
	var failures []error
	for _, release := range plan.Releases {
		ctx, cancel := context.WithTimeout(parent, 3*time.Minute)
		observed, checkErr := "", clusterErr
		if checkErr == nil {
			observed, checkErr = cluster.preflight(ctx, release)
		}
		cancel()
		view := releaseguardian.Explanation{Attempt: releaseguardian.PreflightAttempt(plan.HeadSHA, release, checkErr), ObservedRevision: observed}
		fmt.Fprintf(out, "%s %s %s %s\n", release.ComponentID, view.Attempt.Outcome, view.Attempt.Reason, view.Attempt.Next)
		if err := writeReport(filepath.Join(args[3], "fugue-"+release.ComponentID+"-preflight-report.json"), view); err != nil {
			return errors.Join(checkErr, err)
		}
		if checkErr != nil {
			failures = append(failures, fmt.Errorf("%s: %w", release.ComponentID, checkErr))
		}
	}
	return errors.Join(failures...)
}

func (cluster *kubectlCluster) preflight(ctx context.Context, release declarativerelease.PlanRelease) (string, error) {
	w := release.Workload
	group := release.Transition != nil && release.Transition.EdgeGroupAB != nil
	if group {
		if _, err := cluster.readEdgeReleasePredecessor(ctx, release, *release.Transition.EdgeGroupAB); err != nil {
			return "", err
		}
	}
	manifest, err := checkedManifest(release)
	if err != nil {
		return "", err
	}
	if target := release.WorkerTarget; target != nil && target.IdleSlotDigest != "" {
		raw, err := os.ReadFile(filepath.Join(filepath.Dir(release.IntentPath), "idle-slot.json"))
		if err != nil || target.IdleSlotDigest != fmt.Sprintf("sha256:%x", sha256.Sum256(raw)) {
			return "", errors.New("fixed Worker declaration changed before live verification")
		}
		cmd := exec.CommandContext(ctx, "python3", "-B", "-m", "scripts.replace_idle_worker_slot", "--preflight")
		cmd.Stdin = bytes.NewReader(raw)
		if _, err := cmd.Output(); err != nil {
			detail := "cannot run fixed Worker checks"
			if exit, ok := err.(*exec.ExitError); ok {
				line := strings.TrimSpace(string(exit.Stderr))
				if last := line[strings.LastIndex(line, "\n")+1:]; strings.HasPrefix(last, "ValueError: ") {
					detail = last
				}
			}
			return "", fmt.Errorf("fixed Worker ingress preflight: %s (%w)", detail, err)
		}
	}
	if err := cluster.requireReferencedSecrets(ctx, release, manifest); err != nil {
		return "", err
	}
	if d := release.Delivery; d != nil {
		key := releaseguardian.Key{Component: release.ComponentID, Group: d.Group}
		store, err := newGuardianStore(key, w.Namespace, d.DependencyService)
		if err != nil {
			return "", err
		}
		if _, err := store.LoadStableLKG(ctx, key, release); err != nil {
			return "", err
		}
		if group {
			// The serving slot may differ from the registry's primary object.
			return release.ExpectedPreviousConfigSHA, nil
		}
	}
	raw, err := cluster.getResource(ctx, declarativerelease.ResourceIdentity{APIVersion: w.APIVersion, Kind: w.Kind, Namespace: w.Namespace, Name: w.Name})
	if err != nil {
		return "", err
	}
	var o declarativerelease.Observation
	if !resourceAbsent(raw) {
		o, err = parseDegradedObservation(raw, release)
		if err != nil {
			return "", err
		}
	}
	if err := o.CheckPredecessor(release); err != nil {
		return o.ConfigSHA, fmt.Errorf("live %s/%s: %w", w.Kind, w.Name, err)
	}
	return o.ConfigSHA, nil
}
