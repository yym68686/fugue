package releasequery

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
)

// ActionsRepo pins every read to the same repository, regardless of the current directory.
type ActionsRepo string

var componentName = regexp.MustCompile(`^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$`)
var revisionSHA = regexp.MustCompile(`^[0-9a-f]{40}$`)

func (repo ActionsRepo) command(ctx context.Context, args ...string) *exec.Cmd {
	if repo != "" {
		args = append(args, "--repo", string(repo))
	}
	return exec.CommandContext(ctx, "gh", append([]string{"run"}, args...)...)
}

// Refuse oversized job logs rather than interpreting a truncated match.
func boundedOutput(cmd *exec.Cmd) ([]byte, error) {
	const limit = 8 << 20
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(io.LimitReader(out, limit+1))
	out.Close()
	waitErr := cmd.Wait()
	if len(data) > limit {
		return nil, errors.New("Actions output exceeded limit")
	}
	if readErr != nil {
		return nil, readErr
	}
	return data, waitErr
}

// ExplainRun reads only artifacts for the selected run attempt. No cluster
// context, release writer, or current serving state participates in this query.
func (repo ActionsRepo) ExplainRun(parent context.Context, key, id string) (Explanation, error) {
	return repo.ExplainAttempt(parent, key, id, 0)
}

// ExplainCheckoutRun resolves the repository from the release tool's Git checkout.
func ExplainCheckoutRun(ctx context.Context, key, id string) (Explanation, error) {
	return ActionsRepo("").explainRun(ctx, key, id, 0)
}

// ExplainAttempt pins both job metadata and receipts. Zero means the latest attempt.
func (repo ActionsRepo) ExplainAttempt(parent context.Context, key, id string, attempt int) (Explanation, error) {
	if strings.TrimSpace(string(repo)) == "" {
		return Explanation{}, errors.New("--repo must name the GitHub release repository")
	}
	return repo.explainRun(parent, key, id, attempt)
}

func (repo ActionsRepo) explainRun(parent context.Context, key, id string, attempt int) (Explanation, error) {
	if !componentName.MatchString(key) {
		return Explanation{}, errors.New("invalid component identity")
	}
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	run, err := repo.resolve(ctx, id, attempt)
	if err != nil {
		return Explanation{}, err
	}
	return repo.readComponent(ctx, key, id, run)
}

func (repo ActionsRepo) resolve(ctx context.Context, id string, attempt int) (actionsRun, error) {
	var run actionsRun
	if n, err := strconv.ParseUint(id, 10, 64); err != nil || n == 0 || strconv.FormatUint(n, 10) != id {
		return run, errors.New("expected numeric Actions run ID")
	}
	if attempt < 0 {
		return run, errors.New("invalid Actions attempt")
	}
	args := []string{"view", id, "--json", "headSha,attempt,status,conclusion,jobs"}
	if attempt > 0 {
		args = append(args, "--attempt", strconv.Itoa(attempt))
	}
	metadata, err := boundedOutput(repo.command(ctx, args...))
	if errors.Is(err, exec.ErrNotFound) {
		return run, errors.New("GitHub CLI (gh) is required to read Actions release evidence")
	}
	if ctx.Err() != nil {
		return run, ctx.Err()
	}
	if err != nil || json.Unmarshal(metadata, &run) != nil || !revisionSHA.MatchString(run.HeadSHA) || run.Attempt <= 0 {
		return run, fmt.Errorf("cannot resolve Actions run %s and attempt, check gh access in the release repository", id)
	}
	if attempt > 0 && run.Attempt != attempt {
		return actionsRun{}, fmt.Errorf("requested attempt %d, received %d", attempt, run.Attempt)
	}
	return run, nil
}

func (repo ActionsRepo) readComponent(ctx context.Context, key, id string, run actionsRun) (Explanation, error) {
	dir, err := os.MkdirTemp("", "fugue-explain-")
	if err != nil {
		return Explanation{}, err
	}
	defer os.RemoveAll(dir)
	prefix := "fugue-" + key
	suffix := fmt.Sprintf("-%s-%d", id, run.Attempt)
	if key == "node-worker-handoff" {
		return repo.explainHandoff(ctx, run, id, dir, suffix)
	}
	view, err := repo.readAttempt(ctx, key, id, run, dir, prefix, suffix)
	if err != nil {
		return Explanation{}, err
	}
	// Never accept computed stages supplied by an artifact.
	receipt := ""
	if view.Attempt.Outcome != "preflight_blocked" {
		execution := filepath.Join(dir, "execution")
		if _, statErr := os.Stat(execution); os.IsNotExist(statErr) {
			if downloadErr := repo.command(ctx, "download", id, "--name", prefix+"-execution"+suffix, "--dir", execution).Run(); downloadErr != nil {
				if ctx.Err() != nil {
					return Explanation{}, ctx.Err()
				}
				view.describeStages("")
				return view, nil
			}
		}
		receipt = view.recordedBuildReceipt(execution)
	}
	view.describeStages(receipt)
	return view, nil
}

func (v *Explanation) recordedBuildReceipt(dir string) string {
	a := v.Attempt
	files := map[string][]byte{}
	for _, name := range []string{"release-plan.json", "artifact-receipt.json", "execution-plan.json", "forward.json", "lkg.json"} {
		file, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			return ""
		}
		data, err := io.ReadAll(io.LimitReader(file, 4<<20+1))
		file.Close()
		if err != nil || len(data) > 4<<20 {
			return ""
		}
		files[name] = bytes.TrimSpace(data)
	}
	plan, err := declarativerelease.DecodePlan(bytes.NewReader(files["release-plan.json"]))
	if err != nil || plan.HeadSHA != a.Revision {
		return ""
	}
	prepared, err := declarativerelease.DecodeRecordedExecutionPlan(bytes.NewReader(files["execution-plan.json"]), plan, files["forward.json"], files["lkg.json"])
	if err != nil || prepared.Component != a.Component || prepared.ConfigSHA != a.Revision || (a.PlanDigest != "" && prepared.PlanDigest != a.PlanDigest) {
		return ""
	}
	artifact, err := declarativerelease.DecodeArtifactReceipt(bytes.NewReader(files["artifact-receipt.json"]))
	if err != nil || artifact.Component != a.Component || artifact.ConfigSHA != a.Revision ||
		artifact.ReceiptDigest != prepared.ArtifactDigest || artifact.ImmutableRef != prepared.Forward.ImageRef ||
		artifact.IntentDigest != prepared.IntentDigest || artifact.PlanDigest != plan.PlanDigest {
		return ""
	}
	if a.RecordDigest != "" && a.CommitState == "committed" {
		v.guardianConfirmed = v.verifyGuardian(files)
	}
	for _, release := range plan.Releases {
		if release.ComponentID == a.Component {
			v.buildPackage = release.Artifact.BuildPackage
			break
		}
	}
	return artifact.ReceiptDigest
}

func (repo ActionsRepo) readAttempt(ctx context.Context, key, id string, run actionsRun, dir, prefix, suffix string) (Explanation, error) {
	var view Explanation
	var err error
	for _, phase := range []string{"terminal", "preflight"} {
		name := prefix + "-terminal" + suffix
		if phase == "preflight" {
			name = "fugue-preflight" + suffix
		}
		if err := repo.command(ctx, "download", id, "--name", name, "--dir", dir).Run(); err != nil {
			if ctx.Err() != nil {
				return view, ctx.Err()
			}
			continue
		}
		raw, readErr := os.ReadFile(filepath.Join(dir, prefix+"-"+phase+"-report.json"))
		if readErr == nil {
			return decodeReport(raw, key, run.HeadSHA, phase)
		}
		if phase == "preflight" {
			continue
		}
		raw, err = os.ReadFile(filepath.Join(dir, prefix+"-execution-result.json"))
		if err == nil {
			if r, err := declarativerelease.DecodeExecutionResult(bytes.NewReader(raw)); err == nil && r.Component == key && r.ConfigSHA == run.HeadSHA {
				view = Direct(r)
				if first, err := os.ReadFile(filepath.Join(dir, prefix+"-execution-result.json.initial")); err == nil {
					initial, err := declarativerelease.DecodeExecutionResult(bytes.NewReader(first))
					if err != nil || initial.Component != r.Component || initial.ConfigSHA != r.ConfigSHA || initial.ExecutionPlanDigest != r.ExecutionPlanDigest {
						return view, errors.New("original execution receipt does not match reconciled component, revision and plan")
					}
					a := Direct(initial).Attempt
					view.InitialAttempt = &a
				}
				return view, nil
			}
			// Legacy Guardian artifacts contain only the serving status. They
			// cannot establish the requested revision's outcome.
			var status struct{ Kind, Component string }
			if json.Unmarshal(raw, &status) == nil && status.Kind == "ReleaseStatus" && status.Component == key {
				view.Attempt = Attempt{Component: key, Revision: run.HeadSHA, Outcome: "unknown", CommitState: "unknown", Reason: "legacy status has no candidate-bound outcome", Next: "inspect the retained Guardian failed candidate and job log"}
				return repo.explainLegacy(ctx, run, id, dir, prefix+"-execution"+suffix, raw, view), nil
			}
			return view, errors.New("invalid or mismatched release execution receipt")
		}
	}
	return view, fmt.Errorf("no matching release evidence for %s at %s (run %s attempt %d)", key, run.HeadSHA, id, run.Attempt)
}

type actionsRun struct {
	HeadSHA            string
	Attempt            int
	Status, Conclusion string
	Jobs               []struct {
		Name, Conclusion       string
		DatabaseID             int64
		StartedAt, CompletedAt string
		Steps                  []struct{ Name, Conclusion string }
	}
}

func decodeReport(raw []byte, component, revision, phase string) (Explanation, error) {
	var view Explanation
	if json.Unmarshal(raw, &view) != nil {
		return view, errors.New("invalid release attempt report")
	}
	a := &view.Attempt
	if a.Component != component || a.Revision != revision || a.Outcome == "" || a.CommitState == "" {
		return view, errors.New("attempt report does not match the requested component and run revision")
	}
	if first := view.InitialAttempt; first != nil && (first.Component != component || first.Revision != revision || first.PlanDigest != a.PlanDigest) {
		return view, errors.New("original attempt does not match component, revision and plan")
	}
	if a.Outcome == "preflight_passed" {
		a.CommitState = "unknown"
		a.Reason = "preflight passed, no terminal evidence available for this run"
	} else if phase == "preflight" && (a.Outcome != "preflight_blocked" || a.CommitState != "not_committed") {
		return view, errors.New("invalid preflight outcome")
	}
	return view, nil
}
