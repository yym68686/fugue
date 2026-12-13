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
	args = append(args, "--repo", string(repo))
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
	if strings.TrimSpace(string(repo)) == "" {
		return Explanation{}, errors.New("--repo must name the GitHub release repository")
	}
	if !componentName.MatchString(key) {
		return Explanation{}, errors.New("invalid component identity")
	}
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	var view Explanation
	if n, err := strconv.ParseUint(id, 10, 64); err != nil || n == 0 || strconv.FormatUint(n, 10) != id {
		return view, errors.New("expected numeric Actions run ID")
	}
	var run actionsRun
	metadata, err := boundedOutput(repo.command(ctx, "view", id, "--json", "headSha,attempt,jobs"))
	if errors.Is(err, exec.ErrNotFound) {
		return view, errors.New("GitHub CLI (gh) is required to read Actions release evidence")
	}
	if ctx.Err() != nil {
		return view, ctx.Err()
	}
	if err != nil || json.Unmarshal(metadata, &run) != nil || !revisionSHA.MatchString(run.HeadSHA) || run.Attempt <= 0 {
		return view, fmt.Errorf("cannot resolve Actions run %s and attempt, check gh access in the release repository", id)
	}
	dir, err := os.MkdirTemp("", "fugue-explain-")
	if err != nil {
		return view, err
	}
	defer os.RemoveAll(dir)
	prefix := "fugue-" + key
	suffix := fmt.Sprintf("-%s-%d", id, run.Attempt)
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
				view = direct(r)
				if first, err := os.ReadFile(filepath.Join(dir, prefix+"-execution-result.json.initial")); err == nil {
					initial, err := declarativerelease.DecodeExecutionResult(bytes.NewReader(first))
					if err != nil || initial.Component != r.Component || initial.ConfigSHA != r.ConfigSHA || initial.ExecutionPlanDigest != r.ExecutionPlanDigest {
						return view, errors.New("original execution receipt does not match reconciled component, revision and plan")
					}
					a := direct(initial).Attempt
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
	HeadSHA string
	Attempt int
	Jobs    []struct {
		Name, Conclusion string
		DatabaseID       int64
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
