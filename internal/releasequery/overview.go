package releasequery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"fugue/internal/declarativerelease"
)

// Job failures diagnose workflow progress only. They never change a release
// receipt, including on runs with unrelated build or observation failures.
type JobFailure struct {
	Job         string `json:"job"`
	Step        string `json:"step,omitempty"`
	Conclusion  string `json:"conclusion"`
	CompletedAt string `json:"completedAt,omitempty"`
}

type Overview struct {
	Placement  *PlacementReport `json:"placement,omitempty"`
	Run        string           `json:"run,omitempty"`
	Revision   string           `json:"revision"`
	Attempt    int              `json:"attempt"`
	Status     string           `json:"status"`
	Conclusion string           `json:"conclusion,omitempty"`
	PlanDigest string           `json:"planDigest,omitempty"`
	Operations []string         `json:"operations"`
	Targets    []Explanation    `json:"targets"`
	Fleet      *FleetReport     `json:"fleet,omitempty"`
	Failures   []JobFailure     `json:"failures,omitempty"`
	Gaps       []string         `json:"gaps,omitempty"`
}

// Each attempt owns its evidence. A partial rerun cannot inherit another dispatch.
func (repo ActionsRepo) overview(ctx context.Context, id string, run actionsRun, fleetOnly bool) (Overview, error) {
	out := Overview{Run: id, Revision: run.HeadSHA, Attempt: run.Attempt, Status: run.Status, Conclusion: run.Conclusion}
	dir, err := os.MkdirTemp("", "fugue-run-")
	if err != nil {
		return out, err
	}
	defer os.RemoveAll(dir)
	if fleetOnly {
		report, gap := repo.fleetReport(ctx, run, id, dir)
		out.Fleet = report
		if gap != "" {
			out.Gaps = []string{gap}
		}
		return out, ctx.Err()
	}
	var targets []string
	// The immutable plan is named by revision. Evidence of execution is
	// attempt-specific and may be absent after a partial rerun.
	if repo.command(ctx, "download", id, "--name", "fugue-production-release-plan-"+run.HeadSHA, "--dir", dir).Run() == nil {
		file, err := os.Open(filepath.Join(dir, "fugue-production-release-plan.json"))
		if err != nil {
			return out, err
		}
		plan, err := declarativerelease.DecodePlan(io.LimitReader(file, 4<<20))
		file.Close()
		if err != nil || plan.HeadSHA != run.HeadSHA {
			return out, errors.New("invalid or mismatched component plan")
		}
		out.PlanDigest = plan.PlanDigest
		for _, r := range plan.Releases {
			targets = append(targets, r.ComponentID)
		}
	} else {
		out.Gaps = append(out.Gaps, "component plan unavailable, check release_plan and artifact retention")
	}
	ops := fmt.Sprintf("fugue-production-operations-%s-%d", id, run.Attempt)
	if repo.command(ctx, "download", id, "--name", ops, "--dir", dir).Run() == nil {
		raw, err := os.ReadFile(filepath.Join(dir, "fugue-production-operations.json"))
		if err != nil {
			return out, err
		}
		var declared struct {
			Schema, HeadSHA string
			Operations      []string
			Placement       *placementPlan
		}
		if len(raw) > 1<<20 || json.Unmarshal(raw, &declared) != nil || declared.Schema != "fugue.release-operations/v1" || declared.HeadSHA != run.HeadSHA {
			return out, errors.New("invalid or mismatched runtime operations")
		}
		out.Operations = declared.Operations
		if slices.Contains(out.Operations, "edge_placement") {
			report, gap := repo.placementReport(ctx, dir, out, declared.Placement)
			out.Placement = report
			if gap != "" {
				out.Gaps = append(out.Gaps, gap)
			}
		}
	} else {
		out.Gaps = append(out.Gaps, "runtime plan unavailable, independent operations may be missing")
	}
	handoff := slices.Contains(out.Operations, "node-worker-handoff")
	for _, job := range run.Jobs {
		// On historical runs the job is only a hint to look for an artifact.
		if job.Name == "node_worker_handoff" && job.Conclusion != "skipped" {
			handoff = true
		}
		switch job.Conclusion {
		case "failure", "timed_out", "cancelled", "action_required", "startup_failure":
			f := JobFailure{Job: job.Name, Conclusion: job.Conclusion, CompletedAt: job.CompletedAt}
			for _, step := range job.Steps {
				if step.Conclusion == "failure" || step.Conclusion == "cancelled" {
					f.Step = step.Name
					break
				}
			}
			out.Failures = append(out.Failures, f)
		}
	}
	fleet, gap := repo.fleetReport(ctx, run, id, dir)
	out.Fleet = fleet
	if gap != "" {
		out.Gaps = append(out.Gaps, gap)
	}
	if handoff {
		targets = append(targets, "node-worker-handoff")
	}
	for _, key := range targets {
		view, err := repo.readComponent(ctx, key, id, run)
		if err != nil {
			out.Gaps = append(out.Gaps, key+" evidence unavailable or invalid, inspect this attempt's retained artifacts")
			continue
		}
		out.Targets = append(out.Targets, view)
	}
	return out, ctx.Err()
}
