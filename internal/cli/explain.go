package cli

import (
	"strconv"
	"strings"
	"unicode"

	"fugue/internal/releasequery"
	"github.com/spf13/cobra"
)

func (c *CLI) newExplainCommand() *cobra.Command {
	var runID, repo string
	cmd := &cobra.Command{
		Use:     "explain [component|node-worker-handoff] --run <run-id>",
		Short:   "Explain platform releases and independent handoffs from GitHub Actions evidence",
		Long:    "Read the selected run's latest attempt with the authenticated GitHub CLI (gh). The result records what happened at release time. Check live traffic separately. For tenant deployments use fugue operation explain.",
		Example: "  fugue explain --run 123456789\n  fugue explain node-worker-handoff --run 123456789\n  fugue explain api --run 123456789\n  fugue explain api --run 123456789 --json",
		Args:    cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 0 {
				overview, err := releasequery.ActionsRepo(repo).Overview(cmd.Context(), runID)
				if err != nil {
					return err
				}
				if c.root.Redact {
					for idx := range overview.Targets {
						redactReleaseExplanation(&overview.Targets[idx])
					}
					for idx := range overview.Failures {
						f := &overview.Failures[idx]
						f.Job, f.Step = redactDiagnosticString(f.Job), redactDiagnosticString(f.Step)
					}
				}
				return c.renderJSONOr(overview, func() error { return c.writeRunOverview(runID, overview) })
			}
			view, err := releasequery.ActionsRepo(repo).ExplainRun(cmd.Context(), args[0], runID)
			if err != nil {
				return err
			}
			if c.root.Redact {
				redactReleaseExplanation(&view)
			}
			return c.renderJSONOr(view, func() error { return c.writeReleaseExplanation(runID, view) })
		},
	}
	cmd.Flags().StringVar(&runID, "run", "", "GitHub Actions run ID from the release workflow URL")
	_ = cmd.MarkFlagRequired("run")
	cmd.Flags().StringVar(&repo, "repo", cliReleaseRepo(), "GitHub repository in OWNER/REPO form")
	return cmd
}

func redactReleaseExplanation(view *releasequery.Explanation) {
	redactAttempt := func(a *releasequery.Attempt) {
		a.Reason = redactDiagnosticString(a.Reason)
		a.Next = redactDiagnosticString(a.Next)
	}
	redactAttempt(&view.Attempt)
	if view.InitialAttempt != nil {
		redactAttempt(view.InitialAttempt)
	}
	view.MonitorError = redactDiagnosticString(view.MonitorError)
	if view.Status != nil {
		view.Status = redactDiagnosticJSONValue(view.Status, false).(map[string]any)
	}
	if view.Monitor != nil {
		view.Monitor = redactDiagnosticJSONValue(view.Monitor, false).(map[string]any)
	}
}

func (c *CLI) writeReleaseExplanation(runID string, view releasequery.Explanation) error {
	return writeOut(c.stdout, func(w *errWriter) {
		a := view.Attempt
		w.KVs("component", a.Component, "run", runID, "revision", a.Revision, "outcome", releaseLine(a.Outcome), "commitState", releaseLine(a.CommitState))
		w.KVNonEmpty("lastConfirmed", view.LastConfirmed)
		w.KVNonEmpty("firstUnmet", view.FirstUnmet)
		w.KVNonEmpty("category", view.Category)
		w.KVNonEmpty("source", view.EvidenceSource)
		w.KVNonEmpty("observedAt", releaseLine(a.ObservedAt))
		for _, stage := range view.Stages {
			w.KV(stage.Name, stage.State+" ("+stage.Evidence+")")
		}
		w.KVNonEmpty("buildReceiptDigest", view.BuildReceipt)
		w.KVNonEmpty("reasonCode", releaseLine(a.ReasonCode))
		w.KVNonEmpty("reason", releaseLine(a.Reason))
		w.KVNonEmpty("next", releaseLine(a.Next))
		w.KVIf(a.IntentGeneration > 0, "intentGeneration", strconv.Itoa(a.IntentGeneration))
		w.KVIf(a.Generation > 0, "desiredGeneration", strconv.FormatInt(a.Generation, 10))
		w.KVNonEmpty("predecessor", releaseLine(a.Predecessor))
		if initial := view.InitialAttempt; initial != nil {
			w.KV("initialAttempt.outcome", releaseLine(initial.Outcome))
			w.KVNonEmpty("initialAttempt.reason", releaseLine(initial.Reason))
		}
		state, _ := view.Status["state"].(string)
		monitorSHA, _ := view.Monitor["configSha"].(string)
		w.KVNonEmpty("guardianStatus.state", releaseLine(state))
		w.KVNonEmpty("currentMonitor.configSha", releaseLine(monitorSHA))
		w.KVNonEmpty("observedRevision", releaseLine(view.ObservedRevision))
		w.KVNonEmpty("monitorError", releaseLine(view.MonitorError))
	})
}

func releaseLine(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
}

func (c *CLI) writeRunOverview(id string, v releasequery.Overview) error {
	err := writeOut(c.stdout, func(w *errWriter) {
		w.KVs("run", id, "attempt", strconv.Itoa(v.Attempt), "revision", v.Revision, "workflow", releaseLine(v.Status))
		w.KVNonEmpty("conclusion", releaseLine(v.Conclusion))
		w.KVNonEmpty("planDigest", v.PlanDigest)
		for _, op := range v.Operations {
			w.KV("plannedOperation", releaseLine(op))
		}
		for _, failure := range v.Failures {
			w.KVs("workflowFailure", releaseLine(failure.Job), "step", releaseLine(failure.Step), "completedAt", releaseLine(failure.CompletedAt))
		}
		for _, gap := range v.Gaps {
			w.KV("unverified", releaseLine(gap))
		}
	})
	if err != nil {
		return err
	}
	for _, target := range v.Targets {
		if err := c.writeReleaseExplanation(id, target); err != nil {
			return err
		}
	}
	return nil
}
