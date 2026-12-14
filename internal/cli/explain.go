package cli

import (
	"strconv"
	"strings"
	"unicode"

	"fugue/internal/cli/releasequery"
	"github.com/spf13/cobra"
)

func (c *CLI) newExplainCommand() *cobra.Command {
	var runID, repo string
	cmd := &cobra.Command{
		Use:     "explain <component> --run <run-id>",
		Short:   "Explain a Fugue platform component release from GitHub Actions evidence",
		Long:    "Read the selected run's latest attempt with the authenticated GitHub CLI (gh). The result records what happened at release time. Check live traffic separately. For tenant deployments use fugue operation explain.",
		Example: "  fugue explain api --run 123456789\n  fugue explain api --run 123456789 --json",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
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
