package cli

import (
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode"

	"fugue/internal/releasequery"
	"github.com/spf13/cobra"
)

func (c *CLI) newExplainCommand() *cobra.Command {
	var runID, repo, guardianNamespace string
	cmd := &cobra.Command{
		Use:     "explain [component|node-worker-handoff] --run <run-id>",
		Short:   "Explain platform releases and independent handoffs from GitHub Actions evidence",
		Long:    "Read the selected run's latest attempt with the authenticated GitHub CLI (gh). The result records what happened at release time. Pass --guardian-namespace for an explicit read of that same Worker submission using the current kubeconfig. Check live traffic separately. For tenant deployments use fugue operation explain.",
		Example: "  fugue explain --run 123456789\n  fugue explain node-worker-handoff --run 123456789\n  fugue explain api --run 123456789\n  fugue explain api --run 123456789 --json",
		Args:    cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			compare := cmd.Flags().Changed("guardian-namespace")
			if compare && (len(args) != 1 || args[0] != "node-worker-handoff" || strings.TrimSpace(guardianNamespace) == "") {
				return errors.New("--guardian-namespace requires node-worker-handoff, --run and a control-plane namespace")
			}
			if len(args) == 0 {
				overview, err := releasequery.ActionsRepo(repo).Overview(cmd.Context(), runID)
				if err != nil {
					return err
				}
				if c.root.Redact {
					for idx := range overview.Targets {
						redactReleaseExplanation(&overview.Targets[idx])
					}
					if overview.Fleet != nil {
						for i := range overview.Fleet.Nodes {
							n := &overview.Fleet.Nodes[i]
							n.Node = redactDiagnosticString(n.Node)
							n.Group = redactDiagnosticString(n.Group)
							n.NodeUID = redactDiagnosticString(n.NodeUID)
							n.AltSvc = redactDiagnosticString(n.AltSvc)
							n.Detail = redactDiagnosticString(n.Detail)
						}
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
			if !compare {
				if c.root.Redact {
					redactReleaseExplanation(&view)
				}
				return c.renderJSONOr(view, func() error { return c.writeReleaseExplanation(runID, view) })
			}
			client, err := diagnosticKubernetesClient("", "")
			if err != nil {
				return err
			}
			current, err := view.ReadGuardian(cmd.Context(), client, guardianNamespace)
			if err != nil {
				return err
			}
			if c.root.Redact {
				redactReleaseExplanation(&view)
				redactReleaseExplanation(&current)
			}
			comparison := map[string]releasequery.Explanation{"atRelease": view, "guardianReadback": current}
			return c.renderJSONOr(comparison, func() error {
				if err := c.writeReleaseExplanation(runID, view); err != nil {
					return err
				}
				return c.writeReleaseExplanation(runID, current)
			})
		},
	}
	cmd.Flags().StringVar(&runID, "run", "", "GitHub Actions run ID from the release workflow URL")
	_ = cmd.MarkFlagRequired("run")
	cmd.Flags().StringVar(&repo, "repo", cliReleaseRepo(), "GitHub repository in OWNER/REPO form")
	cmd.Flags().StringVar(&guardianNamespace, "guardian-namespace", "", "Also read the recorded Worker submission in this Kubernetes namespace using the current context")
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
		if a.Component == "node-worker-handoff" {
			w.KVNonEmpty("journalDigest", releaseLine(a.RecordDigest))
			w.KVNonEmpty("declarationDigest", releaseLine(a.DeclarationDigest))
		}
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
		w.KVIf(view.ObservedGeneration > 0, "observedGeneration", strconv.FormatUint(view.ObservedGeneration, 10))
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
		if f := v.Fleet; f != nil {
			w.KVs("fleetSource", f.Source, "engineRevision", f.EngineRevision, "policyGeneration", strconv.FormatInt(f.Generation, 10))
			w.KVNonEmpty("fleetJobStartedAt", f.JobStartedAt)
			w.KVNonEmpty("fleetJobCompletedAt", f.JobCompletedAt)
			for _, n := range f.Nodes {
				w.KVs("node", releaseLine(n.Node), "uid", releaseLine(n.NodeUID), "group", releaseLine(n.Group), "reason", n.Reason, "next", n.Next, "changedAt", n.ChangedAt)
				w.KVNonEmpty("detail", releaseLine(n.Detail))
				if n.Action != "" {
					if n.ReviewOnly {
						w.KVs("reviewedAction", n.Action, "originalRun", n.OriginalRun, "phase", n.Phase)
					} else {
						w.KVs("action", n.Action, "phase", n.Phase)
					}
					w.KVNonEmpty("actionObservedAt", releaseLine(n.ActionObservedAt))
				}
				w.KVIf(n.Activation > 0, "activation", strconv.FormatUint(n.Activation, 10))
				w.KVNonEmpty("workerRevision", n.WorkerRevision)
				if n.IdleWorkerRevision != "" {
					w.KVs("idleSlot", n.IdleSlot, "idleWorkerRevision", n.IdleWorkerRevision)
				}
				if g := n.Retained; g != nil {
					w.KVs("retainedJournal", g.Journal, "journalCreatedAt", g.Since.UTC().Format(time.RFC3339Nano))
					if g.Remaining == nil {
						w.KV("drainCounters", "unverified")
					} else {
						w.KVs("remainingConnections", strconv.FormatUint(*g.Remaining, 10), "forcedConnections", strconv.FormatUint(*g.Forced, 10), "frontDrainCompleted", strconv.FormatBool(*g.Completed))
					}
				}
				w.KV("publicProbe", n.PublicProbe)
				w.KVNonEmpty("witnessAt", n.WitnessAt)
				w.KVNonEmpty("altSvc", releaseLine(n.AltSvc))
			}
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
