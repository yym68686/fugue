package cli

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode"

	"fugue/internal/releasequery"
	"github.com/spf13/cobra"
)

func (c *CLI) newExplainCommand() *cobra.Command {
	var repo, guardianNamespace string
	var query releasequery.RunQuery
	cmd := &cobra.Command{
		Use:     "explain [component|node-worker-handoff|edge-fleet] [--run <run-id> | --runs <run-ids>]",
		Short:   "Explain platform releases and independent handoffs from GitHub Actions evidence",
		Long:    "Read GitHub Actions evidence through gh. The default is the latest attempt. Fleet discovery without --run searches the ten most recent main workflows. The result records what happened at release time. Pass --guardian-namespace with an exact run to read the same Worker submission through the current kubeconfig. Check live traffic separately. For tenant deployments use fugue operation explain.",
		Example: "  fugue explain --run 123456789\n  fugue explain --runs 123456789,123456790\n  fugue explain node-worker-handoff --run 123456789\n  fugue explain api --run 123456789\n  fugue explain api --run 123456789 --json\n  fugue explain edge-fleet --run 123456789 --history\n  fugue explain edge-fleet --generation 5",
		Args:    cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			q := query
			q.FleetOnly = len(args) == 1 && args[0] == "edge-fleet"
			if cmd.Flags().Changed("attempt") && q.Attempt <= 0 {
				return errors.New("--attempt must be positive")
			}
			if cmd.Flags().Changed("generation") && q.Generation <= 0 {
				return errors.New("--generation must be positive")
			}
			if !q.FleetOnly && (q.Node != "" || q.Generation != 0) {
				return errors.New("--node and --generation require edge-fleet")
			}
			if len(q.Runs) > 0 && len(args) > 0 && !q.FleetOnly {
				return errors.New("--runs requires overview or edge-fleet")
			}
			if q.Run == "" && len(q.Runs) == 0 && !(q.FleetOnly && (q.Generation > 0 || q.Node != "")) {
				return errors.New("required flag \"run\" not set")
			}
			compare := cmd.Flags().Changed("guardian-namespace")
			if compare && (len(args) != 1 ||
				(args[0] != "node-worker-handoff" && args[0] != "edge-fleet") ||
				strings.TrimSpace(guardianNamespace) == "") {
				return errors.New("--guardian-namespace requires node-worker-handoff or edge-fleet, --run and a control-plane namespace")
			}
			if compare && (q.Run == "" || q.History) {
				return errors.New("--guardian-namespace requires one exact --run attempt and cannot be combined with --history")
			}
			if len(args) == 0 || q.FleetOnly {
				reports, err := releasequery.ActionsRepo(repo).Reports(cmd.Context(), q)
				if err != nil {
					return err
				}
				if len(reports) == 0 {
					return errors.New("no matching Fleet observation")
				}
				if compare {
					f := reports[0].Fleet
					if f == nil || len(f.Nodes) != 1 || f.Nodes[0].Handoff == nil {
						return errors.New("select the node with a bound Worker handoff using --node and the exact run attempt")
					}
					node := &f.Nodes[0]
					client, err := diagnosticKubernetesClient("", "")
					if err != nil {
						return err
					}
					current, err := node.Handoff.ReadGuardian(cmd.Context(), client, guardianNamespace)
					if err != nil {
						return err
					}
					node.GuardianReadback = &current
				}
				for i := range reports {
					if c.root.Redact {
						redactOverview(&reports[i])
					}
				}
				if !q.History && len(q.Runs) == 0 {
					return c.renderJSONOr(reports[0], func() error { return c.writeRunOverview(reports[0].Run, reports[0]) })
				}
				return c.renderJSONOr(reports, func() error {
					for _, r := range reports {
						if err := c.writeRunOverview(r.Run, r); err != nil {
							return err
						}
					}
					return nil
				})
			}
			if q.History {
				return errors.New("--history requires a run overview or edge-fleet")
			}
			runID := q.Run
			view, err := releasequery.ActionsRepo(repo).ExplainAttempt(cmd.Context(), args[0], runID, q.Attempt)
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
	cmd.Flags().StringSliceVar(&query.Runs, "runs", nil, "Ordered Actions run IDs, comma separated, up to 20 independent reports")
	cmd.Flags().StringVar(&query.Run, "run", "", "GitHub Actions run ID from the release workflow URL")
	cmd.Flags().IntVar(&query.Attempt, "attempt", 0, "Read one exact run attempt")
	cmd.Flags().BoolVar(&query.History, "history", false, "List the separate results of every attempt")
	cmd.Flags().StringVar(&query.Node, "node", "", "Filter edge-fleet by observed node name or UID")
	cmd.Flags().Int64Var(&query.Generation, "generation", 0, "Filter edge-fleet by policy generation")
	cmd.MarkFlagsMutuallyExclusive("attempt", "history")
	cmd.MarkFlagsMutuallyExclusive("run", "runs")
	cmd.MarkFlagsMutuallyExclusive("runs", "attempt")
	cmd.Flags().StringVar(&repo, "repo", cliReleaseRepo(), "GitHub repository in OWNER/REPO form")
	cmd.Flags().StringVar(&guardianNamespace, "guardian-namespace", "", "Also read the recorded Worker submission in this Kubernetes namespace using the current context")
	return cmd
}

func redactOverview(v *releasequery.Overview) {
	if v.Placement != nil {
		for i := range v.Placement.Nodes {
			t := &v.Placement.Nodes[i].Target
			for _, field := range []*string{&t.Node, &t.NodeUID, &t.Machine, &t.Group, &t.Updater, &t.Runtime} {
				*field = redactDiagnosticString(*field)
			}
		}
	}
	for i := range v.Targets {
		redactReleaseExplanation(&v.Targets[i])
	}
	for f := v.Fleet; f != nil; f = f.Extra {
		f.SelectedUID = redactDiagnosticString(f.SelectedUID)
		for i := range f.ReadyUIDs {
			f.ReadyUIDs[i] = redactDiagnosticString(f.ReadyUIDs[i])
		}
		if skipped := f.Superseded; skipped != nil {
			for i, path := range skipped.ChangedInputs {
				skipped.ChangedInputs[i] = redactDiagnosticString(path)
			}
		}
		for i := range f.Nodes {
			n := &f.Nodes[i]
			n.Node = redactDiagnosticString(n.Node)
			n.Group = redactDiagnosticString(n.Group)
			n.NodeUID = redactDiagnosticString(n.NodeUID)
			n.AltSvc = redactDiagnosticString(n.AltSvc)
			n.Detail = redactDiagnosticString(n.Detail)
			if n.Handoff != nil {
				redactReleaseExplanation(n.Handoff)
			}
			if n.GuardianReadback != nil {
				redactReleaseExplanation(n.GuardianReadback)
			}
		}
	}
	for i := range v.Failures {
		f := &v.Failures[i]
		f.Job, f.Step = redactDiagnosticString(f.Job), redactDiagnosticString(f.Step)
	}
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
			w.KVNonEmpty("drainStart", view.DrainStart)
			w.KVNonEmpty("drainDeadline", view.DrainDeadline)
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
		if p := v.Placement; p != nil {
			w.KVs("placementGeneration", strconv.Itoa(p.Generation), "mode", p.Mode, "operation", p.Operation)
			for _, row := range p.Nodes {
				w.KVs("placementNode", releaseLine(row.Target.Node), "uid", releaseLine(row.Target.NodeUID), "status", row.Status, "write", row.Write, "observedAt", row.ObservedAt)
				w.KVs("lastConfirmed", row.LastConfirmed, "firstUnmet", row.FirstUnmet, "next", row.Next)
				w.KVNonEmpty("policyRevision", row.PolicyRevision)
				w.KVNonEmpty("dns", releaseLine(row.DNS))
				w.KVNonEmpty("http2Http3AltSvc", releaseLine(row.Routes))
			}
		}
		for f := v.Fleet; f != nil; f = f.Extra {
			if f != v.Fleet {
				w.KV("independentFleetTurn", "true")
			}
			w.KVNonEmpty("selectionReason", f.SelectionReason)
			w.KVNonEmpty("selectedUID", releaseLine(f.SelectedUID))
			w.KVNonEmpty("readyUIDs", releaseLine(strings.Join(f.ReadyUIDs, ",")))
			w.KVNonEmpty("continuationDecision", f.StopReason)
			if f.ElapsedSeconds != nil {
				w.KV("elapsedSeconds", strconv.Itoa(*f.ElapsedSeconds))
			}
			w.KVNonEmpty("policyDigest", f.PolicyDigest)
			w.KV("fleetSource", f.Source)
			if change := f.Superseded; change != nil {
				w.KVs("supersededStep", change.Step, "stepWrites", strconv.Itoa(change.Writes), "next", change.Next)
				for _, path := range change.ChangedInputs {
					w.KV("changedInput", releaseLine(path))
				}
			}
			w.KVNonEmpty("engineRevision", f.EngineRevision)
			w.KVIf(f.Generation > 0, "policyGeneration", strconv.FormatInt(f.Generation, 10))
			w.KVNonEmpty("fleetJobStartedAt", f.JobStartedAt)
			w.KVNonEmpty("fleetJobCompletedAt", f.JobCompletedAt)
			for _, n := range f.Nodes {
				w.KVs("node", releaseLine(n.Node), "uid", releaseLine(n.NodeUID), "group", releaseLine(n.Group), "reason", n.Reason, "next", n.Next, "changedAt", n.ChangedAt)
				w.KVNonEmpty("detail", releaseLine(n.Detail))
				w.KVNonEmpty("firstUnmet", n.FirstUnmet)
				w.KVNonEmpty("observedAt", n.ObservedAt)
				w.KVNonEmpty("traffic", n.Traffic)
				w.KVNonEmpty("reclamation", n.Reclamation)
				w.KVNonEmpty("continueWhen", n.ContinueWhen)
				w.KVNonEmpty("affectedRuntime", n.AffectedRuntime)
				w.KVNonEmpty("requiredProofs", strings.Join(n.RequiredProofs, ", "))
				if len(n.Features) > 0 {
					data, _ := json.Marshal(n.Features)
					w.KV("features", string(data))
				}
				w.KVNonEmpty("drain", n.Drain)
				w.KVNonEmpty("journalDigest", n.Journal)
				if h := n.Handoff; h != nil {
					w.KVNonEmpty("drainStart", h.DrainStart)
					w.KVNonEmpty("drainDeadline", h.DrainDeadline)
					for _, stage := range h.Stages {
						w.KV("handoff."+stage.Name, stage.State+" ("+stage.Evidence+")")
					}
				}
				if h := n.GuardianReadback; h != nil {
					w.KV("guardianReadback", "verified against the exact Worker journal")
					for _, stage := range h.Stages {
						w.KV("guardianReadback."+stage.Name, stage.State+" ("+stage.Evidence+")")
					}
				}
				if n.Previous != nil {
					w.KVs("verifiedPreviousAction", n.Previous.Action, "previousObservedAt", n.Previous.ObservedAt)
				}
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
				if d := n.FrontDrain; d != nil {
					w.KVs("frontDrainState", d.State, "frontSessionsAtStart", strconv.FormatUint(d.SessionsAtStart, 10))
					w.KV("frontDrainPin", d.Pin)
					w.KV("frontDrainStart", d.Start.UTC().Format(time.RFC3339Nano))
					w.KV("frontDrainDeadline", d.Deadline.UTC().Format(time.RFC3339Nano))
				}
				if g := n.Retained; g != nil {
					w.KVs("retainedJournal", g.Journal, "journalCreatedAt", g.Since.UTC().Format(time.RFC3339Nano))
					w.KV("drainState", g.State)
					if g.Start != nil {
						w.KV("start", g.Start.UTC().Format(time.RFC3339Nano))
					}
					if g.Deadline != nil {
						w.KV("deadline", g.Deadline.UTC().Format(time.RFC3339Nano))
					}
					if g.HealthyAt != nil {
						w.KV("healthyAt", g.HealthyAt.UTC().Format(time.RFC3339Nano))
					}
					if g.SampleAt != nil {
						w.KV("sampleAt", g.SampleAt.UTC().Format(time.RFC3339Nano))
					}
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
