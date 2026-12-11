package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"strings"
)

func (c *CLI) newAdminRobustnessCommand() *cobra.Command {
	return newGroupCmd("robustness",
		"Inspect self-healing robustness checks and incidents", nil, c.newAdminRobustnessStatusCommand(),
		c.newAdminRobustnessCheckCommand(),
		c.newAdminRobustnessIncidentsCommand(),
		c.newAdminRobustnessRepairPlanCommand(),
		c.newAdminRobustnessRepairCommand())
}

func (c *CLI) newAdminRobustnessStatusCommand() *cobra.Command {
	opts := struct{ Subject string }{}
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show server-side robustness status",
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			status, err := client.GetRobustnessStatus(opts.Subject)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"status": status}, func() error { return writeRobustnessStatus(c.stdout, status) })
		}),
	}
	cmd.Flags().StringVar(&opts.Subject, "subject", "", "Optional hostname, app, node, or subsystem to include in the check")
	return cmd
}

func (c *CLI) newAdminRobustnessCheckCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "check <subject>",
		Short: "Run robustness checks scoped to a hostname or subject",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.runAdminRobustnessCheck(args[0])
		},
	}
	cmd.AddCommand(
		c.newAdminRobustnessTypedCheckCommand("node", "Run robustness checks scoped to one node", "<node-name>"),
		c.newAdminRobustnessTypedCheckCommand("service", "Run robustness checks scoped to one hostname or app", "<hostname-or-app>"),
		c.newAdminRobustnessTypedCheckCommand("edge", "Run robustness checks scoped to one edge node", "<edge-id>"),
	)
	return cmd
}

func (c *CLI) newAdminRobustnessTypedCheckCommand(kind, short, argName string) *cobra.Command {
	return &cobra.Command{
		Use:   kind + " " + argName,
		Short: short,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.runAdminRobustnessCheck(args[0])
		},
	}
}

func (c *CLI) runAdminRobustnessCheck(subject string) error {
	client, err := c.newClient()
	if err != nil {
		return err
	}
	status, err := doOpenAPI[model.RobustnessStatus](client, opCheckRobustnessSubject, nil, subject)
	if err != nil {
		return err
	}
	return c.renderJSONOr(map[string]any{"status": status}, func() error { return writeRobustnessStatus(c.stdout, status) })
}

func (c *CLI) newAdminRobustnessIncidentsCommand() *cobra.Command {
	opts := struct{ Subject string }{}
	cmd := &cobra.Command{
		Use:     "incidents",
		Aliases: []string{"incident"},
		Short:   "List or inspect current robustness incidents",
	}
	list := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List current robustness incidents",
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			incidents, err := client.ListRobustnessIncidents(opts.Subject)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"incidents": incidents}, func() error { return writeRobustnessIncidentTable(c.stdout, incidents) })
		}),
	}
	show := &cobra.Command{
		Use:   "show <incident-id>",
		Short: "Show one current robustness incident",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			incident, _, err := client.GetRobustnessIncident(args[0], opts.Subject)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"incident": incident}, func() error { return writeRobustnessIncident(c.stdout, incident) })
		}),
	}
	list.Flags().StringVar(&opts.Subject, "subject", "", "Optional subject scope")
	show.Flags().StringVar(&opts.Subject, "subject", "", "Optional subject scope")
	cmd.AddCommand(list, show)
	return cmd
}

func (c *CLI) newAdminRobustnessRepairPlanCommand() *cobra.Command {
	opts := struct{ Subject string }{}
	cmd := &cobra.Command{
		Use:   "repair-plan <incident-id>",
		Short: "Plan a robustness repair without changing state",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			plan, err := client.PlanRobustnessRepair(args[0], opts.Subject)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"plan": plan}, func() error { return writeRobustnessRepairPlan(c.stdout, plan) })
		}),
	}
	cmd.Flags().StringVar(&opts.Subject, "subject", "", "Optional subject scope")
	return cmd
}

func (c *CLI) newAdminRobustnessRepairCommand() *cobra.Command {
	opts := struct {
		Subject string
		DryRun  bool
	}{DryRun: true}
	cmd := &cobra.Command{
		Use:   "repair <incident-id>",
		Short: "Run a robustness repair when an automatic safe action exists",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			plan, err := client.RunRobustnessRepair(args[0], opts.Subject, model.RobustnessRepairRequest{DryRun: opts.DryRun})
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"plan": plan}, func() error { return writeRobustnessRepairPlan(c.stdout, plan) })
		}),
	}
	cmd.Flags().StringVar(&opts.Subject, "subject", "", "Optional subject scope")
	cmd.Flags().BoolVar(&opts.DryRun, "dry-run", true, "Only plan the repair; non-dry-run repairs require server-side safe automation")
	return cmd
}

func writeRobustnessStatus(w io.Writer, status model.RobustnessStatus) error {
	return writeOut(w, func(out *errWriter) {
		out.Do(writeKVs(out, "pass", fmt.Sprintf("%t", status.Pass), "block_rollout", fmt.Sprintf("%t", status.BlockRollout), "subject", firstNonEmpty(status.Subject, "-"), "checks", fmt.Sprintf("%d", len(status.Checks)), "incidents", fmt.Sprintf("%d", len(status.Incidents)), "generated_at", formatTime(status.GeneratedAt)))
		if len(status.Incidents) > 0 {
			out.Println()
			out.Do(writeRobustnessIncidentTable(out, status.Incidents))
		}
		if consumers := robustnessInterestingPlatformConsumers(status.PlatformConsumers); len(consumers) > 0 {
			out.Println()
			out.Do(writeRobustnessPlatformConsumers(out, consumers))
		}
		out.Println()
		out.Do(writeRobustnessCheckTable(out, status.Checks))
	})
}

func writeRobustnessCheckTable(w io.Writer, checks []model.RobustnessCheck) error {
	return writeTabTable(w,
		"SEVERITY\tPASS\tSUBJECT\tCHECK\tOBSERVED\tMESSAGE", func(tw *errWriter) {
			for _, check := range checks {
				tw.Printf("%s\t%t\t%s\t%s\t%s\t%s\n",
					check.Severity,
					check.Pass,
					firstNonEmpty(check.Subject, "-"),
					check.Name,
					firstNonEmpty(check.Observed, "-"),
					firstNonEmpty(check.Message, "-"))
			}
		})
}

func writeRobustnessIncidentTable(w io.Writer, incidents []model.RobustnessIncident) error {
	return writeTabTable(w,
		"ID\tSEVERITY\tSTATUS\tSUBJECT\tCHECK\tMESSAGE", func(tw *errWriter) {
			for _, incident := range incidents {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\n",
					incident.ID,
					incident.Severity,
					incident.Status,
					firstNonEmpty(incident.Subject, "-"),
					incident.CheckName,
					firstNonEmpty(incident.Message, incident.Observed, "-"))
			}
		})
}

func writeRobustnessIncident(w io.Writer, incident model.RobustnessIncident) error {
	return writeKVs(w, "id", incident.ID, "severity", incident.Severity, "status", incident.Status, "subject", incident.Subject, "check", incident.CheckName, "title", incident.Title, "expected", firstNonEmpty(incident.Expected, "-"), "observed", firstNonEmpty(incident.Observed, "-"), "message", firstNonEmpty(incident.Message, "-"), "repair_hint", firstNonEmpty(incident.RepairHint, "-"))
}

func robustnessInterestingPlatformConsumers(consumers []model.PlatformConsumerInstance) []model.PlatformConsumerInstance {
	out := []model.PlatformConsumerInstance{}
	for _, consumer := range consumers {
		if consumer.ServingLKG || consumer.LKGExpired ||
			(strings.TrimSpace(consumer.DesiredGeneration) != "" && strings.TrimSpace(consumer.ActualGeneration) != "" && consumer.DesiredGeneration != consumer.ActualGeneration) {
			out = append(out, consumer)
		}
	}
	return out
}

func writeRobustnessPlatformConsumers(w io.Writer, consumers []model.PlatformConsumerInstance) error {
	return writeTabTable(w,
		"CONSUMER\tCOMPONENT\tNODE\tKIND\tSCOPE\tDESIRED\tACTUAL\tLKG\tSERVING_LKG\tLKG_EXPIRED\tUPDATED", func(tw *errWriter) {
			for _, consumer := range consumers {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%t\t%t\t%s\n",
					consumer.ConsumerID,
					firstNonEmpty(consumer.Component, "-"),
					firstNonEmpty(consumer.NodeID, "-"),
					firstNonEmpty(consumer.ArtifactKind, "-"),
					firstNonEmpty(consumer.ScopeKey, "-"),
					firstNonEmpty(consumer.DesiredGeneration, "-"),
					firstNonEmpty(consumer.ActualGeneration, "-"),
					firstNonEmpty(consumer.LKGGeneration, "-"),
					consumer.ServingLKG,
					consumer.LKGExpired,
					formatTime(consumer.UpdatedAt))
			}
		})
}

func writeRobustnessRepairPlan(w io.Writer, plan model.RobustnessRepairPlan) error {
	return writeOut(w, func(out *errWriter) {
		out.KVs("incident_id", plan.IncidentID, "status", plan.Status, "safe", fmt.Sprintf("%t", plan.Safe), "dry_run", fmt.Sprintf("%t", plan.DryRun), "message", firstNonEmpty(plan.Message, "-"), "generated_at", formatTime(plan.GeneratedAt))
		if len(plan.Actions) == 0 {
			return
		}
		out.Println()
		out.Do(writeTabTable(out,
			"KIND\tSUBJECT\tAUTOMATIC\tRISK\tDESCRIPTION\tCOMMAND", func(tw *errWriter) {
				for _, action := range plan.Actions {
					tw.Printf("%s\t%s\t%t\t%s\t%s\t%s\n",
						action.Kind,
						firstNonEmpty(action.Subject, "-"),
						action.Automatic,
						firstNonEmpty(action.Risk, "-"),
						strings.TrimSpace(action.Description),
						firstNonEmpty(action.Command, "-"))
				}
			}))
	})
}
