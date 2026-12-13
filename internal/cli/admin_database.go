package cli

import (
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
	"github.com/spf13/cobra"
)

func (c *CLI) newAdminDatabaseCommand() *cobra.Command {
	db := &cobra.Command{Use: "database", Aliases: []string{"db"}, Short: "Administer managed databases"}
	group := &cobra.Command{Use: "isolation", Short: "Inspect managed PostgreSQL ingress and restore platform management"}
	show := &cobra.Command{Use: "show <app>", Aliases: []string{"status", "explain"}, Short: "Preview isolation, missing grants and the exact replacement scope", Args: cobra.ExactArgs(1), RunE: c.runWithNamedApp(func(cmd *cobra.Command, args []string, client *Client, app model.App) error {
		status, err := doOpenAPI[model.DatabaseIsolation](client, opGetAdminDatabaseIsolation, nil, app.ID)
		if err != nil {
			return err
		}
		return c.renderDatabaseIsolation(status)
	})}
	var req model.DatabaseIsolationRestore
	var wait bool
	restore := &cobra.Command{Use: "restore <app>", Aliases: []string{"delete-policy"}, Short: "Restore verified platform ingress and retire the confirmed external policy", Args: cobra.ExactArgs(1), RunE: c.runWithNamedApp(func(cmd *cobra.Command, args []string, client *Client, app model.App) error {
		if req.Policy == "" || len(req.Confirm) != 64 {
			return fmt.Errorf("use isolation show first and provide --policy and --confirm from the preview")
		}
		accepted, err := doOpenAPI[model.DatabaseIsolation](client, opRestoreAdminDatabaseIsolation, req, app.ID)
		if err != nil {
			return err
		}
		if accepted.State != "pending" || accepted.AppID != app.ID || accepted.ClusterUID == "" || accepted.ServiceID == "" {
			return fmt.Errorf("unexpected handoff response, inspect isolation before retrying")
		}
		if !wait {
			return c.renderDatabaseIsolation(accepted)
		}
		ctx := cmd.Context()
		deadline := time.NewTimer(10 * time.Minute)
		defer deadline.Stop()
		for delay := 5 * time.Second; ; delay = min(20*time.Second, 2*delay) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-deadline.C:
				return fmt.Errorf("handoff not confirmed, inspect isolation again")
			case <-time.After(delay):
			}
			state, err := doOpenAPI[model.DatabaseIsolation](client, opGetAdminDatabaseIsolation, nil, app.ID)
			if err != nil {
				return err
			}
			if state.ServiceID != accepted.ServiceID || state.ClusterUID != accepted.ClusterUID || state.AppID != app.ID {
				return fmt.Errorf("database identity changed during handoff")
			}
			if state.State == "pending" {
				continue
			}
			if err := c.renderDatabaseIsolation(state); err != nil {
				return err
			}
			if state.State != "managed" || len(state.ExternalPolicies) != 0 || len(state.MissingGrants) != 0 {
				return fmt.Errorf("handoff not verified, observed %s", state.State)
			}
			return nil
		}
	})}
	restore.Flags().StringVar(&req.Policy, "policy", "", "Exact standalone ingress policy to retire")
	restore.Flags().StringVar(&req.Confirm, "confirm", "", "Exact digest from isolation show, including the replacement scope")
	restore.Flags().BoolVar(&wait, "wait", true, "Wait up to ten minutes for live managed ingress")
	group.AddCommand(show, restore)
	db.AddCommand(group)
	return db
}

func (c *CLI) renderDatabaseIsolation(s model.DatabaseIsolation) error {
	return c.renderJSONOr(s, func() error {
		fmt.Fprintf(c.stdout, "Database  %s  %s\nState     %s\nPlatform  %s\n", s.ServiceID, s.Cluster, s.State, s.ManagedPolicy)
		if len(s.ExternalPolicies) > 0 {
			fmt.Fprintln(c.stdout, "External ", strings.Join(s.ExternalPolicies, ", "))
		}
		if s.Reason != "" {
			fmt.Fprintln(c.stdout, s.Reason)
		}
		if len(s.MissingGrants) > 0 {
			fmt.Fprintln(c.stdout, "Unverified grants  ", strings.Join(s.MissingGrants, ", "))
		}
		if s.Confirmation != "" {
			fmt.Fprintln(c.stdout, "Restore scope  ", s.RestoreScope)
			fmt.Fprintln(c.stdout, "Confirmation   ", s.Confirmation)
		}
		return nil
	})
}

func (c *CLI) newAdminBackupProjectCommand() *cobra.Command {
	var policy, previous string
	cmd := &cobra.Command{Use: "reconcile-project <app>", Short: "Align one existing database backup policy after an application project move", Args: cobra.ExactArgs(1), RunE: c.runWithNamedApp(func(cmd *cobra.Command, args []string, client *Client, app model.App) error {
		if policy == "" || previous == "" || app.ProjectID == "" || previous == app.ProjectID {
			return fmt.Errorf("provide --policy and a different --previous-project ID")
		}
		req := map[string]string{"policy_id": policy, "previous_project_id": previous, "current_project_id": app.ProjectID}
		saved, err := doOpenAPI[model.BackupPolicy](client, opReconcileAdminDatabaseBackupProject, req, app.ID)
		if err != nil {
			return err
		}
		if saved.ID != policy || saved.AppID != app.ID || saved.ProjectID != app.ProjectID || saved.Target.ProjectID != app.ProjectID {
			return fmt.Errorf("backup project alignment not verified")
		}
		return c.renderJSONOr(map[string]any{"policy": saved}, func() error { return renderBackupPolicy(c.stdout, saved, true) })
	})}
	cmd.Flags().StringVar(&policy, "policy", "", "Existing database backup policy ID")
	cmd.Flags().StringVar(&previous, "previous-project", "", "Expected previous project ID")
	return cmd
}
