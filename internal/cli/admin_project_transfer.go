package cli

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
	"github.com/spf13/cobra"
)

func (c *CLI) newAdminProjectTransferCommand() *cobra.Command {
	var email, digest string
	var confirm, dryRun, wait bool
	cmd := &cobra.Command{
		Use:   "transfer <project>",
		Short: "Transfer a project to another account (platform admin only)",
		Long:  "Preview a transfer by default. Specify the source with --tenant-id, --tenant or --account. Confirmation moves all eligible apps, their configuration, credentials and managed data to the destination workspace. Running workloads stop during cutover.",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			email = strings.TrimSpace(email)
			if email == "" || (dryRun && confirm) || (digest != "" && !confirm) {
				return fmt.Errorf("provide --to-account and choose either --dry-run or --confirm [--plan-digest digest]")
			}
			auth, err := client.GetAuthContext()
			if err != nil {
				return fmt.Errorf("verify platform administrator: %w", err)
			}
			if !auth.Principal.PlatformAdmin {
				return withExitCode(fmt.Errorf("project transfer requires a platform administrator"), ExitCodePermissionDenied)
			}
			scoped := *client
			scoped.strictReferences = true
			project, err := c.resolveNamedProject(&scoped, args[0])
			if err != nil {
				return err
			}
			if project.ID == "" || project.TenantID == "" {
				return fmt.Errorf("source project identity incomplete")
			}
			web, err := c.newWebClient("")
			if err != nil {
				return err
			}
			dest, err := web.ResolveAdminWorkspace(email)
			if err != nil {
				return fmt.Errorf("resolve destination workspace: %w", err)
			}
			target := strings.TrimSpace(dest.Workspace.TenantID)
			if !strings.EqualFold(email, strings.TrimSpace(dest.Email)) || target == "" || target == project.TenantID {
				return fmt.Errorf("destination must resolve to the requested email and a distinct workspace")
			}
			req := model.ProjectTransferRequest{SourceTenantID: project.TenantID, TargetTenantID: target}
			request := func() (model.ProjectTransferPlan, error) {
				p, err := doOpenAPI[model.ProjectTransferPlan](client, opTransferAdminProject, req, project.ID)
				if err != nil {
					return p, err
				}
				sum, e := hex.DecodeString(p.PlanDigest)
				if p.ProjectID != project.ID || p.SourceTenantID != project.TenantID || p.TargetTenantID != target || e != nil || len(sum) != 32 || (req.Confirm && (p.PlanDigest != req.PlanDigest || p.OperationID == "" || len(p.Blockers) > 0)) {
					return p, fmt.Errorf("server did not verify the requested transfer identity and plan")
				}
				return p, nil
			}
			p, err := request()
			if err != nil {
				return err
			}
			state := "preview"
			if confirm {
				if len(p.Blockers) != 0 {
					b := p.Blockers[0]
					return fmt.Errorf("transfer blocked by %s on %s: %s", b.Code, b.ResourceID, b.NextStep)
				}
				if digest != "" && digest != p.PlanDigest {
					return fmt.Errorf("transfer plan changed, inspect a new --dry-run before confirming")
				}
				req.Confirm, req.PlanDigest = true, p.PlanDigest
				p, err = request()
				if err != nil {
					return err
				}
				state = "queued"
				if wait {
					if err := waitForProjectTransfer(cmd.Context(), client, p); err != nil {
						return err
					}
					state = "completed"
				}
			}
			return c.renderJSONOr(struct {
				model.ProjectTransferPlan
				Account string `json:"target_account"`
				State   string `json:"state"`
			}{p, dest.Email, state}, func() error {
				fmt.Fprintf(c.stdout, "Project %s (%s)  %s\nFrom %s to %s (%s)\n%d apps, %d services\nPlan %s\n", p.ProjectName, p.ProjectID, state, p.SourceTenantID, dest.Email, p.TargetTenantID, len(p.AppIDs), len(p.ServiceIDs), p.PlanDigest)
				for _, b := range p.Blockers {
					fmt.Fprintf(c.stdout, "Blocked by %s on %s. %s\n", b.Code, b.ResourceID, b.NextStep)
				}
				if p.OperationID != "" {
					fmt.Fprintln(c.stdout, "Operation", p.OperationID)
				}
				if !confirm && len(p.Blockers) == 0 {
					fmt.Fprintln(c.stdout, "Confirmation stops workloads and transfers data and credentials. Re-run with --confirm --plan-digest", p.PlanDigest)
				}
				return nil
			})
		}),
	}
	cmd.Flags().StringVar(&email, "to-account", "", "Email of the destination workspace owner")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Preview without changing ownership (default)")
	cmd.Flags().BoolVar(&confirm, "confirm", false, "Confirm ownership change and workload interruption")
	cmd.Flags().StringVar(&digest, "plan-digest", "", "Only accept this previously reviewed plan")
	cmd.Flags().BoolVar(&wait, "wait", true, "Wait for ownership and destination deployments")
	return cmd
}

func waitForProjectTransfer(parent context.Context, client *Client, p model.ProjectTransferPlan) error {
	ctx, cancel := context.WithTimeout(parent, 60*time.Minute)
	defer cancel()
	op, err := waitOperation(ctx, client, p.OperationID, 5*time.Second)
	if err != nil {
		return err
	}
	if op.Type != model.OperationTypeProjectTransfer || op.TenantID != p.TargetTenantID || op.ID != p.OperationID {
		return fmt.Errorf("transfer %s completed without verified target identity", p.OperationID)
	}
	projects, err := client.ListProjects(p.TargetTenantID)
	if err != nil {
		return err
	}
	found := false
	for _, project := range projects {
		if project.ID == p.ProjectID && project.TenantID == p.TargetTenantID {
			found = true
			break
		}
	}
	if !found {
		return fmt.Errorf("destination workspace does not contain project %s", p.ProjectID)
	}
	for _, id := range p.AppIDs {
		app, err := client.GetApp(id)
		if err != nil {
			return err
		}
		if app.TenantID != p.TargetTenantID || app.ProjectID != p.ProjectID || app.ID != id || app.Status.LastOperationID == "" {
			return fmt.Errorf("cannot verify transfer of app %s", id)
		}
		deployment, err := waitOperation(ctx, client, app.Status.LastOperationID, 5*time.Second)
		if err != nil {
			return fmt.Errorf("ownership transferred, check destination deployment: %w", err)
		}
		if deployment.AppID != id || deployment.TenantID != p.TargetTenantID || deployment.Type != model.OperationTypeDeploy {
			return fmt.Errorf("unexpected destination deployment for app %s", id)
		}
	}
	return nil
}
