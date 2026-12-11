package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"strings"
)

func (c *CLI) newAppSyncCommand() *cobra.Command {
	return newGroupCmd("sync",
		"Inspect and trigger app source syncs", nil, c.newAppSyncStatusCommand(),
		c.newAppSyncRunCommand(),
		c.newAppSyncResumeCommand())
}

func (c *CLI) newAppSyncStatusCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "status <app>",
		Aliases: []string{"show", "get"},
		Short:   "Show source sync status for an app",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			app, err = client.GetApp(app.ID)
			if err != nil {
				return err
			}
			originSource := model.AppOriginSource(app)
			release := sourceSyncReleaseOperation(client, app)
			deploy := sourceSyncDeployOperation(client, app, release)
			if c.wantsJSON() {
				var latest *model.Operation
				operations, err := client.ListOperations(app.ID)
				if err != nil {
					return err
				}
				if len(operations) > 0 {
					op, err := latestOperation(operations)
					if err != nil {
						return err
					}
					latest = &op
				}
				payload := map[string]any{
					"app":                    app,
					"sync_supported":         originSource != nil,
					"origin_source":          originSource,
					"latest":                 latest,
					"latest_scope":           "application",
					"source_check":           app.Status.SourceSync,
					"sync_release_operation": release,
					"sync_deploy_operation":  deploy,
				}
				return c.writeJSON(payload)
			}
			pairs := []string{"app_id", app.ID, "sync_supported", fmt.Sprintf("%t", originSource != nil), "source_type", sourceTypeForSync(originSource), "source_ref", sourceRef(originSource), "repo_branch", sourceField(originSource, func(source *model.AppSource) string { return source.RepoBranch }), "commit_sha", sourceField(originSource, func(source *model.AppSource) string { return source.CommitSHA }), "build_strategy", sourceField(originSource, func(source *model.AppSource) string { return source.BuildStrategy })}
			if originSource != nil && model.IsGitHubAppSourceType(originSource.Type) {
				pairs = append(pairs, "source_sync_mode", "polling")
				if app.Status.SourceSync == nil {
					pairs = append(pairs, "source_sync_phase", "pending")
				}
			}
			if app.Status.SourceSync != nil {
				pairs = append(pairs, appSourceSyncStatusPairs(app.Status.SourceSync)...)
			}
			if release != nil {
				pairs = append(pairs, "sync_release_operation_type", release.Type, "sync_release_operation_status", release.Status, "sync_release_operation_updated_at", formatTime(release.UpdatedAt))
			}
			if deploy != nil {
				pairs = append(pairs, "sync_deploy_operation_id", deploy.ID, "sync_deploy_operation_status", deploy.Status)
			}
			return writeKVs(c.stdout, pairs...)
		}),
	}
}

func sourceSyncReleaseOperation(client *Client, app model.App) *model.Operation {
	status := app.Status.SourceSync
	if status == nil || status.LastReleaseOperationID == "" || status.LastReleaseCommitSHA == "" {
		return nil
	}
	op, err := client.GetOperation(status.LastReleaseOperationID)
	if err != nil || !matchesSourceSyncRelease(app, op) {
		return nil
	}
	return &op
}

func matchesSourceSyncRelease(app model.App, op model.Operation) bool {
	status := app.Status.SourceSync
	return status != nil && op.ID == status.LastReleaseOperationID && matchesSourceSyncTarget(app, op)
}

func matchesSourceSyncTarget(app model.App, op model.Operation) bool {
	status := app.Status.SourceSync
	return status != nil && op.AppID == app.ID && op.TenantID == app.TenantID &&
		op.RequestedByType == model.ActorTypeBootstrap && op.RequestedByID == model.OperationRequestedByGitHubSyncController &&
		(op.Type == model.OperationTypeImport || op.Type == model.OperationTypeDeploy) &&
		op.DesiredOriginSource != nil && strings.EqualFold(op.DesiredOriginSource.CommitSHA, status.LastReleaseCommitSHA)
}

func sourceSyncDeployOperation(client *Client, app model.App, release *model.Operation) *model.Operation {
	if release == nil || release.ID == "" {
		return nil
	}
	if release.Type == model.OperationTypeDeploy {
		return release
	}
	id := release.QueuedDeployOperationID
	if id == "" {
		return nil
	}
	op, err := client.GetOperation(id)
	if err != nil || op.ID != id || op.Type != model.OperationTypeDeploy || !matchesSourceSyncTarget(app, op) {
		return nil
	}
	return &op
}

func (c *CLI) newAppSyncRunCommand() *cobra.Command {
	opts := struct {
		Branch          string
		ImageRef        string
		SourceDir       string
		DockerfilePath  string
		BuildContextDir string
		RepoToken       string
		ClearFiles      bool
		Wait            bool
	}{Wait: true}
	cmd := &cobra.Command{
		Use:     "run <app>",
		Aliases: []string{"rebuild", "now"},
		Short:   "Run a source sync for an app",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			app, err = client.GetApp(app.ID)
			if err != nil {
				return err
			}
			if model.AppOriginSource(app) == nil {
				return fmt.Errorf("app does not have source metadata to sync from")
			}
			response, err := client.RebuildApp(app.ID, rebuildPlanRequest{
				Branch:          strings.TrimSpace(opts.Branch),
				ImageRef:        strings.TrimSpace(opts.ImageRef),
				SourceDir:       strings.TrimSpace(opts.SourceDir),
				DockerfilePath:  strings.TrimSpace(opts.DockerfilePath),
				BuildContextDir: strings.TrimSpace(opts.BuildContextDir),
				RepoAuthToken:   strings.TrimSpace(opts.RepoToken),
				ClearFiles:      opts.ClearFiles,
			})
			if err != nil {
				return err
			}
			finalOperation, err := c.waitForAppRebuildOperation(client, app.ID, response.Operation, opts.Wait)
			if err != nil {
				return err
			}
			response.Operation = finalOperation
			return c.renderJSONOr(map[string]any{"app": redactAppForOutput(app), "operation": redactOperationForOutput(response.Operation), "build": response.Build}, func() error {
				return writeKVs(c.stdout, "app_id", app.ID, "operation_id", response.Operation.ID, "source_type", response.Build.SourceType, "build_strategy", response.Build.BuildStrategy, "image_ref", firstNonEmpty(response.Build.ResolvedImageRef, response.Build.ImageRef))
			})
		}),
	}
	cmd.Flags().StringVar(&opts.Branch, "branch", "", "Override the source branch")
	cmd.Flags().StringVar(&opts.ImageRef, "image", "", "Override the source image reference")
	cmd.Flags().StringVar(&opts.SourceDir, "source-dir", "", "Override the source directory")
	cmd.Flags().StringVar(&opts.DockerfilePath, "dockerfile", "", "Override the Dockerfile path")
	cmd.Flags().StringVar(&opts.BuildContextDir, "context", "", "Override the Docker build context")
	cmd.Flags().StringVar(&opts.RepoToken, "repo-token", "", "Repository auth token for private Git sources")
	cmd.Flags().BoolVar(&opts.ClearFiles, "clear-files", false, "Remove declarative app files before syncing")
	cmd.Flags().BoolVar(&opts.Wait, "wait", opts.Wait, "Wait for operation completion")
	return cmd
}

func (c *CLI) newAppSyncResumeCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "resume <app>",
		Short: "Resume automatic source sync for an app",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			app, err = client.GetApp(app.ID)
			if err != nil {
				return err
			}
			originSource := model.AppOriginSource(app)
			if originSource == nil || !model.IsGitHubAppSourceType(originSource.Type) {
				return fmt.Errorf("app does not have a GitHub origin source to resume")
			}
			response, err := client.PatchAppOriginSource(app.ID, originSource)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{
				"app": response.App,
			}, func() error {
				return writeKVs(c.stdout, "app_id", response.App.ID, "source_ref", sourceRef(model.AppOriginSource(response.App)), "source_sync_phase", sourceSyncPhase(response.App.Status.SourceSync))
			})
		}),
	}
}

func sourceTypeForSync(source *model.AppSource) string {
	if source == nil {
		return ""
	}
	return strings.TrimSpace(source.Type)
}

func sourceField(source *model.AppSource, fn func(*model.AppSource) string) string {
	if source == nil || fn == nil {
		return ""
	}
	return strings.TrimSpace(fn(source))
}

func appSourceSyncStatusPairs(status *model.AppSourceSyncStatus) []string {
	if status == nil {
		return nil
	}
	return []string{"source_sync_provider", strings.TrimSpace(status.Provider), "source_sync_phase", strings.TrimSpace(status.Phase), "source_sync_failures", fmt.Sprintf("%d", status.ConsecutiveFailures), "source_sync_last_checked_at", formatOptionalTimePtr(status.LastCheckedAt), "source_sync_last_checked_commit_sha", status.LastCheckedCommitSHA, "sync_release_operation_id", status.LastReleaseOperationID, "sync_release_commit_sha", status.LastReleaseCommitSHA, "source_sync_last_success_at", formatOptionalTimePtr(status.LastSuccessAt), "source_sync_last_error_at", formatOptionalTimePtr(status.LastErrorAt), "source_sync_last_error_code", strings.TrimSpace(status.LastErrorCode), "source_sync_last_error", strings.TrimSpace(status.LastErrorMessage), "source_sync_next_check_at", formatOptionalTimePtr(status.NextCheckAt), "source_sync_suspended_at", formatOptionalTimePtr(status.SuspendedAt), "source_sync_needs_user_action", fmt.Sprintf("%t", status.NeedsUserAction)}
}

func sourceSyncPhase(status *model.AppSourceSyncStatus) string {
	if status == nil {
		return "pending"
	}
	return strings.TrimSpace(status.Phase)
}
