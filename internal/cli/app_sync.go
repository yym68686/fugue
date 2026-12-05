package cli

import (
	"fmt"
	"strings"

	"fugue/internal/model"

	"github.com/spf13/cobra"
)

func (c *CLI) newAppSyncCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "sync",
		Short: "Inspect and trigger app source syncs",
	}
	cmd.AddCommand(
		c.newAppSyncStatusCommand(),
		c.newAppSyncRunCommand(),
		c.newAppSyncResumeCommand(),
	)
	return cmd
}

func (c *CLI) newAppSyncStatusCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "status <app>",
		Aliases: []string{"show", "get"},
		Short:   "Show source sync status for an app",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := c.newClient()
			if err != nil {
				return err
			}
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
			pairs := []kvPair{
				{Key: "app_id", Value: app.ID},
				{Key: "sync_supported", Value: fmt.Sprintf("%t", originSource != nil)},
				{Key: "source_type", Value: sourceTypeForSync(originSource)},
				{Key: "source_ref", Value: sourceRef(originSource)},
				{Key: "repo_branch", Value: sourceField(originSource, func(source *model.AppSource) string { return source.RepoBranch })},
				{Key: "commit_sha", Value: sourceField(originSource, func(source *model.AppSource) string { return source.CommitSHA })},
				{Key: "build_strategy", Value: sourceField(originSource, func(source *model.AppSource) string { return source.BuildStrategy })},
			}
			if originSource != nil && model.IsGitHubAppSourceType(originSource.Type) {
				pairs = append(pairs, kvPair{Key: "source_sync_mode", Value: "polling"})
				if app.Status.SourceSync == nil {
					pairs = append(pairs, kvPair{Key: "source_sync_phase", Value: "pending"})
				}
			}
			if app.Status.SourceSync != nil {
				pairs = append(pairs, appSourceSyncStatusPairs(app.Status.SourceSync)...)
			}
			if release != nil {
				pairs = append(pairs,
					kvPair{Key: "sync_release_operation_type", Value: release.Type},
					kvPair{Key: "sync_release_operation_status", Value: release.Status},
					kvPair{Key: "sync_release_operation_updated_at", Value: formatTime(release.UpdatedAt)},
				)
			}
			if deploy != nil {
				pairs = append(pairs,
					kvPair{Key: "sync_deploy_operation_id", Value: deploy.ID},
					kvPair{Key: "sync_deploy_operation_status", Value: deploy.Status},
				)
			}
			return writeKeyValues(c.stdout, pairs...)
		},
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
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := c.newClient()
			if err != nil {
				return err
			}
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
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{
					"app":       redactAppForOutput(app),
					"operation": redactOperationForOutput(response.Operation),
					"build":     response.Build,
				})
			}
			return writeKeyValues(c.stdout,
				kvPair{Key: "app_id", Value: app.ID},
				kvPair{Key: "operation_id", Value: response.Operation.ID},
				kvPair{Key: "source_type", Value: response.Build.SourceType},
				kvPair{Key: "build_strategy", Value: response.Build.BuildStrategy},
				kvPair{Key: "image_ref", Value: firstNonEmpty(response.Build.ResolvedImageRef, response.Build.ImageRef)},
			)
		},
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
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := c.newClient()
			if err != nil {
				return err
			}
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
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{
					"app": response.App,
				})
			}
			return writeKeyValues(c.stdout,
				kvPair{Key: "app_id", Value: response.App.ID},
				kvPair{Key: "source_ref", Value: sourceRef(model.AppOriginSource(response.App))},
				kvPair{Key: "source_sync_phase", Value: sourceSyncPhase(response.App.Status.SourceSync)},
			)
		},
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

func appSourceSyncStatusPairs(status *model.AppSourceSyncStatus) []kvPair {
	if status == nil {
		return nil
	}
	return []kvPair{
		{Key: "source_sync_provider", Value: strings.TrimSpace(status.Provider)},
		{Key: "source_sync_phase", Value: strings.TrimSpace(status.Phase)},
		{Key: "source_sync_failures", Value: fmt.Sprintf("%d", status.ConsecutiveFailures)},
		{Key: "source_sync_last_checked_at", Value: formatOptionalTimePtr(status.LastCheckedAt)},
		{Key: "source_sync_last_checked_commit_sha", Value: status.LastCheckedCommitSHA},
		{Key: "sync_release_operation_id", Value: status.LastReleaseOperationID},
		{Key: "sync_release_commit_sha", Value: status.LastReleaseCommitSHA},
		{Key: "source_sync_last_success_at", Value: formatOptionalTimePtr(status.LastSuccessAt)},
		{Key: "source_sync_last_error_at", Value: formatOptionalTimePtr(status.LastErrorAt)},
		{Key: "source_sync_last_error_code", Value: strings.TrimSpace(status.LastErrorCode)},
		{Key: "source_sync_last_error", Value: strings.TrimSpace(status.LastErrorMessage)},
		{Key: "source_sync_next_check_at", Value: formatOptionalTimePtr(status.NextCheckAt)},
		{Key: "source_sync_suspended_at", Value: formatOptionalTimePtr(status.SuspendedAt)},
		{Key: "source_sync_needs_user_action", Value: fmt.Sprintf("%t", status.NeedsUserAction)},
	}
}

func sourceSyncPhase(status *model.AppSourceSyncStatus) string {
	if status == nil {
		return "pending"
	}
	return strings.TrimSpace(status.Phase)
}
