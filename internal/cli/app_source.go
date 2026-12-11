package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"strconv"
	"strings"
)

func (c *CLI) newAppSourceCommand() *cobra.Command {
	return newGroupCmd("source",
		"Inspect app source provenance and build inputs", nil, c.newAppSourceShowCommand(),
		c.newAppSyncCommand(),
		c.newAppSourceBindGitHubCommand())
}

func (c *CLI) newAppSourceShowCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "show <app>",
		Aliases: []string{"get", "status"},
		Short:   "Show the app's source definition",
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
			if c.wantsJSON() {
				app = redactAppForOutput(app)
				return c.writeJSON(map[string]any{"source": app.Source, "origin_source": model.AppOriginSource(app), "build_source": model.AppBuildSource(app), "app": app})
			}
			return writeAppSource(c.stdout, app.Name, model.AppOriginSource(app), model.AppBuildSource(app), app.Spec.ImageMirrorLimit)
		}),
	}
}

func (c *CLI) newAppSourceBindGitHubCommand() *cobra.Command {
	opts := struct {
		Branch          string
		Public          bool
		Private         bool
		RepoToken       string
		SourceDir       string
		BuildStrategy   string
		DockerfilePath  string
		BuildContextDir string
		ImageNameSuffix string
		ComposeService  string
		Sync            bool
		Wait            bool
	}{Wait: true}
	cmd := &cobra.Command{
		Use:   "bind-github <app> <repo-or-url>",
		Short: "Rebind an app's durable source ownership to GitHub",
		Long:  "Bind future builds to a GitHub branch. The controller polls tracked repositories automatically; no webhook is required. The build source describes the last build and changes only after a successful sync. Use --sync to build immediately.",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.Public && opts.Private {
				return fmt.Errorf("--public and --private are mutually exclusive")
			}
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
			currentOrigin := model.AppOriginSource(app)
			if currentOrigin == nil {
				currentOrigin = model.AppBuildSource(app)
			}
			nextOrigin := appSourceRepairDefaults(currentOrigin)
			nextOrigin.Type = resolveGitHubRepairSourceType(currentOrigin, opts.Public, opts.Private, opts.RepoToken)
			nextOrigin.RepoURL = normalizeGitHubRepoArg(args[1])
			if trimmed := strings.TrimSpace(opts.Branch); trimmed != "" {
				nextOrigin.RepoBranch = trimmed
			}
			if trimmed := strings.TrimSpace(opts.RepoToken); trimmed != "" {
				nextOrigin.RepoAuthToken = trimmed
			} else if opts.Public {
				nextOrigin.RepoAuthToken = ""
			} else if currentOrigin != nil && model.IsGitHubAppSourceType(currentOrigin.Type) {
				nextOrigin.RepoAuthToken = strings.TrimSpace(currentOrigin.RepoAuthToken)
			} else if nextOrigin.Type == model.AppSourceTypeGitHubPublic {
				nextOrigin.RepoAuthToken = ""
			}
			if trimmed := strings.TrimSpace(opts.SourceDir); trimmed != "" {
				nextOrigin.SourceDir = trimmed
			}
			if trimmed := strings.TrimSpace(opts.BuildStrategy); trimmed != "" {
				nextOrigin.BuildStrategy = trimmed
			}
			if trimmed := strings.TrimSpace(opts.DockerfilePath); trimmed != "" {
				nextOrigin.DockerfilePath = trimmed
			}
			if trimmed := strings.TrimSpace(opts.BuildContextDir); trimmed != "" {
				nextOrigin.BuildContextDir = trimmed
			}
			if trimmed := strings.TrimSpace(opts.ImageNameSuffix); trimmed != "" {
				nextOrigin.ImageNameSuffix = trimmed
			}
			if trimmed := strings.TrimSpace(opts.ComposeService); trimmed != "" {
				nextOrigin.ComposeService = trimmed
			}
			response, err := client.PatchAppOriginSource(app.ID, nextOrigin)
			if err != nil {
				return err
			}
			if opts.Sync {
				rebuild, err := client.RebuildApp(app.ID, rebuildPlanRequest{})
				if err != nil {
					return fmt.Errorf("GitHub binding saved, but immediate sync failed: %w", err)
				}
				operation, err := c.waitForAppRebuildOperation(client, app.ID, rebuild.Operation, opts.Wait)
				if err != nil {
					return err
				}
				response.Operation = &operation
				response.App, err = client.GetApp(app.ID)
				if err != nil {
					return err
				}
			}
			if c.wantsJSON() {
				response.App = redactAppForOutput(response.App)
				return c.writeJSON(map[string]any{
					"app":               response.App,
					"already_current":   response.AlreadyCurrent,
					"operation":         response.Operation,
					"source_sync_mode":  "polling",
					"source_sync_phase": sourceSyncPhase(response.App.Status.SourceSync),
					"origin_source":     model.AppOriginSource(response.App),
					"build_source":      model.AppBuildSource(response.App),
				})
			}
			return writeKVs(c.stdout, "app", response.App.Name, "already_current", strconv.FormatBool(response.AlreadyCurrent), "source_sync_mode", "polling", "source_sync_phase", sourceSyncPhase(response.App.Status.SourceSync), "build_source_note", "last completed build; changes after successful sync", "origin_source_type", sourceField(model.AppOriginSource(response.App), func(source *model.AppSource) string { return source.Type }), "origin_source_ref", sourceRef(model.AppOriginSource(response.App)), "build_source_type", sourceField(model.AppBuildSource(response.App), func(source *model.AppSource) string { return source.Type }), "build_source_ref", sourceRef(model.AppBuildSource(response.App)))
		},
	}
	cmd.Flags().BoolVar(&opts.Sync, "sync", false, "Build and deploy immediately after saving the binding")
	cmd.Flags().BoolVar(&opts.Wait, "wait", true, "With --sync, wait for deployment and public availability")
	cmd.Flags().StringVar(&opts.Branch, "branch", "", "Git branch to track for future syncs")
	cmd.Flags().BoolVar(&opts.Public, "public", false, "Treat the rebound repository as public")
	cmd.Flags().BoolVar(&opts.Private, "private", false, "Treat the rebound repository as private")
	cmd.Flags().StringVar(&opts.RepoToken, "repo-token", "", "GitHub token for private repo access")
	cmd.Flags().StringVar(&opts.SourceDir, "source-dir", "", "Override the tracked source directory")
	cmd.Flags().StringVar(&opts.BuildStrategy, "build-strategy", "", "Override the tracked build strategy")
	cmd.Flags().StringVar(&opts.DockerfilePath, "dockerfile", "", "Override the tracked Dockerfile path")
	cmd.Flags().StringVar(&opts.BuildContextDir, "context", "", "Override the tracked Docker build context")
	cmd.Flags().StringVar(&opts.ImageNameSuffix, "image-suffix", "", "Override the tracked managed image suffix")
	cmd.Flags().StringVar(&opts.ComposeService, "compose-service", "", "Override the tracked compose service name")
	return cmd
}

func resolveGitHubRepairSourceType(current *model.AppSource, public, private bool, repoToken string) string {
	if public {
		return model.AppSourceTypeGitHubPublic
	}
	if private || strings.TrimSpace(repoToken) != "" {
		return model.AppSourceTypeGitHubPrivate
	}
	if current != nil && strings.TrimSpace(current.Type) == model.AppSourceTypeGitHubPrivate {
		return model.AppSourceTypeGitHubPrivate
	}
	return model.AppSourceTypeGitHubPublic
}

func appSourceRepairDefaults(current *model.AppSource) *model.AppSource {
	out := &model.AppSource{}
	if current == nil {
		return out
	}
	out.SourceDir = strings.TrimSpace(current.SourceDir)
	out.BuildStrategy = strings.TrimSpace(current.BuildStrategy)
	out.DockerfilePath = strings.TrimSpace(current.DockerfilePath)
	out.BuildContextDir = strings.TrimSpace(current.BuildContextDir)
	out.ImageNameSuffix = strings.TrimSpace(current.ImageNameSuffix)
	out.ComposeService = strings.TrimSpace(current.ComposeService)
	if len(current.ComposeDependsOn) > 0 {
		out.ComposeDependsOn = append([]string(nil), current.ComposeDependsOn...)
	}
	return out
}

func writeAppSource(w io.Writer, appName string, originSource, buildSource *model.AppSource, imageMirrorLimit int) error {
	pairs := []string{"app", strings.TrimSpace(appName), "release_retain", formatImageMirrorLimit(imageMirrorLimit)}
	if originSource == nil && buildSource == nil {
		pairs = append(pairs, "source_type", "unknown")
		return writeKVs(w, pairs...)
	}
	appendSourcePairs := func(prefix string, source *model.AppSource) {
		if source == nil {
			return
		}
		pairs = append(pairs, prefix+"_type", strings.TrimSpace(source.Type), prefix+"_ref", sourceRef(source), prefix+"_upload_id", strings.TrimSpace(source.UploadID), prefix+"_upload_filename", strings.TrimSpace(source.UploadFilename), prefix+"_archive_sha256", strings.TrimSpace(source.ArchiveSHA256), prefix+"_archive_size_bytes", formatBytesCount(source.ArchiveSizeBytes), prefix+"_repo_branch", strings.TrimSpace(source.RepoBranch), prefix+"_commit_sha", strings.TrimSpace(source.CommitSHA), prefix+"_commit_committed_at", strings.TrimSpace(source.CommitCommittedAt), prefix+"_build_strategy", strings.TrimSpace(source.BuildStrategy), prefix+"_source_dir", strings.TrimSpace(source.SourceDir), prefix+"_dockerfile_path", strings.TrimSpace(source.DockerfilePath), prefix+"_build_context_dir", strings.TrimSpace(source.BuildContextDir), prefix+"_compose_service", strings.TrimSpace(source.ComposeService), prefix+"_detected_provider", strings.TrimSpace(source.DetectedProvider), prefix+"_detected_stack", strings.TrimSpace(source.DetectedStack))
	}
	appendSourcePairs("origin_source", originSource)
	appendSourcePairs("build_source", buildSource)
	return writeKVs(w, pairs...)
}

func formatBytesCount(value int64) string {
	if value <= 0 {
		return ""
	}
	return strconv.FormatInt(value, 10)
}
