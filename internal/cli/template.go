package cli

import (
	"fmt"
	"github.com/spf13/cobra"
	"io"
	"os"
	"strings"
)

type inspectTemplateOptions struct {
	Branch    string
	Private   bool
	RepoToken string
}

type templateInspectionView struct {
	Repository    *inspectGitHubTemplateRepository
	Upload        *inspectUploadTemplateUpload
	FugueManifest *inspectGitHubTemplateManifest
	ComposeStack  *inspectGitHubTemplateComposeStack
	Template      *templateMetadata
}

func bindInspectTemplateFlags(cmd *cobra.Command, opts *inspectTemplateOptions) {
	cmd.Flags().StringVar(&opts.Branch, "branch", "", "Git branch to inspect")
	cmd.Flags().BoolVar(&opts.Private, "private", false, "Treat the repository as private")
	cmd.Flags().StringVar(&opts.RepoToken, "repo-token", "", "GitHub token for private repo access")
}

func (c *CLI) runInspectGitHubTemplate(repoURL string, opts inspectTemplateOptions, mode string) error {
	client, err := c.newClient()
	if err != nil {
		return err
	}
	request := inspectGitHubTemplateRequest{RepoURL: repoURL, Branch: strings.TrimSpace(opts.Branch), RepoAuthToken: strings.TrimSpace(opts.RepoToken)}
	if opts.Private {
		request.RepoVisibility = "private"
	}
	response, err := client.InspectGitHubTemplate(request)
	if err != nil {
		return err
	}
	return c.renderJSONOr(response, func() error { return renderTemplateView(c.stdout, inspectViewFromGitHub(response), mode) })
}

func (c *CLI) runInspectTemplateTarget(target string, opts inspectTemplateOptions, mode string) error {
	kind, value, err := resolveTemplateInspectTarget(target)
	if err != nil {
		return err
	}
	switch kind {
	case "github":
		return c.runInspectGitHubTemplate(value, opts, mode)
	default:
		return c.runInspectUploadTemplate(value, mode)
	}
}

func (c *CLI) runInspectUploadTemplate(pathArg, mode string) error {
	workingDir, err := resolveDeployPath(pathArg, "")
	if err != nil {
		return err
	}
	if err := validateLocalDeployPreflight(workingDir, deployCommonOptions{}); err != nil {
		return err
	}
	client, err := c.newClient()
	if err != nil {
		return err
	}
	name := defaultDeployAppName(workingDir, "")
	if name == "" {
		name = "app"
	}
	archiveBytes, archiveName, err := createSourceArchive(workingDir, name)
	if err != nil {
		return err
	}
	response, err := client.InspectUploadTemplate(importUploadRequest{Name: name}, archiveName, archiveBytes)
	if err != nil {
		return err
	}
	return c.renderJSONOr(response, func() error { return renderTemplateView(c.stdout, inspectViewFromUpload(response), mode) })
}

func inspectViewFromGitHub(response inspectGitHubTemplateResponse) templateInspectionView {
	repository := response.Repository
	return templateInspectionView{Repository: &repository, FugueManifest: response.FugueManifest, ComposeStack: response.ComposeStack, Template: response.Template}
}

func inspectViewFromUpload(response inspectUploadTemplateResponse) templateInspectionView {
	upload := response.Upload
	return templateInspectionView{Upload: &upload, FugueManifest: response.FugueManifest, ComposeStack: response.ComposeStack}
}

func resolveTemplateInspectTarget(target string) (string, string, error) {
	target = strings.TrimSpace(target)
	if target == "" {
		return "local", ".", nil
	}
	if looksLikeGitHubInspectTarget(target) && !localPathExists(target) {
		return "github", normalizeGitHubRepoArg(target), nil
	}
	if strings.HasPrefix(target, "git@github.com:") {
		return "github", normalizeGitHubRepoArg(target), nil
	}
	if strings.Contains(target, "://") && strings.Contains(strings.ToLower(target), "github.com") {
		return "github", normalizeGitHubRepoArg(target), nil
	}
	return "local", target, nil
}

func localPathExists(target string) bool {
	if strings.TrimSpace(target) == "" {
		return false
	}
	_, err := os.Stat(target)
	return err == nil
}

func looksLikeGitHubInspectTarget(target string) bool {
	target = strings.TrimSpace(target)
	switch {
	case target == "":
		return false
	case strings.HasPrefix(target, "git@github.com:"):
		return true
	case strings.Contains(target, "://"):
		return strings.Contains(strings.ToLower(target), "github.com")
	case strings.HasPrefix(target, "."), strings.HasPrefix(target, "/"), strings.HasPrefix(target, "~"):
		return false
	}
	parts := strings.Split(strings.Trim(target, "/"), "/")
	if len(parts) != 2 {
		return false
	}
	for _, part := range parts {
		if part == "" || strings.HasPrefix(part, ".") {
			return false
		}
	}
	return true
}

func renderTemplatePlan(w io.Writer, view templateInspectionView) error {
	return renderTemplateView(w, view, "plan")
}

func renderTemplateView(w io.Writer, view templateInspectionView, mode string) error {
	return writeOut(w, func(out *errWriter) {
		pairs := []string{"mode", firstNonEmpty(strings.TrimSpace(mode), "inspect"), "source", view.sourceKind(), "default_app_name", view.defaultAppName(), "topology", view.topologyKind(), "topology_path", view.topologyPath(), "primary_service", view.primaryService(), "domain_count", fmt.Sprintf("%d", len(view.domains())), "entrypoint_count", fmt.Sprintf("%d", len(view.entrypoints())), "route_count", fmt.Sprintf("%d", view.routeCount()), "service_count", fmt.Sprintf("%d", len(view.services())), "warning_count", fmt.Sprintf("%d", len(view.warnings())), "inference_count", fmt.Sprintf("%d", len(view.inferenceReport()))}
		if view.Repository != nil {
			pairs = append(pairs, "repo_url", view.Repository.RepoURL, "repo_visibility", view.Repository.RepoVisibility, "repo_owner", view.Repository.RepoOwner, "repo_name", view.Repository.RepoName, "branch", view.Repository.Branch, "commit_sha", view.Repository.CommitSHA, "commit_committed_at", view.Repository.CommitCommittedAt)
		}
		if view.Upload != nil {
			pairs = append(pairs, "archive_filename", view.Upload.ArchiveFilename, "archive_sha256", view.Upload.ArchiveSHA256, "archive_size_bytes", fmt.Sprintf("%d", view.Upload.ArchiveSizeBytes), "source_kind", view.Upload.SourceKind, "source_path", view.Upload.SourcePath)
		}
		if view.Template != nil {
			pairs = append(pairs, "template_name", view.Template.Name, "template_slug", view.Template.Slug, "template_description", view.Template.Description, "template_source_mode", view.Template.SourceMode, "template_default_runtime", view.Template.DefaultRuntime, "template_demo_url", view.Template.DemoURL, "template_docs_url", view.Template.DocsURL)
		}
		out.Do(writeKVs(out, pairs...))
		if domains := view.domains(); len(domains) > 0 {
			out.Println()
			out.Println("[domains]")
			out.Do(writeTemplateDomainTable(out, domains))
		}
		if entrypoints := view.entrypoints(); len(entrypoints) > 0 {
			out.Println()
			out.Println("[entrypoints]")
			out.Do(writeTemplateEntrypointTable(out, entrypoints))
		}
		if services := view.services(); len(services) > 0 {
			out.Println()
			out.Println("[services]")
			out.Do(writeTemplateServiceTable(out, services))
		}
		if view.Template != nil && len(view.Template.Variables) > 0 {
			out.Println()
			out.Println("[template_variables]")
			out.Do(writeTemplateVariableTable(out, view.Template.Variables))
		}
		if hasTemplateSeedFiles(view.services()) {
			out.Println()
			out.Println("[persistent_storage_seed_files]")
			out.Do(writeTemplateSeedFileTable(out, view.services()))
		}
		if warnings := view.warnings(); len(warnings) > 0 {
			out.Println()
			out.Println("[warnings]")
			for _, warning := range warnings {
				out.Println(warning)
			}
		}
		if report := view.inferenceReport(); len(report) > 0 {
			out.Println()
			out.Println("[inference_report]")
			out.Do(writeTemplateInferenceTable(out, report))
		}
	})
}

func (view templateInspectionView) sourceKind() string {
	switch {
	case view.Repository != nil:
		return "github"
	case view.Upload != nil:
		return "upload"
	default:
		return ""
	}
}

func (view templateInspectionView) defaultAppName() string {
	switch {
	case view.Repository != nil:
		return strings.TrimSpace(view.Repository.DefaultAppName)
	case view.Upload != nil:
		return strings.TrimSpace(view.Upload.DefaultAppName)
	default:
		return ""
	}
}

func (view templateInspectionView) topologyKind() string {
	switch {
	case view.FugueManifest != nil:
		return "fugue_manifest"
	case view.ComposeStack != nil:
		return "compose_stack"
	default:
		return "none"
	}
}

func (view templateInspectionView) topologyPath() string {
	if view.FugueManifest != nil {
		return strings.TrimSpace(view.FugueManifest.ManifestPath)
	}
	if view.ComposeStack != nil {
		return strings.TrimSpace(view.ComposeStack.ComposePath)
	}
	return ""
}

func (view templateInspectionView) primaryService() string {
	if view.FugueManifest != nil {
		return strings.TrimSpace(view.FugueManifest.PrimaryService)
	}
	if view.ComposeStack != nil {
		return strings.TrimSpace(view.ComposeStack.PrimaryService)
	}
	return ""
}

func (view templateInspectionView) services() []inspectGitHubTemplateManifestService {
	if view.FugueManifest != nil {
		return view.FugueManifest.Services
	}
	if view.ComposeStack != nil {
		return view.ComposeStack.Services
	}
	return nil
}

func (view templateInspectionView) domains() []templateTopologyDomain {
	if view.FugueManifest != nil {
		return view.FugueManifest.Domains
	}
	return nil
}

func (view templateInspectionView) entrypoints() []templateTopologyEntrypoint {
	if view.FugueManifest != nil {
		return view.FugueManifest.Entrypoints
	}
	return nil
}

func (view templateInspectionView) routeCount() int {
	count := 0
	for _, entrypoint := range view.entrypoints() {
		count += len(entrypoint.Routes)
	}
	return count
}

func (view templateInspectionView) warnings() []string {
	if view.FugueManifest != nil {
		return view.FugueManifest.Warnings
	}
	if view.ComposeStack != nil {
		return view.ComposeStack.Warnings
	}
	return nil
}

func (view templateInspectionView) inferenceReport() []templateTopologyInference {
	if view.FugueManifest != nil {
		return view.FugueManifest.InferenceReport
	}
	if view.ComposeStack != nil {
		return view.ComposeStack.InferenceReport
	}
	return nil
}
