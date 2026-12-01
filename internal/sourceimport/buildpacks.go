package sourceimport

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"fugue/internal/model"

	"github.com/google/go-containerregistry/pkg/name"
)

const (
	defaultBuildpacksImage            = "docker.io/library/docker:27-dind"
	defaultPackVersion                = "0.39.1"
	defaultPaketoBuilderImage         = "docker.io/paketobuildpacks/builder-jammy-base@sha256:029a4f6bf32aec6fe05fd576cbf2ba3e793761690ce2b0aff6f95940bf78cabf"
	defaultPaketoRunImage             = "docker.io/paketobuildpacks/run-jammy-base@sha256:b82178b8ebe68c192a7f71b9eeb8c62366b4139ecf573a1064c0e624644a6bfd"
	defaultPaketoAptBuildpack         = "docker.io/paketobuildpacks/apt@sha256:529f0a5f80e5b61274e84c53fe75b84aaf5296d418619d2dfe2c57a4d0a22d8b"
	defaultPaketoNodeJSBuildpack      = "docker.io/paketobuildpacks/nodejs@sha256:10c1b42ea079de2a4fae5349b99b9625d4a907d67d58a3135b950529c0024a6c"
	defaultBuildpacksContainerNetwork = "host"
	buildpacksBuilderImageEnv         = "FUGUE_BUILDPACKS_BUILDER_IMAGE"
	buildpacksRunImageEnv             = "FUGUE_BUILDPACKS_RUN_IMAGE"
)

type GitHubBuildpacksImportRequest struct {
	SourceType                  string
	RepoURL                     string
	RepoAuthToken               string
	Branch                      string
	SourceDir                   string
	RegistryPushBase            string
	DestinationRegistryPushBase string
	ImageRepository             string
	ImageNameSuffix             string
	JobLabels                   map[string]string
	PlacementNodeSelector       map[string]string
	Stateful                    bool
}

type buildpacksBuildRequest struct {
	RepoURL               string
	RepoAuthToken         string
	Branch                string
	CommitSHA             string
	SourceLabel           string
	ArchiveDownloadURL    string
	SourceDir             string
	ImageRef              string
	DestinationImageRef   string
	SourceOverlayFiles    []sourceOverlayFile
	JobLabels             map[string]string
	PlacementNodeSelector map[string]string
	DetectedProvider      string
	IncludeAptBuildpack   bool
	BuilderImage          string
	RunImage              string
	PodPolicy             BuilderPodPolicy
	WorkloadProfile       builderWorkloadProfile
	Placement             builderJobPlacement
	Logger                *log.Logger
}

func (i *Importer) ImportGitHubBuildpacks(ctx context.Context, req GitHubBuildpacksImportRequest) (GitHubImportResult, error) {
	if strings.TrimSpace(req.RegistryPushBase) == "" {
		return GitHubImportResult{}, fmt.Errorf("registry push base is empty")
	}
	repo, err := i.cloneGitHubRepo(ctx, req.RepoURL, req.RepoAuthToken, req.Branch, "github-buildpacks-import-*")
	if err != nil {
		return GitHubImportResult{}, err
	}
	defer releaseClonedRepo(repo)

	return importBuildpacksFromClonedRepo(ctx, repo, req.RepoURL, req.RepoAuthToken, req.SourceDir, req.RegistryPushBase, req.DestinationRegistryPushBase, req.ImageRepository, req.ImageNameSuffix, req.JobLabels, req.PlacementNodeSelector, i.BuilderPolicy, req.Stateful, i.Logger)
}

func importBuildpacksFromClonedRepo(ctx context.Context, repo clonedGitHubRepo, repoURL, repoAuthToken, sourceDir, registryPushBase, destinationRegistryPushBase, imageRepository, imageNameSuffix string, jobLabels, placementNodeSelector map[string]string, builderPolicy BuilderPodPolicy, stateful bool, logger *log.Logger) (GitHubImportResult, error) {
	normalizedSourceDir, err := normalizeRepoSourceDir(repo.RepoDir, sourceDir)
	if err != nil {
		return GitHubImportResult{}, err
	}
	provider, port, exposesPublicService := detectZeroConfigProviderAndPortSignal(repo.RepoDir, normalizedSourceDir)
	detectedStack := detectPrimaryTechStack(repo.RepoDir, normalizedSourceDir)
	sourceOverlayFiles, pythonAnalysis, err := buildPythonOverlayFiles(repo.RepoDir, normalizedSourceDir)
	if err != nil {
		return GitHubImportResult{}, err
	}
	systemOverlayFiles, systemPackages, err := buildBuildpacksSystemPackageOverlayFilesForProvider(repo.RepoDir, normalizedSourceDir, provider)
	if err != nil {
		return GitHubImportResult{}, err
	}
	sourceOverlayFiles = append(sourceOverlayFiles, systemOverlayFiles...)

	imageRef := defaultImportedImageRef(registryPushBase, imageRepository, repo, imageNameSuffix, jobLabels)
	destinationImageRef := importBuilderDestinationImageRef(imageRef, registryPushBase, destinationRegistryPushBase)
	buildReq := buildpacksBuildRequest{
		RepoURL:               repoURL,
		RepoAuthToken:         repoAuthToken,
		Branch:                repo.Branch,
		CommitSHA:             repo.CommitSHA,
		SourceDir:             normalizedSourceDir,
		ImageRef:              imageRef,
		DestinationImageRef:   destinationImageRef,
		SourceOverlayFiles:    sourceOverlayFiles,
		JobLabels:             jobLabels,
		PlacementNodeSelector: placementNodeSelector,
		DetectedProvider:      provider,
		IncludeAptBuildpack:   len(systemPackages.Packages) > 0 || systemPackages.HasExplicitBuildpackApt,
		PodPolicy:             builderPolicy,
		WorkloadProfile: builderWorkloadProfileFor(
			model.AppBuildStrategyBuildpacks,
			stateful,
		),
		Logger: logger,
	}
	buildJobNameValue := buildJobName(dockerfileBuildRequest{
		RepoURL:            buildReq.RepoURL,
		CommitSHA:          buildReq.CommitSHA,
		SourceLabel:        buildReq.SourceLabel,
		ArchiveDownloadURL: buildReq.ArchiveDownloadURL,
		BuildContextDir:    buildReq.SourceDir,
		ImageRef:           buildReq.ImageRef,
		JobLabels:          buildReq.JobLabels,
	})
	if err := buildAndPushBuildpacksImage(ctx, buildReq); err != nil {
		return GitHubImportResult{}, err
	}

	return GitHubImportResult{
		RepoOwner:               repo.RepoOwner,
		RepoName:                repo.RepoName,
		Branch:                  repo.Branch,
		CommitSHA:               repo.CommitSHA,
		CommitCommittedAt:       repo.CommitCommittedAt,
		SourceDir:               normalizeImportedSourceDirValue(normalizedSourceDir),
		BuildStrategy:           model.AppBuildStrategyBuildpacks,
		ImageRef:                imageRef,
		DestinationImageRef:     destinationImageRef,
		BuildJobName:            buildJobNameValue,
		DefaultAppName:          repo.DefaultAppName,
		DetectedPort:            port,
		ExposesPublicService:    exposesPublicService,
		DetectedProvider:        provider,
		DetectedStack:           detectedStack,
		SuggestedEnv:            suggestedBuildpacksEnv(port),
		SuggestedStartupCommand: pythonAnalysis.SuggestedStartCommand,
	}, nil
}

func suggestedBuildpacksEnv(port int) map[string]string {
	if port <= 0 {
		return nil
	}
	return map[string]string{
		"PORT": fmt.Sprintf("%d", port),
	}
}

func buildAndPushBuildpacksImage(ctx context.Context, req buildpacksBuildRequest) error {
	logger := effectiveBuilderLogger(req.Logger)
	namespace, err := currentNamespace()
	if err != nil {
		logger.Printf("builder job namespace resolve failed kind=buildpacks image=%s err=%v", strings.TrimSpace(req.ImageRef), err)
		return err
	}

	jobName := buildJobName(dockerfileBuildRequest{
		RepoURL:            req.RepoURL,
		CommitSHA:          req.CommitSHA,
		SourceLabel:        req.SourceLabel,
		ArchiveDownloadURL: req.ArchiveDownloadURL,
		BuildContextDir:    req.SourceDir,
		ImageRef:           req.ImageRef,
		JobLabels:          req.JobLabels,
	})
	req.PodPolicy = prepareBuilderMemory(ctx, req.PodPolicy, req.WorkloadProfile,
		builderMemoryConfiguration("buildpacks", defaultBuildpacksImage, defaultPackVersion, defaultGitCloneImage, req.BuilderImage, req.RunImage, os.Getenv(buildpacksBuilderImageEnv), os.Getenv(buildpacksRunImageEnv), defaultPaketoBuilderImage, defaultPaketoRunImage, req.SourceDir, req.DetectedProvider, req.SourceOverlayFiles, req.IncludeAptBuildpack))
	ctx = withBuilderEffectivePolicy(ctx, req.PodPolicy, req.WorkloadProfile)
	return runBuilderJobWithRetry(ctx, "buildpacks", jobName, req.ImageRef, logger, func(attemptCtx context.Context, attempt builderJobAttempt) error {
		attemptPolicy, err := builderPodPolicyForJobAttempt(req.PodPolicy, req.WorkloadProfile, attempt)
		if err != nil {
			return err
		}
		logger.Printf("builder job preflight kind=buildpacks stage=delete-existing name=%s namespace=%s image=%s", jobName, namespace, strings.TrimSpace(req.ImageRef))
		if err := deleteBuilderJobIfPresent(attemptCtx, namespace, jobName); err != nil {
			logger.Printf("builder job preflight failed kind=buildpacks stage=delete-existing name=%s namespace=%s image=%s err=%v", jobName, namespace, strings.TrimSpace(req.ImageRef), err)
			return err
		}
		logger.Printf("builder job preflight complete kind=buildpacks stage=delete-existing name=%s namespace=%s image=%s", jobName, namespace, strings.TrimSpace(req.ImageRef))
		logger.Printf("builder job preflight kind=buildpacks stage=reserve-placement name=%s namespace=%s image=%s", jobName, namespace, strings.TrimSpace(req.ImageRef))
		placement, releasePlacement, err := acquireBuilderPlacement(attemptCtx, namespace, jobName, attemptPolicy, req.WorkloadProfile, req.PlacementNodeSelector)
		if err != nil {
			logger.Printf("builder job preflight failed kind=buildpacks stage=reserve-placement name=%s namespace=%s image=%s err=%v", jobName, namespace, strings.TrimSpace(req.ImageRef), err)
			return fmt.Errorf("select builder placement: %w", err)
		}
		defer releasePlacement()

		attemptReq := req
		attemptReq.Placement = placement
		attemptReq.PodPolicy = builderPodPolicyWithAllocatedDemand(attemptPolicy, req.WorkloadProfile, placement.AllocatedDemand)
		attemptReq.PodPolicy.memoryAllocationSource = placement.memoryAllocationSource
		logger.Printf("builder job preflight complete kind=buildpacks stage=reserve-placement name=%s namespace=%s image=%s placement=%s", jobName, namespace, strings.TrimSpace(req.ImageRef), builderPlacementSummary(placement))
		logger.Printf(
			"builder job start kind=buildpacks name=%s namespace=%s image=%s operation=%s app=%s placement=%s",
			jobName,
			namespace,
			strings.TrimSpace(req.ImageRef),
			strings.TrimSpace(req.JobLabels["fugue.pro/operation-id"]),
			strings.TrimSpace(req.JobLabels["fugue.pro/app-id"]),
			builderPlacementSummary(placement),
		)

		jobObject, err := buildBuildpacksJobObject(namespace, jobName, attemptReq)
		if err != nil {
			return err
		}
		if err := placement.verifyReservation(attemptCtx); err != nil {
			return fmt.Errorf("verify builder reservation before submission: %w", err)
		}
		if err := kubectlRun(attemptCtx, jobObject, "-n", namespace, "apply", "-f", "-"); err != nil {
			logger.Printf("builder job apply failed kind=buildpacks name=%s namespace=%s image=%s err=%v", jobName, namespace, strings.TrimSpace(req.ImageRef), err)
			return fmt.Errorf("apply buildpacks job: %w", err)
		}
		logger.Printf("builder job applied kind=buildpacks name=%s namespace=%s image=%s", jobName, namespace, strings.TrimSpace(req.ImageRef))
		if err := waitForBuilderJob(attemptCtx, namespace, jobName, 30*time.Minute); err != nil {
			logger.Printf("builder job failed kind=buildpacks name=%s namespace=%s image=%s err=%v", jobName, namespace, strings.TrimSpace(req.ImageRef), err)
			return withBuilderAttemptFailure(fmt.Errorf("buildpacks job %s: %w", jobName, err), attemptReq.PodPolicy, req.WorkloadProfile)
		}
		logger.Printf("builder job completed kind=buildpacks name=%s namespace=%s image=%s", jobName, namespace, strings.TrimSpace(req.ImageRef))
		return nil
	})
}

func buildBuildpacksJobObject(namespace, jobName string, req buildpacksBuildRequest) (map[string]any, error) {
	destinationImageRef := effectiveDestinationImageRef(req.ImageRef, req.DestinationImageRef)
	builderImage, err := configuredPaketoBuilderImage(req.BuilderImage)
	if err != nil {
		return nil, err
	}
	runImage, err := configuredPaketoRunImage(req.RunImage)
	if err != nil {
		return nil, err
	}
	workingDir := "/workspace/repo"
	if strings.TrimSpace(req.SourceDir) != "" && strings.TrimSpace(req.SourceDir) != "." {
		workingDir += "/" + filepath.ToSlash(strings.TrimSpace(req.SourceDir))
	}

	script := buildpacksJobScript(workingDir, destinationImageRef, builderImage, runImage, req.DetectedProvider, req.IncludeAptBuildpack)
	initContainers := []map[string]any{}
	if strings.TrimSpace(req.ArchiveDownloadURL) != "" {
		initContainers = buildArchiveDownloadInitContainers(req.ArchiveDownloadURL)
	} else {
		initContainers = buildGitCloneInitContainers(req.RepoURL, req.Branch, req.CommitSHA, req.RepoAuthToken)
	}
	sourceOverlayContainer, err := buildSourceOverlayInitContainer(workingDir, req.SourceOverlayFiles)
	if err != nil {
		return nil, err
	}
	if sourceOverlayContainer != nil {
		initContainers = append(initContainers, sourceOverlayContainer)
	}
	jobObject := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      jobName,
			"namespace": namespace,
			"labels": map[string]string{
				"app.kubernetes.io/managed-by": "fugue",
				"app.kubernetes.io/component":  "builder",
			},
		},
		"spec": map[string]any{
			"backoffLimit":            0,
			"ttlSecondsAfterFinished": 3600,
			"template": map[string]any{
				"spec": map[string]any{
					"restartPolicy": "Never",
					"volumes": []map[string]any{
						{
							"name":     "workspace",
							"emptyDir": map[string]any{},
						},
						{
							"name":     "docker-data",
							"emptyDir": map[string]any{},
						},
					},
					"initContainers": initContainers,
					"containers": []map[string]any{
						{
							"name":    "buildpacks",
							"image":   defaultBuildpacksImage,
							"command": []string{"sh", "-lc", script},
							"securityContext": map[string]any{
								"privileged": true,
							},
							"volumeMounts": []map[string]any{
								{"name": "workspace", "mountPath": "/workspace"},
								{"name": "docker-data", "mountPath": "/var/lib/docker"},
							},
						},
					},
				},
			},
		},
	}
	metadata := jobObject["metadata"].(map[string]any)
	metadata["labels"] = mergeBuilderLabels(metadata["labels"].(map[string]string), req.JobLabels)
	podSpec := jobObject["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	applyBuilderPodPolicy(podSpec, req.PodPolicy, req.WorkloadProfile)
	applyBuilderPlacement(podSpec, req.Placement)
	applyBuilderRegistryNetwork(podSpec, destinationImageRef)
	annotateBuilderPod(jobObject, req.PodPolicy, req.Placement)
	return jobObject, nil
}

func configuredPaketoBuilderImage(override string) (string, error) {
	value := strings.TrimSpace(override)
	if value == "" {
		value = strings.TrimSpace(os.Getenv(buildpacksBuilderImageEnv))
	}
	if value == "" {
		value = defaultPaketoBuilderImage
	}
	return validatedBuildpacksImageDigest("builder", value)
}

func configuredPaketoRunImage(override string) (string, error) {
	value := strings.TrimSpace(override)
	if value == "" {
		value = strings.TrimSpace(os.Getenv(buildpacksRunImageEnv))
	}
	if value == "" {
		value = defaultPaketoRunImage
	}
	return validatedBuildpacksImageDigest("run", value)
}

func validatedBuildpacksImageDigest(role, value string) (string, error) {
	if !strings.Contains(value, "@sha256:") {
		return "", fmt.Errorf("Buildpacks %s image must be pinned by sha256 digest", role)
	}
	if _, err := name.NewDigest(value, name.StrictValidation); err != nil {
		return "", fmt.Errorf("Buildpacks %s image is invalid: %w", role, err)
	}
	return value, nil
}

func buildpacksJobScript(workingDir, imageRef, builderImage, runImage, provider string, includeAptBuildpack bool) string {
	registryHost := registryHostFromImageRef(imageRef)
	dockerdInsecureRegistryArg := ""
	if isInsecureRegistryHost(registryHost) {
		if authority := registryAuthorityFromImageRef(imageRef); authority != "" {
			dockerdInsecureRegistryArg = " --insecure-registry " + shellQuoteForOverlay(authority)
		}
	}
	packArgs := []string{
		"build",
		shellQuoteForOverlay(imageRef),
		"--path",
		shellQuoteForOverlay(workingDir),
		"--builder",
		shellQuoteForOverlay(builderImage),
		"--run-image",
		shellQuoteForOverlay(runImage),
		"--publish",
		"--trust-builder",
	}
	if includeAptBuildpack {
		if buildpackRef := paketoLanguageBuildpack(provider); buildpackRef != "" {
			packArgs = append(packArgs,
				"--buildpack", shellQuoteForOverlay(defaultPaketoAptBuildpack),
				"--buildpack", shellQuoteForOverlay(buildpackRef),
			)
		}
	}
	if isInsecureRegistryHost(registryHost) {
		packArgs = append(packArgs, "--insecure-registry", shellQuoteForOverlay(registryHost))
	}
	packArgs = append(packArgs, "--network", shellQuoteForOverlay(defaultBuildpacksContainerNetwork))
	runtimeProbe := buildpacksRuntimeProbeScript(imageRef, provider)
	return fmt.Sprintf(`set -euo pipefail
apk add --no-cache curl tar >/dev/null
export DOCKER_HOST=unix:///var/run/docker.sock
mkdir -p /var/run /workspace/bin
set --
if [ -n "${FUGUE_BUILD_MEMORY_CGROUP:-}" ]; then
  set -- --exec-opt native.cgroupdriver=cgroupfs --cgroup-parent "$FUGUE_BUILD_MEMORY_CGROUP"
fi
dockerd --host="$DOCKER_HOST" --data-root /var/lib/docker%s "$@" >/workspace/dockerd.log 2>&1 &
dockerd_pid=$!
cleanup() {
  kill "$dockerd_pid" >/dev/null 2>&1 || true
  wait "$dockerd_pid" >/dev/null 2>&1 || true
}
trap cleanup EXIT
for _ in $(seq 1 60); do
  if docker info >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
docker info >/dev/null 2>&1
case "$(uname -m)" in
  x86_64|amd64) pack_archive="pack-v%s-linux.tgz" ;;
  aarch64|arm64) pack_archive="pack-v%s-linux-arm64.tgz" ;;
  *) echo "unsupported arch: $(uname -m)" >&2; exit 1 ;;
esac
pack_url="https://github.com/buildpacks/pack/releases/download/v%s/${pack_archive}"
curl -fsSL "$pack_url" -o /tmp/pack.tgz
tar -xzf /tmp/pack.tgz -C /workspace/bin pack
/workspace/bin/pack %s
%s`, dockerdInsecureRegistryArg, defaultPackVersion, defaultPackVersion, defaultPackVersion, strings.Join(packArgs, " "), runtimeProbe)
}

func buildpacksRuntimeProbeScript(imageRef, provider string) string {
	var command []string
	switch strings.TrimSpace(strings.ToLower(provider)) {
	case "nodejs":
		command = []string{"node", "--version"}
	default:
		return ""
	}
	quotedImage := shellQuoteForOverlay(imageRef)
	quotedCommand := make([]string, len(command))
	for index, value := range command {
		quotedCommand[index] = shellQuoteForOverlay(value)
	}
	return fmt.Sprintf(`docker pull %s >/dev/null
timeout 30s docker run --rm --network none --read-only --tmpfs /tmp:rw,noexec,nosuid,nodev,size=16m --cap-drop ALL --security-opt no-new-privileges --pids-limit 64 --memory 256m --cpus 1 --entrypoint /cnb/lifecycle/launcher %s %s
`, quotedImage, quotedImage, strings.Join(quotedCommand, " "))
}

func paketoLanguageBuildpack(provider string) string {
	switch strings.TrimSpace(strings.ToLower(provider)) {
	case "dotnet":
		return "paketo-buildpacks/dotnet-core"
	case "go":
		return "paketo-buildpacks/go"
	case "java":
		return "paketo-buildpacks/java"
	case "nodejs":
		return defaultPaketoNodeJSBuildpack
	case "php":
		return "paketo-buildpacks/php"
	case "python":
		return "paketo-buildpacks/python"
	case "ruby":
		return "paketo-buildpacks/ruby"
	default:
		return ""
	}
}
