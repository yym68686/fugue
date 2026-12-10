package sourceimport

import (
	"fugue/internal/testkit"
	"reflect"
	"strings"
	"testing"
)

func TestBuilderWorkloadProfileForDockerfileIsHeavy(t *testing.T) {
	t.Parallel()
	testkit.Equal(t, builderWorkloadProfileFor("dockerfile", true), builderWorkloadProfileHeavy)
	testkit.Equal(t, builderWorkloadProfileFor("dockerfile", false), builderWorkloadProfileHeavy)
}

func TestDefaultBuilderPodPolicyWaitsForQueuedCapacity(t *testing.T) {
	t.Parallel()
	testkit.Equal(t, defaultBuilderPodPolicy().SelectionTimeoutSeconds, 600, "expected default builder selection timeout 600s, got")
}

func TestBuilderPodPolicyUsesStrictActualOOMFloor(t *testing.T) {
	t.Parallel()
	policy := defaultBuilderPodPolicy()
	for _, tc := range []struct {
		failed string
		want   string
	}{{failed: "5Gi", want: "5121Mi"}, {failed: "7800Mi", want: "7801Mi"}, {failed: "12Gi", want: "12289Mi"}} {
		got, err := builderPolicyAfterOOM(policy, builderWorkloadProfileHeavy, parseBuilderBytes(tc.failed))
		testkit.Requiref(t, !(err != nil || got.HeavyMemoryMinimum != tc.want), "failed=%s: minimum=%s err=%v", tc.failed, got.HeavyMemoryMinimum, err)
	}
}

func TestBuilderPodPolicyEscalatesHeavyEphemeralAfterEviction(t *testing.T) {
	t.Parallel()
	policy := defaultBuilderPodPolicy()
	for _, tc := range []struct {
		ephemeralRetries int
		want             string
	}{{ephemeralRetries: 0, want: "8Gi"}, {ephemeralRetries: 1, want: "12Gi"}, {ephemeralRetries: 2, want: "16Gi"}, {ephemeralRetries: 3, want: "24Gi"}} {
		got := builderPodPolicyForRetryCounts(policy, builderWorkloadProfileHeavy, 0, tc.ephemeralRetries)
		testkit.Equal(t, got.Heavy.Resources.Limits["ephemeral-storage"], tc.want)
		if tc.ephemeralRetries > 0 {
			testkit.Equal(t, got.Heavy.Resources.Requests["ephemeral-storage"], tc.want)
			testkit.Requiref(t, got.Heavy.WorkspaceSizeLimit == tc.want, "ephemeral retries=%d: expected workspace sizeLimit %s, got %s", tc.ephemeralRetries, tc.want, got.Heavy.WorkspaceSizeLimit)
			testkit.Requiref(t, got.Heavy.DockerDataSizeLimit == tc.want, "ephemeral retries=%d: expected docker-data sizeLimit %s, got %s", tc.ephemeralRetries, tc.want, got.Heavy.DockerDataSizeLimit)
		}
	}
}

func TestBuilderPodPolicyRejectsOOMFloorAtCeiling(t *testing.T) {
	t.Parallel()
	policy := builderPodPolicyWithMemoryCeiling(defaultBuilderPodPolicy(), 10*1024*1024*1024)
	testkit.WantErr(t, testkit.Err(builderPolicyAfterOOM(policy, builderWorkloadProfileHeavy, 10<<30)), "unchanged ceiling admitted")
}

func TestBuilderPodPolicyCapsEphemeralGrowthAtTenantCeiling(t *testing.T) {
	t.Parallel()
	policy := defaultBuilderPodPolicy()
	policy.HeavyEphemeralLimitCeiling = formatBuilderStorageBytes(14 * 1024 * 1024 * 1024)
	got := builderPodPolicyForRetryCounts(policy, builderWorkloadProfileHeavy, 0, 2)
	testkit.Equal(t, got.Heavy.Resources.Limits["ephemeral-storage"], "14Gi")
	testkit.Equal(t, got.Heavy.Resources.Requests["ephemeral-storage"], "14Gi")
}

func TestBuilderPodPolicyStopsWhenTenantCeilingCannotGrow(t *testing.T) {
	t.Parallel()
	policy := builderPodPolicyWithMemoryCeiling(defaultBuilderPodPolicy(), DefaultBuilderHeavyMemoryLimitBytes())
	testkit.WantErr(t, testkit.Err(builderPodPolicyForJobAttempt(policy, builderWorkloadProfileHeavy, builderJobAttempt{Number: 2, OOMRetryCount: 1, MinimumMemoryBytes: DefaultBuilderHeavyMemoryLimitBytes() + 1<<20})), "expected builder OOM retry to stop when the tenant ceiling cannot grow")
}

func TestBuilderPodPolicyStopsWhenEphemeralCeilingCannotGrow(t *testing.T) {
	t.Parallel()
	policy := defaultBuilderPodPolicy()
	policy.HeavyEphemeralLimitCeiling = formatBuilderStorageBytes(DefaultBuilderHeavyEphemeralLimitBytes())
	testkit.WantErr(t, testkit.Err(builderPodPolicyForJobAttempt(policy, builderWorkloadProfileHeavy, builderJobAttempt{Number: 2, EphemeralRetryCount: 1})), "expected builder ephemeral retry to stop when the tenant ceiling cannot grow")
}

func TestBuildKanikoJobObjectAppliesLightBuilderPolicyForArchive(t *testing.T) {
	t.Parallel()
	jobObject := testkit.Must(buildKanikoJobObject("fugue-system", "build-demo", dockerfileBuildRequest{ArchiveDownloadURL: "https://example.com/archive.tar.gz", DockerfilePath: "Dockerfile", BuildContextDir: ".", ImageRef: "10.128.0.2:30500/fugue-apps/demo:git-abc123", WorkloadProfile: builderWorkloadProfileLight}))(t)
	podSpec := jobObject["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	if _, ok := podSpec["affinity"]; ok {
		t.Fatalf("expected light builder job to avoid large-node affinity")
	}
	workspace := builderEmptyDirVolume(t, podSpec, "workspace")
	testkit.Equal(t, workspace["sizeLimit"], "2Gi")
	container := podSpec["containers"].([]map[string]any)[0]
	requests := builderResourceValues(t, container, "requests")
	testkit.Equal(t, requests["ephemeral-storage"], "1Gi")
	initContainer := podSpec["initContainers"].([]map[string]any)[0]
	limits := builderResourceValues(t, initContainer, "limits")
	testkit.Equal(t, limits["memory"], "2Gi")
}

func TestBuildBuildpacksJobObjectAppliesHeavyBuilderPolicy(t *testing.T) {
	t.Parallel()
	jobObject := testkit.Must(buildBuildpacksJobObject("fugue-system", "build-demo", buildpacksBuildRequest{ArchiveDownloadURL: "https://example.com/archive.tar.gz", SourceDir: ".", ImageRef: "10.128.0.2:30500/fugue-apps/demo:git-abc123", WorkloadProfile: builderWorkloadProfileHeavy}))(t)
	podSpec := jobObject["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	if _, ok := podSpec["affinity"]; ok {
		t.Fatalf("expected heavy builder policy to avoid generic node affinity")
	}
	workspace := builderEmptyDirVolume(t, podSpec, "workspace")
	testkit.Equal(t, workspace["sizeLimit"], "4Gi")
	dockerData := builderEmptyDirVolume(t, podSpec, "docker-data")
	testkit.Equal(t, dockerData["sizeLimit"], "8Gi")
	container := podSpec["containers"].([]map[string]any)[0]
	requests := builderResourceValues(t, container, "requests")
	testkit.Equal(t, requests["cpu"], "250m")
	testkit.Equal(t, requests["memory"], "512Mi")
	initContainer := podSpec["initContainers"].([]map[string]any)[0]
	limits := builderResourceValues(t, initContainer, "limits")
	testkit.Equal(t, limits["ephemeral-storage"], "8Gi")
}

func TestBuildBuildpacksJobObjectInjectsSourceOverlayBeforeBuild(t *testing.T) {
	t.Parallel()
	jobObject := testkit.Must(buildBuildpacksJobObject("fugue-system", "build-demo", buildpacksBuildRequest{ArchiveDownloadURL: "https://example.com/archive.tar.gz", SourceDir: ".", ImageRef: "10.128.0.2:30500/fugue-apps/demo:git-abc123", SourceOverlayFiles: []sourceOverlayFile{{RelativePath: "requirements.txt", Content: "fastapi\n", OnlyIfMissing: true}}, WorkloadProfile: builderWorkloadProfileHeavy}))(t)
	podSpec := jobObject["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	initContainers := podSpec["initContainers"].([]map[string]any)
	testkit.Requiref(t, len(initContainers) == 2, "expected download and overlay init containers, got %d", len(initContainers))
	testkit.Equal(t, initContainers[1]["name"], "source-overlay")
	command := initContainers[1]["args"].([]string)
	testkit.Requiref(t, strings.Contains(command[2], "requirements.txt"), "expected overlay command to mention requirements.txt, got %q", command[2])
}

func TestBuildBuildpacksJobObjectUsesHostNetworkForPackBuild(t *testing.T) {
	t.Parallel()
	jobObject := testkit.Must(buildBuildpacksJobObject("fugue-system", "build-demo", buildpacksBuildRequest{ArchiveDownloadURL: "https://example.com/archive.tar.gz", SourceDir: ".", ImageRef: "10.128.0.2:30500/fugue-apps/demo:git-abc123", WorkloadProfile: builderWorkloadProfileHeavy}))(t)
	podSpec := jobObject["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	container := podSpec["containers"].([]map[string]any)[0]
	command := container["args"].([]string)
	testkit.Requiref(t, !(!strings.Contains(command[2], "--network") || !strings.Contains(command[2], defaultBuildpacksContainerNetwork)), "expected pack build command to use host network, got %q", command[2])
}

func TestBuildBuildpacksJobPinsBuilderAndProbesNodeRuntime(t *testing.T) {
	t.Parallel()
	jobObject := testkit.Must(buildBuildpacksJobObject("fugue-system", "build-demo", buildpacksBuildRequest{ImageRef: "10.128.0.2:30500/fugue-apps/demo:git-abc123", DetectedProvider: "nodejs", IncludeAptBuildpack: true, WorkloadProfile: builderWorkloadProfileLight}))(t)
	podSpec := jobObject["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	command := podSpec["containers"].([]map[string]any)[0]["command"].([]string)[2]
	testkit.ContainsAll(t, command, defaultPaketoBuilderImage, defaultPaketoRunImage, defaultPaketoAptBuildpack, defaultPaketoNodeJSBuildpack, "dockerd --host=\"$DOCKER_HOST\" --data-root /var/lib/docker --insecure-registry '10.128.0.2:30500'", "docker run --rm --network none --read-only", "--entrypoint /cnb/lifecycle/launcher", "'node' '--version'")
	testkit.Requiref(t, !strings.Contains(command, "builder-jammy-base:latest"), "Buildpacks command uses a floating builder: %s", command)
}

func TestBuildBuildpacksJobDoesNotRelaxDockerDaemonForSecureRegistry(t *testing.T) {
	t.Parallel()
	jobObject := testkit.Must(buildBuildpacksJobObject("fugue-system", "build-demo", buildpacksBuildRequest{ImageRef: "registry.example/tenant/app:v1", DetectedProvider: "nodejs"}))(t)
	podSpec := jobObject["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	command := podSpec["containers"].([]map[string]any)[0]["command"].([]string)[2]
	dockerdLine := strings.SplitN(strings.SplitN(command, "dockerd ", 2)[1], "\n", 2)[0]
	testkit.Requiref(t, !strings.Contains(dockerdLine, "--insecure-registry"), "secure registry unexpectedly relaxed in Docker daemon: %s", dockerdLine)
}

func TestBuildBuildpacksJobRejectsFloatingBuilderOverride(t *testing.T) {
	t.Parallel()
	_, err := buildBuildpacksJobObject("fugue-system", "build-demo", buildpacksBuildRequest{ImageRef: "registry.example/demo:v1", BuilderImage: "docker.io/paketobuildpacks/builder-jammy-base:latest"})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "pinned by sha256 digest")), "floating builder override was accepted: %v", err)
}

func TestBuildBuildpacksJobRejectsFloatingRunImageOverride(t *testing.T) {
	t.Parallel()
	_, err := buildBuildpacksJobObject("fugue-system", "build-demo", buildpacksBuildRequest{ImageRef: "registry.example/demo:v1", RunImage: "docker.io/paketobuildpacks/run-jammy-base:latest"})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "pinned by sha256 digest")), "floating run image override was accepted: %v", err)
}

func TestBuildBuildpacksJobObjectAddsAptAndLanguageBuildpacksWhenRequested(t *testing.T) {
	t.Parallel()
	jobObject := testkit.Must(buildBuildpacksJobObject("fugue-system", "build-demo", buildpacksBuildRequest{ArchiveDownloadURL: "https://example.com/archive.tar.gz", SourceDir: ".", ImageRef: "10.128.0.2:30500/fugue-apps/demo:git-abc123", DetectedProvider: "python", IncludeAptBuildpack: true, WorkloadProfile: builderWorkloadProfileHeavy}))(t)
	podSpec := jobObject["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	container := podSpec["containers"].([]map[string]any)[0]
	command := container["args"].([]string)
	testkit.Requiref(t, strings.Contains(command[2], defaultPaketoAptBuildpack), "expected pack build command to include apt buildpack, got %q", command[2])
	testkit.Requiref(t, strings.Contains(command[2], "paketo-buildpacks/python"), "expected pack build command to include python buildpack, got %q", command[2])
}

func TestBuildNixpacksJobObjectUsesCompatibleShellOptions(t *testing.T) {
	t.Parallel()
	jobObject := testkit.Must(buildNixpacksJobObject("fugue-system", "build-demo", nixpacksBuildRequest{ArchiveDownloadURL: "https://example.com/archive.tar.gz", SourceDir: ".", ImageRef: "10.128.0.2:30500/fugue-apps/demo:git-abc123", WorkloadProfile: builderWorkloadProfileLight}))(t)
	podSpec := jobObject["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	initContainers := podSpec["initContainers"].([]map[string]any)
	command := initContainers[len(initContainers)-1]["command"].([]string)
	testkit.Requiref(t, !(strings.Contains(command[2], "pipefail")), "expected nixpacks init script to avoid pipefail, got %q", command[2])
}

func TestBuildNixpacksJobObjectPassesInferredSystemPackages(t *testing.T) {
	t.Parallel()
	jobObject := testkit.Must(buildNixpacksJobObject("fugue-system", "build-demo", nixpacksBuildRequest{ArchiveDownloadURL: "https://example.com/archive.tar.gz", SourceDir: ".", ImageRef: "10.128.0.2:30500/fugue-apps/demo:git-abc123", SystemPackages: []string{"ffmpeg", "git"}, WorkloadProfile: builderWorkloadProfileLight}))(t)
	podSpec := jobObject["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	initContainers := podSpec["initContainers"].([]map[string]any)
	command := initContainers[len(initContainers)-1]["command"].([]string)
	testkit.Requiref(t, strings.Contains(command[2], "--apt 'ffmpeg' 'git'"), "expected nixpacks command to include inferred apt packages, got %q", command[2])
}

func TestBuildKanikoJobObjectAppliesBuilderTolerationsForArchive(t *testing.T) {
	t.Parallel()
	jobObject := testkit.Must(buildKanikoJobObject("fugue-system", "build-demo", dockerfileBuildRequest{ArchiveDownloadURL: "https://example.com/archive.tar.gz", DockerfilePath: "Dockerfile", BuildContextDir: ".", ImageRef: "10.128.0.2:30500/fugue-apps/demo:git-abc123", PodPolicy: BuilderPodPolicy{Tolerations: []BuilderToleration{{Key: "dedicated", Operator: "Equal", Value: "builders", Effect: "NoSchedule"}}}, WorkloadProfile: builderWorkloadProfileLight}))(t)
	podSpec := jobObject["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	tolerations, ok := podSpec["tolerations"].([]map[string]any)
	testkit.Requiref(t, ok, "expected pod tolerations to be present")
	expected := []map[string]any{{"key": "dedicated", "operator": "Equal", "value": "builders", "effect": "NoSchedule"}}
	testkit.Requiref(t, reflect.DeepEqual(tolerations, expected), "expected tolerations %v, got %v", expected, tolerations)
}

func TestGeneratedBuilderJobsPushToNodeLocalRegistryWhenConfigured(t *testing.T) {
	t.Setenv("FUGUE_BUILDER_REGISTRY_PUSH_BASE", "127.0.0.1:5000")
	const registryPushBase = "fugue-fugue-registry.fugue-system.svc.cluster.local:5000"
	const managedRef = registryPushBase + "/fugue-apps/demo:git-abc123"
	destinationRef := builderDestinationImageRef(managedRef, registryPushBase)
	t.Run("buildpacks", func(t *testing.T) {
		jobObject := testkit.Must(buildBuildpacksJobObject("fugue-system", "build-demo", buildpacksBuildRequest{ArchiveDownloadURL: "https://example.com/archive.tar.gz", SourceDir: ".", ImageRef: managedRef, DestinationImageRef: destinationRef, WorkloadProfile: builderWorkloadProfileHeavy}))(t)
		podSpec := jobObject["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
		testkit.Equal(t, podSpec["hostNetwork"], true)
		testkit.Equal(t, podSpec["dnsPolicy"], "ClusterFirstWithHostNet")
		container := podSpec["containers"].([]map[string]any)[0]
		command := container["args"].([]string)
		testkit.Requiref(t, strings.Contains(command[2], "127.0.0.1:5000/fugue-apps/demo:git-abc123"), "expected buildpacks destination to use node-local registry, got %q", command[2])
	})
	t.Run("nixpacks", func(t *testing.T) {
		jobObject := testkit.Must(buildNixpacksJobObject("fugue-system", "build-demo", nixpacksBuildRequest{ArchiveDownloadURL: "https://example.com/archive.tar.gz", SourceDir: ".", ImageRef: managedRef, DestinationImageRef: destinationRef, WorkloadProfile: builderWorkloadProfileLight}))(t)
		podSpec := jobObject["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
		testkit.Equal(t, podSpec["hostNetwork"], true)
		testkit.Equal(t, podSpec["dnsPolicy"], "ClusterFirstWithHostNet")
		container := podSpec["containers"].([]map[string]any)[0]
		args := container["args"].([]string)
		testkit.Requiref(t, strings.Contains(strings.Join(args, " "), "--destination=127.0.0.1:5000/fugue-apps/demo:git-abc123"), "expected nixpacks destination to use node-local registry, got args: %v", args)
	})
}

func builderEmptyDirVolume(t *testing.T, podSpec map[string]any, name string) map[string]any {
	t.Helper()
	volumes, ok := podSpec["volumes"].([]map[string]any)
	testkit.Requiref(t, ok, "pod spec is missing volumes")
	for _, volume := range volumes {
		if volume["name"] == name {
			emptyDir, ok := volume["emptyDir"].(map[string]any)
			testkit.Requiref(t, ok, "volume %q is missing emptyDir", name)
			return emptyDir
		}
	}
	t.Fatalf("volume %q not found", name)
	return nil
}

func builderResourceValues(t *testing.T, container map[string]any, key string) map[string]string {
	t.Helper()
	resources, ok := container["resources"].(map[string]any)
	testkit.Requiref(t, ok, "container is missing resources")
	values, ok := resources[key].(map[string]string)
	testkit.Requiref(t, ok, "resources[%q] is missing or has unexpected type", key)
	return values
}
