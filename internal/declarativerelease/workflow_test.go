package declarativerelease

import (
	"os"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestSourceAuditHasNoProductionAccess(t *testing.T) {
	raw, err := os.ReadFile("../../.github/workflows/daily-audit.yml")
	if err != nil {
		t.Fatal(err)
	}
	var document yaml.Node
	if err := yaml.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	root := document.Content[0]
	on := yamlMappingValue(t, root, "on")
	if got := yamlMappingKeys(t, on); !reflect.DeepEqual(got, []string{"pull_request", "push", "workflow_dispatch"}) {
		t.Fatalf("source audit triggers: %v", got)
	}
	push := yamlMappingValue(t, on, "push")
	if got := yamlMappingKeys(t, push); !reflect.DeepEqual(got, []string{"branches"}) {
		t.Fatalf("source audit push filters: %v", got)
	}
	branches := yamlMappingValue(t, push, "branches")
	if len(branches.Content) != 1 || branches.Content[0].Value != "main" {
		t.Fatal("source audit must test pushes to main")
	}
	if yamlMappingValue(t, on, "workflow_dispatch").Tag != "!!null" {
		t.Fatal("manual source tests must have no workflow inputs")
	}
	if got := yamlMappingKeys(t, yamlMappingValue(t, root, "permissions")); !reflect.DeepEqual(got, []string{"contents"}) ||
		yamlMappingValue(t, yamlMappingValue(t, root, "permissions"), "contents").Value != "read" {
		t.Fatal("daily audit should have only repository read permission")
	}
	jobs := yamlMappingValue(t, root, "jobs")
	if got := yamlMappingKeys(t, jobs); !reflect.DeepEqual(got, []string{"test"}) {
		t.Fatalf("daily audit jobs: %v", got)
	}
	test := yamlMappingValue(t, jobs, "test")
	if got := yamlMappingKeys(t, test); !reflect.DeepEqual(got, []string{"runs-on", "steps", "timeout-minutes"}) ||
		yamlMappingValue(t, test, "runs-on").Value != "ubuntu-latest" ||
		yamlMappingValue(t, test, "timeout-minutes").Value != "45" {
		t.Fatal("daily audit must use only a bounded, hosted test job")
	}
	steps := yamlMappingValue(t, test, "steps")
	if steps.Kind != yaml.SequenceNode || len(steps.Content) != 3 ||
		yamlMappingValue(t, steps.Content[0], "uses").Value != "actions/checkout@9c091bb21b7c1c1d1991bb908d89e4e9dddfe3e0" ||
		yamlMappingValue(t, yamlMappingValue(t, steps.Content[0], "with"), "persist-credentials").Value != "false" ||
		yamlMappingValue(t, steps.Content[1], "uses").Value != "actions/setup-go@924ae3a1cded613372ab5595356fb5720e22ba16" ||
		yamlMappingValue(t, steps.Content[2], "run").Value != "make test-native" {
		t.Fatal("daily audit must run the native source tests without persisting credentials")
	}
	for _, s := range []string{"secrets.", "environment:", "self-hosted", "kubectl", "uses: ./", "deploy-declarative-component", "github.token", "id-token:"} {
		if strings.Contains(string(raw), s) {
			t.Fatalf("daily audit retained production access: %s", s)
		}
	}
}

func TestNativeControlCandidateWorkflowHasNoProductionAuthority(t *testing.T) {
	raw, err := os.ReadFile("../../.github/workflows/build-native-control.yml")
	if err != nil {
		t.Fatal(err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil || len(doc.Content) != 1 {
		t.Fatalf("decode candidate workflow: %v", err)
	}
	root := doc.Content[0]
	if keys := yamlMappingKeys(t, root); !reflect.DeepEqual(keys, []string{"jobs", "name", "on", "permissions"}) {
		t.Fatalf("candidate workflow has unexpected root keys: %v", keys)
	}
	permissions := yamlMappingValue(t, root, "permissions")
	if !reflect.DeepEqual(yamlMappingKeys(t, permissions), []string{"contents"}) || yamlMappingValue(t, permissions, "contents").Value != "read" {
		t.Fatal("candidate workflow must use only contents: read")
	}
	trigger := yamlMappingValue(t, root, "on")
	if !reflect.DeepEqual(yamlMappingKeys(t, trigger), []string{"push"}) {
		t.Fatal("candidate workflow should not accept privileged or scheduled triggers")
	}
	jobs := yamlMappingValue(t, root, "jobs")
	if !reflect.DeepEqual(yamlMappingKeys(t, jobs), []string{"candidate-binaries", "candidate-images", "observer-tests", "release-origin-test", "source-ci-boundary"}) {
		t.Fatal("candidate workflow must contain only the binary build, OCI export, and isolated tests")
	}
	for _, fixture := range []struct {
		job         string
		actions     []string
		buildKeys   []string
		buildChecks []string
	}{
		{"candidate-binaries", []string{"actions/checkout", "actions/setup-go", "", "actions/upload-artifact"},
			[]string{"env", "name", "run"}, []string{"go build -mod=readonly",
				`"$tool" == fugue-api || "$tool" == fugue-release-guardian`,
				`go version -m "$stage/fugue-release-guardian" | grep -F -- '-tags=fugue_native_control'`,
				"bash deploy/capacity-recovery-observer/smoke-test.sh", `sha256sum "${tools[@]}" "${units[@]}" SOURCE_REVISION`}},
		{"candidate-images", []string{"actions/checkout", "actions/setup-go", "", "actions/upload-artifact"},
			[]string{"env", "name", "run"}, []string{"docker buildx build", `--platform "linux/$architecture"`, `.architecture == $architecture`, "--output \"type=oci,dest=$archive\"", "org.opencontainers.image.revision", "sha256sum",
				`"$component" == api || "$component" == release-guardian`, "options=(--target native)",
				`stage-native-source . "$stage/source"`, `--file "$stage/source/Dockerfile.$component"`, `--output "type=oci,dest=$archive" "$stage/source"`}},
		{"observer-tests", []string{"actions/checkout", "actions/setup-go", "", "", "", "", "", "", "", ""},
			[]string{"env", "name", "run"}, []string{"go test -mod=readonly", "./internal/productioncontrol ./cmd/fugue-production-control",
				"TestCapacityRecoveryObserverCutoverRestrictsBothEndpoints", "fugue-capacity-authority-test.json",
				"go test -mod=readonly -tags=fugue_native_control", "TestGetControlPlaneStatusReportsWorkflowForLegacyBuildOnly",
				"fugue-native-control-status-test.json"}},
		{"release-origin-test", []string{"actions/checkout", "azure/setup-helm", "", ""},
			[]string{"name", "run"}, []string{"bash deploy/helm/fugue-release-origin/smoke-test.sh"}},
		{"source-ci-boundary", []string{"actions/checkout", "actions/setup-go", ""},
			[]string{"run"}, []string{"go test -mod=readonly ./cmd/fugue-control-migration", "go run -mod=readonly ./cmd/fugue-control-migration check-source-ci .",
				"^TestNativeControlCandidateWorkflowHasNoProductionAuthority$", "go run -mod=readonly ./cmd/fugue-control-migration verify-native-source ."}},
	} {
		job := yamlMappingValue(t, jobs, fixture.job)
		jobKeys := []string{"runs-on", "steps", "timeout-minutes"}
		if fixture.job == "observer-tests" {
			jobKeys = []string{"runs-on", "services", "steps", "timeout-minutes"}
		}
		if fixture.job == "candidate-images" {
			jobKeys = []string{"runs-on", "steps", "strategy", "timeout-minutes"}
		}
		if !reflect.DeepEqual(yamlMappingKeys(t, job), jobKeys) ||
			yamlMappingValue(t, job, "runs-on").Value != "ubuntu-latest" {
			t.Fatalf("%s must use a GitHub-hosted runner without job-level authority or environment", fixture.job)
		}
		steps := yamlMappingValue(t, job, "steps")
		if steps.Kind != yaml.SequenceNode || len(steps.Content) != len(fixture.actions) {
			t.Fatalf("%s has unexpected build steps", fixture.job)
		}
		for i, action := range fixture.actions {
			step := steps.Content[i]
			if action == "" {
				keys, checks := fixture.buildKeys, fixture.buildChecks
				if fixture.job == "release-origin-test" && i == 3 {
					checks = []string{"bash deploy/helm/fugue-release-rehome-admission/smoke-test.sh"}
				}
				if fixture.job == "observer-tests" {
					switch i {
					case 3:
						keys = []string{"name", "run"}
						checks = []string{"go test -mod=readonly", "ObserveParticipationRecovery", "./internal/releaseguardian/participation"}
					case 4:
						keys = []string{"name", "run"}
						checks = []string{"go test -mod=readonly -tags=fugue_native_control", "NativeGuardianImageRejectsLegacyCanary",
							"DedicatedNativeGuardianDeclinesLegacyAuthorityRuntime", "NativeExecutorImageRequiresLaunchBinding",
							"./cmd/fugue-release-guardian ./cmd/fugue-declarative-release"}
					case 5:
						keys = []string{"name", "run"}
						checks = []string{"go test -mod=readonly", "^TestRegistryRehomeApprovalReadyDraft$", "^TestRegistryRehomeBackup", "^TestWorkloadMemoryShadow", "./internal/releaseguardian",
							"^Test(LegacyKubeCredential|DeploymentFreeze)", "./cmd/fugue-production-control"}
					case 6:
						checks = []string{`docker exec "$POSTGRES_FIXTURE" psql -X -U postgres -d fugue_test`,
							"CREATE DATABASE fugue_test_control", "go test -mod=readonly", "^TestPostgresJournalReplayAndAtomicAudit$",
							"./internal/productioncontrol", `.Action == "pass" and .Test == "TestPostgresJournalReplayAndAtomicAudit"`}
					case 7:
						checks = []string{`docker exec "$POSTGRES_FIXTURE" psql -X -U postgres -d fugue_test`,
							"CREATE DATABASE fugue_test_rehome_standby", "go test -mod=readonly", "^TestRegistryRehomeStandby",
							"./cmd/fugue-release-guardian", `.Action == "pass" and .Test == "TestRegistryRehomeStandbyPostgresReader"`}
					case 8:
						keys = []string{"name", "run"}
						checks = []string{"sha512sum --check --strict", "envtest-v1.33.0-linux-amd64.tar.gz",
							"docker run --rm -i --network none", "target=/fixture,readonly", "/sys/class/net", "/proc/net/route",
							"export FUGUE_TEST_ENVTEST_ASSETS", "CREATE DATABASE fugue_test_rehome_dispatch", "CREATE DATABASE fugue_test_rehome_no_write",
							"CREATE DATABASE fugue_test_rehome_permissions", "export FUGUE_TEST_REHOME_PERMISSIONS_DATABASE_URL",
							"CREATE DATABASE fugue_test_rehome_backup_worker", "export FUGUE_TEST_REHOME_BACKUP_WORKER_DATABASE_URL",
							"export FUGUE_TEST_REHOME_BACKUP_OBSERVATION_SQL=/fixture/backup_execution_observation.sql",
							"go test -mod=readonly -c", "/fixture/releaseguardian.test -test.v=test2json", "TestDeploymentCutoverAdmissionAtProvider",
							"TestRegistryRehomeKubernetes(FenceAtProvider|DispatchWithJournal|DispatchWithStaticPermissions|DispatchStandaloneBackupWorker|LeaderLeaseAtProvider|NoWriteSettlement|CompanionFreezeAtProvider)",
							"TestRegistryRehomeKubernetes{FenceAtProvider,DispatchWithJournal,DispatchWithStaticPermissions,DispatchStandaloneBackupWorker,LeaderLeaseAtProvider,NoWriteSettlement,CompanionFreezeAtProvider}",
							`.Action == "pass" and .Test == $test`}
					case 9:
						checks = []string{`docker exec "$POSTGRES_FIXTURE" psql -X -U postgres -d fugue_test`,
							"CREATE DATABASE fugue_test_import_fence", "go test -mod=readonly", "^TestAppDatabaseImportActivationPostgres$", "./internal/dbimportworker"}
					}
				}
				if !reflect.DeepEqual(yamlMappingKeys(t, step), keys) {
					t.Fatalf("%s has unexpected build step keys", fixture.job)
				}
				for _, check := range checks {
					if !strings.Contains(yamlMappingValue(t, step, "run").Value, check) {
						t.Fatalf("%s omits %s", fixture.job, check)
					}
				}
				continue
			}
			ref := yamlMappingValue(t, step, "uses").Value
			if !regexp.MustCompile("^" + regexp.QuoteMeta(action) + "@[0-9a-f]{40}$").MatchString(ref) {
				t.Fatalf("%s step %d must use pinned %s", fixture.job, i, action)
			}
		}
		checkout := yamlMappingValue(t, steps.Content[0], "with")
		if !reflect.DeepEqual(yamlMappingKeys(t, checkout), []string{"persist-credentials"}) ||
			yamlMappingValue(t, checkout, "persist-credentials").Value != "false" {
			t.Fatalf("%s checkout must not retain credentials", fixture.job)
		}
	}
	assertNativeCandidateImagesCoverDockerfiles(t, yamlMappingValue(t, jobs, "candidate-images"))
	observer := yamlMappingValue(t, jobs, "observer-tests")
	services := yamlMappingValue(t, observer, "services")
	if !reflect.DeepEqual(yamlMappingKeys(t, services), []string{"postgres"}) {
		t.Fatal("observer tests must use one disposable PostgreSQL service")
	}
	postgres := yamlMappingValue(t, services, "postgres")
	if !reflect.DeepEqual(yamlMappingKeys(t, postgres), []string{"env", "image", "options", "ports"}) ||
		yamlMappingValue(t, postgres, "image").Value != "postgres:18" ||
		yamlMappingValue(t, postgres, "options").Value != "--health-cmd \"pg_isready -U postgres\" --health-interval 5s --health-timeout 5s --health-retries 8" {
		t.Fatal("observer tests must use an isolated PostgreSQL fixture")
	}
	ports := yamlMappingValue(t, postgres, "ports")
	if ports.Kind != yaml.SequenceNode || len(ports.Content) != 1 || ports.Content[0].Value != "5432/tcp" {
		t.Fatal("observer tests must connect to the assigned fixture port")
	}
	pgEnv := yamlMappingValue(t, postgres, "env")
	if !reflect.DeepEqual(yamlMappingKeys(t, pgEnv), []string{"POSTGRES_DB", "POSTGRES_PASSWORD"}) ||
		yamlMappingValue(t, pgEnv, "POSTGRES_DB").Value != "fugue_test" ||
		yamlMappingValue(t, pgEnv, "POSTGRES_PASSWORD").Value != "fugue-ci-fixture" {
		t.Fatal("observer tests must use only the fixture credentials")
	}
	observerSteps := yamlMappingValue(t, observer, "steps").Content
	observerEnv := yamlMappingValue(t, observerSteps[2], "env")
	if !reflect.DeepEqual(yamlMappingKeys(t, observerEnv), []string{"FUGUE_STORE_TEST_POSTGRES"}) ||
		yamlMappingValue(t, observerEnv, "FUGUE_STORE_TEST_POSTGRES").Value !=
			"postgres://postgres:fugue-ci-fixture@127.0.0.1:${{ job.services.postgres.ports[5432] }}/fugue_test?sslmode=disable" {
		t.Fatal("observer tests must use the loopback-only fixture DSN")
	}
	for _, fixture := range []struct {
		step      int
		variables []string
		databases []string
	}{
		{6, []string{"FUGUE_TEST_PRODUCTION_CONTROL_DATABASE_URL"}, []string{"fugue_test_control"}},
		{7, []string{"FUGUE_TEST_REHOME_STANDBY_DATABASE_URL"}, []string{"fugue_test_rehome_standby"}},
		{9, []string{"FUGUE_IMPORT_FENCE_TEST_DATABASE_URL"}, []string{"fugue_test_import_fence"}},
	} {
		env := yamlMappingValue(t, observerSteps[fixture.step], "env")
		if !reflect.DeepEqual(yamlMappingKeys(t, env), append(fixture.variables, "POSTGRES_FIXTURE")) ||
			yamlMappingValue(t, env, "POSTGRES_FIXTURE").Value != "${{ job.services.postgres.id }}" {
			t.Fatalf("observer step %d must use only the job's disposable PostgreSQL container", fixture.step)
		}
		for i, variable := range fixture.variables {
			dsn := "postgresql://postgres:fugue-ci-fixture@127.0.0.1:${{ job.services.postgres.ports[5432] }}/" + fixture.databases[i] + "?sslmode=disable"
			if yamlMappingValue(t, env, variable).Value != dsn {
				t.Fatalf("%s must use its own loopback-only fixture database", variable)
			}
		}
	}
	for _, forbidden := range []string{"secrets.", "github.token", "id-token:", "self-hosted", "kubectl", "ghcr.io", "--push", "type=registry", "docker push", "deploy-declarative-component"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("candidate workflow crosses the production boundary: %s", forbidden)
		}
	}
}

func assertNativeCandidateImagesCoverDockerfiles(t *testing.T, job *yaml.Node) {
	t.Helper()
	strategy := yamlMappingValue(t, job, "strategy")
	matrix := yamlMappingValue(t, strategy, "matrix")
	if !reflect.DeepEqual(yamlMappingKeys(t, strategy), []string{"fail-fast", "matrix"}) ||
		!reflect.DeepEqual(yamlMappingKeys(t, matrix), []string{"include"}) {
		t.Fatal("candidate images must use explicit build-only archive groups")
	}
	groups := yamlMappingValue(t, matrix, "include")
	if groups.Kind != yaml.SequenceNode || len(groups.Content) == 0 {
		t.Fatal("candidate image archive groups are unavailable")
	}
	files, err := os.ReadDir("../..")
	if err != nil {
		t.Fatal(err)
	}
	required := map[string]bool{"arm64/Dockerfile.postgres-baked-manager": true}
	for _, file := range files {
		if strings.HasPrefix(file.Name(), "Dockerfile.") {
			if !file.Type().IsRegular() {
				t.Fatalf("candidate Dockerfile must be a regular file: %s", file.Name())
			}
			required["amd64/"+file.Name()] = true
		}
	}
	archiveName := regexp.MustCompile(`^native-[a-z-]+-linux-(amd64|arm64)-oci$`)
	artifacts := make(map[string]bool)
	for _, group := range groups.Content {
		if !reflect.DeepEqual(yamlMappingKeys(t, group), []string{"architecture", "artifact", "components"}) {
			t.Fatal("unexpected archive group input")
		}
		architecture := yamlMappingValue(t, group, "architecture").Value
		artifact := yamlMappingValue(t, group, "artifact").Value
		components := strings.Fields(yamlMappingValue(t, group, "components").Value)
		if !archiveName.MatchString(artifact) || !strings.HasSuffix(artifact, "-linux-"+architecture+"-oci") ||
			artifacts[artifact] || len(components) == 0 {
			t.Fatalf("archive group has a duplicate or invalid name or no images: %q", artifact)
		}
		artifacts[artifact] = true
		for _, component := range components {
			target := architecture + "/Dockerfile." + component
			if !required[target] {
				t.Fatalf("candidate archive repeats or names an unknown build target: %s", target)
			}
			delete(required, target)
		}
	}
	if len(required) != 0 {
		t.Fatalf("missing candidate builds for Dockerfiles: %v", required)
	}
	steps := yamlMappingValue(t, job, "steps").Content
	env := yamlMappingValue(t, steps[2], "env")
	upload := yamlMappingValue(t, steps[3], "with")
	if !reflect.DeepEqual(yamlMappingKeys(t, env), []string{"FUGUE_CANDIDATE_ARCHITECTURE", "FUGUE_CANDIDATE_COMPONENTS"}) ||
		yamlMappingValue(t, env, "FUGUE_CANDIDATE_ARCHITECTURE").Value != "${{ matrix.architecture }}" ||
		yamlMappingValue(t, env, "FUGUE_CANDIDATE_COMPONENTS").Value != "${{ matrix.components }}" ||
		yamlMappingValue(t, upload, "name").Value != "${{ matrix.artifact }}" {
		t.Fatal("candidate image build and upload must use the same reviewed archive group")
	}
	const artifactDir = "${{ env.FUGUE_CANDIDATE_IMAGE_DIRECTORY }}/"
	wantPaths := []string{artifactDir + "*.oci.tar", artifactDir + "OCI_DIGESTS.tsv",
		artifactDir + "SHA256SUMS", artifactDir + "SOURCE_REVISION"}
	if paths := strings.Split(strings.TrimSpace(yamlMappingValue(t, upload, "path").Value), "\n"); !reflect.DeepEqual(paths, wantPaths) {
		t.Fatalf("candidate upload must contain only OCI archives and their metadata: %v", paths)
	}
}

func yamlMappingValue(t *testing.T, mapping *yaml.Node, key string) *yaml.Node {
	t.Helper()
	if mapping == nil || mapping.Kind != yaml.MappingNode {
		t.Fatalf("YAML value for %q is not a mapping", key)
	}
	for index := 0; index+1 < len(mapping.Content); index += 2 {
		if mapping.Content[index].Value == key {
			return mapping.Content[index+1]
		}
	}
	t.Fatalf("YAML mapping has no key %q", key)
	return nil
}

func yamlMappingKeys(t *testing.T, mapping *yaml.Node) []string {
	t.Helper()
	if mapping == nil || mapping.Kind != yaml.MappingNode {
		t.Fatal("YAML value is not a mapping")
	}
	keys := make([]string, 0, len(mapping.Content)/2)
	for index := 0; index+1 < len(mapping.Content); index += 2 {
		keys = append(keys, mapping.Content[index].Value)
	}
	sort.Strings(keys)
	return keys
}
