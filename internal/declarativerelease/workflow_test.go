package declarativerelease

import (
	"fugue/internal/testkit"
	"gopkg.in/yaml.v3"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
)

func TestAPIDeploymentHasGuardianRecoveryBudget(t *testing.T) {
	raw, err := os.ReadFile("../../.github/workflows/ci.yml")
	mustNoErr(t, err)
	var document yaml.Node
	mustNoErr(t, yaml.Unmarshal(raw, &document))
	jobs := yamlMappingValue(t, document.Content[0], "jobs")
	job := yamlMappingValue(t, jobs, "deploy_api")
	minutes, err := strconv.Atoi(yamlMappingValue(t, job, "timeout-minutes").Value)
	testkit.Requiref(t, !(err != nil || minutes < 45), "API deployment must leave time for Guardian recovery, worker continuity checks, and receipt upload; got timeout=%d err=%v", minutes, err)
	encoded := testkit.Must(yaml.Marshal(job))(t)
	testkit.Require(t, strings.Contains(string(encoded), "deploy-declarative-component"), "API release bypasses the standard declarative component workflow")
}

func TestControllerReleaseSynchronizesManagedAppSchemaBeforeRollout(t *testing.T) {
	raw := testkit.Must(os.ReadFile("../../.github/workflows/ci.yml"))(t)
	var document yaml.Node
	mustNoErr(t, yaml.Unmarshal(raw, &document))
	job := yamlMappingValue(t, yamlMappingValue(t, document.Content[0], "jobs"), "deploy_controller")
	steps := yamlMappingValue(t, job, "steps")
	syncIndex, rolloutIndex := -1, -1
	for index, step := range steps.Content {
		encoded := testkit.Must(yaml.Marshal(step))(t)
		source := string(encoded)
		if strings.Contains(source, "bash scripts/sync_managed_app_crd.sh") {
			syncIndex = index
			testkit.ContainsAll(t, source, "set -euo pipefail", "git diff --exit-code HEAD origin/main", "scripts/validate_managed_app_crd_transition.py", "python3 scripts/test_validate_managed_app_crd_transition.py")
			testkit.Require(t, !(strings.Contains(source, "continue-on-error") || strings.Contains(source, "|| true")), "schema synchronization failure must block rollout")
		}
		if strings.Contains(source, "deploy-declarative-component") {
			rolloutIndex = index
		}
	}
	testkit.Require(t, !(syncIndex < 0 || rolloutIndex <= syncIndex), "controller rollout must follow verified additive schema synchronization")
}

func TestPhysicalBackupExecutorInstallsThroughIndependentDeclarativeLane(t *testing.T) {
	raw := testkit.Must(os.ReadFile("../../.github/workflows/ci.yml"))(t)
	var document yaml.Node
	mustNoErr(t, yaml.Unmarshal(raw, &document))
	job := yamlMappingValue(t, yamlMappingValue(t, document.Content[0], "jobs"), "cnpg_backup_count_retention")
	testkit.Equal(t, yamlMappingValue(t, job, "needs").Value, "production_maintenance_plan", "backup policy executor must depend only on declaration selection, not a database-backed build")
	when := yamlMappingValue(t, job, "if").Value
	testkit.Requiref(t, !(!strings.Contains(when, "github.event_name == 'push' && github.ref == 'refs/heads/main'") || !strings.Contains(when, "needs.production_maintenance_plan.outputs.cnpg_retention == 'true'")), "unrelated pushes or schedule ticks must not reinstall the backup policy executor: %s", when)
	testkit.Require(t, yamlMappingValue(t, job, "environment").Value == "production", "backup policy executor requires production environment authorization")
	encoded := testkit.Must(yaml.Marshal(job))(t)
	testkit.ContainsAll(t, string(encoded), "scripts.test_cnpg_backup_retention", "--install", "git diff --exit-code HEAD origin/main", "control-plane-backup-retention/install.json")
}

func TestK3sTransportVerificationIsIsolatedFromProduction(t *testing.T) {
	raw := testkit.Must(os.ReadFile("../../.github/workflows/ci.yml"))(t)
	var document yaml.Node
	mustNoErr(t, yaml.Unmarshal(raw, &document))
	job := yamlMappingValue(t, yamlMappingValue(t, document.Content[0], "jobs"), "k3s_transport_integration")
	testkit.Require(t, !(yamlMappingValue(t, job, "runs-on").Value != "ubuntu-latest" || yamlMappingValue(t, job, "needs").Value != "prepush"), "upstream verification must use a disposable runner after repository checks")
	for _, key := range yamlMappingKeys(t, job) {
		testkit.Require(t, !(key == "environment" || key == "concurrency"), "dependency verification must not acquire production environment access or rollout locks")
	}
	permissions := yamlMappingValue(t, job, "permissions")
	testkit.Require(t, !(!reflect.DeepEqual(yamlMappingKeys(t, permissions), []string{"contents"}) || yamlMappingValue(t, permissions, "contents").Value != "read"), "dependency verification only requires repository read permission")
	encoded := testkit.Must(yaml.Marshal(job))(t)
	source := string(encoded)
	testkit.ContainsAll(t, source, "scripts.test_verify_k3s_transport", "verify_k3s_transport.py prepare", "verify_k3s_transport.py verify", "k3s-transport-evidence", "if-no-files-found: error")
	testkit.NotContainsAny(t, source, "secrets.", "self-hosted", "systemctl", "kubectl", "--push")
}

func TestFrontObservationSelectsOnlyExplicitChangedProfiles(t *testing.T) {
	raw := testkit.Must(os.ReadFile("../../.github/workflows/ci.yml"))(t)
	var document yaml.Node
	mustNoErr(t, yaml.Unmarshal(raw, &document))
	jobs := yamlMappingValue(t, document.Content[0], "jobs")
	job := yamlMappingValue(t, jobs, "front_observation")
	encoded := testkit.Must(yaml.Marshal(job))(t)
	source := string(encoded)
	testkit.ContainsAll(t, source, "git diff --name-only --diff-filter=AM", "front-observation-profiles.txt", "while IFS= read -r config", `[[ "$count" -le 32 ]]`, "git diff --quiet HEAD origin/main")
	testkit.Require(t, !strings.Contains(source, "for config in deploy/environments/production/front-observation/*.json"), "unselected historical Front profiles must not block a new observation")
}

func TestFrontHandoffCollectsSameRunWitnessWithoutProbeMutation(t *testing.T) {
	raw := testkit.Must(os.ReadFile("../../.github/workflows/ci.yml"))(t)
	var document yaml.Node
	mustNoErr(t, yaml.Unmarshal(raw, &document))
	jobs := yamlMappingValue(t, document.Content[0], "jobs")
	probe := yamlMappingValue(t, jobs, "front_probe_transport")
	outputs := yamlMappingValue(t, probe, "outputs")
	testkit.Require(t, strings.Contains(yamlMappingValue(t, outputs, "observation_target").Value, "steps.transport.outputs.observation_target"), "read-only handoff witness must be independent of probe mutation")
	external := yamlMappingValue(t, jobs, "front_external_observation")
	condition := yamlMappingValue(t, external, "if").Value
	testkit.Require(t, !(!strings.Contains(condition, "outputs.observation_target != ''") || strings.Contains(condition, "outputs.selected == 'true'")), "handoff cannot require a probe mutation to obtain fresh external evidence")
	restricted := testkit.Must(yaml.Marshal(yamlMappingValue(t, jobs, "front_restricted_egress_observation")))(t)
	testkit.Require(t, !(!strings.Contains(string(restricted), `--listener "$PROBE_LISTENER"`) || strings.Contains(string(restricted), "while IFS=")), "restricted egress observation must select the exact declared listener")
	drain := yamlMappingValue(t, jobs, "front_drain_observation")
	handoff := yamlMappingValue(t, jobs, "front_serving_handoff")
	handoffOutputs := yamlMappingValue(t, handoff, "outputs")
	testkit.Require(t, strings.Contains(yamlMappingValue(t, handoffOutputs, "observation_target").Value, "needs.front_probe_transport.outputs.observation_target"), "public acceptance must retain this run's exact ingress witness target")
	verification := yamlMappingValue(t, jobs, "front_public_verification")
	testkit.Require(t, strings.Contains(yamlMappingValue(t, yamlMappingValue(t, verification, "env"), "PROBE_LISTENER").Value, "needs.front_serving_handoff.outputs.observation_target"), "public verification must select the handed-off ingress only")
	verificationSource := testkit.Must(yaml.Marshal(verification))(t)
	testkit.ContainsAll(t, string(verificationSource), `--listener "$PROBE_LISTENER"`, `test -n "$PROBE_LISTENER"`)
	testkit.Require(t, strings.Contains(yamlMappingValue(t, yamlMappingValue(t, drain, "env"), "HANDOFF_CONFIG").Value, "needs.front_serving_handoff.outputs.target"), "drain observation requires the exact verified handoff target")
	drainCondition := yamlMappingValue(t, drain, "if").Value
	testkit.ContainsAll(t, drainCondition, "needs.front_serving_handoff.outputs.selected == 'true'", "needs.front_public_verification.result == 'success'")
	drainSource := testkit.Must(yaml.Marshal(drain))(t)
	testkit.Require(t, !(strings.Contains(drainCondition, "skipped") || strings.Contains(string(drainSource), "for config in") || !strings.Contains(string(drainSource), `scripts/observe_front_drain.py "$HANDOFF_CONFIG"`)), "drain observation must not select historical or uncommitted public transports")
}

func TestFleetSelectionHasIndependentVerificationAndSerializedRecovery(t *testing.T) {
	raw := testkit.Must(os.ReadFile("../../.github/workflows/ci.yml"))(t)
	var document yaml.Node
	mustNoErr(t, yaml.Unmarshal(raw, &document))
	jobs := yamlMappingValue(t, document.Content[0], "jobs")
	type step struct {
		ID, Uses, If, Run string
		With, Env         map[string]string
		Continue          bool `yaml:"continue-on-error"`
	}
	type job struct {
		Needs            []string
		Environment, If  string
		Permissions, Env map[string]string
		Concurrency      struct {
			Group, Queue string
			Cancel       bool `yaml:"cancel-in-progress"`
		}
		Steps []step
	}
	read := func(name string, dependencies []string) job {
		t.Helper()
		var j job
		mustNoErr(t, yamlMappingValue(t, jobs, name).Decode(&j))
		if !reflect.DeepEqual(j.Needs, dependencies) {
			t.Fatalf("%s must consume its independent prerequisites, got %v", name, j.Needs)
		}
		for k, v := range j.Permissions {
			if v != "read" {
				t.Fatalf("%s must not acquire %s write access", name, k)
			}
		}
		return j
	}
	apply := read("edge_fleet", []string{"prepush", "deploy_edge_client", "deploy_edge_worker", "deploy_observation_identity"})
	extra := read("edge_fleet_extra", []string{"edge_fleet"})
	testkit.ContainsAll(t, extra.If, "needs.edge_fleet.result == 'success'", "needs.edge_fleet.outputs.extra == 'true'", "needs.edge_fleet.outputs.selector != 'true'")
	probe := read("edge_fleet_external", []string{"edge_fleet"})
	finish := read("edge_fleet_finish", []string{"edge_fleet", "edge_fleet_external"})
	for _, j := range []job{apply, extra, finish} {
		if j.Environment != "production" || j.Concurrency.Group != "fugue-production-front-executor-replacement" ||
			j.Concurrency.Cancel || j.Concurrency.Queue != "max" {
			t.Fatal("both writers must hold the production selector queue through verification or compensation")
		}
	}
	testkit.Equal(t, yamlMappingValue(t, yamlMappingValue(t, jobs, "edge_fleet_external"), "runs-on").Value, "ubuntu-latest")
	testkit.Equal(t, probe.Environment, "")
	testkit.Equal(t, finish.Env["EXTERNAL_RESULT"], "${{ needs.edge_fleet_external.result }}")
	testkit.Equal(t, finish.If, "${{ always() && needs.edge_fleet.outputs.selector == 'true' }}")
	// Check only the meaningful steps. Renaming a job step or adding setup
	// must not change the contract. Each dispatch consumes its own archive.
	const suffix = "-${{ github.run_id }}-${{ github.run_attempt }}"
	sequence := func(j job) []string {
		t.Helper()
		var phases []string
		for _, s := range j.Steps {
			if name := s.With["name"]; strings.HasPrefix(name, "edge-fleet-") {
				if !strings.HasSuffix(name, suffix) {
					t.Fatal("unbound Fleet evidence", name)
				}
				action, _, _ := strings.Cut(s.Uses, "@")
				name = strings.TrimSuffix(name, suffix)
				if action == "actions/upload-artifact" && (name == "edge-fleet-plan" || name == "edge-fleet-followup-plan" || name == "edge-fleet-extra-plan") {
					if s.Continue || s.With["if-no-files-found"] != "error" {
						t.Fatal("a missing plan must stop dispatch")
					}
					if name == "edge-fleet-extra-plan" {
						testkit.Equal(t, s.With["path"], "${{ env.FLEET_WORK }}/extra/")
						testkit.Equal(t, s.If, "steps.extra.outputs.dispatch == 'true'")
					} else if name == "edge-fleet-plan" {
						testkit.Equal(t, s.With["path"], "${{ env.FLEET_WORK }}/")
						testkit.Equal(t, s.If, "steps.fleet.outputs.dispatch == 'true' || steps.fleet.outputs.selector == 'true'")
					} else {
						testkit.Equal(t, s.With["path"], "${{ env.FLEET_WORK }}/continuation/")
						testkit.Equal(t, s.If, "steps.followup.outputs.dispatch == 'true'")
					}
				}
				phases = append(phases, action+" "+name)
			}
			for _, line := range strings.Split(s.Run, "\n") {
				args := strings.Fields(line)
				if len(args) < 5 || (args[3] != "scripts.reconcile_edge_fleet" && args[3] != "scripts.replace_front_executor") {
					continue
				}
				if s.Continue {
					t.Fatal("a failed Fleet action cannot authorize another write")
				}
				if args[3] == "scripts.reconcile_edge_fleet" {
					testkit.Equal(t, s.Env["GITHUB_TOKEN"], "${{ github.token }}")
				}
				switch args[4] {
				case "plan":
					testkit.Equal(t, s.ID, "fleet")
				case "execute":
					testkit.Equal(t, s.If, "steps.fleet.outputs.dispatch == 'true'")
				case "extra-execute":
					testkit.Equal(t, s.If, "steps.extra.outputs.dispatch == 'true'")
				case "continue-plan":
					testkit.Equal(t, s.If, "steps.applied.outputs.advance == 'true'")
				case "continue-execute":
					testkit.Equal(t, s.If, "steps.followup.outputs.dispatch == 'true'")
				}
				phases = append(phases, args[4])
			}
		}
		return phases
	}
	if !reflect.DeepEqual(sequence(apply), []string{"plan", "actions/upload-artifact edge-fleet-plan", "execute",
		"continue-plan", "actions/upload-artifact edge-fleet-followup-plan", "continue-execute", "actions/upload-artifact edge-fleet-result"}) ||
		!reflect.DeepEqual(sequence(extra), []string{"actions/download-artifact edge-fleet-result", "extra-plan", "actions/upload-artifact edge-fleet-extra-plan", "extra-execute", "actions/upload-artifact edge-fleet-extra"}) ||
		!reflect.DeepEqual(sequence(probe), []string{"actions/download-artifact edge-fleet-plan", "external", "actions/upload-artifact edge-fleet-external"}) ||
		!reflect.DeepEqual(sequence(finish), []string{"actions/download-artifact edge-fleet-plan", "actions/download-artifact edge-fleet-external",
			"finish", "actions/upload-artifact edge-fleet-finish"}) {
		t.Fatal("each write requires its archived plan and selectors require an independent probe before settlement")
	}
}

func TestCIHasOneDeclarativeProductionEntryPoint(t *testing.T) {
	entries, err := os.ReadDir("../../.github/workflows")
	mustNoErr(t, err)
	workflowFiles := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		workflowFiles = append(workflowFiles, entry.Name())
	}
	sort.Strings(workflowFiles)
	testkit.Requiref(t, reflect.DeepEqual(workflowFiles, []string{"build-cli.yml", "ci.yml", "daily-audit.yml", "edge-capacity-rehearsal.yml", "log-cohort-rehearsal.yml", "node-file-rehearsal.yml", "origin-vip-rehearsal.yml", "postgres-cold-rehearsal.yml", "release-cli.yml"}), "legacy or parallel production workflow remains reachable: %v", workflowFiles)
	filename := "../../.github/workflows/ci.yml"
	raw, err := os.ReadFile(filename)
	mustNoErr(t, err)
	testkit.Requiref(t, len(raw) <= 508_000, "ci.yml is %d bytes: extract steps to stay within the 508000-byte repository budget", len(raw))
	var document yaml.Node
	mustNoErr(t, yaml.Unmarshal(raw, &document))
	testkit.Require(t, len(document.Content) == 1 && document.Content[0].Kind == yaml.MappingNode, "CI workflow root is invalid")
	root := document.Content[0]
	checkActionPins(t, root)
	on := yamlMappingValue(t, root, "on")
	triggerKeys := yamlMappingKeys(t, on)
	testkit.Requiref(t, reflect.DeepEqual(triggerKeys, []string{"pull_request", "push", "schedule"}), "CI triggers are not push/PR/audit only: %v", triggerKeys)
	jobs := yamlMappingValue(t, root, "jobs")
	source := string(raw)
	t.Run("RehearsalIsolation", func(t *testing.T) { checkRehearsalIsolation(t) })
	t.Run("StorageConcurrency", func(t *testing.T) { checkStorageConcurrency(t, jobs) })
	t.Run("JobInventory", func(t *testing.T) { checkJobInventory(t, jobs) })
	t.Run("HostEnrollment", func(t *testing.T) {
		var job struct {
			Needs       []string          `yaml:"needs"`
			Environment string            `yaml:"environment"`
			Permissions map[string]string `yaml:"permissions"`
			If          string            `yaml:"if"`
		}
		publication := yamlMappingValue(t, jobs, "edge_host_publication")
		mustNoErr(t, publication.Decode(&job))
		testkit.Require(t, reflect.DeepEqual(job.Needs, []string{"release_plan", "repository_checks", "prepush"}), "publication needs qualified binaries")
		testkit.Require(t, reflect.DeepEqual(job.Permissions, map[string]string{"contents": "write", "actions": "read"}) && job.Environment == "", "unexpected publisher permissions")
		testkit.ContainsAll(t, job.If, "github.event_name == 'push'", "github.ref == 'refs/heads/main'", "needs.release_plan.outputs.host_publication == 'true'", "needs.release_plan.outputs.edge_event == 'shared'")
		publish := string(testkit.Must(yaml.Marshal(publication))(t))
		testkit.ContainsAll(t, publish, "edge-event-qualification-", "scripts.edge_host_enrollment publish", "persist-credentials: false")
		testkit.Require(t, !strings.Contains(publish, "secrets."), "package publication must have no production signing authority")
		enrollment := yamlMappingValue(t, jobs, "edge_host_enrollment")
		mustNoErr(t, enrollment.Decode(&job))
		testkit.Require(t, job.Environment == "production", "enrollment must use the production signing authority")
		testkit.Require(t, reflect.DeepEqual(job.Needs, []string{"release_plan", "prepush", "edge_fleet", "deploy_api", "node_resource_policy_tasks"}), "enrollment lost a prerequisite")
		testkit.Require(t, reflect.DeepEqual(job.Permissions, map[string]string{"contents": "read", "actions": "read"}), "signing must not grant repository writes")
		testkit.ContainsAll(t, job.If, "github.event_name == 'push'", "github.ref == 'refs/heads/main'", "needs.release_plan.outputs.host_enrollment == 'true'", "needs.prepush.result == 'success'", "needs.edge_fleet.result == 'success'", "needs.node_resource_policy_tasks.result == 'success'", "needs.deploy_api.result != 'failure'")
		steps := string(testkit.Must(yaml.Marshal(yamlMappingValue(t, enrollment, "steps")))(t))
		testkit.ContainsAll(t, steps, "edge-fleet-result-", "FUGUE_EDGE_HOST_SIGNING_KEY_V1", "scripts.edge_host_enrollment", "host-inventory.json", "registration.json", "persist-credentials: false")
		bindings := string(testkit.Must(yaml.Marshal(yamlMappingValue(t, jobs, "edge_host_bindings")))(t))
		testkit.ContainsAll(t, bindings, "needs.edge_host_enrollment.result == 'success'", "needs.edge_host_enrollment.outputs.isolate == 'true'", "fugue-production-front-executor-replacement", "scripts.edge_host_bindings", "edge-host-enrollment-", "transfer.json")
		testkit.Require(t, !strings.Contains(bindings, "secrets."), "Service handoff does not require signing or admin credentials")
		testkit.ContainsAll(t, steps, "scripts.edge_host_enrollment", "edge-host-checkpoint-", "checkpoint.json")
		var followup struct {
			Steps []struct{ If, Run string }
		}
		mustNoErr(t, yamlMappingValue(t, jobs, "edge_host_bindings").Decode(&followup))
		gates := map[string]string{}
		for _, step := range followup.Steps {
			for _, module := range []string{"edge_host_bindings", "edge_host_checkpoint"} {
				if strings.Contains(step.Run, "-m scripts."+module+" ") {
					gates[module] = step.If
				}
			}
		}
		testkit.Require(t, gates["edge_host_bindings"] == "needs.edge_host_enrollment.outputs.isolate == 'true'",
			"retaining host evidence must not grant an address change")
		testkit.Require(t, gates["edge_host_checkpoint"] == "needs.edge_host_enrollment.outputs.checkpoint == 'true'",
			"only a signed host checkpoint can enable retention")
	})
	t.Run("NodeFixtureAndPrepush", func(t *testing.T) { checkNodeFixtureAndPrepush(t, jobs) })
	t.Run("PreviewAndObservation", func(t *testing.T) { checkPreviewAndObservation(t, jobs) })
	t.Run("WriterHandoffs", func(t *testing.T) { checkWriterHandoffs(t, jobs) })
	t.Run("OriginRelayTrust", func(t *testing.T) { checkOriginRelayTrust(t, jobs) })
	t.Run("StorageAndDNSRecovery", func(t *testing.T) { checkStorageAndDNSRecovery(t, jobs, source) })
	t.Run("CapacityAndControllerQueues", func(t *testing.T) { checkCapacityAndControllerQueues(t, jobs) })
	t.Run("ManagedSSH", func(t *testing.T) { checkManagedSSH(t, jobs, source) })
	t.Run("DNSAndMembership", func(t *testing.T) { checkDNSAndMembership(t, jobs) })
	t.Run("CellAndAgentPublication", func(t *testing.T) { checkCellAndAgentPublication(t, jobs, source) })
	t.Run("MaintenanceAndArtifactGates", func(t *testing.T) { checkMaintenanceAndArtifactGates(t, jobs, source) })
	t.Run("ConfigurationAndDiagnostics", func(t *testing.T) { checkConfigurationAndDiagnostics(t, jobs, source) })
	t.Run("ReleaseExecutionAndRecovery", func(t *testing.T) { checkReleaseExecutionAndRecovery(t, source) })
}

var actionCommitPin = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_./-]+@[0-9a-f]{40}$`)

func checkActionPins(t *testing.T, node *yaml.Node) {
	t.Helper()
	if node.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(node.Content); i += 2 {
			if node.Content[i].Value != "uses" {
				continue
			}
			action := node.Content[i+1].Value
			if !strings.HasPrefix(action, "./") && !actionCommitPin.MatchString(action) {
				t.Fatalf("external Action must pin a complete commit SHA: %q", action)
			}
		}
	}
	for _, child := range node.Content {
		checkActionPins(t, child)
	}
}

func checkRehearsalIsolation(t *testing.T) {
	t.Helper()
	rehearsalRaw, err := os.ReadFile("../../.github/workflows/origin-vip-rehearsal.yml")
	mustNoErr(t, err)
	var rehearsal yaml.Node
	if err := yaml.Unmarshal(rehearsalRaw, &rehearsal); err != nil || len(rehearsal.Content) != 1 {
		t.Fatalf("invalid VIP rehearsal workflow: %v", err)
	}
	checkActionPins(t, rehearsal.Content[0])
	const capacity = "edge-capacity-rehearsal.yml"
	for _, rehearsal := range []struct{ file, job string }{
		{capacity, "loopback"},
		{"log-cohort-rehearsal.yml", "retained_log_handoff"},
		{"node-file-rehearsal.yml", "isolated_file_operations"},
		{"postgres-cold-rehearsal.yml", "cold_copy_across_nodes"},
	} {
		t.Run(rehearsal.file, func(t *testing.T) {
			raw := testkit.Must(os.ReadFile("../../.github/workflows/" + rehearsal.file))(t)
			var doc yaml.Node
			if err := yaml.Unmarshal(raw, &doc); err != nil || len(doc.Content) != 1 {
				t.Fatalf("invalid rehearsal: %v", err)
			}
			root := doc.Content[0]
			checkActionPins(t, root)
			if keys := yamlMappingKeys(t, root); !reflect.DeepEqual(keys, []string{"jobs", "name", "on", "permissions"}) {
				t.Fatalf("rehearsal must use only its isolated workflow scope: %v", keys)
			}
			permissions := yamlMappingValue(t, root, "permissions")
			readOnly := []string{"contents"}
			jobKeys := []string{"runs-on", "steps", "timeout-minutes"}
			if rehearsal.file == capacity {
				readOnly = []string{"actions", "contents"}
				jobKeys = []string{"if", "runs-on", "steps", "strategy", "timeout-minutes"}
			}
			if keys := yamlMappingKeys(t, permissions); !reflect.DeepEqual(keys, readOnly) {
				t.Fatalf("unexpected rehearsal permissions: %v", keys)
			}
			for _, scope := range readOnly {
				if yamlMappingValue(t, permissions, scope).Value != "read" {
					t.Fatalf("rehearsal requires read-only %s", scope)
				}
			}
			triggers := yamlMappingValue(t, root, "on")
			for _, event := range yamlMappingKeys(t, triggers) {
				switch event {
				case "push", "pull_request", "workflow_dispatch":
				default:
					t.Fatalf("unexpected rehearsal trigger: %s", event)
				}
			}
			jobs := yamlMappingValue(t, root, "jobs")
			if keys := yamlMappingKeys(t, jobs); !reflect.DeepEqual(keys, []string{rehearsal.job}) {
				t.Fatalf("unexpected rehearsal jobs: %v", keys)
			}
			job := yamlMappingValue(t, jobs, rehearsal.job)
			if rehearsal.file == capacity {
				if !reflect.DeepEqual(yamlMappingKeys(t, triggers), []string{"workflow_dispatch"}) ||
					yamlMappingValue(t, job, "if").Value != "github.ref == 'refs/heads/main'" {
					t.Fatal("capacity measurement must be launched manually on main")
				}
			}
			if keys := yamlMappingKeys(t, job); !reflect.DeepEqual(keys, jobKeys) ||
				yamlMappingValue(t, job, "runs-on").Value != "ubuntu-latest" ||
				strings.Contains(string(raw), "secrets.") || strings.Contains(string(raw), "secrets[") {
				t.Fatal("rehearsal may not receive production credentials, environments, or runners")
			}
			for _, step := range yamlMappingValue(t, job, "steps").Content {
				for i := 0; i+1 < len(step.Content); i += 2 {
					if step.Content[i].Value != "uses" {
						continue
					}
					action, _, _ := strings.Cut(step.Content[i+1].Value, "@")
					switch action {
					case "actions/checkout":
						testkit.Require(t, yamlMappingValue(t, yamlMappingValue(t, step, "with"), "persist-credentials").Value == "false", "rehearsal checkout must not persist repository credentials")
					case "actions/setup-go":
					case "actions/upload-artifact":
						testkit.Require(t, rehearsal.file == capacity, "only capacity measurements may be exported")
					default:
						t.Fatalf("unapproved action in isolated rehearsal: %s", action)
					}
				}
			}
		})
	}
}

func checkStorageConcurrency(t *testing.T, jobs *yaml.Node) {
	t.Helper()
	policyQueue := yamlMappingValue(t, yamlMappingValue(t, jobs, "storage_policy"), "concurrency")
	maintenanceQueue := yamlMappingValue(t, yamlMappingValue(t, jobs, "compiler_input_storage"), "concurrency")
	testkit.Require(t, yamlMappingValue(t, policyQueue, "group").Value != yamlMappingValue(t, maintenanceQueue, "group").Value, "empty maintenance jobs must not cancel pending storage policy publication")
	for _, queue := range []*yaml.Node{policyQueue, maintenanceQueue} {
		testkit.Require(t, !(yamlMappingValue(t, queue, "queue").Value != "max" || yamlMappingValue(t, queue, "cancel-in-progress").Value != "false"), "reviewed storage maintenance and policy operations must queue without cancellation")
	}
}

func matrixComponent(id string) bool {
	return strings.HasPrefix(id, "edge-worker-") || strings.HasPrefix(id, "edge-control-") || strings.HasPrefix(id, "edge-client-")
}

func checkJobInventory(t *testing.T, jobs *yaml.Node) {
	t.Helper()
	jobKeys := yamlMappingKeys(t, jobs)
	// Independent infrastructure jobs retain an explicit allowlist. Ordinary
	// component lanes follow the validated registry; the three matrix lanes
	// are checked as a unit. No arbitrary job can opt itself into production.
	expectedJobs := []string{
		"agent_edge_activation", "agent_edge_shadow_policy", "agent_edge_trust", "api_release_identity_observation",
		"app_mail_reconcile_handoff", "app_mail_standby_observation", "app_tcp_transport", "audit",
		"automation_shadow_analytics_recovery", "automation_shadow_writer_handoff", "backup_execution_writer_handoff", "backup_inventory_writer_handoff",
		"backup_maintenance_writer_handoff", "cell_inventory_enrollment", "cell_inventory_plan", "cell_member_enrollment",
		"cell_producer_plan", "cell_producer_reconfiguration", "cell_producer_shadow", "cell_route_promotion",
		"cell_route_promotion_plan", "cell_trust", "cell_trust_plan", "cluster_dns_reconcile",
		"cnpg_backup_count_retention", "cnpg_candidate_artifact", "compiler_input_storage", "component-build", "component-candidate",
		"control_plane_cpu", "database_import_handoff_observation", "database_import_writer_handoff", "deploy_edge_client",
		"deploy_edge_control", "deploy_edge_worker", "diagnostic_packages", "diagnostics_configuration",
		"diagnostics_package_activation", "dns_authority_promotion", "dns_authority_promotion_plan", "dns_authority_stage",
		"dns_authority_stage_plan", "dns_configuration_plan", "dns_observation_policy", "dns_port_retirement",
		"dns_probe_egress", "dns_probe_egress_plan", "dns_public_observation", "dns_selector_retirement",
		"dns_selector_retirement_plan", "dns_slot_retirement", "dns_transport", "drain_observation_access",
		"drain_observer_artifact", "dynamic_quality_plan", "dynamic_quality_reconfiguration", "edge_fleet", "edge_fleet_external", "edge_fleet_extra", "edge_fleet_finish", "edge_host_bindings", "edge_host_enrollment", "edge_host_publication", "edge_member_recovery",
		"edge_member_recovery_plan", "edge_offline_configuration", "edge_origin_relay_policy", "edge_origin_relay_trust", "edge_placement",
		"edge_release_hold", "edge_release_hold_plan", "edge_workload_retire", "external_controller_release",
		"fixed_node_retention", "front_drain_observation", "front_external_observation", "front_hostport_retirement",
		"front_observation", "front_probe_transport", "front_public_recovery", "front_public_verification",
		"front_replacement", "front_replacement_external", "front_replacement_plan", "front_replacement_recovery",
		"front_restricted_egress_observation", "front_serving_handoff", "front_serving_stage", "guardian_route_preview_database",
		"hosted_dns_writer_handoff", "idle_front_standby_release", "k3s_agent_memory_maintenance", "k3s_transport_integration", "longhorn_cleanup_executor_release",
		"longhorn_cleanup_observer_release", "longhorn_gc_build", "longhorn_gc_install", "managed_postgres_cpu_policy",
		"managed_postgres_cpu_policy_plan", "managed_ssh_artifact", "managed_ssh_front_artifact", "managed_ssh_front_stage",
		"managed_ssh_handoff_observation", "managed_ssh_identity_maintenance", "managed_ssh_keyrings", "managed_ssh_runtime",
		"managed_ssh_runtime_plan", "managed_ssh_transport", "node_file_artifact", "node_file_volume_fixture",
		"node_resource_policy", "node_resource_policy_tasks", "node_worker_handoff",
		"observability_configuration", "observation_sample_retention_handoff", "observation_worker_recovery_observation", "observation_writer_handoff",
		"origin_vip_admission_foundation", "origin_vip_authority_trust", "passive_asn_comparison_trial", "passive_asn_front_account_prestage",
		"passive_asn_input_observation", "physical_dns_plan", "physical_dns_reconfiguration", "platform_wildcard_renewal",
		"postgres_bootstrap_cpu", "postgres_bootstrap_cpu_plan", "postgres_protection", "postgres_regressions", "postgres_volume_recovery",
		"prepush", "producer_publication_renewal", "production_maintenance_plan", "quality_evidence_retention_handoff",
		"release_plan", "release_preflight", "repository_checks", "root_storage_pilot", "runtime_agent_identity", "signed_heartbeat_retention_handoff",
		"static_edge_checks", "static_edge_observability", "storage_audit_activation", "storage_policy", "tls_issuance_policy",
		"tls_issuer_writer_handoff", "traffic_safety_stage0", "worker_standby_observation", "workload_memory_policy",
	}
	file := testkit.Must(os.Open("../../deploy/releases/components.json"))(t)
	defer file.Close()
	registry := testkit.Must(DecodeRegistry(file))(t)
	for _, component := range registry.Components {
		id := component.ID
		if matrixComponent(id) {
			continue
		}
		if id == "runtime-agent-canary" {
			id = "runtime-agent"
		}
		expectedJobs = append(expectedJobs, "deploy_"+strings.ReplaceAll(id, "-", "_"))
	}
	sort.Strings(expectedJobs)
	testkit.Requiref(t, reflect.DeepEqual(jobKeys, expectedJobs), "CI job inventory is not the single component pipeline: %v", jobKeys)
}

func checkNodeFixtureAndPrepush(t *testing.T, jobs *yaml.Node) {
	t.Helper()
	nodeFileArtifact := yamlMappingValue(t, jobs, "node_file_artifact")
	if keys := yamlMappingKeys(t, nodeFileArtifact); !reflect.DeepEqual(keys, []string{"if", "needs", "permissions", "runs-on", "steps", "timeout-minutes"}) ||
		yamlMappingValue(t, nodeFileArtifact, "runs-on").Value != "ubuntu-latest" ||
		yamlMappingValue(t, nodeFileArtifact, "needs").Value != "prepush" ||
		yamlMappingValue(t, nodeFileArtifact, "if").Value != "${{ github.event_name == 'push' && github.ref == 'refs/heads/main' && needs.prepush.result == 'success' }}" {
		t.Fatal("the node file artifact must use a hosted runner and passing prepush on main, without a production environment")
	}
	artifactPermissions := yamlMappingValue(t, nodeFileArtifact, "permissions")
	if keys := yamlMappingKeys(t, artifactPermissions); !reflect.DeepEqual(keys, []string{"contents", "packages"}) ||
		yamlMappingValue(t, artifactPermissions, "contents").Value != "read" || yamlMappingValue(t, artifactPermissions, "packages").Value != "write" {
		t.Fatal("node file artifact requires only repository read and package publication permissions")
	}
	artifactSteps := yamlMappingValue(t, nodeFileArtifact, "steps")
	testkit.Require(t, !(artifactSteps.Kind != yaml.SequenceNode || len(artifactSteps.Content) != 2 ||
		!strings.HasPrefix(yamlMappingValue(t, artifactSteps.Content[0], "uses").Value, "actions/checkout@") ||
		yamlMappingValue(t, yamlMappingValue(t, artifactSteps.Content[0], "with"), "persist-credentials").Value != "false" ||
		yamlMappingValue(t, artifactSteps.Content[1], "uses").Value != "./.github/actions/build-node-file-artifact" ||
		yamlMappingValue(t, yamlMappingValue(t, artifactSteps.Content[1], "with"), "registry-token").Value != "${{ secrets.GITHUB_TOKEN }}"), "node file artifact must use credential-free checkout and the package-only build action")
	artifactRaw := testkit.Must(os.ReadFile("../../.github/actions/build-node-file-artifact/action.yml"))(t)
	var artifactDoc yaml.Node
	if err := yaml.Unmarshal(artifactRaw, &artifactDoc); err != nil || len(artifactDoc.Content) != 1 {
		t.Fatalf("invalid node file artifact action: %v", err)
	}
	testkit.Require(t, !(strings.Contains(string(artifactRaw), "secrets.") || strings.Contains(string(artifactRaw), "secrets[")), "node file artifact build action must not reference production credentials")
	checkActionPins(t, artifactDoc.Content[0])
	nodeFileFixture := yamlMappingValue(t, jobs, "node_file_volume_fixture")
	nodeFileNeeds := yamlMappingValue(t, nodeFileFixture, "needs")
	testkit.Require(t, !(nodeFileNeeds.Kind != yaml.SequenceNode || len(nodeFileNeeds.Content) != 2 || nodeFileNeeds.Content[0].Value != "prepush" || nodeFileNeeds.Content[1].Value != "production_maintenance_plan" || yamlMappingValue(t, nodeFileFixture, "environment").Value != "production"), "node file volume fixture must wait for prepush and production declaration selection")
	const syntheticJobs = "fromJSON(needs.production_maintenance_plan.outputs.jobs || '[]')"
	pilot := yamlMappingValue(t, jobs, "root_storage_pilot")
	testkit.Equal(t, yamlMappingValue(t, pilot, "environment").Value, "production")
	testkit.Equal(t, yamlMappingValue(t, pilot, "if").Value, "${{ github.event_name == 'push' && github.ref == 'refs/heads/main' && needs.prepush.result == 'success' && contains("+syntheticJobs+", 'root_storage_pilot') }}")
	pilotSteps := testkit.Must(yaml.Marshal(yamlMappingValue(t, pilot, "steps")))(t)
	testkit.ContainsAll(t, string(pilotSteps), "git diff --exit-code HEAD origin/main", "deploy/environments/production/node-storage", "python3 -B -m unittest scripts.test_install_root_pilot", "python3 -B -m scripts.install_root_pilot --apply")
	const coldSyntheticSelection = "contains(" + syntheticJobs + ", 'postgres_cold_synthetic')"
	const syntheticGuard = "${{ github.event_name == 'push' && github.ref == 'refs/heads/main' && needs.prepush.result == 'success' && " +
		"(contains(" + syntheticJobs + ", 'node_file_volume_fixture') || " + coldSyntheticSelection + ") }}"
	testkit.Equal(t, yamlMappingValue(t, nodeFileFixture, "if").Value, syntheticGuard)
	var fixtureDownloads int
	for _, step := range yamlMappingValue(t, nodeFileFixture, "steps").Content {
		for i := 0; i+1 < len(step.Content); i += 2 {
			if step.Content[i].Value != "uses" || !strings.HasPrefix(step.Content[i+1].Value, "actions/download-artifact@") {
				continue
			}
			fixtureDownloads++
			testkit.Require(t, !(yamlMappingValue(t, step, "if").Value != coldSyntheticSelection || yamlMappingValue(t, yamlMappingValue(t, step, "with"), "name").Value != "cold-fixture"), "only the explicitly selected PostgreSQL fixture may download its same-run test binary")
		}
	}
	testkit.Requiref(t, fixtureDownloads == 1, "expected one conditional same-run download, got %d", fixtureDownloads)
	preflight := yamlMappingValue(t, jobs, "release_preflight")
	if yamlMappingValue(t, preflight, "needs").Value != "release_plan" || yamlMappingValue(t, yamlMappingValue(t, jobs, "release_plan"), "runs-on").Value != "ubuntu-latest" {
		t.Fatal("static plan must precede the trusted preflight")
	}
	if yamlMappingValue(t, preflight, "if").Value != "${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}" {
		t.Fatal("configuration-only handoffs require a successful preflight ancestor on main")
	}
	preflightSteps, err := yaml.Marshal(yamlMappingValue(t, preflight, "steps"))
	mustNoErr(t, err)
	testkit.ContainsAll(t, string(preflightSteps), "needs.release_plan.outputs.release_count", ".headSha == $sha", "length | tostring", `if [[ "$RELEASE_COUNT" == 0 ]]; then exit 0; fi`, `preflight "$plan" "$GITHUB_SHA"`, "always() && needs.release_plan.outputs.release_count != '0'")
	type step struct {
		ID, Run, If, Uses string
		Env, With         map[string]string
		Continue          bool `yaml:"continue-on-error"`
	}
	type gate struct {
		Needs       []string
		Runner      string `yaml:"runs-on"`
		If          string
		Environment any
		Steps       []step
		Outputs     map[string]string
		Permissions map[string]string
		Continue    bool `yaml:"continue-on-error"`
	}
	// Decode the job including shared YAML aliases. The validations depend
	// on the same upstream evidence and can run on independent hosted runners.
	readGate := func(name string) gate {
		t.Helper()
		var g gate
		mustNoErr(t, yamlMappingValue(t, jobs, name).Decode(&g))
		if g.Runner != "ubuntu-latest" || g.Environment != nil || g.Continue {
			t.Fatalf("%s must be a required, isolated hosted job", name)
		}
		for _, s := range g.Steps {
			if s.Continue {
				t.Fatalf("%s ignores a failed step %s", name, s.ID)
			}
		}
		return g
	}
	repo, pg, join := readGate("repository_checks"), readGate("postgres_regressions"), readGate("prepush")
	staticChecks := readGate("static_edge_checks")
	testkit.ContainsAll(t, yamlMappingValue(t, preflight, "runs-on").Value, "needs.release_plan.outputs.release_count == '0'", "ubuntu-latest", "self-hosted", "control-plane")
	candidate := readGate("component-candidate")
	for name, g := range map[string]gate{"repository_checks": repo, "postgres_regressions": pg, "static_edge_checks": staticChecks, "component-candidate": candidate} {
		if !reflect.DeepEqual(g.Needs, []string{"release_plan"}) {
			t.Fatalf("%s must start from the immutable plan independently of production runner availability", name)
		}
		if name != "component-candidate" && g.If != "" {
			t.Fatalf("%s must stay successful even with zero releases", name)
		}
	}
	if !reflect.DeepEqual(join.Needs, []string{"release_plan", "release_preflight", "repository_checks", "postgres_regressions", "static_edge_checks"}) ||
		join.If != "${{ !cancelled() && needs.release_plan.result == 'success' && needs.repository_checks.result == 'success' && needs.postgres_regressions.result == 'success' && needs.static_edge_checks.result == 'success' && (needs.release_preflight.result == 'success' || (needs.release_preflight.result == 'skipped' && (github.event_name != 'push' || github.ref != 'refs/heads/main'))) }}" {
		t.Fatal("prepush must require successful regression selection and a successful main preflight")
	}
	if !reflect.DeepEqual(candidate.Permissions, map[string]string{"contents": "read", "actions": "read"}) || candidate.Steps[0].With["persist-credentials"] != "false" {
		t.Fatal("speculative builds must have only read access")
	}
	early := string(testkit.Must(yaml.Marshal(yamlMappingValue(t, jobs, "component-candidate")))(t))
	testkit.ContainsAll(t, early, "needs.release_plan.outputs.candidate_matrix", "needs.release_plan.outputs.release_count != '0'", "fugue-candidate-${{ matrix.build_lane }}-${{ github.sha }}", "./cmd/fugue-declarative-release candidate")
	testkit.NotContainsAny(t, early, "--push", "docker/login-action", "secrets.", "environment:", "self-hosted")
	publish := readGate("component-build")
	if !reflect.DeepEqual(publish.Needs, []string{"prepush", "component-candidate"}) || publish.Permissions["packages"] != "write" {
		t.Fatal("publishing needs a candidate and all release checks")
	}
	testkit.ContainsAll(t, publish.If, "needs.prepush.result == 'success'", "needs.component-candidate.result == 'success'")
	publication := string(testkit.Must(yaml.Marshal(yamlMappingValue(t, jobs, "component-build")))(t))
	testkit.ContainsAll(t, publication, "fugue-candidate-${{ matrix.build_lane }}-${{ github.sha }}", "group: fugue-build-${{ matrix.build_lane }}-${{ github.sha }}", "queue: max", "cancel-in-progress: false")
	for _, job := range []string{"postgres_regressions", "prepush"} {
		for _, key := range yamlMappingKeys(t, yamlMappingValue(t, jobs, job)) {
			if key == "services" {
				t.Fatalf("%s starts services before selecting tests", job)
			}
		}
	}
	repositorySteps := string(testkit.Must(yaml.Marshal(yamlMappingValue(t, jobs, "repository_checks")))(t))
	testkit.Require(t, reflect.DeepEqual(repo.Permissions, map[string]string{"contents": "read"}), "qualification belongs on the read-only test runner")
	testkit.ContainsAll(t, repositorySteps, "needs.release_plan.outputs.edge_event != ''", "tests/edge-event/qualify.sh", "edge-event-qualification-")
	testkit.ContainsAll(t, repositorySteps, "check_source_guards", "needs.release_plan.outputs.verify_candidate", "FUGUE_TEST_OCI_CANDIDATE", "TestCandidateRoundTrip")
	compileIndex, gateIndex := -1, -1
	for i, s := range repo.Steps {
		if s.If != "" {
			continue
		}
		if s.ID == "fixture_build" && s.Run == "bash scripts/production_synthetic_ci_build.sh" {
			compileIndex = i
		}
		if s.Run == "make prepush" {
			gateIndex = i
		}
	}
	if compileIndex < 0 || gateIndex <= compileIndex {
		t.Fatal("compile the declared fixtures before the bounded repository check")
	}
	planOutputs := yamlMappingValue(t, yamlMappingValue(t, jobs, "release_plan"), "outputs")
	testkit.Equal(t, yamlMappingValue(t, planOutputs, "declaration_only").Value, "${{ steps.release.outputs.declaration_only }}")
	testkit.Equal(t, repo.Steps[compileIndex].Env["PLANNED_DECLARATION_ONLY"], "${{ needs.release_plan.outputs.declaration_only }}")
	testkit.Equal(t, repo.Outputs["declaration_only"], "${{ steps.fixture_build.outputs.declaration_only }}")
	testkit.Equal(t, join.Outputs["declaration_only"], "${{ needs.repository_checks.outputs.declaration_only }}")

	// Race tests and cross-compilation can overlap PostgreSQL, but their
	// failure must prevent the same-revision archive from being published.
	pack := readGate("static_edge_observability")
	for _, g := range []gate{staticChecks, pack} {
		if !reflect.DeepEqual(g.Permissions, map[string]string{"contents": "read"}) {
			t.Fatal("static Edge checks and packaging require only read access")
		}
		if len(g.Steps) == 0 || !strings.HasPrefix(g.Steps[0].Uses, "actions/checkout@") || g.Steps[0].With["persist-credentials"] != "false" {
			t.Fatal("use the workflow revision without preserving checkout credentials")
		}
	}
	if len(staticChecks.Steps) != 3 || staticChecks.Steps[2].Run != "make test-static-edge-observability" {
		t.Fatal("static checks must exercise the independent suite without publishing artifacts")
	}
	for _, s := range staticChecks.Steps {
		testkit.Equal(t, s.If, "needs.release_plan.outputs.declaration_only != 'true'")
	}
	if !reflect.DeepEqual(pack.Needs, []string{"prepush", "static_edge_checks"}) {
		t.Fatal("static Edge packaging must wait for prepush and the independent checks")
	}
	testkit.Equal(t, pack.If, "github.event_name == 'push' && github.ref == 'refs/heads/main' && needs.prepush.result == 'success' && needs.static_edge_checks.result == 'success' && needs.prepush.outputs.declaration_only != 'true'")
	if len(pack.Steps) != 4 || pack.Steps[2].Run != `bash scripts/package_static_edge_observability.sh "$RUNNER_TEMP/static-edge-observability"` ||
		!strings.HasPrefix(pack.Steps[3].Uses, "actions/upload-artifact@") || pack.Steps[3].With["name"] != "static-edge-observability-${{ github.sha }}" {
		t.Fatal("static Edge packages must be built and uploaded for the checked revision")
	}
	selection, regression := -1, -1
	for i, s := range pg.Steps {
		if s.ID == "pg_tests" && s.If == "" && strings.Contains(s.Run, "test_postgres_store.sh --select-ci") {
			selection = i
		}
		if strings.Contains(s.Run, "start_ci_postgres") && strings.HasSuffix(strings.TrimSpace(s.Run), "make test-postgres") && s.If == "steps.pg_tests.outputs.unaffected != 'true' && !(github.ref_type == 'tag' && steps.pg_tests.outputs.reused == 'true')" {
			regression = i
		}
	}
	if selection < 0 || regression <= selection {
		t.Fatal("database tests must run after selection unless unaffected or reused on an exact tag")
	}
}

func checkPreviewAndObservation(t *testing.T, jobs *yaml.Node) {
	t.Helper()
	previewDB := yamlMappingValue(t, jobs, "guardian_route_preview_database")
	previewGuard := yamlMappingValue(t, previewDB, "if").Value
	testkit.Require(t, !(yamlMappingValue(t, previewDB, "needs").Value != "prepush" || yamlMappingValue(t, previewDB, "environment").Value != "production" || !strings.Contains(previewGuard, "github.event_name == 'push' && github.ref == 'refs/heads/main'") || !strings.Contains(previewGuard, "needs.prepush.result == 'success' && needs.prepush.outputs.guardian_route_preview_database == 'true'")), "route preview database capability must require an explicit declaration on main")
	passiveTrial := yamlMappingValue(t, jobs, "passive_asn_comparison_trial")
	trialQueue := yamlMappingValue(t, passiveTrial, "concurrency")
	workerQueue := yamlMappingValue(t, yamlMappingValue(t, jobs, "deploy_observation_worker"), "concurrency")
	testkit.Require(t, !(yamlMappingValue(t, trialQueue, "group").Value != yamlMappingValue(t, workerQueue, "group").Value || yamlMappingValue(t, trialQueue, "queue").Value != "max" || yamlMappingValue(t, trialQueue, "cancel-in-progress").Value != "false"), "comparison and recovery must serialize with Worker rollout and must not cancel one another")
	testkit.Require(t, !(yamlMappingValue(t, passiveTrial, "needs").Value != "prepush" || yamlMappingValue(t, passiveTrial, "environment").Value != "production" || !strings.Contains(yamlMappingValue(t, passiveTrial, "if").Value, "github.event_name == 'push' && github.ref == 'refs/heads/main' && needs.prepush.outputs.passive_asn_trial_mode != ''")), "the Passive ASN trial must require protected main and an explicit request")
	originAdmission := yamlMappingValue(t, jobs, "origin_vip_admission_foundation")
	testkit.Require(t, !(yamlMappingValue(t, originAdmission, "needs").Value != "prepush" || yamlMappingValue(t, originAdmission, "environment").Value != "production" || !strings.Contains(yamlMappingValue(t, originAdmission, "if").Value, "github.event_name == 'push' && github.ref == 'refs/heads/main' && needs.prepush.result == 'success'")), "origin VIP admission installation requires the existing production CI boundary")
	encodedOriginAdmission, _ := yaml.Marshal(originAdmission)
	testkit.ContainsAll(t, string(encodedOriginAdmission), "admission-foundation.json", "git diff --exit-code HEAD origin/main", "steps.origin_vip.outputs.config != ''", "reconcile_origin_vip_admission_foundation.sh --apply", "origin-vip/enrollment", "scripts.reconcile_origin_vip_enrollment", `git diff --quiet "$BASE_SHA" HEAD -- deploy/releases`)
	originTrust := yamlMappingValue(t, jobs, "origin_vip_authority_trust")
	testkit.Require(t, !(yamlMappingValue(t, originTrust, "needs").Value != "prepush" || yamlMappingValue(t, originTrust, "environment").Value != "production" || !strings.Contains(yamlMappingValue(t, originTrust, "if").Value, "github.event_name == 'push' && github.ref == 'refs/heads/main' && needs.prepush.result == 'success'")), "origin VIP authority trust must use the existing production CI boundary")
	trustSteps := testkit.Must(yaml.Marshal(yamlMappingValue(t, originTrust, "steps")))(t)
	testkit.ContainsAll(t, string(trustSteps), "origin-vip/authority-trust.json", `git diff --quiet "$BASE_SHA" HEAD -- "$config"`, "git diff --quiet HEAD origin/main", "workflow_projection", "steps.trust.outputs.selected == 'true'", `--kubeconfig "$kubeconfig" --apply`)
	frontAccounts := yamlMappingValue(t, jobs, "passive_asn_front_account_prestage")
	frontStage := yamlMappingValue(t, jobs, "front_serving_stage")
	frontWhen := yamlMappingValue(t, frontAccounts, "if").Value
	testkit.ContainsAll(t, frontWhen, "github.event_name == 'push' && github.ref == 'refs/heads/main'", "needs.prepush.result == 'success'", "needs.prepush.outputs.passive_asn_front_accounts == 'true'")
	for _, key := range []string{"group", "queue", "cancel-in-progress"} {
		testkit.Requiref(t, yamlMappingValue(t, yamlMappingValue(t, frontAccounts, "concurrency"), key).Value == yamlMappingValue(t, yamlMappingValue(t, frontStage, "concurrency"), key).Value, "Front account prestage and serving stage must share the same non-canceling queue: %s", key)
	}
	apiIdentity := yamlMappingValue(t, jobs, "api_release_identity_observation")
	apiIdentityWhen := yamlMappingValue(t, apiIdentity, "if").Value
	testkit.ContainsAll(t, apiIdentityWhen, "github.event_name == 'push' && github.ref == 'refs/heads/main'", "needs.prepush.result == 'success'", "needs.prepush.outputs.api_release_identity_observation == 'true'")
	apiIdentityQueue := yamlMappingValue(t, apiIdentity, "concurrency")
	apiReleaseQueue := yamlMappingValue(t, yamlMappingValue(t, jobs, "deploy_api"), "concurrency")
	for _, key := range []string{"group", "queue", "cancel-in-progress"} {
		testkit.Requiref(t, yamlMappingValue(t, apiIdentityQueue, key).Value == yamlMappingValue(t, apiReleaseQueue, key).Value, "API release and identity observation must share the same non-canceling queue: %s", key)
	}
	apiIdentityPermissions := yamlMappingValue(t, apiIdentity, "permissions")
	testkit.Require(t, !(!reflect.DeepEqual(yamlMappingKeys(t, apiIdentityPermissions), []string{"contents"}) || yamlMappingValue(t, apiIdentityPermissions, "contents").Value != "read"), "API release identity observation must have read-only repository access")
	passiveInputs := yamlMappingValue(t, jobs, "passive_asn_input_observation")
	testkit.ContainsAll(t, yamlMappingValue(t, passiveInputs, "if").Value, "github.event_name == 'push' && github.ref == 'refs/heads/main'", "needs.prepush.result == 'success'", "needs.prepush.outputs.passive_asn_input_observation == 'true'")
	inputQueue := yamlMappingValue(t, passiveInputs, "concurrency")
	controllerReleaseQueue := yamlMappingValue(t, yamlMappingValue(t, jobs, "deploy_controller"), "concurrency")
	for _, key := range []string{"group", "queue", "cancel-in-progress"} {
		testkit.Requiref(t, yamlMappingValue(t, inputQueue, key).Value == yamlMappingValue(t, controllerReleaseQueue, key).Value, "Passive ASN observation must share the release queue: %s", key)
	}
	inputPermissions := yamlMappingValue(t, passiveInputs, "permissions")
	testkit.Require(t, !(!reflect.DeepEqual(yamlMappingKeys(t, inputPermissions), []string{"contents"}) || yamlMappingValue(t, inputPermissions, "contents").Value != "read"), "Passive ASN input observation must have read-only repository access")
}

func checkWriterHandoffs(t *testing.T, jobs *yaml.Node) {
	t.Helper()
	tlsIssuer := yamlMappingValue(t, jobs, "deploy_tls_issuer")
	issuerWhen := yamlMappingValue(t, tlsIssuer, "if").Value
	testkit.ContainsAll(t, issuerWhen, "github.event_name == 'push' && github.ref == 'refs/heads/main'", "needs.prepush.result == 'success'", "needs.prepush.outputs.tls_issuer_rehearsed == 'true'", "needs.component-build.result == 'success'", "'tls-issuer')")
	issuerQueue := yamlMappingValue(t, tlsIssuer, "concurrency")
	testkit.Require(t, !(yamlMappingValue(t, issuerQueue, "group").Value != "fugue-production-tls-issuer" || yamlMappingValue(t, issuerQueue, "cancel-in-progress").Value != "false" || yamlMappingValue(t, issuerQueue, "queue").Value != "max"), "TLS issuer must use its non-canceling release queue")
	issuerHandoff := yamlMappingValue(t, jobs, "tls_issuer_writer_handoff")
	testkit.Require(t, !(yamlMappingValue(t, issuerHandoff, "needs").Value != "prepush" || !strings.Contains(yamlMappingValue(t, issuerHandoff, "if").Value, "needs.prepush.outputs.tls_issuer_writer_handoff == 'true'") || yamlMappingValue(t, yamlMappingValue(t, issuerHandoff, "concurrency"), "group").Value != "fugue-production-tls-issuer"), "TLS handoff must require its own declaration and run on the TLS release queue")
	importWorker := yamlMappingValue(t, jobs, "deploy_database_import_worker")
	importWorkerWhen := yamlMappingValue(t, importWorker, "if").Value
	testkit.ContainsAll(t, importWorkerWhen, "github.event_name == 'push' && github.ref == 'refs/heads/main'", "needs.prepush.result == 'success'", "needs.prepush.outputs.database_import_worker_rehearsed == 'true'", "needs.component-build.result == 'success'", "'database-import-worker')")
	importQueue := yamlMappingValue(t, importWorker, "concurrency")
	testkit.Require(t, !(yamlMappingValue(t, importQueue, "group").Value != "fugue-production-database-import-worker" || yamlMappingValue(t, importQueue, "cancel-in-progress").Value != "false" || yamlMappingValue(t, importQueue, "queue").Value != "max"), "database import standby must use its non-canceling release queue")
	importObservation := yamlMappingValue(t, jobs, "database_import_handoff_observation")
	observationWhen := yamlMappingValue(t, importObservation, "if").Value
	testkit.Require(t, !(yamlMappingValue(t, importObservation, "needs").Value != "prepush" || !strings.Contains(observationWhen, "needs.prepush.outputs.database_import_handoff_observation == 'true'")), "database import observation must use standalone main-branch admission")
	importHandoff := yamlMappingValue(t, jobs, "database_import_writer_handoff")
	importHandoffWhen := yamlMappingValue(t, importHandoff, "if").Value
	testkit.ContainsAll(t, importHandoffWhen, "github.event_name == 'push' && github.ref == 'refs/heads/main'", "needs.prepush.result == 'success'", "needs.prepush.outputs.database_import_writer_handoff == 'true'", "needs.prepush.outputs.database_import_worker_rehearsed == 'true'")
	observationJobs := []string{"observation_writer_handoff", "quality_evidence_retention_handoff", "observation_sample_retention_handoff", "signed_heartbeat_retention_handoff"}
	for _, name := range append(observationJobs, "app_mail_reconcile_handoff") {
		job := yamlMappingValue(t, jobs, name)
		testkit.ContainsAll(t, yamlMappingValue(t, job, "if").Value, "github.event_name == 'push' && github.ref == 'refs/heads/main'", "needs.prepush.result == 'success'", "needs.prepush.outputs."+name+" == 'true'")
	}
	for _, name := range append(observationJobs, "deploy_observation_worker") {
		queue := yamlMappingValue(t, yamlMappingValue(t, jobs, name), "concurrency")
		testkit.Requiref(t, !(yamlMappingValue(t, queue, "group").Value != "fugue-production-observation-worker" || yamlMappingValue(t, queue, "cancel-in-progress").Value != "false" || yamlMappingValue(t, queue, "queue").Value != "max"), "%s must share the non-canceling observation release queue", name)
	}
	storageAudit := yamlMappingValue(t, jobs, "deploy_storage_audit_worker")
	storageAuditWhen := yamlMappingValue(t, storageAudit, "if").Value
	testkit.ContainsAll(t, storageAuditWhen, "github.event_name == 'push' && github.ref == 'refs/heads/main'", "needs.prepush.result == 'success'", "needs.prepush.outputs.storage_audit_worker_rehearsed == 'true'", "needs.component-build.result == 'success'", "needs.observability_configuration.result == 'success'", "needs.storage_policy.result == 'success'", "'storage-audit-worker')")
	storageActivation := yamlMappingValue(t, jobs, "storage_audit_activation")
	testkit.ContainsAll(t, yamlMappingValue(t, storageActivation, "if").Value, "github.event_name == 'push' && github.ref == 'refs/heads/main'", "needs.prepush.result == 'success'", "needs.prepush.outputs.storage_audit_activation == 'true'")
	for _, job := range []*yaml.Node{storageAudit, storageActivation} {
		queue := yamlMappingValue(t, job, "concurrency")
		testkit.Require(t, !(yamlMappingValue(t, queue, "group").Value != "fugue-production-storage-audit-worker" || yamlMappingValue(t, queue, "cancel-in-progress").Value != "false" || yamlMappingValue(t, queue, "queue").Value != "max"), "storage audit deployment and activation must share a non-canceling queue")
	}
	nodeWorker := yamlMappingValue(t, jobs, "node_worker_handoff")
	nodeWorkerWhen := yamlMappingValue(t, nodeWorker, "if").Value
	testkit.ContainsAll(t, nodeWorkerWhen, "github.event_name == 'push' && github.ref == 'refs/heads/main'", "needs.prepush.result == 'success'", "needs.production_maintenance_plan.outputs.worker != ''")
	for _, name := range []string{"node_worker_handoff", "front_replacement", "front_replacement_recovery", "front_serving_handoff", "front_public_recovery", "front_hostport_retirement"} {
		queue := yamlMappingValue(t, yamlMappingValue(t, jobs, name), "concurrency")
		testkit.Requiref(t, !(yamlMappingValue(t, queue, "group").Value != "fugue-production-front-executor-replacement" || yamlMappingValue(t, queue, "cancel-in-progress").Value != "false" || yamlMappingValue(t, queue, "queue").Value != "max"), "%s must share the non-canceling Front writer queue", name)
	}
}

func checkOriginRelayTrust(t *testing.T, jobs *yaml.Node) {
	t.Helper()
	relayTrust := yamlMappingValue(t, jobs, "edge_origin_relay_trust")
	relayWhen := yamlMappingValue(t, relayTrust, "if").Value
	relayQueue := yamlMappingValue(t, relayTrust, "concurrency")
	testkit.Require(t, !(yamlMappingValue(t, relayTrust, "needs").Value != "prepush" ||
		yamlMappingValue(t, relayTrust, "environment").Value != "production-edge-origin-relay" ||
		!strings.Contains(relayWhen, "github.event_name == 'push' && github.ref == 'refs/heads/main'") ||
		!strings.Contains(relayWhen, "needs.prepush.outputs.edge_origin_relay_trust == 'true'") ||
		yamlMappingValue(t, relayQueue, "group").Value != "fugue-production-edge-origin-relay-trust" ||
		yamlMappingValue(t, relayQueue, "cancel-in-progress").Value != "false" || yamlMappingValue(t, relayQueue, "queue").Value != "max"), "origin relay trust admission lost its main-only scoped environment, exact intent or queue")
	relaySource := testkit.Must(yaml.Marshal(relayTrust))(t)
	testkit.ContainsAll(t, string(relaySource), "git diff --quiet HEAD origin/main", "scripts.stage_edge_origin_relay_trust", "secrets.FUGUE_ORIGIN_RELAY_LEAF_PACKAGES", "edge-origin-relay-trust-receipt.json")
	relayPolicy := yamlMappingValue(t, jobs, "edge_origin_relay_policy")
	policyWhen := yamlMappingValue(t, relayPolicy, "if").Value
	policyConcurrency := yamlMappingValue(t, relayPolicy, "concurrency")
	testkit.Require(t, !(yamlMappingValue(t, relayPolicy, "needs").Value != "prepush" ||
		yamlMappingValue(t, relayPolicy, "environment").Value != "production-edge-origin-relay" ||
		!strings.Contains(policyWhen, "github.event_name == 'push' && github.ref == 'refs/heads/main'") ||
		!strings.Contains(policyWhen, "needs.prepush.outputs.edge_origin_relay_policy == 'true'") ||
		yamlMappingValue(t, policyConcurrency, "group").Value != yamlMappingValue(t, relayQueue, "group").Value ||
		yamlMappingValue(t, policyConcurrency, "cancel-in-progress").Value != "false" ||
		yamlMappingValue(t, policyConcurrency, "queue").Value != "max"), "relay lease publication must obey the tested main declaration and serialize with trust staging")
	relayPolicySource := testkit.Must(yaml.Marshal(relayPolicy))(t)
	testkit.ContainsAll(t, string(relayPolicySource), "git diff --quiet HEAD origin/main", "scripts.release_edge_origin_relay_policy", "secrets.FUGUE_ORIGIN_RELAY_SIGNED_LEASE", "edge-origin-relay-policy-receipt.json")
	testkit.Require(t, !(strings.Contains(string(relayPolicySource), "SIGNING_KEY") || strings.Contains(string(relayPolicySource), "LEAF_PACKAGES")), "relay policy publication must not receive renewable private material")
}

func checkStorageAndDNSRecovery(t *testing.T, jobs *yaml.Node, source string) {
	t.Helper()
	cleanup := yamlMappingValue(t, jobs, "longhorn_cleanup_executor_release")
	cleanupWhen := yamlMappingValue(t, cleanup, "if").Value
	testkit.Require(t, !(!strings.Contains(cleanupWhen, "github.event_name == 'push' && github.ref == 'refs/heads/main'") || !strings.Contains(cleanupWhen, "needs.prepush.result == 'success'") || !strings.Contains(cleanupWhen, "needs.production_maintenance_plan.outputs.cleanup_executor == 'true'") || strings.Contains(cleanupWhen, "schedule")), "online cleanup executor publication requires tested main release intent")
	cleanupQueue := yamlMappingValue(t, cleanup, "concurrency")
	testkit.Require(t, !(yamlMappingValue(t, cleanupQueue, "group").Value != "fugue-production-postgres-protection" || yamlMappingValue(t, cleanupQueue, "cancel-in-progress").Value != "false" || yamlMappingValue(t, cleanupQueue, "queue").Value != "max"), "executor publication must queue with database recovery without cancellation")
	cleanupYAML := testkit.Must(yaml.Marshal(cleanup))(t)
	testkit.ContainsAll(t, string(cleanupYAML), "git diff --quiet HEAD origin/main", "scripts.install_longhorn_snapshot_cleanup", "tests/snapshot-native-fold", "if: always()", "longhorn-cleanup-executor.json")
	testkit.Require(t, !(strings.Contains(string(cleanupYAML), "--apply") || strings.Contains(string(cleanupYAML), "scripts.reconcile_longhorn_snapshot_cleanup")), "the publication job must leave native reclamation to the online service")
	observerRelease := yamlMappingValue(t, jobs, "longhorn_cleanup_observer_release")
	if got := yamlMappingValue(t, observerRelease, "needs").Content; len(got) != 2 || got[0].Value != "prepush" || got[1].Value != "production_maintenance_plan" {
		t.Fatal("the snapshot observer must depend on tested, explicitly selected intent")
	}
	observerWhen := yamlMappingValue(t, observerRelease, "if").Value
	testkit.Require(t, !(!strings.Contains(observerWhen, "github.event_name == 'push' && github.ref == 'refs/heads/main'") || !strings.Contains(observerWhen, "needs.production_maintenance_plan.outputs.cleanup_observer == 'true'")), "the in-cluster snapshot observer must be installed only by tested main releases")
	observerYAML := testkit.Must(yaml.Marshal(observerRelease))(t)
	testkit.ContainsAll(t, string(observerYAML), "git diff --exit-code HEAD origin/main", "--dry-run=server", "create pods --subresource=exec", "delete snapshots.longhorn.io", "authorizes_deletion == false", "metadata.creationTimestamp > $published", "spec.timeZone", ".phase == \"blocked\"")
	testkit.Require(t, !strings.Contains(source, "scripts.reconcile_node_participation"), "continuous node participation belongs only to the installed Fugue API")
	for _, name := range []string{"postgres_volume_recovery", "postgres_protection"} {
		testkit.Requiref(t, yamlMappingValue(t, yamlMappingValue(t, jobs, name), "needs").Value == "production_maintenance_plan", "%s must follow declaration selection rather than the release lane", name)
	}
	recovery := yamlMappingValue(t, jobs, "postgres_volume_recovery")
	recoverySource := testkit.Must(yaml.Marshal(recovery))(t)
	testkit.Require(t, !(!strings.Contains(string(recoverySource), `"$REQUEST/review.json" "$REQUEST/approval.json" --apply`) || strings.Contains(string(recoverySource), "local-snapshot-review/approval.json")), "snapshot apply must consume only the newly selected approval")
	dnsWhen := yamlMappingValue(t, yamlMappingValue(t, jobs, "dns_observation_policy"), "if").Value
	testkit.Require(t, strings.Contains(dnsWhen, "needs.dns_configuration_plan.outputs.public_observation == 'true'"), "DNS public verification must not run on unrelated pushes")
	dnsPromotion := yamlMappingValue(t, jobs, "dns_authority_promotion")
	releaseHold := yamlMappingValue(t, jobs, "edge_release_hold")
	testkit.Require(t, yamlMappingValue(t, yamlMappingValue(t, jobs, "dynamic_quality_reconfiguration"), "needs").Value == "dynamic_quality_plan", "DNS availability configuration must not depend on code compilation or component deployment")
	testkit.Require(t, !(yamlMappingValue(t, releaseHold, "needs").Value != "edge_release_hold_plan" || yamlMappingValue(t, yamlMappingValue(t, releaseHold, "concurrency"), "group").Value != "${{ needs.edge_release_hold_plan.outputs.concurrency }}" || yamlMappingValue(t, yamlMappingValue(t, releaseHold, "concurrency"), "cancel-in-progress").Value != "false"), "release hold configuration must remain independent of builds and share the affected component fence")
	testkit.Equal(t, yamlMappingValue(t, dnsPromotion, "needs").Value, "dns_authority_promotion_plan", "private DNS configuration must not depend on a code rollout")
	testkit.Equal(t, yamlMappingValue(t, yamlMappingValue(t, dnsPromotion, "concurrency"), "group").Value, "fugue-production-dns-authority-configuration", "private DNS promotion must serialize with its staging authority")
	testkit.Require(t, strings.Contains(source, `scripts/build_dns_observation_verifier.sh "$revision" "$RUNNER_TEMP/private-dns-verifier"`), "private DNS recovery must select an explicit compatible verifier revision")
}

func checkCapacityAndControllerQueues(t *testing.T, jobs *yaml.Node) {
	t.Helper()
	nodePolicy := yamlMappingValue(t, jobs, "node_resource_policy")
	controlPlaneCPU := yamlMappingValue(t, jobs, "control_plane_cpu")
	controlPlaneWhen := yamlMappingValue(t, controlPlaneCPU, "if").Value
	testkit.Require(t, !(yamlMappingValue(t, controlPlaneCPU, "needs").Value != "production_maintenance_plan" ||
		!strings.Contains(controlPlaneWhen, "github.event_name == 'push' && github.ref == 'refs/heads/main'") ||
		!strings.Contains(controlPlaneWhen, "needs.production_maintenance_plan.outputs.control_plane_cpu == 'true'") ||
		yamlMappingValue(t, yamlMappingValue(t, controlPlaneCPU, "concurrency"), "group").Value !=
			yamlMappingValue(t, yamlMappingValue(t, nodePolicy, "concurrency"), "group").Value), "control-plane CPU policy must run only on a declared production change and share the host-maintenance fence")
	testkit.Equal(t, yamlMappingValue(t, nodePolicy, "needs").Value, "production_maintenance_plan", "local node capacity policy publication must remain independent of code builds")
	localNodePolicyWhen := yamlMappingValue(t, nodePolicy, "if").Value
	testkit.Requiref(t, !(strings.Contains(localNodePolicyWhen, "'schedule'") || !strings.Contains(localNodePolicyWhen, "needs.production_maintenance_plan.outputs.local_node_resources == 'true'")), "the control-plane host timer must reconcile independently of Actions: %s", localNodePolicyWhen)
	remoteNodePolicyWhen := yamlMappingValue(t, yamlMappingValue(t, jobs, "node_resource_policy_tasks"), "if").Value
	testkit.Require(t, strings.Contains(remoteNodePolicyWhen, "github.event_name == 'schedule'"), "preserve remote policy recovery until updater rehydration is verified")
	memoryMaintenance := yamlMappingValue(t, jobs, "k3s_agent_memory_maintenance")
	memoryWhen := yamlMappingValue(t, memoryMaintenance, "if").Value
	memoryConcurrency := yamlMappingValue(t, memoryMaintenance, "concurrency")
	memoryRun := testkit.Must(yaml.Marshal(memoryMaintenance))(t)
	memoryNeeds := yamlMappingValue(t, memoryMaintenance, "needs")
	testkit.Require(t, memoryNeeds.Kind == yaml.SequenceNode && len(memoryNeeds.Content) == 2 &&
		memoryNeeds.Content[0].Value == "prepush" && memoryNeeds.Content[1].Value == "production_maintenance_plan" &&
		strings.Contains(memoryWhen, "needs.prepush.result == 'success'") &&
		strings.Contains(memoryWhen, "needs.production_maintenance_plan.outputs.k3s_agent_memory == 'true'") &&
		yamlMappingValue(t, memoryMaintenance, "environment").Value == "production" &&
		yamlMappingValue(t, memoryConcurrency, "group").Value == "fugue-k3s-agent-memory-maintenance" &&
		yamlMappingValue(t, memoryConcurrency, "cancel-in-progress").Value == "false",
		"K3s agent memory maintenance must require its explicit production declaration and serialize")
	testkit.ContainsAll(t, string(memoryRun), "scripts/publish_k3s_agent_memory.py", "FUGUE_API_KEY", "--wait-seconds 840")
	cpuPolicy := yamlMappingValue(t, jobs, "managed_postgres_cpu_policy")
	// Both lanes mutate the controller but are independent release intents.
	// GitHub's default single pending slot lets a no-op configuration job
	// cancel an already-built executable release before it gets a runner.
	for _, name := range []string{"managed_postgres_cpu_policy", "deploy_controller", "deploy_api", "app_mail_reconcile_handoff"} {
		concurrency := yamlMappingValue(t, yamlMappingValue(t, jobs, name), "concurrency")
		testkit.Require(t, !(yamlMappingValue(t, concurrency, "group").Value != "fugue-production-controller" || yamlMappingValue(t, concurrency, "cancel-in-progress").Value != "false" || yamlMappingValue(t, concurrency, "queue").Value != "max"), "controller configuration and executable lanes must serialize without replacing pending intents")
	}
	testkit.Require(t, !(yamlMappingValue(t, cpuPolicy, "needs").Value != "managed_postgres_cpu_policy_plan" || yamlMappingValue(t, cpuPolicy, "if").Value != "${{ needs.managed_postgres_cpu_policy_plan.outputs.changed == 'true' }}"), "CPU policy must acquire production serialization only for changed configuration")
	for _, key := range yamlMappingKeys(t, yamlMappingValue(t, jobs, "managed_postgres_cpu_policy_plan")) {
		testkit.Require(t, !(key == "needs" || key == "concurrency"), "CPU intent selection must remain independent of builds and production serialization")
	}
}

func checkManagedSSH(t *testing.T, jobs *yaml.Node, source string) {
	t.Helper()
	offlineConfiguration := yamlMappingValue(t, jobs, "edge_offline_configuration")
	testkit.Require(t, yamlMappingValue(t, offlineConfiguration, "environment").Value == "production", "offline intent bypasses production environment")
	sshMaintenance := yamlMappingValue(t, jobs, "managed_ssh_identity_maintenance")
	testkit.Require(t, yamlMappingValue(t, sshMaintenance, "environment").Value == "production", "SSH identity maintenance bypasses production environment")
	sshTransport := yamlMappingValue(t, jobs, "managed_ssh_transport")
	testkit.Require(t, yamlMappingValue(t, sshTransport, "environment").Value == "production", "SSH transport bypasses production environment")
	testkit.Require(t, yamlMappingValue(t, sshTransport, "timeout-minutes").Value == "40", "SSH transport budget must accommodate eight sequential bounded observation windows and compensation")
	sshTransportRaw := testkit.Must(yaml.Marshal(sshTransport))(t)
	testkit.ContainsAll(t, string(sshTransportRaw), "transport-operation.json", "git fetch origin main", "git diff --quiet HEAD origin/main", "scripts.run_managed_ssh_transport", "scripts.test_select_managed_ssh_transport", "scripts.test_observe_managed_ssh_front", "FUGUE_MANAGED_SSH_CANARY_KEY", "cmd/fugue-ssh-probe")
	sshFrontStage := yamlMappingValue(t, jobs, "managed_ssh_front_stage")
	testkit.Require(t, yamlMappingValue(t, sshFrontStage, "environment").Value == "production", "SSH front staging bypasses production environment")
	sshFrontStageRaw := testkit.Must(yaml.Marshal(sshFrontStage))(t)
	testkit.ContainsAll(t, string(sshFrontStageRaw), "front-stage.json", "git fetch origin main", "git diff --quiet HEAD origin/main", "scripts.stage_managed_ssh_fronts", "--verify-artifact-run", "actions/download-artifact@", "scripts.test_stage_managed_ssh_fronts", "--validate-only")
	fixedNodeRetention := yamlMappingValue(t, jobs, "fixed_node_retention")
	maintenancePlan := yamlMappingValue(t, jobs, "production_maintenance_plan")
	testkit.Require(t, yamlMappingValue(t, maintenancePlan, "runs-on").Value == "ubuntu-latest", "maintenance selection must not occupy the production runner")
	for _, name := range []string{"managed_ssh_identity_maintenance", "managed_ssh_transport", "fixed_node_retention"} {
		job := yamlMappingValue(t, jobs, name)
		want := "${{ needs.production_maintenance_plan.outputs." + name + " == 'true' }}"
		testkit.Requiref(t, !(yamlMappingValue(t, job, "needs").Value != "production_maintenance_plan" || yamlMappingValue(t, job, "if").Value != want), "%s must be selected before entering production, independently of builds and releases", name)
	}
	for _, name := range []string{"managed_ssh_front_stage", "managed_ssh_handoff_observation", "managed_ssh_keyrings", "agent_edge_activation", "agent_edge_shadow_policy", "edge_offline_configuration", "cell_member_enrollment", "agent_edge_trust", "worker_standby_observation", "front_observation", "front_probe_transport", "observability_configuration", "storage_policy", "drain_observation_access", "diagnostics_configuration"} {
		job := yamlMappingValue(t, jobs, name)
		want := "${{ contains(fromJSON(needs.production_maintenance_plan.outputs.jobs || '[]'), '" + name + "') }}"
		testkit.Requiref(t, !(yamlMappingValue(t, job, "needs").Value != "production_maintenance_plan" || yamlMappingValue(t, job, "if").Value != want), "%s must be selected before entering production, independently of builds and releases", name)
	}
	fixedNodeRetentionRaw := testkit.Must(yaml.Marshal(fixedNodeRetention))(t)
	testkit.ContainsAll(t, string(fixedNodeRetentionRaw), "scripts/reconcile_fixed_node_retention.py", "scripts.test_reconcile_fixed_node_retention", "deploy/environments/production/fixed-node-retention", "--apply")
	sshFrontArtifact := yamlMappingValue(t, jobs, "managed_ssh_front_artifact")
	testkit.Require(t, !(yamlMappingValue(t, sshFrontArtifact, "needs").Value != "prepush" || yamlMappingValue(t, sshFrontArtifact, "runs-on").Value != "ubuntu-latest"), "SSH front artifact must be verified away from production")
	sshFrontArtifactRaw := testkit.Must(yaml.Marshal(sshFrontArtifact))(t)
	testkit.ContainsAll(t, string(sshFrontArtifactRaw), "Dockerfile.ssh-front", "scripts.verify_ssh_front_image", "scripts.test_verify_ssh_front_image", "--metadata-file", "org.opencontainers.image.revision", "fugue-ssh-front-artifact-")
	testkit.NotContainsAny(t, string(sshFrontArtifactRaw), "KUBECONFIG", "kubectl apply", "self-hosted", "deploy-declarative-component")
	sshRuntime := yamlMappingValue(t, jobs, "managed_ssh_runtime")
	sshRuntimePlan := yamlMappingValue(t, jobs, "managed_ssh_runtime_plan")
	testkit.Require(t, !(yamlMappingValue(t, sshRuntime, "needs").Value != "managed_ssh_runtime_plan" || !strings.Contains(yamlMappingValue(t, sshRuntime, "if").Value, "needs.managed_ssh_runtime_plan.outputs.changed == 'true'")), "SSH runtime must select configuration before acquiring its concurrency fence")
	testkit.Require(t, yamlMappingValue(t, sshRuntimePlan, "runs-on").Value == "ubuntu-latest", "SSH runtime selection must not occupy the production runner")
	for _, key := range yamlMappingKeys(t, sshRuntimePlan) {
		testkit.Require(t, !(key == "needs" || key == "concurrency" || key == "environment"), "SSH runtime selection must remain independent of code builds and writer fences")
	}
	testkit.Require(t, yamlMappingValue(t, sshRuntime, "environment").Value == "production", "SSH runtime configuration bypasses production environment")
	sshRuntimeRaw := testkit.Must(yaml.Marshal(sshRuntime))(t)
	testkit.ContainsAll(t, string(sshRuntimeRaw), "git fetch origin main", "git diff --quiet HEAD origin/main", "artifactSourceCommit", "artifactRunID", "actions/download-artifact@", "--verify-artifact-run", "scripts.test_reconcile_managed_ssh_runtime", "--validate-only", "fugue-production-managed-ssh-runtime", "managed-ssh-receipt.json")
	storagePolicy := yamlMappingValue(t, jobs, "storage_policy")
	testkit.Require(t, yamlMappingValue(t, storagePolicy, "needs").Value == "production_maintenance_plan", "storage format/budget recovery may depend only on hosted intent selection")
	testkit.Require(t, yamlMappingValue(t, storagePolicy, "environment").Value == "production", "storage policy bypasses production environment")
	sshArtifact := yamlMappingValue(t, jobs, "managed_ssh_artifact")
	testkit.Require(t, !(yamlMappingValue(t, sshArtifact, "needs").Value != "prepush" || yamlMappingValue(t, sshArtifact, "runs-on").Value != "ubuntu-latest"), "managed SSH artifact must be built and tested off production")
	sshArtifactRaw := testkit.Must(yaml.Marshal(sshArtifact))(t)
	testkit.ContainsAll(t, string(sshArtifactRaw), "Dockerfile.managed-ssh", "scripts.verify_managed_ssh_image", "org.opencontainers.image.revision", "managed-ssh-receipt.json", "--platform linux/amd64", "--push")
	sshControl := yamlMappingValue(t, jobs, "deploy_ssh_control")
	sshControlRaw := testkit.Must(yaml.Marshal(sshControl))(t)
	testkit.ContainsAll(t, string(sshControlRaw), "deploy_schema", "fugue-production-ssh-control", "./.github/actions/deploy-declarative-component", "component: ssh-control")
	sshKeys := yamlMappingValue(t, jobs, "managed_ssh_keyrings")
	testkit.Require(t, yamlMappingValue(t, sshKeys, "environment").Value == "production", "SSH keyring publication requires the production environment")
	sshKeysRaw := testkit.Must(yaml.Marshal(sshKeys))(t)
	testkit.ContainsAll(t, string(sshKeysRaw), "deploy/environments/production/managed-ssh/keys.json", "git fetch origin main", "git diff --quiet HEAD origin/main", "scripts.test_reconcile_managed_ssh_keys", "--validate-only", "fugue-production-managed-ssh-keyrings", "selected == 'true'", "secrets.FUGUE_MANAGED_SSH_KEYRINGS_JSON")
	testkit.Require(t, !strings.Contains(source, `git diff --quiet "$base" HEAD -- "$config" scripts/publish_agent_edge_shadow.py scripts/test_publish_agent_edge_shadow.py; then`), "shared API client code must not replay an initial Agent shadow configuration")
}

func checkDNSAndMembership(t *testing.T, jobs *yaml.Node) {
	t.Helper()
	renewal := yamlMappingValue(t, jobs, "producer_publication_renewal")
	testkit.Require(t, !(yamlMappingValue(t, renewal, "needs").Value != "cell_producer_plan" || !strings.Contains(yamlMappingValue(t, renewal, "if").Value, "needs.cell_producer_plan.outputs.renewal == 'true'")), "producer renewal must select changed configuration before entering the shared queue")
	renewalSelectionPlan := yamlMappingValue(t, jobs, "cell_producer_plan")
	for _, key := range yamlMappingKeys(t, renewalSelectionPlan) {
		testkit.Require(t, !(key == "needs" || key == "environment" || key == "concurrency"), "producer configuration selection cannot depend on builds or acquire production locks")
	}
	testkit.Require(t, !(yamlMappingValue(t, renewalSelectionPlan, "runs-on").Value != "ubuntu-latest" || yamlMappingValue(t, yamlMappingValue(t, renewalSelectionPlan, "permissions"), "contents").Value != "read"), "producer configuration selection requires only a disposable read-only runner")
	producerSelectionRaw := testkit.Must(yaml.Marshal(renewalSelectionPlan))(t)
	testkit.Require(t, !(strings.Contains(string(producerSelectionRaw), "secrets.") || !strings.Contains(string(producerSelectionRaw), "producer-renewal/renewal.json") || !strings.Contains(string(producerSelectionRaw), "renewal=true")), "producer renewal selection lost its read-only declaration boundary")
	renewalRaw := testkit.Must(yaml.Marshal(renewal))(t)
	testkit.Require(t, yamlMappingValue(t, renewal, "environment").Value == "production", "producer recovery bypasses production environment")
	testkit.ContainsAll(t, string(renewalRaw), "deploy/environments/production/producer-renewal/renewal.json", "git fetch origin main", "scripts.test_renew_producer_publication", "scripts.renew_producer_publication", "fugue-production-cell-producer-shadow", "--evidence", "selected == 'true'")
	retirement := yamlMappingValue(t, jobs, "dns_selector_retirement")
	testkit.Require(t, !(yamlMappingValue(t, retirement, "needs").Value != "dns_selector_retirement_plan" || yamlMappingValue(t, retirement, "environment").Value != "production"), "retirement configuration must remain independent of code release")
	retirementRaw := testkit.Must(yaml.Marshal(retirement))(t)
	testkit.ContainsAll(t, string(retirementRaw), "git fetch origin main", "scripts.test_retire_dns_selector", "scripts.retire_dns_selector", "fugue-production-cell-producer-shadow", "--evidence", "selected == 'true'")
	dnsProbeEgress := yamlMappingValue(t, jobs, "dns_probe_egress")
	dnsProbePlan := yamlMappingValue(t, jobs, "dns_probe_egress_plan")
	testkit.Require(t, !(yamlMappingValue(t, dnsProbePlan, "runs-on").Value != "ubuntu-latest" || yamlMappingValue(t, dnsProbeEgress, "needs").Value != "dns_probe_egress_plan" || !strings.Contains(yamlMappingValue(t, dnsProbeEgress, "if").Value, "needs.dns_probe_egress_plan.outputs.selected == 'true'") || yamlMappingValue(t, dnsProbeEgress, "environment").Value != "production"), "DNS probe egress requires independent changed-intent admission and production scope")
	for _, key := range yamlMappingKeys(t, dnsProbePlan) {
		testkit.Require(t, key != "needs", "DNS network configuration recovery cannot depend on code release jobs")
	}
	dnsProbeRaw := testkit.Must(yaml.Marshal(dnsProbeEgress))(t)
	testkit.ContainsAll(t, string(dnsProbeRaw), "git fetch origin main", "scripts.test_reconcile_dns_probe_egress", "scripts.reconcile_dns_probe_egress", "--validate-only", "--apply --evidence", "fugue-production-dns-probe-egress", "dns-probe-egress.json")
	dnsStage := yamlMappingValue(t, jobs, "dns_authority_stage")
	dnsStagePlan := yamlMappingValue(t, jobs, "dns_authority_stage_plan")
	testkit.Require(t, !(yamlMappingValue(t, dnsStage, "needs").Value != "dns_authority_stage_plan" || yamlMappingValue(t, dnsStagePlan, "runs-on").Value != "ubuntu-latest" || !strings.Contains(yamlMappingValue(t, dnsStage, "if").Value, "needs.dns_authority_stage_plan.outputs.selected == 'true'")), "DNS configuration must independently select one changed declaration without depending on code builds")
	testkit.Require(t, yamlMappingValue(t, dnsStage, "environment").Value == "production", "DNS staging bypasses production environment")
	dnsStageRaw := testkit.Must(yaml.Marshal(dnsStage))(t)
	testkit.ContainsAll(t, string(dnsStageRaw), "deploy/environments/production/dns-authority-stage", "one DNS staging declaration per atom", "scripts.stage_dns_authority_transition", "fugue-production-dns-authority-configuration", "git fetch origin main", "selected == 'true'", "FUGUE_API_KEY", "dns-authority-stage.json")
	memberEnrollment := yamlMappingValue(t, jobs, "cell_member_enrollment")
	memberRaw := testkit.Must(yaml.Marshal(memberEnrollment))(t)
	testkit.ContainsAll(t, string(memberRaw), "deploy/environments/production/cell-member-enrollment", "one Cell member per enrollment atom", "scripts.enroll_cell_member", "selected == 'true'", "fugue-production-cell-member-enrollment", "git fetch origin main")
	testkit.Require(t, yamlMappingValue(t, memberEnrollment, "environment").Value == "production", "member enrollment bypasses production environment")
	reconfiguration := yamlMappingValue(t, jobs, "cell_producer_reconfiguration")
	producerPlan := yamlMappingValue(t, jobs, "cell_producer_plan")
	testkit.Require(t, !(yamlMappingValue(t, producerPlan, "runs-on").Value != "ubuntu-latest" || yamlMappingValue(t, reconfiguration, "needs").Value != "cell_producer_plan" || !strings.Contains(yamlMappingValue(t, reconfiguration, "if").Value, "needs.cell_producer_plan.outputs.reconfiguration == 'true'")), "only changed producer reconfigurations may enter the shared production queue")
	for _, key := range yamlMappingKeys(t, producerPlan) {
		testkit.Require(t, key != "needs", "existing Cell configuration must remain independent of code builds")
	}
	producerPlanRaw := testkit.Must(yaml.Marshal(producerPlan))(t)
	testkit.ContainsAll(t, string(producerPlanRaw), "deploy/environments/production/cell-producers", "deploy/environments/production/cell-producer-reconfiguration", "deploy/environments/production/cell-membership-expansion", "one Cell producer declaration per configuration atom", "shadow=true", "reconfiguration=true")
	reconfigurationRaw := testkit.Must(yaml.Marshal(reconfiguration))(t)
	testkit.ContainsAll(t, string(reconfigurationRaw), "deploy/environments/production/cell-producer-reconfiguration", "deploy/environments/production/cell-membership-expansion", "one existing Cell producer per configuration atom", "scripts.reconfigure_cell_producer", "scripts.expand_cell_membership", "selected == 'true'", "fugue-production-cell-producer-shadow")
	testkit.Require(t, yamlMappingValue(t, reconfiguration, "environment").Value == "production", "existing Cell configuration requires production environment")
}

func checkCellAndAgentPublication(t *testing.T, jobs *yaml.Node, source string) {
	t.Helper()
	cellPromotion := yamlMappingValue(t, jobs, "cell_route_promotion")
	cellPromotionPlan := yamlMappingValue(t, jobs, "cell_route_promotion_plan")
	testkit.Require(t, !(yamlMappingValue(t, cellPromotion, "needs").Value != "cell_route_promotion_plan" || yamlMappingValue(t, cellPromotionPlan, "runs-on").Value != "ubuntu-latest" || !strings.Contains(yamlMappingValue(t, cellPromotion, "if").Value, "needs.cell_route_promotion_plan.outputs.selected == 'true'")), "private Cell promotion must independently select an explicit changed declaration")
	for _, key := range yamlMappingKeys(t, cellPromotionPlan) {
		testkit.Require(t, key != "needs", "private Cell publication cannot depend on a code-release job")
	}
	testkit.Require(t, !(yamlMappingValue(t, cellPromotion, "environment").Value != "production" || !strings.Contains(source, "python3 -m scripts.promote_cell_routes")), "private Cell promotion requires bounded production observation")
	cellInventory := yamlMappingValue(t, jobs, "cell_inventory_enrollment")
	cellInventoryPlan := yamlMappingValue(t, jobs, "cell_inventory_plan")
	testkit.Require(t, !(yamlMappingValue(t, cellInventory, "needs").Value != "cell_inventory_plan" || yamlMappingValue(t, cellInventoryPlan, "runs-on").Value != "ubuntu-latest" || !strings.Contains(yamlMappingValue(t, cellInventory, "if").Value, "needs.cell_inventory_plan.outputs.selected == 'true'")), "only changed inventory declarations may enter the shared production queue")
	for _, key := range yamlMappingKeys(t, cellInventoryPlan) {
		testkit.Require(t, key != "needs", "initial cell inventory configuration cannot depend on code-release jobs")
	}
	testkit.Require(t, !(yamlMappingValue(t, cellInventory, "environment").Value != "production" || !strings.Contains(source, "python3 -m scripts.bootstrap_cell_inventory") || !strings.Contains(source, "deploy/environments/production/cell-inventory")), "initial cell inventory requires explicit production inputs and the bounded verifier")
	cellProducer := yamlMappingValue(t, jobs, "cell_producer_shadow")
	testkit.Require(t, !(yamlMappingValue(t, cellProducer, "needs").Value != "cell_producer_plan" || !strings.Contains(yamlMappingValue(t, cellProducer, "if").Value, "needs.cell_producer_plan.outputs.shadow == 'true'")), "only changed shadow declarations may enter the shared production queue")
	testkit.Require(t, !(yamlMappingValue(t, cellProducer, "environment").Value != "production" || !strings.Contains(source, "python3 -m scripts.bootstrap_cell_producer") || !strings.Contains(source, "deploy/environments/production/cell-producers")), "cell shadow enrollment must use explicit production inputs and the bounded publisher")
	cellTrust := yamlMappingValue(t, jobs, "cell_trust")
	cellTrustPlan := yamlMappingValue(t, jobs, "cell_trust_plan")
	testkit.Require(t, !(yamlMappingValue(t, cellTrust, "needs").Value != "cell_trust_plan" || yamlMappingValue(t, cellTrustPlan, "runs-on").Value != "ubuntu-latest" || !strings.Contains(yamlMappingValue(t, cellTrust, "if").Value, "needs.cell_trust_plan.outputs.selected == 'true'")), "only changed trust declarations may enter the shared production queue")
	for _, key := range yamlMappingKeys(t, cellTrustPlan) {
		testkit.Require(t, key != "needs", "cell trust configuration recovery cannot depend on a code release")
	}
	testkit.Require(t, !(yamlMappingValue(t, cellTrust, "environment").Value != "production" || !strings.Contains(source, "scripts/reconcile_cell_trust.py") || !strings.Contains(source, "secrets[steps.trust.outputs.material_secret]")), "cell trust must use the explicit encrypted production declaration")
	cellTrustRaw := testkit.Must(yaml.Marshal(cellTrust))(t)
	testkit.ContainsAll(t, string(cellTrustRaw), "fugue.cell-trust/v2", "'git', 'show'", "digest(previous) != config['previousDigest']", "previous['generation'] != config['previousGeneration']", "--previous", "cell-trust-previous.json", "git diff --quiet HEAD origin/main")
	agentActivation := yamlMappingValue(t, jobs, "agent_edge_activation")
	testkit.Require(t, !(yamlMappingValue(t, agentActivation, "environment").Value != "production" || !strings.Contains(source, "Retain activation evidence before publication") || !strings.Contains(source, "Retain selected-traffic verification witness")), "Agent activation requires retained evidence before publication and LKG verification")
	testkit.Require(t, !strings.Contains(source, `scripts/test_activate_agent_edge_policy.py cmd/fugue-agent-edge-keyring .github/workflows/ci.yml; then`), "unrelated workflow jobs must not republish or re-attest an unchanged Agent policy")
	agentPolicy := yamlMappingValue(t, jobs, "agent_edge_shadow_policy")
	testkit.Require(t, !(yamlMappingValue(t, agentPolicy, "environment").Value != "production" || !strings.Contains(source, "scripts/publish_agent_edge_shadow.py deploy/environments/production/agent-edge-policy/shadow.json")), "Agent observation policy must use its independent declarative publisher")
	agentTrust := yamlMappingValue(t, jobs, "agent_edge_trust")
	trustSource := testkit.Must(yaml.Marshal(agentTrust))(t)
	testkit.Require(t, !(yamlMappingValue(t, agentTrust, "environment").Value != "production" || !strings.Contains(string(trustSource), "secrets.FUGUE_AGENT_EDGE_SIGNING_KEYRING") || !strings.Contains(string(trustSource), "scripts/reconcile_agent_edge_trust.py") || !strings.Contains(string(trustSource), "--check") || strings.Contains(string(trustSource), " generate ")), "Agent trust requires explicit encrypted material, independent reconciliation and read-back; no implicit root generation")
	dnsTransport := yamlMappingValue(t, jobs, "dns_transport")
	for _, key := range yamlMappingKeys(t, dnsTransport) {
		testkit.Require(t, !(key == "needs" && yamlMappingValue(t, dnsTransport, key).Value != "dns_configuration_plan"), "DNS transport recovery must not depend on rebuilding consumer code")
	}
	dnsTransportSource := testkit.Must(os.ReadFile("../../scripts/dns_transport_ci.sh"))(t)
	dnsTransportScript := string(dnsTransportSource)
	testkit.Require(t, !(yamlMappingValue(t, dnsTransport, "environment").Value != "production" || !strings.Contains(source, "scripts/dns_transport_ci.sh prewrite") || !strings.Contains(source, "scripts/dns_transport_ci.sh apply") || !strings.Contains(dnsTransportScript, `scripts.reconcile_dns_transport "$config" --apply`) || !strings.Contains(dnsTransportScript, "scripts.platform_acme_dns_handoff")), "DNS transport must use the production declarative reconciler")
	frontObservation := yamlMappingValue(t, jobs, "front_external_observation")
	testkit.Require(t, strings.Contains(yamlMappingValue(t, frontObservation, "if").Value, "needs.front_probe_transport.outputs.observation_target != ''"), "external probe verification must bind to the exact declared transition witness")
}

func checkMaintenanceAndArtifactGates(t *testing.T, jobs *yaml.Node, source string) {
	t.Helper()
	maintenance := yamlMappingValue(t, jobs, "production_maintenance_plan")
	testkit.Require(t, !(yamlMappingValue(t, maintenance, "runs-on").Value != "ubuntu-latest" || yamlMappingValue(t, maintenance, "if").Value != "${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}"), "production maintenance selection must run outside production and only on main pushes")
	for _, name := range []string{"app_tcp_transport", "compiler_input_storage", "external_controller_release", "automation_shadow_writer_handoff"} {
		job := yamlMappingValue(t, jobs, name)
		needs := yamlMappingValue(t, job, "needs")
		guard := "${{ needs.prepush.result == 'success' && contains(fromJSON(needs.production_maintenance_plan.outputs.jobs), '" + name + "') }}"
		testkit.Requiref(t, !(needs.Kind != yaml.SequenceNode || len(needs.Content) != 2 || needs.Content[0].Value != "prepush" || needs.Content[1].Value != "production_maintenance_plan" || yamlMappingValue(t, job, "if").Value != guard || yamlMappingValue(t, job, "environment").Value != "production"), "%s must require exact hosted selection and the existing production CI gate", name)
	}
	testkit.Require(t, !(!strings.Contains(source, "steps.selected.outputs.apply == 'true'") || !strings.Contains(source, "Persist the controller recovery witness before mutation")), "external controller release needs an explicit intent and durable prewrite witness")
	cnpgCandidate := yamlMappingValue(t, jobs, "cnpg_candidate_artifact")
	testkit.Require(t, !(yamlMappingValue(t, cnpgCandidate, "runs-on").Value != "ubuntu-latest" || yamlMappingValue(t, cnpgCandidate, "needs").Value != "prepush"), "third-party candidate verification requires prepush and an isolated hosted runner")
	testkit.Require(t, strings.Contains(source, "scripts/verify_cnpg_candidate.py \"$IMAGE_REPOSITORY@$digest\" \"$SOURCE_SHA\""), "CNPG candidate must verify retained manager binaries by immutable image identity")
	drainAccess := yamlMappingValue(t, jobs, "drain_observation_access")
	testkit.Require(t, !(yamlMappingValue(t, drainAccess, "environment").Value != "production" || !strings.Contains(source, "get pods --subresource=proxy")), "drain access requires the production environment and exact subresource validation")
	drainArtifact := yamlMappingValue(t, jobs, "drain_observer_artifact")
	testkit.Require(t, !(yamlMappingValue(t, drainArtifact, "runs-on").Value != "ubuntu-latest" || yamlMappingValue(t, drainArtifact, "needs").Value != "prepush"), "drain artifact verification requires prepush and an isolated hosted runner")
	testkit.Require(t, strings.Contains(source, "scripts/smoke_drain_agent.py \"$IMAGE_REPOSITORY@$digest\" \"$SOURCE_SHA\""), "drain observer artifact must exercise the exact immutable image")
	memoryPolicy := yamlMappingValue(t, jobs, "workload_memory_policy")
	for _, key := range yamlMappingKeys(t, memoryPolicy) {
		testkit.Require(t, key != "needs", "memory admission policy recovery must not depend on a code build")
	}
	testkit.Require(t, yamlMappingValue(t, memoryPolicy, "environment").Value == "production", "memory policy requires the production environment")
	testkit.Require(t, strings.Contains(source, "scripts/reconcile_workload_memory.py deploy/environments/production/workload-memory/policy.json --apply"), "memory policy must use the versioned configuration reconciler")
}

func checkConfigurationAndDiagnostics(t *testing.T, jobs *yaml.Node, source string) {
	t.Helper()
	// Database configuration recovery must not depend on building application code.
	protection := yamlMappingValue(t, jobs, "postgres_protection")
	testkit.Require(t, yamlMappingValue(t, protection, "environment").Value == "production", "database protection must use the protected production environment")
	observabilityConfig := yamlMappingValue(t, jobs, "observability_configuration")
	placement := yamlMappingValue(t, jobs, "edge_placement")
	testkit.ContainsAll(t, yamlMappingValue(t, placement, "if").Value, "needs.prepush.result == 'success'", "needs.production_maintenance_plan.outputs.jobs", "'edge_placement'")
	testkit.Equal(t, yamlMappingValue(t, yamlMappingValue(t, placement, "concurrency"), "group").Value, "fugue-production-front-executor-replacement")
	for _, name := range []string{"deploy_observation_worker", "deploy_storage_audit_worker"} {
		job := yamlMappingValue(t, jobs, name)
		testkit.Requiref(t, strings.Contains(yamlMappingValue(t, job, "if").Value, "needs.production_maintenance_plan.result == 'success'"), "%s must fail closed when the hosted maintenance selector fails", name)
		for _, prerequisite := range []string{"observability_configuration", "storage_policy"} {
			predicate := "contains(fromJSON(needs.production_maintenance_plan.outputs.jobs || '[]'), '" + prerequisite + "')"
			want := "(" + predicate + " && needs." + prerequisite + ".result == 'success' || !" + predicate + " && needs." + prerequisite + ".result == 'skipped')"
			testkit.Requiref(t, strings.Contains(yamlMappingValue(t, job, "if").Value, want), "%s must only accept a skipped %s when the exact push had no corresponding changes", name, prerequisite)
		}
	}
	testkit.Require(t, yamlMappingValue(t, observabilityConfig, "environment").Value == "production", "configuration lane requires production environment")
	observabilityQueue := yamlMappingValue(t, observabilityConfig, "concurrency")
	testkit.Require(t, !(yamlMappingValue(t, observabilityQueue, "queue").Value != "max" || yamlMappingValue(t, observabilityQueue, "cancel-in-progress").Value != "false"), "push-scoped observability declarations must not be evicted by later pushes")
	diagnosticConfig := yamlMappingValue(t, jobs, "diagnostics_configuration")
	diagnosticQueue := yamlMappingValue(t, diagnosticConfig, "concurrency")
	testkit.Require(t, !(yamlMappingValue(t, diagnosticQueue, "queue").Value != "max" || yamlMappingValue(t, diagnosticQueue, "cancel-in-progress").Value != "false"), "push-scoped diagnostic catalogs must not be evicted by later pushes")
	testkit.Require(t, yamlMappingValue(t, diagnosticConfig, "environment").Value == "production", "diagnostic configuration requires the production environment")
	activation := yamlMappingValue(t, jobs, "diagnostics_package_activation")
	testkit.Require(t, !(yamlMappingValue(t, activation, "needs").Value != "diagnostic_packages" || !strings.Contains(yamlMappingValue(t, activation, "if").Value, "runner_image != ''")), "diagnostic package activation requires a verified immutable package output")
	activationQueue := yamlMappingValue(t, activation, "concurrency")
	testkit.Require(t, !(yamlMappingValue(t, activationQueue, "group").Value != yamlMappingValue(t, diagnosticQueue, "group").Value || yamlMappingValue(t, activationQueue, "queue").Value != "max" || yamlMappingValue(t, activationQueue, "cancel-in-progress").Value != "false"), "diagnostic package activation must preserve queued catalog publications")
	testkit.Require(t, !(!strings.Contains(source, "scripts/publish_diagnostic_catalog.py deploy/environments/production/diagnostics/catalog.json --runner-image") || !strings.Contains(source, "--tag \"$repository:diagnostic-git-$SOURCE_SHA\"")), "diagnostic package publication must use an independent tag and configuration path")
}

func checkReleaseExecutionAndRecovery(t *testing.T, source string) {
	t.Helper()
	testkit.ContainsAll(t, source, "bash scripts/check_release_plan.sh", "\"${RELEASE_TOOL}\" build", "uses: ./.github/actions/deploy-declarative-component", "group: fugue-production-controller", "group: '${{ matrix.concurrency }}'", "group: fugue-production-image-cache", "group: fugue-production-release-guardian", "group: fugue-production-schema", "group: fugue-production-telemetry", "group: fugue-build-${{ matrix.build_lane }}-${{ github.sha }}", "environment: production", "needs: [prepush, component-build, deploy_schema]", "needs: [prepush, component-build, deploy_schema, deploy_release_guardian, deploy_controller, deploy_backup_execution_worker]", "(needs.deploy_backup_execution_worker.result == 'success' || (needs.deploy_backup_execution_worker.result == 'skipped' && !contains(fromJSON(needs.prepush.outputs.release_components || '[]'), 'backup-execution-worker')))", "needs: [prepush, component-build, deploy_api, deploy_release_guardian]", "needs: [prepush, component-build, deploy_api, deploy_edge_control, deploy_release_guardian]", "edge_control_matrix", "edge_client_matrix", "edge_worker_matrix", "needs: [prepush, component-build, deploy_controller]", "'23 18 * * *'", "Run the full asynchronous audit", "needs.prepush.outputs.traffic_safety_changed == 'true'", "FUGUE_TRAFFIC_SAFETY_STAGE0_CONFIG_JSON", "Setup Go for the public DNS verifier", "scripts/apply_fugue_traffic_safety.sh --apply")
	testkit.NotContainsAny(t, source, "deploy_edge_client_de", "deploy_edge_client_us", "deploy_edge_control_de", "deploy_edge_control_us", "deploy_edge_worker_de", "deploy_edge_worker_us", "monitor-plan", "monitor-production", "emit-monitor-output")
	cliRaw := testkit.Must(os.ReadFile("../../cmd/fugue-declarative-release/main.go"))(t)
	testkit.NotContainsAny(t, string(cliRaw), `"emit-monitor-output"`, `case "monitor":`)
	actionRaw := testkit.Must(os.ReadFile("../../.github/actions/deploy-declarative-component/action.yml"))(t)
	var actionDocument yaml.Node
	mustNoErr(t, yaml.Unmarshal(actionRaw, &actionDocument))
	action := string(actionRaw)
	var componentAction struct {
		Runs struct {
			Steps []struct {
				ID, If, Run string
				Env         map[string]string
			}
		}
	}
	mustNoErr(t, yaml.Unmarshal(actionRaw, &componentAction))
	for _, step := range componentAction.Runs.Steps {
		usesRegistry := step.ID == "prepare" || step.ID == "execute_direct" || step.ID == "execute_guardian" || strings.Contains(step.Run, `"${RELEASE_TOOL}" reconcile`)
		password, hasPassword := step.Env["FUGUE_REGISTRY_PASSWORD"]
		if hasPassword != usesRegistry || (hasPassword && password != "${{ inputs.registry-token }}") {
			t.Fatalf("unexpected registry credential exposure or missing masked input in step %q", step.ID)
		}
	}
	testkit.ContainsAll(t, action, `"${RELEASE_TOOL}" prepare`, `"${RELEASE_TOOL}" emit-delivery`, `"${RELEASE_TOOL}" execute`, `"${RELEASE_TOOL}" reconcile`,
		"Upload the durable prewrite plan before mutation", "cache: false", "if: (steps.delivery.outputs.writer == 'direct' || steps.delivery.outputs.writer == 'fixed-worker') && steps.execute_direct.outcome == 'failure'")
	testkit.NotContainsAny(t, source+"\n"+action, "workflow_"+"dispatch", "deploy-"+"control-plane", "api_"+"hotfix", "historical_"+"controller", "controller_"+"m16", "RP"+"5", "release_"+"recovery", "post-"+"renderer", "apply_controller_"+"declarative.sh", "apply_telemetry_"+"declarative.sh")
}

func TestOriginVIPRehearsalHasNoProductionAccess(t *testing.T) {
	raw := testkit.Must(os.ReadFile("../../.github/workflows/origin-vip-rehearsal.yml"))(t)
	var document yaml.Node
	if err := yaml.Unmarshal(raw, &document); err != nil || len(document.Content) != 1 {
		t.Fatalf("invalid VIP rehearsal workflow: %v", err)
	}
	root := document.Content[0]
	if got := yamlMappingKeys(t, root); !reflect.DeepEqual(got, []string{"jobs", "name", "on", "permissions"}) {
		t.Fatalf("unexpected VIP rehearsal workflow inputs: %v", got)
	}
	if got := yamlMappingKeys(t, yamlMappingValue(t, root, "on")); !reflect.DeepEqual(got, []string{"pull_request", "push"}) {
		t.Fatalf("VIP rehearsal can only run on push and ordinary pull requests: %v", got)
	}
	jobs := yamlMappingValue(t, root, "jobs")
	if got := yamlMappingKeys(t, jobs); !reflect.DeepEqual(got, []string{"origin_vip_rehearsal"}) {
		t.Fatalf("unexpected VIP rehearsal jobs: %v", got)
	}
	job := yamlMappingValue(t, jobs, "origin_vip_rehearsal")
	if got := yamlMappingKeys(t, job); !reflect.DeepEqual(got, []string{"permissions", "runs-on", "services", "steps", "timeout-minutes"}) {
		t.Fatalf("VIP rehearsal job must not inherit a deployment environment or call another workflow: %v", got)
	}
	testkit.Require(t, yamlMappingValue(t, job, "runs-on").Value == "ubuntu-latest", "VIP fault injection requires a disposable GitHub-hosted runner")
	for _, scope := range []*yaml.Node{root, job} {
		permissions := yamlMappingValue(t, scope, "permissions")
		if got := yamlMappingKeys(t, permissions); !reflect.DeepEqual(got, []string{"contents"}) || yamlMappingValue(t, permissions, "contents").Value != "read" {
			t.Fatal("VIP rehearsal only needs read access to source")
		}
	}
	testkit.Require(t, !regexp.MustCompile(`(?i)\bsecrets\s*(?:\.|\[)`).Match(raw), "VIP rehearsal must not receive deployment secrets")
	steps := yamlMappingValue(t, job, "steps")
	testkit.Require(t, len(steps.Content) != 0, "VIP rehearsal is missing checkout")
	checkout := steps.Content[0]
	testkit.Require(t, !(!strings.HasPrefix(yamlMappingValue(t, checkout, "uses").Value, "actions/checkout@") || yamlMappingValue(t, yamlMappingValue(t, checkout, "with"), "persist-credentials").Value != "false"), "VIP rehearsal checkout must not persist credentials")
}

func TestCapacityRecoveryDoesNotDependOnScheduledProbes(t *testing.T) {
	raw := testkit.Must(os.ReadFile("../../.github/workflows/ci.yml"))(t)
	var document yaml.Node
	mustNoErr(t, yaml.Unmarshal(raw, &document))
	jobs := yamlMappingValue(t, document.Content[0], "jobs")
	testkit.NotContainsAny(t, string(raw), "edge_capacity_external_observation", "scripts.observe_capacity_recovery")
	for _, name := range []string{"dns_public_observation", "node_resource_policy_tasks", "workload_memory_policy"} {
		testkit.Requiref(t, strings.Contains(yamlMappingValue(t, yamlMappingValue(t, jobs, name), "if").Value, "github.event.schedule == '23 18 * * *'"), "frequent observation must not reschedule daily work: %s", name)
	}
	audit := yamlMappingValue(t, jobs, "audit")
	testkit.Equal(t, yamlMappingValue(t, audit, "if").Value, "github.event_name == 'push' && github.ref == 'refs/heads/main'", "production workflow must not run the daily audit")
}

func TestDailyAuditHasNoProductionAccess(t *testing.T) {
	raw := testkit.Must(os.ReadFile("../../.github/workflows/daily-audit.yml"))(t)
	var document yaml.Node
	mustNoErr(t, yaml.Unmarshal(raw, &document))
	root := document.Content[0]
	on := yamlMappingValue(t, root, "on")
	if got := yamlMappingKeys(t, on); !reflect.DeepEqual(got, []string{"schedule", "workflow_dispatch"}) {
		t.Fatalf("daily audit triggers: %v", got)
	}
	choices := yamlMappingValue(t, yamlMappingValue(t, on, "workflow_dispatch"), "inputs")
	shadowCases := yamlMappingValue(t, choices, "shadow_case")
	options := yamlMappingValue(t, shadowCases, "options")
	gotCases := make([]string, 0, len(options.Content))
	for _, choice := range options.Content {
		gotCases = append(gotCases, choice.Value)
	}
	wantCases := []string{
		"none", "queue-runtime", "queue-test", "host-policy-test", "localpv-python-test", "backup-runtime", "backup-execution-runtime", "retirement-test", "builder-runtime", "builder-test",
		"oom-runtime", "oom-test", "api-assembly-runtime", "app-origin-proxy-runtime", "volume-usage-runtime", "cluster-inventory-runtime",
		"controller-assembly-runtime", "drain-observation-runtime", "store-assembly-runtime", "store-bootstrap-runtime", "store-runtime-repair", "artifact-content-runtime", "cross-domain",
		"contract-backup-checkpoint", "contract-builder-checkpoint", "contract-oom-admission", "contract-localpv-inventory", "contract-tracking-scope",
		"contract-generator-consumer", "contract-retirement-scope",
	}
	testkit.Requiref(t, reflect.DeepEqual(gotCases, wantCases), "daily audit shadow cases: %v", gotCases)
	incremental := yamlMappingValue(t, choices, "shadow_incremental")
	testkit.Require(t, !(yamlMappingValue(t, incremental, "type").Value != "boolean" || yamlMappingValue(t, incremental, "default").Value != "false"), "incremental replay must require explicit manual selection")
	schedule := yamlMappingValue(t, on, "schedule").Content
	testkit.Require(t, !(len(schedule) != 1 || yamlMappingValue(t, schedule[0], "cron").Value != "23 18 * * *"), "daily audit cadence changed")
	if got := yamlMappingKeys(t, yamlMappingValue(t, root, "permissions")); !reflect.DeepEqual(got, []string{"contents"}) ||
		yamlMappingValue(t, yamlMappingValue(t, root, "permissions"), "contents").Value != "read" {
		t.Fatal("daily audit should have only repository read permission")
	}
	jobs := yamlMappingValue(t, root, "jobs")
	if got := yamlMappingKeys(t, jobs); !reflect.DeepEqual(got, []string{"shadow-replay", "test"}) {
		t.Fatalf("daily audit jobs: %v", got)
	}
	test := yamlMappingValue(t, jobs, "test")
	if got := yamlMappingKeys(t, test); !reflect.DeepEqual(got, []string{"runs-on", "steps", "timeout-minutes"}) ||
		yamlMappingValue(t, test, "runs-on").Value != "ubuntu-latest" {
		t.Fatal("daily audit must use only a bounded, hosted test job")
	}
	shadow := yamlMappingValue(t, jobs, "shadow-replay")
	if got := yamlMappingKeys(t, shadow); !reflect.DeepEqual(got, []string{"env", "if", "runs-on", "steps", "timeout-minutes"}) ||
		yamlMappingValue(t, shadow, "runs-on").Value != "ubuntu-latest" ||
		yamlMappingValue(t, shadow, "if").Value != "github.event_name == 'workflow_dispatch' && inputs.shadow_case != 'none'" ||
		yamlMappingValue(t, shadow, "timeout-minutes").Value != "120" {
		t.Fatal("shadow audits must be manual, bounded, hosted and inherit repository-only read access")
	}
	for _, job := range []*yaml.Node{test, shadow} {
		steps := yamlMappingValue(t, job, "steps")
		testkit.Require(t, !(len(steps.Content) == 0 || yamlMappingValue(t, steps.Content[0], "uses").Value != "actions/checkout@9c091bb21b7c1c1d1991bb908d89e4e9dddfe3e0" || yamlMappingValue(t, yamlMappingValue(t, steps.Content[0], "with"), "persist-credentials").Value != "false"), "daily audit jobs must check out without persisting credentials")
	}
	testkit.NotContainsAny(t, string(raw), "secrets.", "environment:", "self-hosted", "kubectl", "uses: ./", "deploy-declarative-component", "github.token", "id-token:")
	testkit.Require(t, !(!strings.Contains(string(raw), "run: make test") || !strings.Contains(string(raw), "persist-credentials: false")), "daily audit must run the full tests without persisting credentials")
}

func yamlMappingValue(t *testing.T, mapping *yaml.Node, key string) *yaml.Node {
	t.Helper()
	testkit.Requiref(t, !(mapping == nil || mapping.Kind != yaml.MappingNode), "YAML value for %q is not a mapping", key)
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
	testkit.Require(t, !(mapping == nil || mapping.Kind != yaml.MappingNode), "YAML value is not a mapping")
	keys := make([]string, 0, len(mapping.Content)/2)
	for index := 0; index+1 < len(mapping.Content); index += 2 {
		keys = append(keys, mapping.Content[index].Value)
	}
	sort.Strings(keys)
	return keys
}

func TestEveryRegisteredComponentHasDeploymentJob(t *testing.T) {
	file := testkit.Must(os.Open("../../deploy/releases/components.json"))(t)
	defer file.Close()
	registry := testkit.Must(DecodeRegistry(file))(t)
	raw := testkit.Must(os.ReadFile("../../.github/workflows/ci.yml"))(t)
	var workflow struct {
		Jobs map[string]struct {
			If    string `yaml:"if"`
			Steps []struct {
				Uses string            `yaml:"uses"`
				With map[string]string `yaml:"with"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	mustNoErr(t, yaml.Unmarshal(raw, &workflow))
	deployed := map[string]bool{}
	for _, job := range workflow.Jobs {
		for _, step := range job.Steps {
			if step.Uses == "./.github/actions/deploy-declarative-component" {
				component := step.With["component"]
				if strings.Contains(job.If, "'"+component+"'") {
					deployed[component] = true
				}
			}
		}
	}
	for _, component := range registry.Components {
		if matrixComponent(component.ID) {
			continue
		} // Existing typed matrices cover these lanes.
		testkit.Requiref(t, deployed[component.ID], "component %q builds without a selected deployment job", component.ID)
	}
}

// The controller delivery lane builds the release command and uses the same
// TLS route probe client as DNS. Changes to either dependency must be owned by
// the selected controller intent without selecting unrelated components.
func TestControllerPlanIncludesDeliveryAndProbeDependencies(t *testing.T) {
	file := testkit.Must(os.Open("../../deploy/releases/components.json"))(t)
	defer file.Close()
	registry := testkit.Must(DecodeRegistry(file))(t)
	changed := []string{"cmd/fugue-declarative-release/main.go", "cmd/fugue-declarative-release/postgres_cpu_policy.go", "internal/controller/safe_rollout_observers.go", "internal/routeprobe/probe.go", "deploy/releases/controller/intent.json"}
	plan := testkit.Must(BuildPlan(registry, strings.Repeat("a", 40), strings.Repeat("b", 40), changed))(t)
	testkit.Requiref(t, !(len(plan.Releases) != 1 || plan.Releases[0].ComponentID != "controller"), "unexpected release selection: %#v", plan.Releases)
	for _, path := range changed[:len(changed)-1] {
		found := false
		for _, selected := range plan.Releases[0].ChangedPaths {
			if selected == path {
				found = true
			}
		}
		testkit.Requiref(t, found, "controller plan omits dependency %s", path)
	}
}

func TestDNSSlotRetirementIsIndependentAndSharesTransportFence(t *testing.T) {
	raw := testkit.Must(os.ReadFile("../../.github/workflows/ci.yml"))(t)
	var document yaml.Node
	mustNoErr(t, yaml.Unmarshal(raw, &document))
	jobs := yamlMappingValue(t, document.Content[0], "jobs")
	job := yamlMappingValue(t, jobs, "dns_slot_retirement")
	dependencies := yamlMappingValue(t, job, "needs")
	testkit.Require(t, !(dependencies.Kind != yaml.SequenceNode || len(dependencies.Content) != 2 || dependencies.Content[0].Value != "dns_configuration_plan" || dependencies.Content[1].Value != "dns_transport"), "retirement must follow independent transport configuration, never code builds")
	testkit.Require(t, strings.Contains(yamlMappingValue(t, job, "if").Value, "needs.dns_transport.result == 'success'"), "retirement cannot run after a failed selected handoff")
	encoded := testkit.Must(yaml.Marshal(job))(t)
	testkit.ContainsAll(t, string(encoded), "fugue-production-dns-transport", "git diff --exit-code HEAD origin/main", "--evidence", "--apply", "scripts.test_retire_dns_slots", "scripts.verify_dns_configuration_revision", "production")
}
