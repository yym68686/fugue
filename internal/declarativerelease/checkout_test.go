package declarativerelease

import (
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// Decode the expanded workflow, including shared step sequences. The Python
// workspace tests exercise the actual audit against temporary file trees.
func TestProductionCheckoutAndEdgeMatrices(t *testing.T) {
	data, err := os.ReadFile("../../.github/workflows/ci.yml")
	mustNoErr(t, err)
	var workflow struct {
		Jobs map[string]struct {
			Runner   yaml.Node `yaml:"runs-on"`
			Needs    yaml.Node `yaml:"needs"`
			If       string    `yaml:"if"`
			Strategy struct {
				Matrix yaml.Node `yaml:"matrix"`
			} `yaml:"strategy"`
			Concurrency yaml.Node         `yaml:"concurrency"`
			Permissions map[string]string `yaml:"permissions"`
			Environment string            `yaml:"environment"`
			Steps       []struct {
				Name      string            `yaml:"name"`
				Run       string            `yaml:"run"`
				Directory string            `yaml:"working-directory"`
				Uses      string            `yaml:"uses"`
				With      map[string]string `yaml:"with"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	mustNoErr(t, yaml.Unmarshal(data, &workflow))
	for name, job := range workflow.Jobs {
		labels := []string{job.Runner.Value}
		if job.Runner.Kind == yaml.SequenceNode {
			mustNoErr(t, job.Runner.Decode(&labels))
		}
		if !slices.Contains(labels, "self-hosted") {
			continue
		}
		t.Run(name, func(t *testing.T) {
			if len(job.Steps) < 2 {
				t.Fatal("missing workspace audit or checkout")
			}
			first := job.Steps[0]
			if first.Name != "Inspect generated metadata before checkout" || first.Directory != "${{ runner.temp }}" {
				t.Fatal("first step must audit generated metadata from the runner temporary directory")
			}
			if !strings.Contains(first.Run, `python3 -B -c "$FUGUE_RUNNER_WORKSPACE_REPAIR"`) {
				t.Fatal("workspace audit is missing from the first step")
			}
			for _, step := range job.Steps {
				if strings.HasPrefix(step.Uses, "actions/checkout@") {
					if step.With["clean"] != "false" {
						t.Fatal("self-hosted checkout must preserve existing files")
					}
					return
				}
			}
			t.Fatal("missing checkout after workspace audit")
		})
	}
	for lane, needs := range map[string][]string{
		"edge_control": {"prepush", "component-build", "deploy_api", "deploy_release_guardian"},
		"edge_worker":  {"prepush", "component-build", "deploy_api", "deploy_edge_control", "deploy_release_guardian"},
		"edge_client":  {"prepush", "component-build"},
	} {
		t.Run(lane, func(t *testing.T) {
			job := workflow.Jobs["deploy_"+lane]
			var got []string
			mustNoErr(t, job.Needs.Decode(&got))
			if !reflect.DeepEqual(got, needs) {
				t.Fatalf("deployment prerequisites = %v, want %v", got, needs)
			}
			if job.Environment != "production" || !reflect.DeepEqual(job.Permissions, map[string]string{"actions": "read", "contents": "read", "packages": "read"}) {
				t.Fatal("Edge deployment permissions changed")
			}
			if job.Strategy.Matrix.Value != "${{ fromJSON(needs.prepush.outputs."+lane+"_matrix) }}" {
				t.Fatal("wrong component matrix")
			}
			for _, guard := range []string{"github.event_name == 'push'", "github.ref == 'refs/heads/main'", "needs.prepush.result == 'success'", "needs.prepush.outputs." + lane + "_count != '0'"} {
				if !strings.Contains(job.If, guard) {
					t.Fatalf("missing release guard %q", guard)
				}
			}
			for _, predecessor := range needs[2:] {
				result := "needs." + predecessor + ".result"
				if !strings.Contains(job.If, "("+result+" == 'success' || "+result+" == 'skipped')") {
					t.Fatalf("missing prerequisite check for %s", predecessor)
				}
			}
			var queue map[string]string
			mustNoErr(t, job.Concurrency.Decode(&queue))
			want := map[string]string{"group": "${{ matrix.concurrency }}", "cancel-in-progress": "false"}
			if lane == "edge_client" {
				want["queue"] = "max"
			}
			if !reflect.DeepEqual(queue, want) {
				t.Fatalf("unexpected release queue %v", queue)
			}
			if len(job.Steps) != 3 {
				t.Fatalf("got %d deployment steps", len(job.Steps))
			}
			if job.Steps[1].With["ref"] != "${{ github.sha }}" || job.Steps[1].With["fetch-depth"] != "0" {
				t.Fatal("checkout must bind the exact revision with full history")
			}
			deploy := job.Steps[2]
			if deploy.Uses != "./.github/actions/deploy-declarative-component" || deploy.With["component"] != "${{ matrix.component }}" || deploy.With["registry-token"] != "${{ secrets.GITHUB_TOKEN }}" {
				t.Fatal("matrix must deploy through the component action with the workflow token")
			}
		})
	}
}
