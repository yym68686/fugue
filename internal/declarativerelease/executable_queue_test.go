package declarativerelease

import (
	"os"
	"testing"

	"fugue/internal/testkit"
	"gopkg.in/yaml.v3"
)

func TestAPIAndDNSReleaseQueuesRetainPendingPredecessors(t *testing.T) {
	raw, err := os.ReadFile("../../.github/workflows/ci.yml")
	mustNoErr(t, err)
	var document yaml.Node
	mustNoErr(t, yaml.Unmarshal(raw, &document))
	jobs := yamlMappingValue(t, document.Content[0], "jobs")
	for name, group := range map[string]string{
		"deploy_api":                 "fugue-production-controller",
		"app_mail_reconcile_handoff": "fugue-production-controller",
		"deploy_edge_client":         "${{ matrix.concurrency }}",
	} {
		t.Run(name, func(t *testing.T) {
			job := yamlMappingValue(t, jobs, name)
			concurrency := yamlMappingValue(t, job, "concurrency")
			testkit.Require(t, !(yamlMappingValue(t, concurrency, "group").Value != group ||
				yamlMappingValue(t, concurrency, "cancel-in-progress").Value != "false" ||
				yamlMappingValue(t, concurrency, "queue").Value != "max"), "a successor must not replace a pending immutable predecessor")
		})
	}
}
