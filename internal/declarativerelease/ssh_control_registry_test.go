package declarativerelease

import (
	"bytes"
	"fugue/internal/testkit"
	"os"
	"strings"
	"testing"
)

func TestSSHControlEnrollmentDoesNotGrantServingMutationAuthority(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/releases/ssh-control/resources.json")
	mustNoErr(t, err)
	resources, err := DecodeResourceSet(bytes.NewReader(raw))
	mustNoErr(t, err)
	foundObserver, foundDeployment := false, false
	for _, item := range resources.Items {
		switch stringField(item, "kind") {
		case "ClusterRole":
			foundObserver = true
			rules, _ := item["rules"].([]any)
			for _, rawRule := range rules {
				rule := rawRule.(map[string]any)
				for _, verb := range rule["verbs"].([]any) {
					testkit.Require(t, !(verb != "get" && verb != "list"), "initial SSH controller enrollment can mutate resources", verb)
				}
				for _, resource := range rule["resources"].([]any) {
					testkit.Require(t, !(resource == "secrets" || resource == "pods/exec" || resource == "*"), "initial enrollment exposes credentials or execution authority", resource)
				}
			}
		case "Deployment":
			foundDeployment = true
			workload := Workload{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fugue-system", Name: "fugue-ssh-control", Container: "ssh-control", Replicas: 1, RolloutMode: "rolling"}
			if _, err := resources.Primary(workload); err != nil {
				t.Fatal(err)
			}
			spec, _ := objectField(item, "spec")
			template, _ := objectField(spec, "template")
			pod, _ := objectField(template, "spec")
			volumes := pod["volumes"].([]any)
			for _, rawVolume := range volumes {
				volume := rawVolume.(map[string]any)
				if secret, ok := volume["secret"].(map[string]any); ok && secret["optional"] != true {
					t.Fatal("read-only controller requires unprovisioned SSH secrets at startup")
				}
			}
		}
	}
	testkit.Require(t, !(!foundObserver || !foundDeployment), "controller release lacks its explicit observation boundary")
	testkit.Require(t, !(strings.Contains(string(raw), "private_key") || strings.Contains(string(raw), "hostPath")), "controller manifest embeds private material or host access")
}
