package declarativerelease

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestGuardianCanReadRequiredEdgeSecretMetadata(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/releases/guardian/resources.json")
	mustNoErr(t, err)
	var resources struct {
		Items []struct {
			Kind     string
			Metadata struct{ Name string }
			Rules    []struct {
				Resources, ResourceNames, Verbs []string
			}
		}
	}
	mustNoErr(t, json.Unmarshal(raw, &resources))
	allowed := map[string]bool{}
	for _, item := range resources.Items {
		if item.Kind != "Role" || item.Metadata.Name != "fugue-release-guardian" {
			continue
		}
		for _, rule := range item.Rules {
			if slices.Contains(rule.Resources, "secrets") && slices.Contains(rule.Verbs, "get") {
				testkit.Require(t, len(rule.ResourceNames) != 0, "Guardian secret reads must remain restricted to named resources")
				for _, name := range rule.ResourceNames {
					allowed[name] = true
				}
			}
		}
	}
	raw, err = os.ReadFile("../../deploy/releases/edge-groups.json")
	mustNoErr(t, err)
	groups, err := DecodeEdgeGroupRegistry(bytes.NewReader(raw))
	mustNoErr(t, err)
	verify := func(id, path string, variables map[string]string) {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("../..", path))
		mustNoErr(t, err)
		raw, err = MaterializeManifestTemplate(raw, variables)
		mustNoErr(t, err)
		names, err := ReferencedRequiredSecrets(raw)
		mustNoErr(t, err)
		for _, name := range names {
			testkit.Checkf(t, allowed[name], "Guardian cannot read required Secret %q for %s", name, id)
		}
	}
	for _, group := range groups.Groups {
		verify(group.Worker.ID, group.Worker.ManifestPath, group.Worker.ManifestVariables)
		verify(group.Control.ID, group.Control.ManifestPath, group.Control.ManifestVariables)
	}
}
