package declarativerelease

import (
	"bytes"
	"fugue/internal/testkit"
	"testing"
)

func TestManifestTemplateAddsAThirdGroupUsingOnlyRegistryData(t *testing.T) {
	template := []byte(`{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"@@CONTROL_NAME@@","namespace":"fugue-system"},"spec":{"replicas":1,"strategy":{"type":"Recreate"},"template":{"metadata":{"labels":{"fugue.io/edge-group-id":"@@GROUP_ID@@"}},"spec":{"containers":[{"args":["${RUNTIME_ENV}"],"image":"fugue-artifact://edge-control","name":"edge-control"}],"nodeSelector":{"fugue.io/edge-group":"@@GROUP@@"}}}}}],"kind":"ComponentResourceSet"}`)
	raw := testkit.Must(MaterializeManifestTemplate(template, map[string]string{"CONTROL_NAME": "edge-control-gamma", "GROUP": "gamma", "GROUP_ID": "edge-group-metro-gamma"}))(t)
	for _, value := range []string{"edge-control-gamma", "edge-group-metro-gamma", `"fugue.io/edge-group":"gamma"`} {
		testkit.Requiref(t, bytes.Contains(raw, []byte(value)), "third group manifest lost %q: %s", value, raw)
	}
	testkit.Requiref(t, bytes.Contains(raw, []byte("${RUNTIME_ENV}")), "runtime shell variable was interpreted as a manifest placeholder: %s", raw)
	testkit.WantErr(t, testkit.Err(MaterializeManifestTemplate(template, map[string]string{"CONTROL_NAME": "edge-control-gamma"})), "template with unresolved group variables was accepted")
	testkit.WantErr(t, testkit.Err(MaterializeManifestTemplate(template, map[string]string{"CONTROL_NAME": "edge-control-gamma", "GROUP": "gamma", "GROUP_ID": "edge-group-metro-gamma", "EXTRA": "unused"})), "unused registry variable was accepted")
}

func TestPredecessorTemplateAllowsOnlyNewUnusedRegistryVariables(t *testing.T) {
	predecessor := []byte(`{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"@@NAME@@","namespace":"fugue-system"},"spec":{"replicas":1,"selector":{"matchLabels":{"app":"edge"}},"template":{"metadata":{"labels":{"app":"edge"}},"spec":{"containers":[{"image":"fugue-artifact://edge","name":"edge"}]}}}}],"kind":"ComponentResourceSet"}`)
	variables := map[string]string{"NAME": "edge-gamma", "NEW_COMPONENT": "edge-gamma-worker"}
	testkit.NoErr(t, testkit.Err(MaterializePredecessorManifestTemplate(predecessor, variables)), "new current registry variable rejected for predecessor")
	testkit.WantErr(t, testkit.Err(MaterializeManifestTemplate(predecessor, variables)), "current forward template accepted an unused registry variable")
	testkit.WantErr(t, testkit.Err(MaterializePredecessorManifestTemplate(predecessor, map[string]string{"NEW_COMPONENT": "edge-gamma-worker"})), "predecessor template accepted an unresolved historical placeholder")
}
