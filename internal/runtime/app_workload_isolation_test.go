package runtime

import (
	"reflect"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAppServicesSelectOnlyTheirWorkload(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", ProjectID: "project_demo", Name: "demo", Source: &model.AppSource{ComposeService: "web"}, Spec: model.AppSpec{Image: "example.invalid/app:v1", Ports: []int{8080}, Replicas: 1}}
	options := []RenderOptions{{}, {Revision: AppRevisionRenderOptions{Role: AppRevisionRoleCandidate, ReleaseID: "release-a", Suffix: "candidate-a"}}, {Revision: AppRevisionRenderOptions{Role: AppRevisionRolePrevious, ReleaseID: "release-b", Suffix: "previous-b"}}}
	labels := make([]map[string]string, len(options))
	objects := make([][]map[string]any, len(options))
	for i, option := range options {
		objects[i] = buildAppObjectsWithPlacementsAndOptions(app, SchedulingConstraints{}, nil, option)
		deployment := firstObjectByKind(t, objects[i], "Deployment")
		spec := deployment["spec"].(map[string]any)
		labels[i] = spec["template"].(map[string]any)["metadata"].(map[string]any)["labels"].(map[string]string)
		selector := spec["selector"].(map[string]any)["matchLabels"].(map[string]string)
		testkit.Require(t, selector[FugueLabelAppWorkload] == "", "changed the immutable Deployment selector", selector)
		testkit.Require(t, reflect.DeepEqual(selector, mergeStringMaps(appLabels(app), appRevisionLabels(option))), "legacy Deployment selector changed")
		key := managedDeploymentRuntimeKey(deployment)
		delete(labels[i], FugueLabelAppWorkload)
		testkit.Require(t, managedDeploymentRuntimeKey(deployment) == key, "isolation metadata changed executable release identity")
		labels[i][FugueLabelAppWorkload] = RuntimeAppResourceNameWithOptions(app, option)
	}
	for i, group := range objects {
		for _, object := range group {
			if object["kind"] != "Service" {
				continue
			}
			name := object["metadata"].(map[string]any)["name"].(string)
			selector := object["spec"].(map[string]any)["selector"].(map[string]string)
			testkit.Requiref(t, !(selector[FugueLabelName] != "" || selector[FugueLabelProjectID] != ""), "Service selector coupled to mutable metadata: %v", selector)
			want := 0
			if name == RuntimeAppServiceNameWithOptions(app, options[i]) {
				want = i
			}
			for j, podLabels := range labels {
				// A metadata-only rename/project move must not require restarting
				// existing serving Pods before their Service can be reconciled.
				podLabels[FugueLabelName] = "previous-name"
				podLabels[FugueLabelProjectID] = "previous-project"
				matches := true
				for k, v := range selector {
					matches = matches && podLabels[k] == v
				}
				testkit.Requiref(t, matches == (j == want), "Service %s matched workload %d, want only %d", name, j, want)
			}
		}
	}
}
