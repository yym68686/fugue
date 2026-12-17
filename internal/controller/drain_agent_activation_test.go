package controller

import (
	"context"
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
	"net/http"
	"testing"
)

func TestDrainAgentImageActivationPreservesCurrentServingTemplate(t *testing.T) {
	for _, intent := range []string{"", model.AppRolloutIntentOnlineRestart} {
		t.Run("intent_"+intent, func(t *testing.T) {
			app := managedAppLiveGuardTestApp(nil)
			app.Spec.RolloutIntent = intent
			app.Spec.Continuity = &model.AppContinuityPolicy{ZeroDowntime: &model.AppZeroDowntimePolicy{Enabled: true, Mode: model.AppZeroDowntimeModeSafe, Strategy: model.AppZeroDowntimeStrategyStableCandidate}}
			svc := &Service{Renderer: runtime.Renderer{StrictDrain: runtime.DefaultStrictDrainConfig()}}
			app = svc.Renderer.PrepareApp(app)
			objects := svc.Renderer.BuildManagedAppChildObjects(app, runtime.SchedulingConstraints{}, nil)
			desired := firstManagedAppDeploymentObject(objects, runtime.RuntimeAppResourceName(app))
			live := cloneKubeMap(desired)
			// Existing serving Pods predate the projected canonical deadline.
			legacy := objectMapValue(nestedObjectValue(live, "spec", "template", "spec"))
			legacy["volumes"] = []any{}
			found := false
			for _, c := range mapSlice(nestedObjectValue(live, "spec", "template", "spec", "initContainers")) {
				if c["name"] == "fugue-drain-agent" {
					c["image"] = "ghcr.io/example/drain:previous"
					delete(c, "volumeMounts")
					// API server defaulting is absent from a local render.
					for _, env := range mapSlice(c["env"]) {
						if ref := objectMapValue(nestedObjectValue(env, "valueFrom", "fieldRef")); ref != nil {
							ref["apiVersion"] = "v1"
						}
					}
					found = true
				}
			}
			testkit.Require(t, found, "fixture has no drain agent")
			live["status"] = map[string]any{"replicas": 1, "updatedReplicas": 1, "readyReplicas": 1, "availableReplicas": 1, "observedGeneration": 1}
			objectMapField(live, "metadata")["generation"] = 1
			liveData := testkit.Must(json.Marshal(live))(t)
			var liveDeployment kubeDeployment
			mustNoErr(t, json.Unmarshal(liveData, &liveDeployment))
			var desiredDeployment, prior kubeDeployment
			mustNoErr(t, json.Unmarshal(liveData, &prior))
			mustNoErr(t, json.Unmarshal(testkit.Must(json.Marshal(desired))(t), &desiredDeployment))
			testkit.Checkf(t, managedDeploymentDrainAgentImageOnlyChanged(liveDeployment, desiredDeployment), "defaulted fieldRef changed the drain contract")
			testkit.Require(t, normalizedKubeValueEqual(liveDeployment, prior), "comparing the drain contract mutated the live object")
			managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
			managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, ReadyReplicas: 1}
			guardClient := managedAppLiveGuardClient(t, managed, liveDeployment, true, true, nil)
			testkit.NoErr(t, testkit.Err(svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), guardClient, managed.Metadata.Namespace, managed, app, "", runtime.SchedulingConstraints{})), "no-op helper update failed guard")
			client := &kubeClient{baseURL: "http://kube.test", client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) { return okJSONResponse(string(liveData)), nil })}}
			got := svc.preserveManagedAppServingDeploymentTemplate(context.Background(), client, runtime.NamespaceForTenant(app.TenantID), app, objects)
			prepared := firstManagedAppDeploymentObject(got, runtime.RuntimeAppResourceName(app))
			testkit.Require(t, normalizedKubeValueEqual(nestedObjectValue(prepared, "spec", "template"), nestedObjectValue(live, "spec", "template")), "same serving release would replace its Pods")
			// A second reconciliation compares the defaulted live helper with
			// an identical desired helper. No restart decision is justified.
			for i := range prior.Spec.Template.Spec.InitContainers {
				if prior.Spec.Template.Spec.InitContainers[i].Name == "fugue-drain-agent" {
					prior.Spec.Template.Spec.InitContainers[i].Image = desiredDeployment.Spec.Template.Spec.InitContainers[i].Image
				}
			}
			testkit.Require(t, !managedDeploymentAuxiliaryTemplateChanged(prior, desiredDeployment), "API defaults alone triggered a restart")
			// A real restart has a different executable key and must render the
			// new helper; preserving a template must not swallow desired work.
			restarted := app
			restarted.Spec.RestartToken = "new-operation"
			restartObjects := svc.Renderer.BuildManagedAppChildObjects(restarted, runtime.SchedulingConstraints{}, nil)
			expected := cloneKubeMap(firstManagedAppDeploymentObject(restartObjects, runtime.RuntimeAppResourceName(restarted)))
			got = svc.preserveManagedAppServingDeploymentTemplate(context.Background(), client, runtime.NamespaceForTenant(app.TenantID), restarted, restartObjects)
			testkit.Require(t, normalizedKubeValueEqual(firstManagedAppDeploymentObject(got, runtime.RuntimeAppResourceName(restarted)), expected), "real restart was swallowed")
		})
	}
}

func TestDrainAgentImageOnlyChangeDoesNotRelaxOtherLifecycleGuards(t *testing.T) {
	app := managedAppLiveGuardTestApp(nil)
	app.Spec.RolloutIntent = model.AppRolloutIntentOnlineRestart
	svc := &Service{Renderer: runtime.Renderer{StrictDrain: runtime.DefaultStrictDrainConfig()}}
	live, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(app), runtime.SchedulingConstraints{})
	testkit.Require(t, found, "missing expected deployment")
	raw, _ := json.Marshal(live)
	for _, scenario := range []string{"image_only", "quiet_period", "missing_agent", "termination_grace", "wrong_version", "wrong_field", "fail_open", "resources"} {
		t.Run(scenario, func(t *testing.T) {
			var desired kubeDeployment
			_ = json.Unmarshal(raw, &desired)
			found := false
			for i := range desired.Spec.Template.Spec.InitContainers {
				c := &desired.Spec.Template.Spec.InitContainers[i]
				if c.Name == "fugue-drain-agent" {
					c.Image = "ghcr.io/example/drain:new"
					for j, env := range c.Env {
						if env.Name == "POD_NAME" {
							ref := objectMapField(env.ValueFrom, "fieldRef")
							switch scenario {
							case "wrong_version":
								ref["apiVersion"] = "v2"
							case "wrong_field":
								ref["fieldPath"] = "metadata.namespace"
							}
						}
						if scenario == "fail_open" && env.Name == "FUGUE_DRAIN_FAIL_CLOSED" {
							c.Env[j].Value = "false"
						}
					}
					if scenario == "resources" {
						c.Resources.Limits["memory"] = "128Mi"
					}
					found = true
				}
			}
			testkit.Require(t, found, "fixture has no drain agent")
			switch scenario {
			case "quiet_period":
				desired.Spec.Template.Metadata.Annotations["fugue.io/drain-quiet-period-seconds"] = "10"
			case "missing_agent":
				desired.Spec.Template.Spec.InitContainers = nil
			case "termination_grace":
				grace := int64(900)
				desired.Spec.Template.Spec.TerminationGracePeriodSeconds = &grace
			}
			testkit.Equal(t, managedDeploymentDrainAgentImageOnlyChanged(live, desired), (scenario == "image_only"))
		})
	}
}
