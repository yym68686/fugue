package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

func TestLegacyCanonicalIdentityRequiresExactOwnedRelease(t *testing.T) {
	for _, scenario := range []string{"exact", "different app spec", "no token", "duplicate", "indirect", "different token", "wrong owner", "wrong tenant", "wrong template key"} {
		t.Run(scenario, func(t *testing.T) {
			svc := &Service{}
			app := managedAppLiveGuardTestApp(nil)
			managed, live, key := legacyIdentityFixture(t, svc, app)
			switch scenario {
			case "different app spec":
				app.Spec.Env["MODE"] = "changed"
			case "no token":
				live.Spec.Template.Spec.Containers[0].Env = nil
			case "duplicate":
				env := live.Spec.Template.Spec.Containers[0].Env
				live.Spec.Template.Spec.Containers[0].Env = append(env, env[len(env)-1])
			case "indirect":
				env := live.Spec.Template.Spec.Containers[0].Env
				env[len(env)-1].ValueFrom = map[string]any{"secretKeyRef": map[string]string{"name": "fixture"}}
			case "different token":
				env := live.Spec.Template.Spec.Containers[0].Env
				env[len(env)-1].Value = "wrong"
			case "wrong owner":
				live.Metadata.OwnerReferences[0].UID = "another-managed-app"
			case "wrong tenant":
				live.Spec.Template.Metadata.Labels[runtime.FugueLabelTenantID] = "another-tenant"
			case "wrong template key":
				live.Spec.Template.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] = "unverified"
			}
			if got := svc.matchesLegacyCanonicalRelease(app, live, managed.Metadata.UID, key, managed.Spec.Scheduling); got != (scenario == "exact") {
				t.Fatalf("legacy identity match=%t", got)
			}
			if _, exists := app.Spec.Env["FUGUE_TOKEN"]; exists {
				t.Fatal("legacy token escaped into application state")
			}
		})
	}
}

func TestManagedAppLiveGuardLegacyIdentityDoesNotAllowDirectReplacement(t *testing.T) {
	svc := &Service{}
	app := managedAppLiveGuardTestApp(nil)
	managed, live, _ := legacyIdentityFixture(t, svc, app)
	client := managedAppLiveGuardClient(t, managed, live, true, true, nil)
	for _, operation := range []string{"", model.OperationTypeDeploy} {
		_, err := svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, app, operation, managed.Spec.Scheduling)
		if err == nil || !strings.Contains(err.Error(), "awaits a promoted independent release") {
			t.Fatalf("direct canonical replacement must stay blocked, got %v", err)
		}
	}
}

func legacyIdentityFixture(t *testing.T, svc *Service, app model.App) (runtime.ManagedAppObject, kubeDeployment, string) {
	t.Helper()
	const fakeToken = "test-only-legacy-platform-field"
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
	managed.Metadata.UID = "managed-app-uid"
	prepared := svc.Renderer.PrepareApp(app)
	live, found := svc.expectedManagedAppDeployment(prepared, managed.Spec.Scheduling)
	if !found {
		t.Fatal("fixture Deployment missing")
	}
	prepared.Spec.Env["FUGUE_TOKEN"] = fakeToken
	key := svc.Renderer.ManagedAppReleaseKey(prepared, managed.Spec.Scheduling)
	live.Metadata.UID = "serving-deployment-uid"
	live.Metadata.OwnerReferences = []runtime.OwnerReference{*runtime.ManagedAppOwnerReference(managed)}
	live.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] = key
	live.Spec.Template.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] = key
	container := &live.Spec.Template.Spec.Containers[0]
	container.Env = append(container.Env, kubeContainerEnvVar{Name: "FUGUE_TOKEN", Value: fakeToken})
	managedAppLiveGuardMarkReady(&live, 1)
	managed.Status.CurrentReleaseKey = key
	managed.Status.ObservedGeneration = managed.Metadata.Generation
	managed.Status.CurrentReleaseStartedAt = time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	managed.Status.CurrentReleaseReadyAt = time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	return managed, live, key
}
