package runtime

import (
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestBuildManagedAppStateObjectsEncodesDesiredState(t *testing.T) {
	app := model.App{
		ID:        "app_demo_123",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "demo",
		Source:    &model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "ghcr.io/example/demo:latest", ComposeService: "api", ComposeDependsOn: []string{"worker"}},
		Spec:      model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 2, RuntimeID: "runtime_demo", RolloutIntent: model.AppRolloutIntentOnlineLifecycleUpdate, Env: map[string]string{"APP_ENV": "prod"}},
		Bindings:  []model.ServiceBinding{{ID: "binding_demo", AppID: "app_demo_123", ServiceID: "service_demo", Env: map[string]string{"DB_HOST": "postgres.demo.svc"}}},
		Route:     &model.AppRoute{Hostname: "demo.example.com", PublicURL: "https://demo.example.com", BaseDomain: "example.com", ServicePort: 8080},
	}
	objects := BuildManagedAppStateObjects(app, SchedulingConstraints{NodeSelector: map[string]string{RuntimeIDLabelKey: "runtime_demo"}})
	testkit.Requiref(t, len(objects) == 2, "expected namespace + managed app objects, got %d", len(objects))
	managed := objects[1]
	testkit.Equal(t, managed["apiVersion"], ManagedAppAPIVersion)
	testkit.Equal(t, managed["kind"], ManagedAppKind)
	metadata := managed["metadata"].(map[string]any)
	testkit.Equal(t, metadata["name"], "app-demo-123")
	testkit.Equal(t, metadata["namespace"], "fg-tenant-demo")
	spec := managed["spec"].(map[string]any)
	testkit.Equal(t, spec["appID"], "app_demo_123")
	testkit.Equal(t, spec["tenantID"], "tenant_demo")
	source := spec["source"].(map[string]any)
	testkit.Equal(t, source["compose_service"], "api")
	route := spec["route"].(map[string]any)
	testkit.Equal(t, route["public_url"], "https://demo.example.com")
	appSpec := spec["appSpec"].(map[string]any)
	testkit.Equal(t, appSpec["image"], "ghcr.io/example/demo:latest")
	testkit.Equal(t, spec["rolloutIntent"], model.AppRolloutIntentOnlineLifecycleUpdate)
	scheduling := spec["scheduling"].(map[string]any)
	nodeSelector := scheduling["nodeSelector"].(map[string]any)
	testkit.Equal(t, nodeSelector[RuntimeIDLabelKey], "runtime_demo")
}

func TestBuildManagedAppObjectOmitsInjectedFugueEnvFromSnapshot(t *testing.T) {
	app := model.App{ID: "app_demo_123", TenantID: "tenant_demo", ProjectID: "project_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", Env: map[string]string{"APP_ENV": "prod", "FUGUE_TOKEN": "injected-token", "FUGUE_PROJECT_ID": "project_demo", "FUGUE_OBSERVABILITY_ENDPOINT": "http://telemetry-agent:7834", "OTEL_EXPORTER_OTLP_ENDPOINT": "http://telemetry-agent:7834", "FUGUE_ONLY": "user-defined"}}}
	managed := testkit.Must(ManagedAppObjectFromMap(BuildManagedAppObject(app, SchedulingConstraints{})))(t)
	env := managed.Spec.AppSpec.Env
	testkit.Equal(t, env["APP_ENV"], "prod")
	testkit.Equal(t, env["FUGUE_ONLY"], "user-defined")
	for _, key := range []string{"FUGUE_TOKEN", "FUGUE_PROJECT_ID", "FUGUE_OBSERVABILITY_ENDPOINT", "OTEL_EXPORTER_OTLP_ENDPOINT"} {
		testkit.Equal(t, env[key], "")
	}
}

func TestBuildManagedAppChildObjectsAddsOwnerReferences(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo"}}
	managed := testkit.Must(ManagedAppObjectFromMap(map[string]any{"apiVersion": ManagedAppAPIVersion, "kind": ManagedAppKind, "metadata": map[string]any{"name": "app-demo", "namespace": "fg-tenant-demo", "uid": "uid-demo"}}))(t)
	objects := BuildManagedAppChildObjects(app, SchedulingConstraints{}, ManagedAppOwnerReference(managed))
	testkit.Requiref(t, len(objects) == 4, "expected app deployment + service + drain RBAC, got %d", len(objects))
	for _, obj := range objects {
		if got := obj["kind"]; got == "Namespace" {
			t.Fatalf("managed child objects should not include namespace")
		}
		metadata := obj["metadata"].(map[string]any)
		ownerRefs := metadata["ownerReferences"].([]map[string]any)
		testkit.Requiref(t, len(ownerRefs) == 1, "expected one owner reference, got %#v", ownerRefs)
		testkit.Equal(t, ownerRefs[0]["uid"], "uid-demo")
		testkit.Equal(t, ownerRefs[0]["controller"], false)
	}
}

func TestBuildManagedAppChildObjectsOmitsDeploymentForDisabledAppWithoutImage(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Ports: []int{8080}, Replicas: 0, RuntimeID: "runtime_demo"}}
	objects := BuildManagedAppChildObjects(app, SchedulingConstraints{}, nil)
	hasService := false
	for _, obj := range objects {
		switch obj["kind"] {
		case "Deployment":
			t.Fatalf("disabled app without image must not render an invalid deployment: %#v", obj)
		case "Service":
			hasService = true
		}
	}
	testkit.Requiref(t, hasService, "expected service object to remain for disabled app, got %#v", objects)
}

func TestRuntimeServiceNamesUseDNS1035Labels(t *testing.T) {
	t.Parallel()
	app := model.App{ID: "app_1780126966_e0a8316d46cd", Name: "001-fugue-oiuhu89"}
	testkit.Equal(t, RuntimeAppServiceName(app), "app-1780126966-e0a8316d46cd", "expected app-id scoped service name, got")
	testkit.Equal(t, RuntimeServiceName(app.Name), "app-001-fugue-oiuhu89", "expected numeric app-name service alias to be DNS-1035, got")
	testkit.Equal(t, ComposeServiceAliasName("", "001-worker"), "service-001-worker", "expected numeric compose service alias to be DNS-1035, got")
	testkit.Equal(t, ComposeServiceAliasName("project_123", "001-worker"), "project-123-001-worker", "expected project-scoped compose service alias to remain project-prefixed, got")
}

func TestManagedAppRoundTripPreservesSourceForComposeAliases(t *testing.T) {
	app := model.App{ID: "app_demo_123", TenantID: "tenant_demo", ProjectID: "project_demo", Name: "demo-mongodb", Source: &model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "mongo:7.0", ComposeService: "mongodb"}, Spec: model.AppSpec{Image: "ghcr.io/example/mongo:latest", Ports: []int{27017}, Replicas: 1, RuntimeID: "runtime_demo", RolloutIntent: model.AppRolloutIntentOnlineResourceUpdate}, Route: &model.AppRoute{Hostname: "mongo.example.com", PublicURL: "https://mongo.example.com", BaseDomain: "example.com", ServicePort: 27017}}
	managedMap := BuildManagedAppObject(app, SchedulingConstraints{})
	managed := testkit.Must(ManagedAppObjectFromMap(managedMap))(t)
	roundTrip := AppFromManagedApp(managed)
	testkit.Require(t, roundTrip.Source != nil, "expected source to survive managed app round-trip")
	testkit.Requiref(t, roundTrip.Source.ComposeService == "mongodb", "expected compose service mongodb, got %q", roundTrip.Source.ComposeService)
	testkit.Requiref(t, !(roundTrip.Route == nil || roundTrip.Route.PublicURL != "https://mongo.example.com"), "expected route to survive managed app round-trip, got %+v", roundTrip.Route)
	testkit.Equal(t, roundTrip.Spec.RolloutIntent, model.AppRolloutIntentOnlineResourceUpdate)
	objects := BuildManagedAppChildObjects(roundTrip, SchedulingConstraints{}, nil)
	testkit.Requiref(t, len(objects) == 6, "expected deployment + service + compose alias + legacy app-name alias + drain RBAC, got %d", len(objects))
	aliasService := objects[2]
	testkit.Equal(t, aliasService["kind"], "Service")
	metadata := aliasService["metadata"].(map[string]any)
	testkit.Equal[any](t, metadata["name"], ComposeServiceAliasName(app.ProjectID, "mongodb"))
	legacyAliasService := objects[3]
	legacyMetadata := legacyAliasService["metadata"].(map[string]any)
	testkit.Equal(t, legacyMetadata["name"], "demo-mongodb")
}

func TestOverlayAppStatusFromManagedAppUsesObservedReadyReplicas(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{RuntimeID: "runtime_demo"}, Status: model.AppStatus{Phase: "deployed", CurrentRuntimeID: "runtime_demo", CurrentReplicas: 2}}
	updated := OverlayAppStatusFromManagedApp(app, ManagedAppObject{Status: ManagedAppStatus{Phase: ManagedAppPhaseProgressing, ReadyReplicas: 1, Message: "rollout in progress"}})
	testkit.Requiref(t, updated.Status.Phase == "deploying", "expected phase deploying, got %q", updated.Status.Phase)
	testkit.Requiref(t, updated.Status.CurrentReplicas == 1, "expected current replicas 1, got %d", updated.Status.CurrentReplicas)
	testkit.Requiref(t, updated.Status.LastMessage == "rollout in progress", "unexpected last message: %q", updated.Status.LastMessage)
}

func TestOverlayAppStatusFromManagedAppRetainsDurableStateUntilGenerationObserved(t *testing.T) {
	t.Parallel()
	app := model.App{TenantID: "tenant_demo", Name: "demo", Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1}}
	managed := ManagedAppObject{Metadata: ManagedAppMeta{Generation: 2}, Status: ManagedAppStatus{Phase: ManagedAppPhaseError, Message: "previous generation error", ReadyReplicas: 0, ObservedGeneration: 1}}
	updated := OverlayAppStatusFromManagedApp(app, managed)
	testkit.Requiref(t, !(updated.Status.Phase != app.Status.Phase || updated.Status.CurrentReplicas != app.Status.CurrentReplicas), "unobserved status must not replace durable state, got %+v", updated.Status)
	managed.Status.ObservedGeneration = managed.Metadata.Generation
	updated = OverlayAppStatusFromManagedApp(app, managed)
	testkit.Requiref(t, !(updated.Status.Phase != "failed" || updated.Status.CurrentReplicas != 0), "observed status must replace durable state, got %+v", updated.Status)
}

func TestOverlayAppStatusFromManagedAppOverlaysRuntimeTimestamps(t *testing.T) {
	releaseStartedAt := time.Date(2026, time.March, 26, 10, 0, 0, 0, time.UTC)
	releaseReadyAt := releaseStartedAt.Add(2 * time.Minute)
	serviceStartedAt := releaseStartedAt.Add(30 * time.Second)
	serviceReadyAt := releaseReadyAt
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{RuntimeID: "runtime_demo", Replicas: 1}, Status: model.AppStatus{Phase: "deployed", CurrentRuntimeID: "runtime_demo", CurrentReplicas: 1}, BackingServices: []model.BackingService{{ID: "service_demo"}}}
	updated := OverlayAppStatusFromManagedApp(app, ManagedAppObject{Status: ManagedAppStatus{Phase: ManagedAppPhaseReady, ReadyReplicas: 1, CurrentReleaseStartedAt: releaseStartedAt.Format(time.RFC3339Nano), CurrentReleaseReadyAt: releaseReadyAt.Format(time.RFC3339Nano), BackingServices: []ManagedBackingServiceStatus{{ServiceID: "service_demo", Phase: model.ManagedPostgresRuntimePhaseSuspended, Message: "cluster hibernated", ReadyInstances: 0, DesiredInstances: 1, CurrentRuntimeStartedAt: serviceStartedAt.Format(time.RFC3339Nano), CurrentRuntimeReadyAt: serviceReadyAt.Format(time.RFC3339Nano)}}}})
	testkit.Requiref(t, !(updated.Status.CurrentReleaseStartedAt == nil || !updated.Status.CurrentReleaseStartedAt.Equal(releaseStartedAt)), "expected release started at %s, got %#v", releaseStartedAt.Format(time.RFC3339Nano), updated.Status.CurrentReleaseStartedAt)
	testkit.Requiref(t, !(updated.Status.CurrentReleaseReadyAt == nil || !updated.Status.CurrentReleaseReadyAt.Equal(releaseReadyAt)), "expected release ready at %s, got %#v", releaseReadyAt.Format(time.RFC3339Nano), updated.Status.CurrentReleaseReadyAt)
	testkit.Requiref(t, !(updated.BackingServices[0].CurrentRuntimeStartedAt == nil || !updated.BackingServices[0].CurrentRuntimeStartedAt.Equal(serviceStartedAt)), "expected service started at %s, got %#v", serviceStartedAt.Format(time.RFC3339Nano), updated.BackingServices[0].CurrentRuntimeStartedAt)
	testkit.Requiref(t, !(updated.BackingServices[0].CurrentRuntimeReadyAt == nil || !updated.BackingServices[0].CurrentRuntimeReadyAt.Equal(serviceReadyAt)), "expected service ready at %s, got %#v", serviceReadyAt.Format(time.RFC3339Nano), updated.BackingServices[0].CurrentRuntimeReadyAt)
	testkit.Require(t, updated.BackingServices[0].RuntimeStatus != nil, "expected observed backing service runtime status")
	testkit.Equal(t, updated.BackingServices[0].RuntimeStatus.Phase, model.ManagedPostgresRuntimePhaseSuspended)
	testkit.Equal(t, updated.BackingServices[0].RuntimeStatus.Message, "cluster hibernated", "expected runtime message to be overlaid, got")
	testkit.Equal(t, updated.BackingServices[0].RuntimeStatus.DesiredInstances, 1, "expected desired instances 1, got")
}

func TestOverlayAppStatusFromManagedAppNormalizesLegacyBackingServicePhase(t *testing.T) {
	t.Parallel()
	app := model.App{BackingServices: []model.BackingService{{ID: "service_demo"}}}
	updated := OverlayAppStatusFromManagedApp(app, ManagedAppObject{Status: ManagedAppStatus{BackingServices: []ManagedBackingServiceStatus{{ServiceID: "service_demo"}}}})
	testkit.Require(t, updated.BackingServices[0].RuntimeStatus != nil, "expected legacy managed status to produce an observed runtime status")
	testkit.Equal(t, updated.BackingServices[0].RuntimeStatus.Phase, model.ManagedPostgresRuntimePhaseUnknown)
}
