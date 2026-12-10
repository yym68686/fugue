package runtime

import (
	"fmt"
	"path"
	"reflect"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestBuildAppObjectsIncludesStatefulResources(t *testing.T) {
	app := model.App{
		TenantID: "tenant_demo",
		Name:     "sample-api-demo",
		Spec:     model.AppSpec{Image: "registry.fugue.pro/fugue-apps/sample-api:git-abc123", Ports: []int{8000}, Replicas: 1, RuntimeID: "runtime_demo", Env: map[string]string{"DB_TYPE": "postgres"}, Files: []model.AppFile{{Path: "/home/api.yaml", Content: "providers: []", Secret: true, Mode: 0o600}}, Postgres: &model.AppPostgresSpec{Database: "uniapi", User: "root", Password: "secret", ServiceName: "sample-api-demo-postgres", Resources: &model.ResourceSpec{CPUMilliCores: 500, MemoryMebibytes: 1024}, RuntimeResources: &model.ResourceSpec{CPUMilliCores: 750, MemoryMebibytes: 2048}}},
	}
	objects := buildAppObjects(app, SchedulingConstraints{NodeSelector: map[string]string{RuntimeIDLabelKey: "runtime_demo"}})
	testkit.Requiref(t, len(objects) == 9, "expected 9 objects, got %d", len(objects))
	if kind, _ := objects[1]["kind"].(string); kind != "Secret" {
		t.Fatalf("expected app files secret, got %#v", objects[1]["kind"])
	}
	if kind, _ := objects[2]["kind"].(string); kind != "Secret" {
		t.Fatalf("expected postgres secret, got %#v", objects[2]["kind"])
	}
	if kind, _ := objects[3]["kind"].(string); kind != "Service" {
		t.Fatalf("expected postgres alias service, got %#v", objects[3]["kind"])
	}
	postgresAliasService := objects[3]
	postgresAliasSpec := postgresAliasService["spec"].(map[string]any)
	if _, ok := postgresAliasSpec["externalName"]; ok {
		t.Fatalf("postgres alias service should not use externalName, got %#v", postgresAliasSpec["externalName"])
	}
	if selector, ok := postgresAliasSpec["selector"].(map[string]string); !ok {
		t.Fatalf("expected postgres alias selector, got %#v", postgresAliasSpec["selector"])
	} else if got := selector["cnpg.io/cluster"]; got != "sample-api-demo-postgres" {
		t.Fatalf("expected postgres alias selector cluster %q, got %#v", "sample-api-demo-postgres", got)
	}
	if kind, _ := objects[4]["kind"].(string); kind != CloudNativePGClusterKind {
		t.Fatalf("expected postgres cluster, got %#v", objects[4]["kind"])
	}
	clusterSpec := objects[4]["spec"].(map[string]any)
	testkit.Equal(t, clusterSpec["instances"], defaultPostgresInstances)
	testkit.Equal(t, clusterSpec["minSyncReplicas"], 0)
	testkit.Equal(t, clusterSpec["maxSyncReplicas"], 0)
	storage := clusterSpec["storage"].(map[string]any)
	testkit.Equal(t, storage["size"], defaultPostgresStorage)
	clusterResources, ok := clusterSpec["resources"].(map[string]any)
	testkit.Requiref(t, ok, "expected postgres resources, got %#v", clusterSpec["resources"])
	clusterRequests := resourceStringValues(t, clusterResources["requests"])
	testkit.Equal(t, clusterRequests["cpu"], "500m")
	testkit.Equal(t, clusterRequests["memory"], "1024Mi")
	if got := clusterRequests["cpu"]; got == "750m" {
		t.Fatalf("runtime target must not be rendered into CNPG bootstrap resources, got %#v", clusterRequests)
	}
	clusterLimits := resourceStringValues(t, clusterResources["limits"])
	testkit.Equal(t, clusterLimits["memory"], "1536Mi")
	initdb := clusterSpec["bootstrap"].(map[string]any)["initdb"].(map[string]any)
	testkit.Equal(t, initdb["database"], "uniapi")
	appDeployment := objects[5]
	appTemplate := appDeployment["spec"].(map[string]any)["template"].(map[string]any)
	appPodSpec := appTemplate["spec"].(map[string]any)
	initContainers, ok := appPodSpec["initContainers"].([]map[string]any)
	testkit.Requiref(t, ok, "expected wait-postgres init container")
	testkit.Requiref(t, len(initContainers) >= 1, "expected wait-postgres init container, got %d", len(initContainers))
	containers := appPodSpec["containers"].([]map[string]any)
	envObjects := containers[0]["env"].([]map[string]any)
	testkit.Equal(t, envValue(envObjects, "DB_HOST"), "sample-api-demo-postgres", "expected inline postgres DB_HOST to use Fugue-managed primary service, got")
	waitPostgres := initContainers[len(initContainers)-1]
	testkit.Equal(t, waitPostgres["name"], "wait-postgres")
	command := waitPostgres["command"].([]string)
	expectedWaitCommand := `host="sample-api-demo-postgres"; env_host="${SAMPLE_API_DEMO_POSTGRES_SERVICE_HOST:-}"; if [ -n "$env_host" ]; then host="$env_host"; fi; until nc -z "$host" 5432; do sleep 1; done`
	testkit.Equal(t, command[2], expectedWaitCommand)
	assertWaitPostgresResources(t, waitPostgres["resources"])
	volumeMounts, ok := containers[0]["volumeMounts"].([]map[string]any)
	testkit.Requiref(t, ok, "expected declarative app files to be mounted into the app container")
	testkit.Requiref(t, len(volumeMounts) == 1, "expected one app file volume mount, got %d", len(volumeMounts))
	testkit.Equal(t, volumeMounts[0]["name"], appFilesVolumeName)
	testkit.Equal(t, volumeMounts[0]["mountPath"], "/home/api.yaml")
	testkit.Equal(t, volumeMounts[0]["subPath"], "file-0")
	testkit.Equal(t, volumeMounts[0]["readOnly"], true)
}

func TestBuildAppObjectsUseAppIDScopedRuntimeNames(t *testing.T) {
	app := model.App{ID: "app_demo_123", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", Files: []model.AppFile{{Path: "/app/config.yaml", Content: "demo: true"}}}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	testkit.Requiref(t, len(objects) == 6, "expected 6 objects, got %d", len(objects))
	appFilesSecret := objects[1]
	testkit.Equal(t, appFilesSecret["metadata"].(map[string]any)["name"], "app-demo-123-files")
	appDeployment := objects[2]
	deploymentMetadata := appDeployment["metadata"].(map[string]any)
	testkit.Equal(t, deploymentMetadata["name"], "app-demo-123")
	deploymentLabels := deploymentMetadata["labels"].(map[string]string)
	testkit.Equal(t, deploymentLabels[FugueLabelName], "demo")
	containers := appDeployment["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]map[string]any)
	testkit.Equal(t, containers[0]["name"], "demo")
	appService := objects[3]
	testkit.Equal(t, appService["metadata"].(map[string]any)["name"], "app-demo-123")
}

func TestBuildAppObjectsUseDNS1035ServiceAliases(t *testing.T) {
	app := model.App{ID: "app_1780126966_e0a8316d46cd", TenantID: "tenant_1774720388_5c9ca0db3d42", ProjectID: "project_1780126966_0502785f2fc8", Name: "001-fugue-oiuhu89", Source: &model.AppSource{ComposeService: "logseq-sync"}, Spec: model.AppSpec{Image: "ghcr.io/example/logseq-sync:latest", Ports: []int{8787}, Replicas: 1, RuntimeID: "runtime_demo"}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	testkit.Requiref(t, len(objects) == 7, "expected namespace + deployment + service + compose alias + legacy alias + drain RBAC, got %d", len(objects))
	appService := objects[2]
	testkit.Equal(t, appService["metadata"].(map[string]any)["name"], "app-1780126966-e0a8316d46cd")
	legacyAlias := objects[4]
	testkit.Equal(t, legacyAlias["kind"], "Service")
	testkit.Equal(t, legacyAlias["metadata"].(map[string]any)["name"], "app-001-fugue-oiuhu89")
}

func TestBuildAppObjectsUseDNS1035PostgresServiceNames(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "001-demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", Postgres: &model.AppPostgresSpec{Password: "secret"}}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	testkit.Requiref(t, len(objects) == 8, "expected namespace + postgres secret/service/cluster + app deployment/service + drain RBAC, got %d", len(objects))
	postgresService := objects[2]
	testkit.Equal(t, postgresService["metadata"].(map[string]any)["name"], "postgres-001-demo-postgres")
	appDeployment := objects[4]
	containers := appDeployment["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]map[string]any)
	testkit.Equal(t, envValue(containers[0]["env"].([]map[string]any), "DB_HOST"), "postgres-001-demo-postgres", "expected app env to point at DNS-1035 postgres service, got")
	appService := objects[5]
	testkit.Equal(t, appService["metadata"].(map[string]any)["name"], "app-001-demo")
}

func TestBuildAppObjectsExplicitlyClearsVolumeFieldsWhenNoMountsRemain(t *testing.T) {
	app := model.App{ID: "app_demo_123", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo"}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	testkit.Requiref(t, len(objects) >= 2, "expected deployment object, got %d objects", len(objects))
	appDeployment := objects[1]
	appPodSpec := appDeployment["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	volumes, ok := appPodSpec["volumes"].([]map[string]any)
	testkit.Requiref(t, ok, "expected empty volumes list to be present, got %#v", appPodSpec["volumes"])
	testkit.Requiref(t, len(volumes) == 0, "expected no volumes, got %#v", volumes)
	containers := appPodSpec["containers"].([]map[string]any)
	volumeMounts, ok := containers[0]["volumeMounts"].([]map[string]any)
	testkit.Requiref(t, ok, "expected empty volumeMounts list to be present, got %#v", containers[0]["volumeMounts"])
	testkit.Requiref(t, len(volumeMounts) == 0, "expected no volume mounts, got %#v", volumeMounts)
}

func TestBuildAppObjectsIncludeComposeServiceAlias(t *testing.T) {
	app := model.App{ID: "app_demo_123", TenantID: "tenant_demo", ProjectID: "project_demo_123456", Name: "demo-api", Source: &model.AppSource{ComposeService: "api"}, Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo"}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	testkit.Requiref(t, len(objects) == 7, "expected 7 objects, got %d", len(objects))
	aliasService := objects[3]
	testkit.Equal(t, aliasService["kind"], "Service")
	testkit.Equal[any](t, aliasService["metadata"].(map[string]any)["name"], ComposeServiceAliasName(app.ProjectID, "api"))
	aliasSpec := aliasService["spec"].(map[string]any)
	if _, ok := aliasSpec["externalName"]; ok {
		t.Fatalf("compose alias service should not use externalName, got %#v", aliasSpec["externalName"])
	}
	if selector, ok := aliasSpec["selector"].(map[string]string); !ok {
		t.Fatalf("expected compose alias selector, got %#v", aliasSpec["selector"])
	} else if got := selector[FugueLabelAppID]; got != app.ID {
		t.Fatalf("expected compose alias selector app id %q, got %#v", app.ID, got)
	}
	legacyAliasService := objects[4]
	testkit.Equal(t, legacyAliasService["kind"], "Service")
	testkit.Equal(t, legacyAliasService["metadata"].(map[string]any)["name"], "demo-api")
	legacyAliasSpec := legacyAliasService["spec"].(map[string]any)
	if _, ok := legacyAliasSpec["externalName"]; ok {
		t.Fatalf("legacy app-name alias service should not use externalName, got %#v", legacyAliasSpec["externalName"])
	}
	if selector, ok := legacyAliasSpec["selector"].(map[string]string); !ok {
		t.Fatalf("expected legacy app-name alias selector, got %#v", legacyAliasSpec["selector"])
	} else if got := selector[FugueLabelAppID]; got != app.ID {
		t.Fatalf("expected legacy app-name alias selector app id %q, got %#v", app.ID, got)
	}
	app.Spec.ComposeRuntime = &model.AppComposeRuntime{GitHubTopologyManaged: true, GitHubCanonicalServiceOnly: true}
	var serviceNames []string
	for _, object := range buildAppObjects(app, SchedulingConstraints{}) {
		if object["kind"] == "Service" {
			serviceNames = append(serviceNames, object["metadata"].(map[string]any)["name"].(string))
		}
	}
	testkit.Requiref(t, !(len(serviceNames) != 1 || serviceNames[0] != RuntimeAppServiceName(app)), "existing GitHub app should retain only its canonical service, got %v", serviceNames)
}

func TestNormalizeRuntimePostgresSpecDefaultsToAppScopedUser(t *testing.T) {
	spec := normalizeRuntimePostgresSpec("fugue-web", model.AppPostgresSpec{})
	testkit.Requiref(t, spec.User == "fugue_web", "expected app-scoped user fugue_web, got %q", spec.User)
	testkit.Requiref(t, spec.Instances == 1, "expected default postgres instances 1, got %d", spec.Instances)
	testkit.Requiref(t, spec.SynchronousReplicas == 0, "expected default synchronous replicas 0 for single-instance postgres, got %d", spec.SynchronousReplicas)
}

func TestNormalizeRuntimePostgresSpecAllowsAsyncMultiInstance(t *testing.T) {
	spec := normalizeRuntimePostgresSpec("fugue-web", model.AppPostgresSpec{Instances: 2, SynchronousReplicas: 0})
	testkit.Requiref(t, spec.Instances == 2, "expected two postgres instances, got %d", spec.Instances)
	testkit.Requiref(t, spec.SynchronousReplicas == 0, "expected async multi-instance postgres to keep sync replicas 0, got %d", spec.SynchronousReplicas)
	cluster := buildPostgresClusterObject("tenant-demo", "demo-secret", "demo-postgres", nil, spec, nil)
	clusterSpec := cluster["spec"].(map[string]any)
	testkit.Equal(t, clusterSpec["minSyncReplicas"], 0)
	testkit.Equal(t, clusterSpec["maxSyncReplicas"], 0)
}

func TestBuildPostgresClusterManagesApplicationRolePassword(t *testing.T) {
	spec := normalizeRuntimePostgresSpec("fugue-web", model.AppPostgresSpec{Database: "fugue", User: "fugue_web", Password: "secret"})
	cluster := buildPostgresClusterObject("tenant-demo", "demo-secret", "demo-postgres", nil, spec, nil)
	clusterSpec := cluster["spec"].(map[string]any)
	managed := clusterSpec["managed"].(map[string]any)
	roles := managed["roles"].([]map[string]any)
	testkit.Requiref(t, len(roles) == 1, "expected one managed role, got %#v", roles)
	role := roles[0]
	testkit.Equal(t, role["name"], "fugue_web")
	testkit.Equal(t, role["login"], true)
	passwordSecret := role["passwordSecret"].(map[string]any)
	testkit.Equal(t, passwordSecret["name"], "demo-secret")
}

func TestNormalizeRuntimePostgresSpecStripsOfficialPostgresImage(t *testing.T) {
	spec := normalizeRuntimePostgresSpec("fugue-web", model.AppPostgresSpec{Image: "postgres:16-alpine"})
	testkit.Requiref(t, spec.Image == "", "expected official postgres image to be stripped, got %q", spec.Image)
}

func TestBuildPostgresClusterUsesSingleRuntimePlacement(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_primary", Postgres: &model.AppPostgresSpec{Database: "demo", User: "demo_user", Password: "secret", RuntimeID: "runtime_primary"}}}
	objects := buildAppObjectsWithPlacements(app, SchedulingConstraints{}, map[string][]SchedulingConstraints{"demo-postgres": {{NodeSelector: map[string]string{RuntimeIDLabelKey: "runtime_primary", TenantIDLabelKey: "tenant_demo"}, Tolerations: []Toleration{{Key: TenantTaintKey, Operator: "Equal", Value: "tenant_demo", Effect: "NoSchedule"}}}}})
	clusterSpec := objects[3]["spec"].(map[string]any)
	affinity, ok := clusterSpec["affinity"].(map[string]any)
	testkit.Requiref(t, ok, "expected postgres affinity, got %#v", clusterSpec["affinity"])
	nodeAffinity := affinity["nodeAffinity"].(map[string]any)
	required := nodeAffinity["requiredDuringSchedulingIgnoredDuringExecution"].(map[string]any)
	terms := required["nodeSelectorTerms"].([]map[string]any)
	testkit.Requiref(t, len(terms) == 1, "expected one node selector term, got %d", len(terms))
	expressions := terms[0]["matchExpressions"].([]map[string]any)
	testkit.Requiref(t, len(expressions) == 2, "expected two node selector expressions, got %d", len(expressions))
	tolerations := affinity["tolerations"].([]map[string]any)
	testkit.Requiref(t, len(tolerations) == 1, "expected one postgres toleration, got %d", len(tolerations))
	if _, ok := affinity["enablePodAntiAffinity"]; ok {
		t.Fatalf("expected single-runtime postgres to omit pod anti-affinity, got %#v", affinity["enablePodAntiAffinity"])
	}
}

func TestBuildPostgresClusterUsesFailoverPlacementsAndAntiAffinity(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_primary", Postgres: &model.AppPostgresSpec{Database: "demo", User: "demo_user", Password: "secret", RuntimeID: "runtime_primary", FailoverTargetRuntimeID: "runtime_failover", Instances: 2, SynchronousReplicas: 1}}}
	objects := buildAppObjectsWithPlacements(app, SchedulingConstraints{}, map[string][]SchedulingConstraints{"demo-postgres": {{NodeSelector: map[string]string{RuntimeIDLabelKey: "runtime_primary", TenantIDLabelKey: "tenant_demo"}, Tolerations: []Toleration{{Key: TenantTaintKey, Operator: "Equal", Value: "tenant_demo", Effect: "NoSchedule"}}}, {NodeSelector: map[string]string{RuntimeIDLabelKey: "runtime_failover", TenantIDLabelKey: "tenant_demo"}, Tolerations: []Toleration{{Key: TenantTaintKey, Operator: "Equal", Value: "tenant_demo", Effect: "NoSchedule"}}}}})
	clusterSpec := objects[3]["spec"].(map[string]any)
	testkit.Equal(t, clusterSpec["minSyncReplicas"], 0)
	testkit.Equal(t, clusterSpec["maxSyncReplicas"], 1)
	affinity := clusterSpec["affinity"].(map[string]any)
	testkit.Equal(t, affinity["enablePodAntiAffinity"], true)
	testkit.Equal(t, affinity["podAntiAffinityType"], "required")
	nodeAffinity := affinity["nodeAffinity"].(map[string]any)
	required := nodeAffinity["requiredDuringSchedulingIgnoredDuringExecution"].(map[string]any)
	terms := required["nodeSelectorTerms"].([]map[string]any)
	testkit.Requiref(t, len(terms) == 2, "expected two node selector terms, got %d", len(terms))
	tolerations := affinity["tolerations"].([]map[string]any)
	testkit.Requiref(t, len(tolerations) == 1, "expected deduplicated postgres tolerations, got %d", len(tolerations))
	metadata := objects[3]["metadata"].(map[string]any)
	annotations, ok := metadata["annotations"].(map[string]string)
	testkit.Requiref(t, ok, "expected failover cluster annotations, got %#v", metadata["annotations"])
	testkit.Equal(t, annotations[CloudNativePGHibernationAnno], CloudNativePGHibernationOff)
}

func TestBuildPostgresClusterPendingRebalanceDisablesPodSpecReconciliation(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_primary", Postgres: &model.AppPostgresSpec{Database: "demo", User: "demo_user", Password: "secret", RuntimeID: "runtime_primary", FailoverTargetRuntimeID: "runtime_failover", Instances: 2, SynchronousReplicas: 1, PrimaryPlacementPendingRebalance: true}}}
	objects := buildAppObjectsWithPlacements(app, SchedulingConstraints{}, map[string][]SchedulingConstraints{"demo-postgres": {{NodeSelector: map[string]string{RuntimeIDLabelKey: "runtime_primary", TenantIDLabelKey: "tenant_demo"}, Tolerations: []Toleration{{Key: TenantTaintKey, Operator: "Equal", Value: "tenant_demo", Effect: "NoSchedule"}}}, {NodeSelector: map[string]string{RuntimeIDLabelKey: "runtime_failover", TenantIDLabelKey: "tenant_demo"}, Tolerations: []Toleration{{Key: TenantTaintKey, Operator: "Equal", Value: "tenant_demo", Effect: "NoSchedule"}}}}})
	metadata := objects[3]["metadata"].(map[string]any)
	annotations, ok := metadata["annotations"].(map[string]string)
	testkit.Requiref(t, ok, "expected postgres cluster annotations, got %#v", metadata["annotations"])
	testkit.Equal(t, annotations[CloudNativePGReconcilePodSpecAnno], CloudNativePGReconcilePodSpecHold)
}

func TestBuildSingleInstancePostgresClusterPendingRebalanceDisablesPodSpecReconciliation(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_primary", Postgres: &model.AppPostgresSpec{Database: "demo", User: "demo_user", Password: "secret", RuntimeID: "runtime_primary", Instances: 1, PrimaryPlacementPendingRebalance: true}}}
	objects := buildAppObjectsWithPlacements(app, SchedulingConstraints{}, map[string][]SchedulingConstraints{"demo-postgres": {{NodeSelector: map[string]string{RuntimeIDLabelKey: "runtime_primary", TenantIDLabelKey: "tenant_demo"}, Tolerations: []Toleration{{Key: TenantTaintKey, Operator: "Equal", Value: "tenant_demo", Effect: "NoSchedule"}}}}})
	metadata := objects[3]["metadata"].(map[string]any)
	annotations, ok := metadata["annotations"].(map[string]string)
	testkit.Requiref(t, ok, "expected postgres cluster annotations, got %#v", metadata["annotations"])
	testkit.Equal(t, annotations[CloudNativePGReconcilePodSpecAnno], CloudNativePGReconcilePodSpecHold)
}

func TestBuildAppDeploymentTemplateAnnotationsTrackFilesAndRestart(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", Files: []model.AppFile{{Path: "/home/api.yaml", Content: "providers: []", Secret: true, Mode: 0o600}}, RestartToken: "restart_1"}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := objects[2]
	template := deployment["spec"].(map[string]any)["template"].(map[string]any)
	annotations := template["metadata"].(map[string]any)["annotations"].(map[string]string)
	initialChecksum := annotations["fugue.pro/files-checksum"]
	testkit.Require(t, initialChecksum != "", "expected file checksum annotation")
	testkit.Requiref(t, annotations["fugue.pro/restart-token"] == "restart_1", "unexpected restart token annotation: %#v", annotations["fugue.pro/restart-token"])
	app.Spec.Files[0].Content = "providers:\n  - gemini"
	updatedObjects := buildAppObjects(app, SchedulingConstraints{})
	updatedDeployment := updatedObjects[2]
	updatedTemplate := updatedDeployment["spec"].(map[string]any)["template"].(map[string]any)
	updatedAnnotations := updatedTemplate["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Require(t, updatedAnnotations["fugue.pro/files-checksum"] != initialChecksum, "expected file checksum annotation to change when file content changes")
}

func TestBuildAppDeploymentAnnotatesReleaseKey(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo"}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := objects[1]
	metadata := deployment["metadata"].(map[string]any)
	annotations, ok := metadata["annotations"].(map[string]string)
	testkit.Requiref(t, ok, "expected deployment annotations, got %#v", metadata["annotations"])
	releaseKey := annotations[FugueAnnotationReleaseKey]
	testkit.Require(t, releaseKey != "", "expected deployment release key annotation")
	testkit.Equal(t, ManagedAppReleaseKey(app, SchedulingConstraints{}), releaseKey)
	template := deployment["spec"].(map[string]any)["template"].(map[string]any)
	templateMetadata := template["metadata"].(map[string]any)
	templateAnnotations, ok := templateMetadata["annotations"].(map[string]string)
	testkit.Requiref(t, ok, "expected template annotations, got %#v", templateMetadata["annotations"])
	testkit.Equal(t, templateAnnotations[FugueAnnotationReleaseKey], releaseKey)
	testkit.Equal(t, managedDeploymentRuntimeKey(deployment), releaseKey)
	app.Spec.Image = "ghcr.io/example/demo:v2"
	updatedDeployment := buildAppObjects(app, SchedulingConstraints{})[1]
	updatedMetadata := updatedDeployment["metadata"].(map[string]any)
	updatedAnnotations := updatedMetadata["annotations"].(map[string]string)
	testkit.Require(t, updatedAnnotations[FugueAnnotationReleaseKey] != releaseKey, "expected release key to change when deployment template changes")
}

func TestManagedAppReleaseKeyKeepsWaitPostgresResourceCompatibility(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", Postgres: &model.AppPostgresSpec{ServiceName: "demo-postgres"}}}
	build := func() map[string]any {
		return buildAppDeploymentObject(NamespaceForTenant(app.TenantID), app, appLabels(app), SchedulingConstraints{}, managedPostgresResources(NamespaceForTenant(app.TenantID), app, nil))
	}
	legacy := build()
	modern := build()
	for _, container := range legacy["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["initContainers"].([]map[string]any) {
		if isWaitPostgresContainer(container["name"].(string)) {
			container["resources"] = runtimeHelperResourceRequirements()
		}
	}
	legacyKey := managedDeploymentRuntimeKey(legacy)
	testkit.Equal(t, managedDeploymentRuntimeKey(modern), legacyKey)
	initContainers := modern["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["initContainers"].([]map[string]any)
	wait := initContainers[len(initContainers)-1]
	assertWaitPostgresResources(t, wait["resources"])
	wait["command"] = []string{"sh", "-c", "exit 1"}
	if got := managedDeploymentRuntimeKey(modern); got == legacyKey {
		t.Fatal("changing the database wait command must still change release identity")
	}
	app.Spec.Image = "ghcr.io/example/demo:v2"
	if got := managedDeploymentRuntimeKey(build()); got == legacyKey {
		t.Fatal("changing the application image must still change release identity")
	}
}

func TestBuildAppRevisionObjectsKeepDefaultRenderCompatible(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", ProjectID: "project_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo"}}
	defaultObjects := buildAppObjectsWithPlacementsAndOptions(app, SchedulingConstraints{}, nil, defaultRenderOptions())
	options := defaultRenderOptions()
	options.Revision = AppRevisionRenderOptions{Role: AppRevisionRoleDefault}
	revisionObjects := buildAppObjectsWithPlacementsAndOptions(app, SchedulingConstraints{}, nil, options)
	testkit.Requiref(t, reflect.DeepEqual(defaultObjects, revisionObjects), "expected default revision render to match existing render")
}

func TestBuildAppRevisionObjectsUseIndependentDeploymentAndService(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", ProjectID: "project_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo"}}
	options := defaultRenderOptions()
	options.Revision = AppRevisionRenderOptions{Role: AppRevisionRoleCandidate, ReleaseID: "apprel_candidate"}
	objects := buildAppObjectsWithPlacementsAndOptions(app, SchedulingConstraints{}, nil, options)
	deployment := firstObjectByKind(t, objects, "Deployment")
	service := firstObjectByKind(t, objects, "Service")
	deploymentMetadata := deployment["metadata"].(map[string]any)
	serviceMetadata := service["metadata"].(map[string]any)
	testkit.Equal(t, deploymentMetadata["name"], "app-demo-candidate")
	testkit.Equal(t, serviceMetadata["name"], "app-demo-candidate")
	deploymentLabels := deploymentMetadata["labels"].(map[string]string)
	testkit.Equal(t, deploymentLabels[FugueLabelAppReleaseRole], AppRevisionRoleCandidate)
	testkit.Equal(t, deploymentLabels[FugueLabelAppReleaseID], "apprel_candidate")
	selector := deployment["spec"].(map[string]any)["selector"].(map[string]any)["matchLabels"].(map[string]string)
	testkit.Equal(t, selector[FugueLabelAppReleaseRole], AppRevisionRoleCandidate)
	serviceSelector := service["spec"].(map[string]any)["selector"].(map[string]string)
	testkit.Equal(t, serviceSelector[FugueLabelAppReleaseID], "apprel_candidate")
}

func TestManagedPostgresFailoverPlacementDoesNotChangeAppPodTemplate(t *testing.T) {
	app := model.App{
		ID:              "app_demo",
		TenantID:        "tenant_demo",
		ProjectID:       "project_demo",
		Name:            "demo",
		Spec:            model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_app"},
		BackingServices: []model.BackingService{{ID: "service_demo", TenantID: "tenant_demo", ProjectID: "project_demo", OwnerAppID: "app_demo", Name: "demo", Type: model.BackingServiceTypePostgres, Provisioner: model.BackingServiceProvisionerManaged, Status: model.BackingServiceStatusActive, Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{Database: "demo", User: "demo", Password: "secret", ServiceName: "demo-postgres", RuntimeID: "runtime_app", Instances: 1}}}},
		Bindings:        []model.ServiceBinding{{ID: "binding_demo", TenantID: "tenant_demo", AppID: "app_demo", ServiceID: "service_demo", Alias: "postgres"}},
	}
	baseDeployment := buildAppObjects(app, SchedulingConstraints{})[4]
	baseTemplate := baseDeployment["spec"].(map[string]any)["template"]
	staged := app
	staged.BackingServices[0].Spec.Postgres.Instances = 2
	staged.BackingServices[0].Spec.Postgres.SynchronousReplicas = 1
	staged.BackingServices[0].Spec.Postgres.FailoverTargetRuntimeID = "runtime_target"
	stagedDeployment := buildAppObjects(staged, SchedulingConstraints{})[4]
	stagedTemplate := stagedDeployment["spec"].(map[string]any)["template"]
	testkit.Requiref(t, reflect.DeepEqual(baseTemplate, stagedTemplate), "expected database failover placement to leave app pod template unchanged\nbase=%#v\nstaged=%#v", baseTemplate, stagedTemplate)
}

func TestBuildAppDeploymentUsesRollingUpdateAndReadinessProbe(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo"}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := objects[1]
	spec := deployment["spec"].(map[string]any)
	strategy := spec["strategy"].(map[string]any)
	testkit.Requiref(t, strategy["type"] == "RollingUpdate", "expected RollingUpdate strategy, got %#v", strategy["type"])
	testkit.Requiref(t, spec["progressDeadlineSeconds"] == appProgressDeadlineSeconds, "expected progressDeadlineSeconds=%d, got %#v", appProgressDeadlineSeconds, spec["progressDeadlineSeconds"])
	testkit.Requiref(t, spec["minReadySeconds"] == DefaultStrictDrainConfig().MinReadySeconds, "expected strict drain minReadySeconds=%d, got %#v", DefaultStrictDrainConfig().MinReadySeconds, spec["minReadySeconds"])
	rollingUpdate := strategy["rollingUpdate"].(map[string]any)
	testkit.Requiref(t, rollingUpdate["maxUnavailable"] == 0, "expected maxUnavailable=0, got %#v", rollingUpdate["maxUnavailable"])
	testkit.Requiref(t, rollingUpdate["maxSurge"] == 1, "expected maxSurge=1, got %#v", rollingUpdate["maxSurge"])
	metadata := deployment["metadata"].(map[string]any)
	annotations := metadata["annotations"].(map[string]string)
	testkit.Requiref(t, annotations["fugue.io/rollout-mode"] == "rolling-restart", "expected stateless app rollout-mode rolling-restart, got %#v", annotations["fugue.io/rollout-mode"])
	testkit.Requiref(t, annotations["fugue.io/downtime-class"] == "online-required", "expected stateless app downtime-class online-required, got %#v", annotations["fugue.io/downtime-class"])
	testkit.Equal(t, annotations[FugueAnnotationZeroDowntimeSource], model.AppZeroDowntimeRequirementSourceServiceDefault)
	template := spec["template"].(map[string]any)
	templateAnnotations := template["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Requiref(t, templateAnnotations["fugue.io/rollout-mode"] == "rolling-update", "expected stateless app template rollout-mode rolling-update, got %#v", templateAnnotations["fugue.io/rollout-mode"])
	podSpec := template["spec"].(map[string]any)
	containers := podSpec["containers"].([]map[string]any)
	readinessProbe := containers[0]["readinessProbe"].(map[string]any)
	tcpSocket := readinessProbe["tcpSocket"].(map[string]any)
	testkit.Requiref(t, tcpSocket["port"] == 8080, "expected readiness probe port 8080, got %#v", tcpSocket["port"])
	testkit.Requiref(t, readinessProbe["initialDelaySeconds"] == 0, "expected readiness probe to start immediately, got initialDelaySeconds=%#v", readinessProbe["initialDelaySeconds"])
	testkit.Requiref(t, readinessProbe["periodSeconds"] == 1, "expected readiness probe period 1s, got %#v", readinessProbe["periodSeconds"])
	testkit.Equal(t, containers[0]["imagePullPolicy"], "Always")
	lifecycle := containers[0]["lifecycle"].(map[string]any)
	preStop := lifecycle["preStop"].(map[string]any)
	httpGet := preStop["httpGet"].(map[string]any)
	testkit.Equal(t, httpGet["path"], "/drain/prestop")
	testkit.Equal[any](t, httpGet["port"], DefaultStrictDrainConfig().AgentPort)
	testkit.Equal[any](t, podSpec["terminationGracePeriodSeconds"], DefaultStrictDrainConfig().TerminationGraceMinSeconds())
	testkit.Equal(t, podSpec["shareProcessNamespace"], true)
	initContainers := podSpec["initContainers"].([]map[string]any)
	testkit.Requiref(t, !(len(initContainers) == 0 || initContainers[0]["name"] != "fugue-drain-agent"), "expected connection-aware drain-agent native sidecar, got %#v", initContainers)
	testkit.Equal(t, initContainers[0]["restartPolicy"], "Always")
	testkit.Equal(t, annotations["fugue.io/drain-mode"], StrictDrainModeConnectionAware)
}

func TestBuildAppDeploymentDefaultsDurableServiceToFailClosedWithoutChangingPodTemplate(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", Workspace: &model.AppWorkspaceSpec{}}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	var deployment map[string]any
	for _, object := range objects {
		if object["kind"] == "Deployment" {
			deployment = object
			break
		}
	}
	testkit.Require(t, deployment != nil, "expected Deployment object")
	annotations := deployment["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Requiref(t, annotations["fugue.io/downtime-class"] == "online-required", "expected durable service default to be online-required, got %#v", annotations["fugue.io/downtime-class"])
	testkit.Equal(t, annotations[FugueAnnotationZeroDowntimeSource], model.AppZeroDowntimeRequirementSourceServiceDefault)
	spec := deployment["spec"].(map[string]any)
	strategy := spec["strategy"].(map[string]any)
	testkit.Equal(t, strategy["type"], "RollingUpdate")
	template := spec["template"].(map[string]any)
	templateAnnotations := template["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Equal(t, templateAnnotations["fugue.io/downtime-class"], "downtime-required")
	podSpec := template["spec"].(map[string]any)
	containers := podSpec["containers"].([]map[string]any)
	if _, ok := containers[0]["lifecycle"]; ok {
		t.Fatalf("expected downtime-required durable steady-state app not to get strict drain lifecycle")
	}
	if _, ok := podSpec["terminationGracePeriodSeconds"]; ok {
		t.Fatalf("expected downtime-required durable steady-state app not to set terminationGracePeriodSeconds")
	}
	testkit.Equal(t, spec["minReadySeconds"], appServiceMinReadySeconds)
	testkit.Equal(t, annotations["fugue.io/drain-mode"], "")
}

func TestComposeReadinessAndStartupEndpointsAreRenderedOnNewPods(t *testing.T) {
	app := model.App{ID: "test-app", TenantID: "tenant_demo", Name: "app", Spec: model.AppSpec{Image: "app:v1", Replicas: 1, Ports: []int{8080}, StartupTCPDependencies: []model.AppStartupTCPDependency{{Host: "external", Port: 44}}, ComposeRuntime: &model.AppComposeRuntime{Readiness: &model.AppExecReadiness{Command: []string{"probe", "ready"}, PeriodSeconds: 4, TimeoutSeconds: 2, FailureThreshold: 1}, StartupEndpoints: []model.AppStartupTCPDependency{{Host: "project-api", Port: 9000}}}}}
	deployment := buildAppObjects(app, SchedulingConstraints{})[1]
	pod := deployment["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	container := pod["containers"].([]map[string]any)[0]
	want := map[string]any{"exec": map[string]any{"command": []string{"probe", "ready"}}, "periodSeconds": 4, "timeoutSeconds": 2, "failureThreshold": 1}
	testkit.Requiref(t, !(!reflect.DeepEqual(container["readinessProbe"], want) || container["livenessProbe"] != nil), "incorrect readiness: %#v", container)
	for _, init := range pod["initContainers"].([]map[string]any) {
		if init["name"] == "wait-startup-tcp" && reflect.DeepEqual(init["args"], []string{"external:44", "project-api:9000"}) {
			return
		}
	}
	t.Fatal("no startup wait for combined explicit and Compose endpoints")
}

func TestBuildAppObjectsWaitForDeclaredStartupTCPDependencies(t *testing.T) {
	app := model.App{TenantID: "tenant_fixture", Name: "gateway", Spec: model.AppSpec{Image: "registry.example/gateway:v1", Ports: []int{8080}, Replicas: 1}}
	podSpec := func() map[string]any {
		deployment := firstObjectByKind(t, buildAppObjects(app, SchedulingConstraints{}), "Deployment")
		return deployment["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	}
	defaultInit, _ := podSpec()["initContainers"].([]map[string]any)
	app.Spec.StartupTCPDependencies = []model.AppStartupTCPDependency{{Host: "backend.fixture.svc.cluster.local", Port: 9000}, {Host: "2001:db8::1", Port: 9001}}
	spec := podSpec()
	init := spec["initContainers"].([]map[string]any)
	testkit.Requiref(t, !(len(init) != len(defaultInit)+1 || !reflect.DeepEqual(init[:len(defaultInit)], defaultInit)), "unexpected init containers: %#v", init)
	wait := init[len(defaultInit)]
	wantArgs := []string{"backend.fixture.svc.cluster.local:9000", "2001:db8::1:9001"}
	testkit.Requiref(t, !(wait["name"] != "wait-startup-tcp" || !reflect.DeepEqual(wait["args"], wantArgs)), "unexpected dependency init container: %#v", wait)
	container := spec["containers"].([]map[string]any)[0]
	testkit.Requiref(t, reflect.DeepEqual(container["readinessProbe"], buildAppTCPReadinessProbe(8080)), "application readiness probe was replaced: %#v", container["readinessProbe"])
}

func TestBuildAppDeploymentAddsStrictDrainForOnlineImageUpdate(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", RolloutIntent: model.AppRolloutIntentOnlineImageUpdate, TerminationGracePeriodSeconds: 30}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := objects[1]
	annotations := deployment["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Equal(t, annotations["fugue.io/drain-mode"], StrictDrainModeConnectionAware)
	testkit.Equal(t, annotations["fugue.io/drain-timeout-seconds"], "600")
	spec := deployment["spec"].(map[string]any)
	testkit.Equal[any](t, spec["minReadySeconds"], DefaultStrictDrainConfig().MinReadySeconds)
	template := spec["template"].(map[string]any)
	templateAnnotations := template["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Equal(t, templateAnnotations["fugue.io/drain-mode"], StrictDrainModeConnectionAware)
	podSpec := template["spec"].(map[string]any)
	testkit.Equal[any](t, podSpec["terminationGracePeriodSeconds"], int64(630))
	containers := podSpec["containers"].([]map[string]any)
	lifecycle := containers[0]["lifecycle"].(map[string]any)
	preStop := lifecycle["preStop"].(map[string]any)
	httpGet := preStop["httpGet"].(map[string]any)
	testkit.Equal(t, httpGet["path"], "/drain/prestop")
}

func TestBuildAppDeploymentUsesFixedSleepFallbackWhenNativeSidecarDisabled(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo"}}
	options := defaultRenderOptions()
	options.StrictDrain.Mode = StrictDrainModeConnectionAware
	options.StrictDrain.NativeSidecarEnabled = false
	deployment := firstObjectByKind(t, buildAppObjectsWithPlacementsAndOptions(app, SchedulingConstraints{}, nil, options), "Deployment")
	spec := deployment["spec"].(map[string]any)
	podSpec := spec["template"].(map[string]any)["spec"].(map[string]any)
	containers := podSpec["containers"].([]map[string]any)
	preStop := containers[0]["lifecycle"].(map[string]any)["preStop"].(map[string]any)
	sleep := preStop["sleep"].(map[string]any)
	testkit.Equal[any](t, sleep["seconds"], DefaultStrictDrainConfig().DrainTimeoutSeconds())
	if _, ok := podSpec["initContainers"]; ok {
		t.Fatalf("expected fixed-sleep fallback not to inject drain-agent, got %#v", podSpec["initContainers"])
	}
	if _, ok := podSpec["shareProcessNamespace"]; ok {
		t.Fatalf("expected fixed-sleep fallback not to enable shareProcessNamespace, got %#v", podSpec["shareProcessNamespace"])
	}
	annotations := deployment["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Equal(t, annotations["fugue.io/drain-mode"], StrictDrainModeFixedSleep)
}

func TestBuildAppDeploymentDoesNotInjectConnectionAwareDrainWithoutServicePort(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "worker", Spec: model.AppSpec{Image: "ghcr.io/example/worker:latest", Replicas: 1, RuntimeID: "runtime_demo"}}
	deployment := firstObjectByKind(t, buildAppObjects(app, SchedulingConstraints{}), "Deployment")
	spec := deployment["spec"].(map[string]any)
	if _, ok := spec["minReadySeconds"]; ok {
		t.Fatalf("expected app without cluster service to omit minReadySeconds, got %#v", spec["minReadySeconds"])
	}
	podSpec := spec["template"].(map[string]any)["spec"].(map[string]any)
	containers := podSpec["containers"].([]map[string]any)
	if _, ok := containers[0]["lifecycle"]; ok {
		t.Fatalf("expected app without cluster service not to get drain lifecycle")
	}
	if _, ok := podSpec["initContainers"]; ok {
		t.Fatalf("expected app without cluster service not to get drain-agent")
	}
}

func TestBuildAppObjectsAddsDrainAgentEventRecorderRBAC(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo"}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	role := firstObjectByKind(t, objects, "Role")
	testkit.Equal(t, role["apiVersion"], KubernetesRBACAPIVersion)
	roleMeta := role["metadata"].(map[string]any)
	roleName := drainAgentEventRecorderRoleName(app)
	testkit.Requiref(t, !(roleMeta["name"] != roleName || roleMeta["namespace"] != NamespaceForTenant(app.TenantID)), "unexpected drain-agent event recorder Role metadata %#v", roleMeta)
	rules := role["rules"].([]map[string]any)
	testkit.Requiref(t, len(rules) == 2, "expected core and events.k8s.io event rules, got %#v", rules)
	roleBinding := firstObjectByKind(t, objects, "RoleBinding")
	roleRef := roleBinding["roleRef"].(map[string]any)
	testkit.Requiref(t, !(roleRef["apiGroup"] != "rbac.authorization.k8s.io" || roleRef["kind"] != "Role" || roleRef["name"] != roleName), "unexpected drain-agent event recorder RoleBinding roleRef %#v", roleRef)
	subjects := roleBinding["subjects"].([]map[string]any)
	testkit.Requiref(t, !(len(subjects) != 1 || subjects[0]["kind"] != "ServiceAccount" || subjects[0]["name"] != "default"), "unexpected drain-agent event recorder RoleBinding subjects %#v", subjects)
}

func TestBuildAppDeploymentUsesIfNotPresentForDigestPinnedImages(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo"}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := objects[1]
	spec := deployment["spec"].(map[string]any)
	template := spec["template"].(map[string]any)
	podSpec := template["spec"].(map[string]any)
	containers := podSpec["containers"].([]map[string]any)
	testkit.Equal(t, containers[0]["imagePullPolicy"], "IfNotPresent")
}

func TestBuildAppDeploymentUsesIfNotPresentForFugueManagedImmutableTags(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "registry.pull.example/fugue-apps/example-runtime:git-0123456789ab", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo"}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := objects[1]
	spec := deployment["spec"].(map[string]any)
	template := spec["template"].(map[string]any)
	podSpec := template["spec"].(map[string]any)
	containers := podSpec["containers"].([]map[string]any)
	testkit.Equal(t, containers[0]["imagePullPolicy"], "IfNotPresent")
}

func TestBuildAppObjectsSkipsServiceForBackgroundApps(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "worker", Spec: model.AppSpec{Image: "ghcr.io/example/worker:latest", NetworkMode: model.AppNetworkModeBackground, Replicas: 1, RuntimeID: "runtime_demo"}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	testkit.Requiref(t, len(objects) == 2, "expected namespace and deployment only, got %d objects", len(objects))
	if kind, _ := objects[1]["kind"].(string); kind != "Deployment" {
		t.Fatalf("expected deployment object, got %#v", objects[1]["kind"])
	}
	deployment := objects[1]
	spec := deployment["spec"].(map[string]any)
	if _, ok := spec["minReadySeconds"]; ok {
		t.Fatalf("expected background app to omit minReadySeconds, got %#v", spec["minReadySeconds"])
	}
	template := spec["template"].(map[string]any)
	podSpec := template["spec"].(map[string]any)
	containers := podSpec["containers"].([]map[string]any)
	if _, ok := containers[0]["readinessProbe"]; ok {
		t.Fatalf("expected background app to omit readiness probe, got %#v", containers[0]["readinessProbe"])
	}
}

func TestBuildAppObjectsKeepsInternalServiceWithoutPublicRoute(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "worker", Spec: model.AppSpec{Image: "ghcr.io/example/worker:latest", NetworkMode: model.AppNetworkModeInternal, Ports: []int{7777}, Replicas: 1, RuntimeID: "runtime_demo"}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	testkit.Requiref(t, len(objects) == 5, "expected namespace, deployment, service, and drain RBAC, got %d objects", len(objects))
	if kind, _ := objects[2]["kind"].(string); kind != "Service" {
		t.Fatalf("expected service object, got %#v", objects[2]["kind"])
	}
	deployment := objects[1]
	spec := deployment["spec"].(map[string]any)
	template := spec["template"].(map[string]any)
	podSpec := template["spec"].(map[string]any)
	containers := podSpec["containers"].([]map[string]any)
	if _, ok := containers[0]["readinessProbe"]; !ok {
		t.Fatalf("expected internal app to keep readiness probe, got %#v", containers[0])
	}
	service := objects[2]
	serviceSpec := service["spec"].(map[string]any)
	ports := serviceSpec["ports"].([]map[string]any)
	testkit.Requiref(t, !(len(ports) != 1 || ports[0]["port"] != 7777), "expected internal service port 7777, got %#v", ports)
}

func TestBuildAppObjectsRendersSSHPortWithoutChangingHTTPReadiness(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "web-agent", Spec: model.AppSpec{Image: "ghcr.io/example/agent:ssh", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", Env: map[string]string{"APP_WORKSPACE": "/workspace", "ARGUS_OPENAI_TOKEN": "argus-openai-v1.demo"}, SSH: &model.AppSSHSpec{Enabled: true, TargetPort: 22, AuthorizedKeys: []string{"ssh-ed25519 AQIDBAUGBwg= laptop"}}}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	secret := firstObjectByKind(t, objects, "Secret")
	stringData := secret["stringData"].(map[string]string)
	testkit.Equal(t, stringData["authorized_keys"], "ssh-ed25519 AQIDBAUGBwg= laptop\n")
	deployment := firstObjectByKind(t, objects, "Deployment")
	spec := deployment["spec"].(map[string]any)
	template := spec["template"].(map[string]any)
	podSpec := template["spec"].(map[string]any)
	container := podSpec["containers"].([]map[string]any)[0]
	envObjects := container["env"].([]map[string]any)
	testkit.Equal(t, envValue(envObjects, "FUGUE_SSH_USER"), model.DefaultAppSSHUser)
	testkit.Equal(t, envValue(envObjects, "FUGUE_SSH_AUTHORIZED_KEYS"), model.DefaultAppSSHAuthorizedKeysPath)
	testkit.Equal(t, envValue(envObjects, "FUGUE_SSH_SESSION_ENV_CONFIG"), AppSSHSessionEnvConfigPath)
	readinessProbe := container["readinessProbe"].(map[string]any)
	tcpSocket := readinessProbe["tcpSocket"].(map[string]any)
	testkit.Requiref(t, tcpSocket["port"] == 8080, "expected HTTP readiness to stay on port 8080, got %#v", tcpSocket["port"])
	containerPorts := container["ports"].([]map[string]any)
	testkit.Requiref(t, !(!containerPortsContain(containerPorts, 8080) || !containerPortsContain(containerPorts, 22)), "expected container ports 8080 and 22, got %#v", containerPorts)
	volumeMounts := container["volumeMounts"].([]map[string]any)
	testkit.Equal(t, volumeMounts[0]["mountPath"], model.DefaultAppSSHAuthorizedKeysPath)
	testkit.Requiref(t, volumeMountsContainPath(volumeMounts, path.Dir(AppSSHSessionEnvConfigPath)), "expected SSH session env config volume mount, got %#v", volumeMounts)
	volumes := podSpec["volumes"].([]map[string]any)
	testkit.Requiref(t, volumesContainSecret(volumes, appSSHSessionEnvVolumeName, appSSHSessionEnvSecretName(RuntimeAppResourceName(app))), "expected SSH session env secret volume, got %#v", volumes)
	sessionEnvSecret := objectByName(t, objects, appSSHSessionEnvSecretName(RuntimeAppResourceName(app)))
	sessionEnvStringData := sessionEnvSecret["stringData"].(map[string]string)
	sessionEnvConfig := sessionEnvStringData[appSSHSessionEnvConfigKey]
	testkit.Requiref(t, !(!strings.HasPrefix(sessionEnvConfig, "SetEnv ") || !strings.HasSuffix(sessionEnvConfig, "\n")), "expected SSH session env config to be a SetEnv line, got %q", sessionEnvConfig)
	testkit.ContainsAll(t, sessionEnvConfig, "APP_WORKSPACE=/workspace", "ARGUS_OPENAI_TOKEN=argus-openai-v1.demo", "FUGUE_SSH_SESSION_ENV_CONFIG="+AppSSHSessionEnvConfigPath)
	service := firstObjectByKind(t, objects, "Service")
	servicePorts := service["spec"].(map[string]any)["ports"].([]map[string]any)
	testkit.Requiref(t, !(!servicePortsContain(servicePorts, 8080) || !servicePortsContain(servicePorts, 22)), "expected service ports 8080 and 22, got %#v", servicePorts)
}

func TestBuildAppObjectsSSHKeyChecksumRollsTemplate(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "web-agent", Spec: model.AppSpec{Image: "ghcr.io/example/agent:ssh", Replicas: 1, RuntimeID: "runtime_demo", SSH: &model.AppSSHSpec{Enabled: true, TargetPort: 22, AuthorizedKeys: []string{"ssh-ed25519 AQIDBAUGBwg= laptop"}}}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := firstObjectByKind(t, objects, "Deployment")
	template := deployment["spec"].(map[string]any)["template"].(map[string]any)
	annotations := template["metadata"].(map[string]any)["annotations"].(map[string]string)
	initialChecksum := annotations["fugue.pro/ssh-authorized-keys-checksum"]
	testkit.Require(t, initialChecksum != "", "expected ssh authorized keys checksum annotation")
	app.Spec.SSH.AuthorizedKeys = []string{"ssh-ed25519 CQoLDA0ODxA= workstation"}
	updatedObjects := buildAppObjects(app, SchedulingConstraints{})
	updatedDeployment := firstObjectByKind(t, updatedObjects, "Deployment")
	updatedTemplate := updatedDeployment["spec"].(map[string]any)["template"].(map[string]any)
	updatedAnnotations := updatedTemplate["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Require(t, updatedAnnotations["fugue.pro/ssh-authorized-keys-checksum"] != initialChecksum, "expected ssh authorized keys checksum to change when key content changes")
}

func TestBuildAppObjectsRendersServiceForBackgroundSSHApp(t *testing.T) {
	app := model.App{ID: "app_worker", TenantID: "tenant_demo", Name: "worker", Spec: model.AppSpec{Image: "ghcr.io/example/worker:ssh", NetworkMode: model.AppNetworkModeBackground, Replicas: 1, RuntimeID: "runtime_demo", SSH: &model.AppSSHSpec{Enabled: true, TargetPort: 22, AuthorizedKeys: []string{"ssh-ed25519 AQIDBAUGBwg= laptop"}}}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	service := firstObjectByKind(t, objects, "Service")
	servicePorts := service["spec"].(map[string]any)["ports"].([]map[string]any)
	testkit.Requiref(t, !(len(servicePorts) != 1 || servicePorts[0]["port"] != 22), "expected SSH-only service port 22, got %#v", servicePorts)
	deployment := firstObjectByKind(t, objects, "Deployment")
	container := deployment["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]map[string]any)[0]
	if _, ok := container["readinessProbe"]; ok {
		t.Fatalf("expected background SSH app to omit HTTP readiness, got %#v", container["readinessProbe"])
	}
}

func TestBuildAppDeploymentOmitsResourcesWhenUnset(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo"}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := objects[1]
	spec := deployment["spec"].(map[string]any)
	template := spec["template"].(map[string]any)
	podSpec := template["spec"].(map[string]any)
	containers := podSpec["containers"].([]map[string]any)
	if _, ok := containers[0]["resources"]; ok {
		t.Fatalf("expected legacy app container resources to be omitted when unset, got %#v", containers[0]["resources"])
	}
}

func TestBuildAppDeploymentIncludesExplicitResources(t *testing.T) {
	app := model.App{TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, Resources: &model.ResourceSpec{MemoryMebibytes: 1536}, RuntimeID: "runtime_demo"}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := objects[1]
	spec := deployment["spec"].(map[string]any)
	template := spec["template"].(map[string]any)
	podSpec := template["spec"].(map[string]any)
	containers := podSpec["containers"].([]map[string]any)
	resources, ok := containers[0]["resources"].(map[string]any)
	testkit.Requiref(t, ok, "expected explicit app resources, got %#v", containers[0]["resources"])
	requests, ok := resources["requests"].(map[string]string)
	testkit.Requiref(t, ok, "expected resource requests map, got %#v", resources["requests"])
	limits, ok := resources["limits"].(map[string]string)
	testkit.Requiref(t, ok, "expected resource limits map, got %#v", resources["limits"])
	testkit.Equal(t, requests["memory"], "1536Mi")
	testkit.Equal(t, limits["memory"], "1536Mi")
	if _, ok := requests["cpu"]; ok {
		t.Fatalf("expected renderer to preserve an explicitly absent CPU request, got %#v", requests["cpu"])
	}
	if _, ok := limits["cpu"]; ok {
		t.Fatalf("expected cpu limit to remain unset, got %#v", limits["cpu"])
	}
}

func TestBuildAppDeploymentAppliesResourceLimitsByWorkloadClass(t *testing.T) {
	t.Parallel()
	serviceResources := runtimeAppResourceRequirements(model.AppSpec{WorkloadClass: model.WorkloadClassService, Resources: &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 256, MemoryLimitMebibytes: 512}})
	serviceRequests := resourceStringValues(t, serviceResources["requests"])
	serviceLimits := resourceStringValues(t, serviceResources["limits"])
	testkit.Equal(t, serviceRequests["cpu"], "100m")
	if _, ok := serviceLimits["cpu"]; ok {
		t.Fatalf("expected service cpu limit to remain unset, got %#v", serviceLimits["cpu"])
	}
	testkit.Equal(t, serviceLimits["memory"], "512Mi")
	criticalResources := runtimeAppResourceRequirements(model.AppSpec{WorkloadClass: model.WorkloadClassCritical, Resources: &model.ResourceSpec{CPUMilliCores: 250, MemoryMebibytes: 512}})
	criticalLimits := resourceStringValues(t, criticalResources["limits"])
	if _, ok := criticalLimits["cpu"]; ok {
		t.Fatalf("expected critical CPU limit to remain unset, got %#v", criticalLimits["cpu"])
	}
	testkit.Equal(t, criticalLimits["memory"], "512Mi")
}

func TestBuildAppObjectsIncludesPersistentWorkspaceSidecar(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", Workspace: &model.AppWorkspaceSpec{ResetToken: "workspace-reset-1"}}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := firstObjectByKind(t, objects, "Deployment")
	template := deployment["spec"].(map[string]any)["template"].(map[string]any)
	podSpec := template["spec"].(map[string]any)
	volumes := podSpec["volumes"].([]map[string]any)
	testkit.Requiref(t, len(volumes) == 1, "expected one workspace volume, got %d", len(volumes))
	claim := volumes[0]["persistentVolumeClaim"].(map[string]any)
	testkit.Equal[any](t, claim["claimName"], WorkspacePVCName(app))
	containers := podSpec["containers"].([]map[string]any)
	testkit.Requiref(t, len(containers) == 2, "expected app container and workspace sidecar, got %d containers", len(containers))
	testkit.Requiref(t, containers[1]["name"] == AppWorkspaceContainerName, "expected workspace sidecar %q, got %#v", AppWorkspaceContainerName, containers[1]["name"])
	assertHelperResources(t, containers[1]["resources"])
	workspaceMounts := containers[0]["volumeMounts"].([]map[string]any)
	testkit.Requiref(t, workspaceMounts[0]["mountPath"] == "/workspace", "unexpected workspace mount path: %#v", workspaceMounts[0]["mountPath"])
	initContainers := podSpec["initContainers"].([]map[string]any)
	testkit.Requiref(t, len(initContainers) == 1, "expected one workspace init container, got %d", len(initContainers))
	command := initContainers[0]["command"].([]string)
	testkit.Equal(t, command[len(command)-1], "workspace-reset-1")
	assertHelperResources(t, initContainers[0]["resources"])
	workspacePVC := objects[1]
	testkit.Equal(t, workspacePVC["kind"], "PersistentVolumeClaim")
	requests := workspacePVC["spec"].(map[string]any)["resources"].(map[string]any)["requests"].(map[string]any)
	testkit.Equal(t, requests["storage"], defaultWorkspaceStorage)
	for _, object := range objects {
		if got := object["kind"]; got == VolSyncReplicationDestinationKind {
			t.Fatalf("expected workspace replication destination to be opt-in, got %#v", object)
		}
	}
	strategy := deployment["spec"].(map[string]any)["strategy"].(map[string]any)
	testkit.Equal(t, strategy["type"], "RollingUpdate")
	metadata := deployment["metadata"].(map[string]any)
	annotations := metadata["annotations"].(map[string]string)
	testkit.Requiref(t, annotations["fugue.io/rollout-mode"] == "rolling-restart", "expected workspace rollout-mode rolling-restart, got %#v", annotations["fugue.io/rollout-mode"])
	testkit.Requiref(t, annotations["fugue.io/downtime-class"] == "online-required", "expected workspace downtime-class online-required, got %#v", annotations["fugue.io/downtime-class"])
}

func TestBuildAppObjectsIncludesWorkspaceReplicationWhenEnabled(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", Workspace: &model.AppWorkspaceSpec{}, VolumeReplication: &model.AppVolumeReplicationSpec{Mode: model.AppVolumeReplicationModeScheduled}}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	replicationDestination := firstObjectByKind(t, objects, VolSyncReplicationDestinationKind)
	destinationSpec := replicationDestination["spec"].(map[string]any)
	destinationRsyncTLS := destinationSpec["rsyncTLS"].(map[string]any)
	testkit.Equal(t, destinationRsyncTLS["copyMethod"], "Direct")
}

func TestBuildAppObjectsIncludesPersistentStorageMounts(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", PersistentStorage: &model.AppPersistentStorageSpec{ResetToken: "storage-reset-1", Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml", SeedContent: "providers: []\n"}, {Kind: model.AppPersistentStorageMountKindDirectory, Path: "/home/data"}}}}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := firstObjectByKind(t, objects, "Deployment")
	template := deployment["spec"].(map[string]any)["template"].(map[string]any)
	podSpec := template["spec"].(map[string]any)
	volumes := podSpec["volumes"].([]map[string]any)
	testkit.Requiref(t, len(volumes) == 1, "expected one persistent storage volume, got %d", len(volumes))
	claim := volumes[0]["persistentVolumeClaim"].(map[string]any)
	testkit.Equal[any](t, claim["claimName"], WorkspacePVCName(app))
	containers := podSpec["containers"].([]map[string]any)
	testkit.Requiref(t, len(containers) == 2, "expected app container and storage sidecar, got %d containers", len(containers))
	assertHelperResources(t, containers[1]["resources"])
	appMounts := containers[0]["volumeMounts"].([]map[string]any)
	testkit.Requiref(t, len(appMounts) == 2, "expected two persistent storage mounts, got %+v", appMounts)
	testkit.Requiref(t, appMounts[0]["mountPath"] == "/home/api.yaml", "unexpected file mount path: %#v", appMounts[0]["mountPath"])
	if got := appMounts[0]["subPath"]; !strings.HasPrefix(got.(string), "mounts/mount-") {
		t.Fatalf("expected file mount subPath to target persistent storage mount, got %#v", got)
	}
	testkit.Requiref(t, appMounts[1]["mountPath"] == "/home/data", "unexpected directory mount path: %#v", appMounts[1]["mountPath"])
	initContainers := podSpec["initContainers"].([]map[string]any)
	testkit.Requiref(t, len(initContainers) == 1, "expected one persistent storage init container, got %d", len(initContainers))
	command := initContainers[0]["command"].([]string)
	testkit.Equal(t, command[len(command)-2], "storage-reset-1")
	testkit.Requiref(t, strings.Contains(command[2], "chmod a+rwX"), "expected persistent storage init script to make directory mounts writable, got %q", command[2])
	if got := command[len(command)-1]; !strings.Contains(got, "file\tmount-") {
		t.Fatalf("expected persistent storage mount plan to include file mount metadata, got %q", got)
	}
	assertHelperResources(t, initContainers[0]["resources"])
	persistentPVC := objects[1]
	testkit.Equal(t, persistentPVC["kind"], "PersistentVolumeClaim")
	requests := persistentPVC["spec"].(map[string]any)["resources"].(map[string]any)["requests"].(map[string]any)
	testkit.Equal(t, requests["storage"], defaultWorkspaceStorage)
	for _, object := range objects {
		if got := object["kind"]; got == VolSyncReplicationDestinationKind {
			t.Fatalf("expected persistent storage replication destination to be opt-in, got %#v", object)
		}
	}
	strategy := deployment["spec"].(map[string]any)["strategy"].(map[string]any)
	testkit.Equal(t, strategy["type"], "RollingUpdate")
	metadata := deployment["metadata"].(map[string]any)
	annotations := metadata["annotations"].(map[string]string)
	testkit.Requiref(t, annotations["fugue.io/rollout-reason"] == model.AppZeroDowntimeRequirementSourceServiceDefault, "expected persistent storage rollout reason service-default, got %#v", annotations["fugue.io/rollout-reason"])
}

func TestBuildAppObjectsFailsClosedForUnsupportedOnlinePersistentStorageRestart(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec:     model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", RolloutIntent: model.AppRolloutIntentOnlineRestart, PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueWorkspaceRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml", SeedContent: "providers: []\n"}, {Kind: model.AppPersistentStorageMountKindDirectory, Path: "/home/data"}}}},
	}
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := firstObjectByKind(t, objects, "Deployment")
	spec := deployment["spec"].(map[string]any)
	strategy := spec["strategy"].(map[string]any)
	testkit.Equal(t, strategy["type"], "RollingUpdate")
	metadata := deployment["metadata"].(map[string]any)
	annotations := metadata["annotations"].(map[string]string)
	testkit.Requiref(t, annotations["fugue.io/rollout-mode"] == "rolling-restart", "expected deployment rollout mode rolling-restart, got %#v", annotations["fugue.io/rollout-mode"])
	testkit.Requiref(t, annotations["fugue.io/downtime-class"] == "online-required", "expected deployment downtime class online-required, got %#v", annotations["fugue.io/downtime-class"])
	testkit.Requiref(t, annotations["fugue.io/rollout-reason"] == "restart-only", "expected deployment rollout reason restart-only, got %#v", annotations["fugue.io/rollout-reason"])
	templateAnnotations := spec["template"].(map[string]any)["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Requiref(t, templateAnnotations["fugue.io/rollout-mode"] == "isolated-singleton", "expected durable template rollout mode to remain isolated-singleton, got %#v", templateAnnotations["fugue.io/rollout-mode"])
	testkit.Requiref(t, templateAnnotations["fugue.io/downtime-class"] == "downtime-required", "expected durable template downtime class to remain downtime-required, got %#v", templateAnnotations["fugue.io/downtime-class"])
}

func TestBuildAppObjectsFailsClosedForUnsupportedOnlinePersistentStorageResourceUpdate(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", RolloutIntent: model.AppRolloutIntentOnlineResourceUpdate, PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueWorkspaceRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml", SeedContent: "providers: []\n"}}}}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := firstObjectByKind(t, objects, "Deployment")
	spec := deployment["spec"].(map[string]any)
	strategy := spec["strategy"].(map[string]any)
	testkit.Equal(t, strategy["type"], "RollingUpdate")
	metadata := deployment["metadata"].(map[string]any)
	annotations := metadata["annotations"].(map[string]string)
	testkit.Requiref(t, annotations["fugue.io/rollout-mode"] == "rolling-restart", "expected deployment rollout mode rolling-restart, got %#v", annotations["fugue.io/rollout-mode"])
	testkit.Requiref(t, annotations["fugue.io/downtime-class"] == "online-required", "expected deployment downtime class online-required, got %#v", annotations["fugue.io/downtime-class"])
	testkit.Requiref(t, annotations["fugue.io/rollout-reason"] == "resource-only", "expected deployment rollout reason resource-only, got %#v", annotations["fugue.io/rollout-reason"])
	templateAnnotations := spec["template"].(map[string]any)["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Requiref(t, templateAnnotations["fugue.io/rollout-mode"] == "isolated-singleton", "expected durable template rollout mode to remain isolated-singleton, got %#v", templateAnnotations["fugue.io/rollout-mode"])
	testkit.Requiref(t, templateAnnotations["fugue.io/downtime-class"] == "downtime-required", "expected durable template downtime class to remain downtime-required, got %#v", templateAnnotations["fugue.io/downtime-class"])
}

func TestBuildAppObjectsFailsClosedForUnsupportedOnlinePersistentStorageImageUpdate(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec:     model.AppSpec{Image: "ghcr.io/example/demo:v2", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", RolloutIntent: model.AppRolloutIntentOnlineImageUpdate, PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueWorkspaceRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml", SeedContent: "providers: []\n"}, {Kind: model.AppPersistentStorageMountKindDirectory, Path: "/home/data"}}}},
	}
	deployment := firstObjectByKind(t, buildAppObjects(app, SchedulingConstraints{}), "Deployment")
	spec := deployment["spec"].(map[string]any)
	strategy := spec["strategy"].(map[string]any)
	testkit.Equal(t, strategy["type"], "RollingUpdate")
	annotations := deployment["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Requiref(t, annotations["fugue.io/rollout-mode"] == "rolling-restart", "expected deployment rollout mode rolling-restart, got %#v", annotations["fugue.io/rollout-mode"])
	testkit.Requiref(t, annotations["fugue.io/downtime-class"] == "online-required", "expected deployment downtime class online-required, got %#v", annotations["fugue.io/downtime-class"])
	testkit.Requiref(t, annotations["fugue.io/rollout-reason"] == "image-only", "expected image-only rollout reason, got %#v", annotations["fugue.io/rollout-reason"])
	templateAnnotations := spec["template"].(map[string]any)["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Requiref(t, templateAnnotations["fugue.io/rollout-mode"] == "isolated-singleton", "expected durable template rollout mode to remain isolated-singleton, got %#v", templateAnnotations["fugue.io/rollout-mode"])
}

func TestBuildAppObjectsUsesRollingUpdateForOnlineRWOPersistentStorageImageUpdate(t *testing.T) {
	for _, storageClass := range []string{model.AppStorageClassFugueLocalRWO, model.AppStorageClassFugueLonghornRWO} {
		t.Run(storageClass, func(t *testing.T) { testBuildAppObjectsOnlineRWOImageUpdate(t, storageClass) })
	}
}

func testBuildAppObjectsOnlineRWOImageUpdate(t *testing.T, storageClass string) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:v2", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", RolloutIntent: model.AppRolloutIntentOnlineImageUpdate, PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: storageClass, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml"}, {Kind: model.AppPersistentStorageMountKindDirectory, Path: "/home/data"}}}}}
	deployment := firstObjectByKind(t, buildAppObjects(app, SchedulingConstraints{}), "Deployment")
	spec := deployment["spec"].(map[string]any)
	strategy := spec["strategy"].(map[string]any)
	testkit.Equal(t, strategy["type"], "RollingUpdate")
	rolling := strategy["rollingUpdate"].(map[string]any)
	testkit.Requiref(t, !(rolling["maxUnavailable"] != 0 || rolling["maxSurge"] != 1), "expected zero-downtime rolling update parameters, got %#v", rolling)
	annotations := deployment["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Requiref(t, annotations["fugue.io/rollout-mode"] == "rolling-restart", "expected deployment rollout mode rolling-restart, got %#v", annotations["fugue.io/rollout-mode"])
	testkit.Requiref(t, annotations["fugue.io/downtime-class"] == "online-required", "expected deployment downtime class online-required, got %#v", annotations["fugue.io/downtime-class"])
	testkit.Requiref(t, annotations["fugue.io/rollout-reason"] == "image-only", "expected image-only rollout reason, got %#v", annotations["fugue.io/rollout-reason"])
	testkit.Requiref(t, annotations["fugue.io/drain-mode"] != "", "expected local RWO online update to include strict drain annotations, got %#v", annotations)
	podSpec := spec["template"].(map[string]any)["spec"].(map[string]any)
	containers := podSpec["containers"].([]map[string]any)
	if _, ok := containers[0]["lifecycle"]; !ok {
		t.Fatalf("expected local RWO online update to use strict drain lifecycle")
	}
}

func TestBuildAppObjectsFailsClosedForUnsupportedOnlinePersistentStorageLifecycleUpdate(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", RolloutIntent: model.AppRolloutIntentOnlineLifecycleUpdate, TerminationGracePeriodSeconds: 2100, PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueWorkspaceRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}}}}}
	deployment := firstObjectByKind(t, buildAppObjects(app, SchedulingConstraints{}), "Deployment")
	spec := deployment["spec"].(map[string]any)
	strategy := spec["strategy"].(map[string]any)
	testkit.Equal(t, strategy["type"], "RollingUpdate")
	annotations := deployment["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Equal(t, annotations["fugue.io/rollout-reason"], "lifecycle-only")
	podSpec := spec["template"].(map[string]any)["spec"].(map[string]any)
	testkit.Equal[any](t, podSpec["terminationGracePeriodSeconds"], int64(2100))
	containers := podSpec["containers"].([]map[string]any)
	if _, ok := containers[0]["lifecycle"]; ok {
		t.Fatalf("expected single-writer storage lifecycle update not to use strict drain lifecycle")
	}
}

func TestBuildAppObjectsUsesPersistentStorageClaimName(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Replicas: 1, RuntimeID: "runtime_demo", PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, ClaimName: "app-demo-workspace-mv-op123", Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/workspace"}}}}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := firstObjectByKind(t, objects, "Deployment")
	template := deployment["spec"].(map[string]any)["template"].(map[string]any)
	podSpec := template["spec"].(map[string]any)
	volumes := podSpec["volumes"].([]map[string]any)
	claim := volumes[0]["persistentVolumeClaim"].(map[string]any)
	testkit.Equal(t, claim["claimName"], "app-demo-workspace-mv-op123")
	pvc := firstObjectByKind(t, objects, "PersistentVolumeClaim")
	metadata := pvc["metadata"].(map[string]any)
	testkit.Equal(t, metadata["name"], "app-demo-workspace-mv-op123")
}

func TestBuildAppObjectsCanonicalizesLongPersistentStorageClaimNameOnce(t *testing.T) {
	rawClaimName := "app-" + strings.Repeat("long-workspace-", 5) + "migration"
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Replicas: 1, RuntimeID: "runtime_demo", PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, ClaimName: rawClaimName, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/workspace"}}}}}
	want := NormalizePersistentStorageClaimName(rawClaimName)
	testkit.Requiref(t, len(want) == PersistentStorageClaimNameMaxLength, "expected canonical claim length %d, got %d (%q)", PersistentStorageClaimNameMaxLength, len(want), want)
	objects := buildAppObjects(app, SchedulingConstraints{})
	deployment := firstObjectByKind(t, objects, "Deployment")
	template := deployment["spec"].(map[string]any)["template"].(map[string]any)
	podSpec := template["spec"].(map[string]any)
	volumes := podSpec["volumes"].([]map[string]any)
	claim := volumes[0]["persistentVolumeClaim"].(map[string]any)
	testkit.Equal[any](t, claim["claimName"], want)
	pvc := firstObjectByKind(t, objects, "PersistentVolumeClaim")
	metadata := pvc["metadata"].(map[string]any)
	testkit.Equal[any](t, metadata["name"], want)
}

func TestBuildManagedAppChildObjectsIncludesSharedProjectRWXPersistentStorage(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", ProjectID: "project_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeSharedProjectRWX, StorageSize: "20Gi", SharedSubPath: "sessions/session-123", Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/workspace"}}}}}
	managed := ManagedAppObject{APIVersion: ManagedAppAPIVersion, Kind: ManagedAppKind, Metadata: ManagedAppMeta{Name: "demo", Namespace: NamespaceForTenant(app.TenantID), UID: "uid-demo"}}
	objects := BuildManagedAppChildObjects(app, SchedulingConstraints{}, ManagedAppOwnerReference(managed))
	testkit.Requiref(t, len(objects) == 3, "expected shared pvc, deployment, and service objects, got %d: %#v", len(objects), objects)
	sharedPVC := objects[0]
	testkit.Equal(t, sharedPVC["kind"], "PersistentVolumeClaim")
	metadata := sharedPVC["metadata"].(map[string]any)
	testkit.Equal[any](t, metadata["name"], ProjectSharedWorkspacePVCName(app))
	if _, ok := metadata["ownerReferences"]; ok {
		t.Fatalf("project shared pvc must not be owned by one app: %#v", metadata["ownerReferences"])
	}
	labels := metadata["labels"].(map[string]string)
	testkit.Equal(t, labels[FugueLabelComponent], projectSharedStorageComponent)
	pvcSpec := sharedPVC["spec"].(map[string]any)
	accessModes := pvcSpec["accessModes"].([]string)
	testkit.Requiref(t, !(len(accessModes) != 1 || accessModes[0] != "ReadWriteMany"), "expected RWX access mode, got %#v", accessModes)
	deployment := objects[1]
	template := deployment["spec"].(map[string]any)["template"].(map[string]any)
	podSpec := template["spec"].(map[string]any)
	volumes := podSpec["volumes"].([]map[string]any)
	claim := volumes[0]["persistentVolumeClaim"].(map[string]any)
	testkit.Equal[any](t, claim["claimName"], ProjectSharedWorkspacePVCName(app))
	appMounts := podSpec["containers"].([]map[string]any)[0]["volumeMounts"].([]map[string]any)
	testkit.Equal(t, appMounts[0]["mountPath"], "/workspace")
	testkit.Equal(t, appMounts[0]["subPath"], "sessions/session-123")
	if containers := podSpec["containers"].([]map[string]any); len(containers) != 1 {
		t.Fatalf("expected direct shared project mount to omit storage sidecar, got %d containers", len(containers))
	}
	if _, ok := podSpec["initContainers"]; ok {
		t.Fatalf("expected direct shared project mount to omit init containers, got %#v", podSpec["initContainers"])
	}
	for _, obj := range objects[1:] {
		objMetadata := obj["metadata"].(map[string]any)
		if _, ok := objMetadata["ownerReferences"]; !ok {
			t.Fatalf("expected app-owned object %s to have owner reference", objMetadata["name"])
		}
	}
}

func TestBuildManagedAppChildObjectsIncludesMovableRWOPersistentStorage(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Replicas: 1, RuntimeID: "runtime_demo", PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageSize: "20Gi", StorageClassName: "fast-rwo", Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/workspace"}}}}}
	managed := ManagedAppObject{APIVersion: ManagedAppAPIVersion, Kind: ManagedAppKind, Metadata: ManagedAppMeta{Name: "demo", Namespace: NamespaceForTenant(app.TenantID), UID: "uid-demo"}}
	objects := BuildManagedAppChildObjects(app, SchedulingConstraints{}, ManagedAppOwnerReference(managed))
	pvc := firstObjectByKind(t, objects, "PersistentVolumeClaim")
	metadata := pvc["metadata"].(map[string]any)
	testkit.Equal[any](t, metadata["name"], WorkspacePVCName(app))
	pvcSpec := pvc["spec"].(map[string]any)
	accessModes := pvcSpec["accessModes"].([]string)
	testkit.Requiref(t, !(len(accessModes) != 1 || accessModes[0] != "ReadWriteOnce"), "expected RWO access mode, got %#v", accessModes)
	testkit.Equal(t, pvcSpec["storageClassName"], "fast-rwo")
}

func TestBuildManagedAppChildObjectsKeepsSharedProjectRWXInitForComplexPersistentStorage(t *testing.T) {
	app := model.App{
		ID:        "app_demo",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "demo",
		Spec:      model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeSharedProjectRWX, StorageSize: "20Gi", SharedSubPath: "sessions/session-123", Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml", SeedContent: "providers: []\n"}, {Kind: model.AppPersistentStorageMountKindDirectory, Path: "/workspace"}}}},
	}
	managed := ManagedAppObject{APIVersion: ManagedAppAPIVersion, Kind: ManagedAppKind, Metadata: ManagedAppMeta{Name: "demo", Namespace: NamespaceForTenant(app.TenantID), UID: "uid-demo"}}
	objects := BuildManagedAppChildObjects(app, SchedulingConstraints{}, ManagedAppOwnerReference(managed))
	deployment := objects[1]
	template := deployment["spec"].(map[string]any)["template"].(map[string]any)
	podSpec := template["spec"].(map[string]any)
	containers := podSpec["containers"].([]map[string]any)
	testkit.Requiref(t, len(containers) == 2, "expected app container and storage sidecar, got %d containers", len(containers))
	appMounts := containers[0]["volumeMounts"].([]map[string]any)
	if got := appMounts[0]["subPath"]; !strings.HasPrefix(got.(string), "sessions/session-123/mounts/mount-") {
		t.Fatalf("expected complex mount to use initialized mount subdir, got %#v", got)
	}
	initContainers := podSpec["initContainers"].([]map[string]any)
	testkit.Requiref(t, len(initContainers) == 1, "expected one persistent storage init container, got %d", len(initContainers))
	command := initContainers[0]["command"].([]string)
	testkit.Equal(t, command[len(command)-3], "/fugue-persistent-storage/sessions/session-123")
}

func TestBuildAppObjectsUsesBackingServicesWithoutDuplicatingLegacyInlinePostgres(t *testing.T) {
	app := model.App{
		ID:              "app_demo",
		TenantID:        "tenant_demo",
		ProjectID:       "project_demo",
		Name:            "sample-api-demo",
		Spec:            model.AppSpec{Image: "registry.fugue.pro/fugue-apps/sample-api:git-abc123", Ports: []int{8000}, Replicas: 1, RuntimeID: "runtime_demo", Env: map[string]string{"DB_HOST": "override-db.internal", "APP_ENV": "prod"}, Files: []model.AppFile{{Path: "/home/api.yaml", Content: "providers: []", Secret: true, Mode: 0o600}}, Postgres: &model.AppPostgresSpec{Database: "legacy", User: "legacy", Password: "legacy-secret", ServiceName: "legacy-postgres"}},
		BackingServices: []model.BackingService{{ID: "service_demo", TenantID: "tenant_demo", ProjectID: "project_demo", OwnerAppID: "app_demo", Name: "sample-api-demo", Type: model.BackingServiceTypePostgres, Provisioner: model.BackingServiceProvisionerManaged, Status: model.BackingServiceStatusActive, Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{Database: "uniapi", User: "root", Password: "secret", ServiceName: "sample-api-demo-postgres"}}}},
		Bindings:        []model.ServiceBinding{{ID: "binding_demo", TenantID: "tenant_demo", AppID: "app_demo", ServiceID: "service_demo", Alias: "postgres", Env: map[string]string{"DB_TYPE": "postgres", "DB_HOST": "sample-api-demo-postgres", "DB_PORT": "5432", "DB_USER": "root", "DB_PASSWORD": "secret", "DB_NAME": "uniapi"}}},
	}
	objects := buildAppObjects(app, SchedulingConstraints{})
	testkit.Requiref(t, len(objects) == 9, "expected 9 objects, got %d", len(objects))
	appDeployment := objects[5]
	appLabels := appDeployment["metadata"].(map[string]any)["labels"].(map[string]string)
	testkit.Requiref(t, appLabels[FugueLabelAppID] == "app_demo", "expected app id label %q, got %#v", "app_demo", appLabels[FugueLabelAppID])
	testkit.Requiref(t, appLabels[FugueLabelTenantID] == "tenant_demo", "expected tenant id label %q, got %#v", "tenant_demo", appLabels[FugueLabelTenantID])
	testkit.Requiref(t, appLabels[FugueLabelProjectID] == "project_demo", "expected project id label %q, got %#v", "project_demo", appLabels[FugueLabelProjectID])
	appTemplate := appDeployment["spec"].(map[string]any)["template"].(map[string]any)
	appPodSpec := appTemplate["spec"].(map[string]any)
	envObjects := appPodSpec["containers"].([]map[string]any)[0]["env"].([]map[string]any)
	testkit.Equal(t, envValue(envObjects, "DB_HOST"), "override-db.internal", "expected DB_HOST override from app env, got")
	testkit.Equal(t, envValue(envObjects, "DB_USER"), "root", "expected DB_USER from binding env, got")
	testkit.Equal(t, envValue(envObjects, "APP_ENV"), "prod", "expected APP_ENV=prod, got")
	postgresCluster := objects[4]
	testkit.Equal(t, postgresCluster["metadata"].(map[string]any)["name"], "sample-api-demo-postgres")
	postgresLabels := postgresCluster["metadata"].(map[string]any)["labels"].(map[string]string)
	testkit.Requiref(t, postgresLabels[FugueLabelBackingServiceID] == "service_demo", "expected backing service id label %q, got %#v", "service_demo", postgresLabels[FugueLabelBackingServiceID])
	testkit.Requiref(t, postgresLabels[FugueLabelOwnerAppID] == "app_demo", "expected owner app id label %q, got %#v", "app_demo", postgresLabels[FugueLabelOwnerAppID])
	testkit.Requiref(t, postgresLabels[FugueLabelBackingServiceType] == model.BackingServiceTypePostgres, "expected backing service type label %q, got %#v", model.BackingServiceTypePostgres, postgresLabels[FugueLabelBackingServiceType])
	clusterSpec := postgresCluster["spec"].(map[string]any)
	storage := clusterSpec["storage"].(map[string]any)
	testkit.Equal(t, storage["size"], defaultPostgresStorage)
}

func TestBuildManagedPostgresObjectsUseStableSelectors(t *testing.T) {
	app := model.App{
		ID:              "app_demo",
		TenantID:        "tenant_demo",
		ProjectID:       "project_demo",
		Name:            "sample-api-demo",
		Spec:            model.AppSpec{Image: "registry.fugue.pro/fugue-apps/sample-api:git-abc123", Ports: []int{8000}, Replicas: 1, RuntimeID: "runtime_demo"},
		BackingServices: []model.BackingService{{ID: "service_demo", TenantID: "tenant_demo", ProjectID: "project_demo", OwnerAppID: "app_demo", Name: "sample-api-demo", Type: model.BackingServiceTypePostgres, Provisioner: model.BackingServiceProvisionerManaged, Status: model.BackingServiceStatusActive, Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{Database: "uniapi", User: "root", Password: "secret", ServiceName: "sample-api-demo-postgres"}}}},
		Bindings:        []model.ServiceBinding{{ID: "binding_demo", TenantID: "tenant_demo", AppID: "app_demo", ServiceID: "service_demo"}},
	}
	objects := buildAppObjects(app, SchedulingConstraints{})
	postgresSecret := objects[1]
	secretLabels := postgresSecret["metadata"].(map[string]any)["labels"].(map[string]string)
	testkit.Equal(t, secretLabels[FugueLabelBackingServiceID], "service_demo")
	testkit.Equal(t, secretLabels[FugueLabelOwnerAppID], "app_demo")
	testkit.Equal(t, secretLabels[CloudNativePGReloadLabel], "true")
	postgresAliasService := objects[2]
	testkit.Equal(t, postgresAliasService["kind"], "Service")
	aliasSpec := postgresAliasService["spec"].(map[string]any)
	if _, ok := aliasSpec["externalName"]; ok {
		t.Fatalf("postgres alias service should not use externalName, got %#v", aliasSpec["externalName"])
	}
	if selector, ok := aliasSpec["selector"].(map[string]string); !ok {
		t.Fatalf("expected postgres alias selector, got %#v", aliasSpec["selector"])
	} else if got := selector["cnpg.io/cluster"]; got != "sample-api-demo-postgres" {
		t.Fatalf("expected postgres alias selector cluster %q, got %#v", "sample-api-demo-postgres", got)
	}
	postgresCluster := objects[3]
	testkit.Equal(t, postgresCluster["kind"], CloudNativePGClusterKind)
	metadataLabels := postgresCluster["metadata"].(map[string]any)["labels"].(map[string]string)
	testkit.Equal(t, metadataLabels[FugueLabelBackingServiceID], "service_demo")
	testkit.Equal(t, metadataLabels[FugueLabelOwnerAppID], "app_demo")
	clusterSpec := postgresCluster["spec"].(map[string]any)
	testkit.Equal(t, clusterSpec["instances"], defaultPostgresInstances)
	testkit.Equal(t, clusterSpec["minSyncReplicas"], 0)
	testkit.Equal(t, clusterSpec["maxSyncReplicas"], 0)
}

func TestManagedBackingServiceDeploymentsUseCNPGCluster(t *testing.T) {
	app := model.App{
		ID:              "app_demo",
		TenantID:        "tenant_demo",
		ProjectID:       "project_demo",
		Name:            "managed-postgres-demo",
		BackingServices: []model.BackingService{{ID: "service_demo", TenantID: "tenant_demo", ProjectID: "project_demo", OwnerAppID: "app_demo", Name: "managed-postgres-demo", Type: model.BackingServiceTypePostgres, Provisioner: model.BackingServiceProvisionerManaged, Status: model.BackingServiceStatusActive, Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{Image: "postgres:16-alpine", Database: "demo", User: "managed_postgres_demo", Password: "secret", ServiceName: "managed-postgres-demo-postgres", Instances: 1}}}},
		Bindings:        []model.ServiceBinding{{ID: "binding_demo", TenantID: "tenant_demo", AppID: "app_demo", ServiceID: "service_demo"}},
	}
	deployments := ManagedBackingServiceDeployments(app, SchedulingConstraints{})
	testkit.Requiref(t, len(deployments) == 1, "expected one managed backing service deployment, got %d", len(deployments))
	testkit.Requiref(t, deployments[0].ResourceKind == CloudNativePGClusterKind, "expected CNPG cluster resource kind, got %q", deployments[0].ResourceKind)
	testkit.Requiref(t, deployments[0].ResourceName == "managed-postgres-demo-postgres", "unexpected resource name %q", deployments[0].ResourceName)
	testkit.Require(t, deployments[0].RuntimeKey != "", "expected runtime key for CNPG cluster")
	testkit.Require(t, !deployments[0].Suspended, "expected active managed postgres deployment")
	testkit.Requiref(t, deployments[0].DesiredInstances == 1, "expected desired instances 1, got %d", deployments[0].DesiredInstances)
}

func TestBuildPostgresClusterAnnotationsDeclareHibernationState(t *testing.T) {
	t.Parallel()
	active := buildPostgresClusterAnnotations(model.AppPostgresSpec{})
	testkit.Equal(t, active[CloudNativePGHibernationAnno], CloudNativePGHibernationOff)
	suspended := buildPostgresClusterAnnotations(model.AppPostgresSpec{Suspended: true})
	testkit.Equal(t, suspended[CloudNativePGHibernationAnno], CloudNativePGHibernationOn)
	withRebalanceHold := buildPostgresClusterAnnotations(model.AppPostgresSpec{Suspended: true, PrimaryPlacementPendingRebalance: true})
	testkit.Equal(t, withRebalanceHold[CloudNativePGHibernationAnno], CloudNativePGHibernationOn)
	testkit.Equal(t, withRebalanceHold[CloudNativePGReconcilePodSpecAnno], CloudNativePGReconcilePodSpecHold)
	activeObject := buildPostgresClusterObject("tenant-demo", "demo-secret", "demo-postgres", nil, model.AppPostgresSpec{Database: "demo", User: "demo", ServiceName: "demo-postgres", Instances: 1}, nil)
	legacyObject := buildPostgresClusterObject("tenant-demo", "demo-secret", "demo-postgres", nil, model.AppPostgresSpec{Database: "demo", User: "demo", ServiceName: "demo-postgres", Instances: 1}, nil)
	delete(legacyObject["metadata"].(map[string]any), "annotations")
	testkit.Equal(t, managedDeploymentRuntimeKey(activeObject), managedDeploymentRuntimeKey(legacyObject))
}

func TestManagedBackingServiceDeploymentsCarrySuspendedDesiredState(t *testing.T) {
	t.Parallel()
	app := model.App{ID: "app_suspended", TenantID: "tenant_demo", Name: "demo", BackingServices: []model.BackingService{{ID: "service_postgres", Name: "demo-postgres", Type: model.BackingServiceTypePostgres, Provisioner: model.BackingServiceProvisionerManaged, Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{ServiceName: "demo-postgres", Instances: 3, Suspended: true}}}}, Bindings: []model.ServiceBinding{{AppID: "app_suspended", ServiceID: "service_postgres"}}}
	deployments := ManagedBackingServiceDeployments(app, SchedulingConstraints{})
	testkit.Requiref(t, len(deployments) == 1, "expected one managed postgres deployment, got %d", len(deployments))
	testkit.Require(t, deployments[0].Suspended, "expected suspended desired state on rollout target")
	testkit.Requiref(t, deployments[0].DesiredInstances == 3, "expected desired instances 3, got %d", deployments[0].DesiredInstances)
	suspendedRuntimeKey := deployments[0].RuntimeKey
	app.BackingServices[0].Spec.Postgres.Suspended = false
	activeDeployments := ManagedBackingServiceDeployments(app, SchedulingConstraints{})
	testkit.Requiref(t, len(activeDeployments) == 1, "expected one active managed postgres deployment, got %d", len(activeDeployments))
	testkit.Require(t, activeDeployments[0].RuntimeKey != suspendedRuntimeKey, "expected hibernation lifecycle transition to change the backing service runtime key")
}

func TestBuildWorkspaceReplicationSourceObject(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{RuntimeID: "runtime_demo", Workspace: &model.AppWorkspaceSpec{}, VolumeReplication: &model.AppVolumeReplicationSpec{Mode: model.AppVolumeReplicationModeScheduled, Schedule: "*/10 * * * *"}}}
	object := BuildWorkspaceReplicationSourceObject(app, nil, "tls://destination.default.svc:8000", "workspace-rsync-key")
	testkit.Equal(t, object["kind"], VolSyncReplicationSourceKind)
	spec := object["spec"].(map[string]any)
	testkit.Equal[any](t, spec["sourcePVC"], WorkspacePVCName(app))
	trigger := spec["trigger"].(map[string]any)
	testkit.Equal(t, trigger["schedule"], "*/10 * * * *")
	rsyncTLS := spec["rsyncTLS"].(map[string]any)
	testkit.Equal(t, rsyncTLS["address"], "tls://destination.default.svc:8000")
	testkit.Equal(t, rsyncTLS["keySecret"], "workspace-rsync-key")
	testkit.Equal(t, rsyncTLS["copyMethod"], "Direct")
}

func TestBuildWorkspaceReplicationSourceObjectSupportsManualMode(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{RuntimeID: "runtime_demo", Workspace: &model.AppWorkspaceSpec{}, VolumeReplication: &model.AppVolumeReplicationSpec{Mode: model.AppVolumeReplicationModeManual}}}
	object := BuildWorkspaceReplicationSourceObject(app, nil, "tls://destination.default.svc:8000", "workspace-rsync-key")
	spec := object["spec"].(map[string]any)
	trigger := spec["trigger"].(map[string]any)
	testkit.Equal(t, trigger["manual"], "bootstrap")
	if _, ok := trigger["schedule"]; ok {
		t.Fatalf("expected manual replication source to omit schedule, got %#v", trigger)
	}
}

func TestMergedRuntimeEnvRepairsLegacyManagedPostgresBindingHost(t *testing.T) {
	app := model.App{Spec: model.AppSpec{Env: map[string]string{"APP_ENV": "prod"}}, BackingServices: []model.BackingService{{ID: "service_demo", Type: model.BackingServiceTypePostgres, Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{Database: "demo", User: "root", Password: "secret", ServiceName: "demo-postgres"}}}}, Bindings: []model.ServiceBinding{{ServiceID: "service_demo", Env: map[string]string{"DB_TYPE": "postgres", "DB_HOST": "demo-postgres", "DB_PORT": "5432", "DB_USER": "legacy", "DB_PASSWORD": "legacy-secret", "DB_NAME": "legacy", "KEEP": "custom"}}}}
	env := mergedRuntimeEnv(app)
	testkit.Equal(t, env["DB_HOST"], "demo-postgres")
	testkit.Equal(t, env["DB_USER"], "root")
	testkit.Equal(t, env["DB_NAME"], "demo")
	testkit.Equal(t, env["KEEP"], "custom")
	testkit.Equal(t, env["APP_ENV"], "prod")
}

func TestBuildAppObjectsIncludesRestrictedNetworkPolicy(t *testing.T) {
	app := model.App{
		ID:        "app_session",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "argus-session-demo",
		Spec:      model.AppSpec{Image: "registry.fugue.pro/fugue-apps/argus-runtime:latest", Ports: []int{7777}, Replicas: 1, RuntimeID: "runtime_demo", NetworkPolicy: &model.AppNetworkPolicySpec{Egress: &model.AppNetworkPolicyDirectionSpec{Mode: model.AppNetworkPolicyModeRestricted, AllowDNS: true, AllowPublicInternet: true, AllowApps: []model.AppNetworkPolicyAppPeer{{AppID: "app_gateway", Ports: []int{8080}}}}, Ingress: &model.AppNetworkPolicyDirectionSpec{Mode: model.AppNetworkPolicyModeRestricted, AllowApps: []model.AppNetworkPolicyAppPeer{{AppID: "app_gateway", Ports: []int{7777}}}}}},
	}
	objects := buildAppObjects(app, SchedulingConstraints{})
	networkPolicy := firstObjectByKind(t, objects, "NetworkPolicy")
	testkit.Equal(t, networkPolicy["apiVersion"], KubernetesNetworkPolicyAPIVersion)
	spec := networkPolicy["spec"].(map[string]any)
	podSelector := spec["podSelector"].(map[string]any)["matchLabels"].(map[string]string)
	testkit.Equal(t, podSelector[FugueLabelAppID], "app_session")
	egress := spec["egress"].([]map[string]any)
	dnsRule := networkPolicyRuleByPodSelector(t, egress, map[string]string{"k8s-app": "kube-dns"})
	dnsTarget := networkPolicyTargetWithPodSelector(t, dnsRule, map[string]string{"k8s-app": "kube-dns"})
	dnsNamespaceSelector := dnsTarget["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]string)
	testkit.Equal(t, dnsNamespaceSelector["kubernetes.io/metadata.name"], "kube-system")
	dnsPorts := dnsRule["ports"].([]map[string]any)
	testkit.Requiref(t, !(len(dnsPorts) != 2 || dnsPorts[0]["port"] != 53 || dnsPorts[1]["port"] != 53), "expected DNS egress ports 53/TCP and 53/UDP, got %#v", dnsPorts)
	_ = networkPolicyIPBlock(t, egress, "10.43.0.10/32")
	testkit.Requiref(t, networkPolicyHasPortOnlyDNSRule(egress), "expected port-only DNS fallback rule in %#v", egress)
	publicIPv4 := networkPolicyIPBlock(t, egress, "0.0.0.0/0")
	publicIPv4Except := publicIPv4["except"].([]string)
	for _, cidr := range []string{"10.0.0.0/8", "169.254.0.0/16", "198.18.0.0/15", "224.0.0.0/4"} {
		testkit.Requiref(t, stringSliceContains(publicIPv4Except, cidr), "expected IPv4 public internet exception %q in %#v", cidr, publicIPv4Except)
	}
	publicIPv6 := networkPolicyIPBlock(t, egress, "::/0")
	publicIPv6Except := publicIPv6["except"].([]string)
	for _, cidr := range []string{"::1/128", "fc00::/7", "fe80::/10"} {
		testkit.Requiref(t, stringSliceContains(publicIPv6Except, cidr), "expected IPv6 public internet exception %q in %#v", cidr, publicIPv6Except)
	}
	gatewayEgress := networkPolicyRuleByPodSelector(t, egress, map[string]string{FugueLabelAppID: "app_gateway"})
	to := gatewayEgress["to"].([]map[string]any)
	gatewaySelector := to[0]["podSelector"].(map[string]any)["matchLabels"].(map[string]string)
	testkit.Equal(t, gatewaySelector[FugueLabelAppID], "app_gateway")
	egressPorts := gatewayEgress["ports"].([]map[string]any)
	testkit.Equal(t, egressPorts[0]["port"], 8080)
	ingress := spec["ingress"].([]map[string]any)
	from := ingress[0]["from"].([]map[string]any)
	ingressSelector := from[0]["podSelector"].(map[string]any)["matchLabels"].(map[string]string)
	testkit.Equal(t, ingressSelector[FugueLabelAppID], "app_gateway")
	ingressPorts := ingress[0]["ports"].([]map[string]any)
	testkit.Equal(t, ingressPorts[0]["port"], 7777)
	apiIngress := networkPolicyIngressRuleByPodSelector(t, ingress, map[string]string{"app.kubernetes.io/component": "api", "app.kubernetes.io/name": "fugue"})
	apiFrom := apiIngress["from"].([]map[string]any)
	if _, ok := apiFrom[0]["namespaceSelector"].(map[string]any); !ok {
		t.Fatalf("expected Fugue API ingress to use a cross-namespace selector, got %#v", apiFrom[0])
	}
	apiPorts := apiIngress["ports"].([]map[string]any)
	testkit.Requiref(t, !(len(apiPorts) != 1 || apiPorts[0]["port"] != 7777), "expected Fugue API ingress on app service port 7777, got %#v", apiPorts)
}

func TestBuildAppObjectsNetworkPolicyAllowsSSHFront(t *testing.T) {
	app := model.App{ID: "app_session", TenantID: "tenant_demo", Name: "session", Spec: model.AppSpec{Image: "ghcr.io/example/session:ssh", Replicas: 1, RuntimeID: "runtime_demo", SSH: &model.AppSSHSpec{Enabled: true, TargetPort: 2222, AuthorizedKeys: []string{"ssh-ed25519 AQIDBAUGBwg= laptop"}}, NetworkPolicy: &model.AppNetworkPolicySpec{Ingress: &model.AppNetworkPolicyDirectionSpec{Mode: model.AppNetworkPolicyModeRestricted}}}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	networkPolicy := firstObjectByKind(t, objects, "NetworkPolicy")
	spec := networkPolicy["spec"].(map[string]any)
	ingress := spec["ingress"].([]map[string]any)
	sshRule := networkPolicyIngressRuleByPodSelector(t, ingress, map[string]string{"app.kubernetes.io/component": "fugue-ssh-front"})
	ports := sshRule["ports"].([]map[string]any)
	testkit.Requiref(t, !(len(ports) != 1 || ports[0]["port"] != 2222), "expected ssh-front ingress port 2222, got %#v", ports)
	from := sshRule["from"].([]map[string]any)
	hasHostNetworkSource := false
	for _, target := range from {
		ipBlock, ok := target["ipBlock"].(map[string]any)
		if ok && ipBlock["cidr"] == "0.0.0.0/0" {
			hasHostNetworkSource = true
			break
		}
	}
	testkit.Requiref(t, hasHostNetworkSource, "expected ssh-front ingress to allow hostNetwork source ipBlock, got %#v", from)
}

func TestBuildAppObjectsNetworkPolicyAllowsBackingPostgres(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", ProjectID: "project_demo", Name: "sample-api-demo", Spec: model.AppSpec{Image: "registry.fugue.pro/fugue-apps/sample-api:git-abc123", Ports: []int{8000}, Replicas: 1, RuntimeID: "runtime_demo", Postgres: &model.AppPostgresSpec{Database: "uniapi", User: "root", Password: "secret", ServiceName: "sample-api-demo-postgres"}, NetworkPolicy: &model.AppNetworkPolicySpec{Egress: &model.AppNetworkPolicyDirectionSpec{Mode: model.AppNetworkPolicyModeRestricted, AllowBackingServices: true}}}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	networkPolicy := firstObjectByKind(t, objects, "NetworkPolicy")
	spec := networkPolicy["spec"].(map[string]any)
	egress := spec["egress"].([]map[string]any)
	postgresEgress := networkPolicyRuleByPodSelector(t, egress, map[string]string{"cnpg.io/cluster": "sample-api-demo-postgres", "cnpg.io/instanceRole": "primary"})
	postgresPorts := postgresEgress["ports"].([]map[string]any)
	testkit.Requiref(t, !(len(postgresPorts) != 1 || postgresPorts[0]["port"] != 5432), "expected backing postgres egress port 5432, got %#v", postgresPorts)
}

func TestBuildAppObjectsNetworkPolicyAllowsInjectedAppObservabilityEndpoint(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", ProjectID: "project_demo", Name: "observed-demo", Spec: model.AppSpec{Image: "registry.fugue.pro/fugue-apps/observed:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", Env: map[string]string{"FUGUE_OBSERVABILITY_ENDPOINT": "http://fugue-fugue-telemetry-agent.fugue-system.svc.cluster.local:7834"}, NetworkPolicy: &model.AppNetworkPolicySpec{Egress: &model.AppNetworkPolicyDirectionSpec{Mode: model.AppNetworkPolicyModeRestricted}}}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	networkPolicy := firstObjectByKind(t, objects, "NetworkPolicy")
	spec := networkPolicy["spec"].(map[string]any)
	egress := spec["egress"].([]map[string]any)
	telemetryEgress := networkPolicyRuleByPodSelector(t, egress, map[string]string{"app.kubernetes.io/component": "telemetry-agent"})
	telemetryTarget := networkPolicyTargetWithPodSelector(t, telemetryEgress, map[string]string{"app.kubernetes.io/component": "telemetry-agent"})
	namespaceSelector := telemetryTarget["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]string)
	testkit.Equal(t, namespaceSelector["kubernetes.io/metadata.name"], "fugue-system")
	telemetryPorts := telemetryEgress["ports"].([]map[string]any)
	testkit.Requiref(t, !(len(telemetryPorts) != 1 || telemetryPorts[0]["port"] != 7834), "expected telemetry egress port 7834, got %#v", telemetryPorts)
	for _, cidr := range []string{"10.43.0.0/16", "10.96.0.0/12", "172.20.0.0/16"} {
		serviceCIDRRule := networkPolicyRuleByIPBlock(t, egress, cidr)
		serviceCIDRPorts := serviceCIDRRule["ports"].([]map[string]any)
		testkit.Requiref(t, !(len(serviceCIDRPorts) != 1 || serviceCIDRPorts[0]["port"] != 7834), "expected telemetry service CIDR %s to allow port 7834, got %#v", cidr, serviceCIDRPorts)
	}
}

func networkPolicyRuleByPodSelector(t *testing.T, rules []map[string]any, selector map[string]string) map[string]any {
	t.Helper()
	for _, rule := range rules {
		if networkPolicyTargetWithPodSelectorMaybe(rule, selector) != nil {
			return rule
		}
	}
	t.Fatalf("expected network policy rule with pod selector %#v in %#v", selector, rules)
	return nil
}

func networkPolicyIngressRuleByPodSelector(t *testing.T, rules []map[string]any, selector map[string]string) map[string]any {
	t.Helper()
	for _, rule := range rules {
		targets, ok := rule["from"].([]map[string]any)
		if !ok {
			continue
		}
		for _, target := range targets {
			podSelector, ok := target["podSelector"].(map[string]any)
			if !ok {
				continue
			}
			matchLabels, ok := podSelector["matchLabels"].(map[string]string)
			if !ok {
				continue
			}
			matched := true
			for key, value := range selector {
				if matchLabels[key] != value {
					matched = false
					break
				}
			}
			if matched {
				return rule
			}
		}
	}
	t.Fatalf("expected network policy ingress rule with pod selector %#v in %#v", selector, rules)
	return nil
}

func networkPolicyTargetWithPodSelector(t *testing.T, rule map[string]any, selector map[string]string) map[string]any {
	t.Helper()
	target := networkPolicyTargetWithPodSelectorMaybe(rule, selector)
	testkit.Requiref(t, target != nil, "expected network policy target with pod selector %#v in %#v", selector, rule)
	return target
}

func networkPolicyTargetWithPodSelectorMaybe(rule map[string]any, selector map[string]string) map[string]any {
	targets, ok := rule["to"].([]map[string]any)
	if !ok {
		return nil
	}
	for _, target := range targets {
		podSelector, ok := target["podSelector"].(map[string]any)
		if !ok {
			continue
		}
		matchLabels, ok := podSelector["matchLabels"].(map[string]string)
		if !ok {
			continue
		}
		matched := true
		for key, value := range selector {
			if matchLabels[key] != value {
				matched = false
				break
			}
		}
		if matched {
			return target
		}
	}
	return nil
}

func networkPolicyIPBlock(t *testing.T, rules []map[string]any, cidr string) map[string]any {
	t.Helper()
	rule := networkPolicyRuleByIPBlock(t, rules, cidr)
	targets := rule["to"].([]map[string]any)
	for _, target := range targets {
		ipBlock, ok := target["ipBlock"].(map[string]any)
		if !ok {
			continue
		}
		if ipBlock["cidr"] == cidr {
			return ipBlock
		}
	}
	t.Fatalf("expected network policy ipBlock cidr %q in %#v", cidr, rules)
	return nil
}

func networkPolicyRuleByIPBlock(t *testing.T, rules []map[string]any, cidr string) map[string]any {
	t.Helper()
	for _, rule := range rules {
		targets, ok := rule["to"].([]map[string]any)
		if !ok {
			continue
		}
		for _, target := range targets {
			ipBlock, ok := target["ipBlock"].(map[string]any)
			if !ok {
				continue
			}
			if ipBlock["cidr"] == cidr {
				return rule
			}
		}
	}
	t.Fatalf("expected network policy rule with ipBlock cidr %q in %#v", cidr, rules)
	return nil
}

func networkPolicyHasPortOnlyDNSRule(rules []map[string]any) bool {
	for _, rule := range rules {
		if _, hasTo := rule["to"]; hasTo {
			continue
		}
		ports, ok := rule["ports"].([]map[string]any)
		if !ok || len(ports) != 2 {
			continue
		}
		if ports[0]["port"] == 53 && ports[1]["port"] == 53 {
			return true
		}
	}
	return false
}

func stringSliceContains(values []string, needle string) bool {
	for _, value := range values {
		if value == needle {
			return true
		}
	}
	return false
}

func containerPortsContain(ports []map[string]any, want int) bool {
	for _, port := range ports {
		if port["containerPort"] == want {
			return true
		}
	}
	return false
}

func servicePortsContain(ports []map[string]any, want int) bool {
	for _, port := range ports {
		if port["port"] == want {
			return true
		}
	}
	return false
}

func volumeMountsContainPath(volumeMounts []map[string]any, want string) bool {
	for _, volumeMount := range volumeMounts {
		if volumeMount["mountPath"] == want {
			return true
		}
	}
	return false
}

func volumesContainSecret(volumes []map[string]any, volumeName string, secretName string) bool {
	for _, volume := range volumes {
		if volume["name"] != volumeName {
			continue
		}
		secret, ok := volume["secret"].(map[string]any)
		if !ok {
			return false
		}
		return secret["secretName"] == secretName
	}
	return false
}

func envValue(envObjects []map[string]any, name string) string {
	for _, entry := range envObjects {
		if entry["name"] == name {
			if value, ok := entry["value"].(string); ok {
				return value
			}
		}
	}
	return ""
}

func objectByName(t *testing.T, objects []map[string]any, name string) map[string]any {
	t.Helper()
	for _, object := range objects {
		metadata, ok := object["metadata"].(map[string]any)
		if !ok {
			continue
		}
		if metadata["name"] == name {
			return object
		}
	}
	t.Fatalf("expected object named %q in %#v", name, objects)
	return nil
}

func firstObjectByKind(t *testing.T, objects []map[string]any, kind string) map[string]any {
	t.Helper()
	for _, object := range objects {
		if got, _ := object["kind"].(string); got == kind {
			return object
		}
	}
	t.Fatalf("expected object kind %q in %#v", kind, objects)
	return nil
}

func assertHelperResources(t *testing.T, value any) {
	t.Helper()
	resources, ok := value.(map[string]any)
	testkit.Requiref(t, ok, "expected helper resources object, got %#v", value)
	requests := resourceStringValues(t, resources["requests"])
	limits := resourceStringValues(t, resources["limits"])
	testkit.Equal(t, requests["cpu"], defaultHelperCPURequest)
	testkit.Equal(t, requests["memory"], defaultHelperMemoryRequest)
	testkit.Equal(t, requests["ephemeral-storage"], defaultHelperEphemeralRequest)
	testkit.Equal(t, limits["cpu"], defaultHelperCPULimit)
	testkit.Equal(t, limits["memory"], defaultHelperMemoryLimit)
	if got, ok := limits["ephemeral-storage"]; ok {
		t.Fatalf("expected helper ephemeral limit to be unset, got %#v", got)
	}
}

func assertWaitPostgresResources(t *testing.T, value any) {
	t.Helper()
	resources, ok := value.(map[string]any)
	testkit.Requiref(t, ok, "expected wait-postgres resources object, got %#v", value)
	requests := resourceStringValues(t, resources["requests"])
	limits := resourceStringValues(t, resources["limits"])
	if _, ok := requests["cpu"]; ok {
		t.Fatalf("expected wait-postgres cpu request to be unset, got %#v", requests["cpu"])
	}
	if _, ok := limits["cpu"]; ok {
		t.Fatalf("expected wait-postgres cpu limit to be unset, got %#v", limits["cpu"])
	}
	testkit.Equal(t, requests["memory"], defaultHelperMemoryRequest)
	testkit.Equal(t, requests["ephemeral-storage"], defaultHelperEphemeralRequest)
	testkit.Equal(t, limits["memory"], defaultHelperMemoryLimit)
	if _, ok := limits["ephemeral-storage"]; ok {
		t.Fatalf("expected wait-postgres ephemeral limit to be unset, got %#v", limits["ephemeral-storage"])
	}
}

func resourceStringValues(t *testing.T, value any) map[string]string {
	t.Helper()
	values, ok := value.(map[string]string)
	testkit.Requiref(t, ok, "expected resource values map, got %#v", value)
	return values
}

func TestBuildAppObjectsSplitsLargeDeclarativeFilesAcrossSecrets(t *testing.T) {
	t.Parallel()
	files := []model.AppFile{{Path: "/app/a", Content: strings.Repeat("a", 700000)}, {Path: "/app/b", Content: strings.Repeat("b", 700000)}}
	app := model.App{ID: "app_large", TenantID: "tenant_large", Name: "large", Spec: model.AppSpec{Image: "example/large:latest", Replicas: 1, RuntimeID: "runtime_large", Files: files}}
	objects := buildAppObjects(app, SchedulingConstraints{})
	secrets := make([]map[string]any, 0)
	for _, object := range objects {
		if object["kind"] == "Secret" {
			secrets = append(secrets, object)
		}
	}
	testkit.Requiref(t, len(secrets) == 2, "expected two file Secrets, got %d", len(secrets))
	deployment := firstObjectByKind(t, objects, "Deployment")
	podSpec := deployment["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	volumes := podSpec["volumes"].([]map[string]any)
	testkit.Requiref(t, len(volumes) >= 2, "expected two file volumes, got %d", len(volumes))
	mounts := podSpec["containers"].([]map[string]any)[0]["volumeMounts"].([]map[string]any)
	testkit.Requiref(t, mounts[0]["name"] != mounts[1]["name"], "large files must use separate secret volumes: %#v", mounts)
}

func TestAppFileSecretChunksPreservePayloadAndLegacyBoundary(t *testing.T) {
	for _, total := range []int{950000, 1 << 20, (1 << 20) + 1, 1500000} {
		t.Run(fmt.Sprint(total), func(t *testing.T) {
			files := []model.AppFile{{Path: "/etc/a", Content: strings.Repeat("a", 750000), Mode: 0o600}, {Path: "/etc/b", Content: strings.Repeat("b", total-750000), Mode: 0o444}}
			app := model.App{ID: "app_example", TenantID: "tenant_example", Name: "example", Spec: model.AppSpec{Image: "example/app:latest", Files: files, Replicas: 1}}
			objects := buildAppObjects(app, SchedulingConstraints{})
			secrets := map[string]map[string]string{}
			for _, o := range objects {
				if o["kind"] != "Secret" {
					continue
				}
				data := o["stringData"].(map[string]string)
				bytes := 0
				for _, content := range data {
					bytes += len(content)
				}
				testkit.Requiref(t, bytes <= 1<<20, "oversized Secret: %d bytes", bytes)
				secrets[o["metadata"].(map[string]any)["name"].(string)] = data
			}
			testkit.Require(t, !(total <= 1<<20 && len(secrets) != 1), "changed previously valid single-Secret layout")
			deployment := firstObjectByKind(t, objects, "Deployment")
			podSpec := deployment["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
			volumes := map[string]map[string]any{}
			for _, v := range podSpec["volumes"].([]map[string]any) {
				volumes[v["name"].(string)] = v
			}
			mounts := podSpec["containers"].([]map[string]any)[0]["volumeMounts"].([]map[string]any)
			for i, mount := range mounts {
				secret := volumes[mount["name"].(string)]["secret"].(map[string]any)
				key := mount["subPath"].(string)
				testkit.Requiref(t, !(secrets[secret["secretName"].(string)][key] != files[i].Content || mount["mountPath"] != files[i].Path), "file %d payload or path changed", i)
				found := false
				for _, item := range secret["items"].([]map[string]any) {
					if item["key"] == key {
						found = true
						testkit.Require(t, item["mode"] == appFileMode(files[i]), "file mode changed")
					}
				}
				testkit.Require(t, found, "mount has no projected item")
			}
		})
	}
}

func TestBuildAppObjectsExclusiveWriterUsesRecreateEvenWithOnlineIntent(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "registry.example/app:stable", Replicas: 1, Ports: []int{8080}, RolloutIntent: model.AppRolloutIntentOnlineResourceUpdate, PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, WriterPolicy: model.AppStorageWriterPolicyExclusive, StorageClassName: model.AppStorageClassFugueLonghornRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/work"}}}}}
	deployment := firstObjectByKind(t, buildAppObjects(app, SchedulingConstraints{}), "Deployment")
	spec := deployment["spec"].(map[string]any)
	strategy := spec["strategy"].(map[string]any)
	testkit.Requiref(t, !(strategy["type"] != "Recreate" || strategy["rollingUpdate"] != nil), "exclusive writer requires Recreate without surge: %#v", strategy)
	annotations := deployment["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Requiref(t, !(annotations["fugue.io/rollout-mode"] != "isolated-singleton" || annotations[FugueAnnotationZeroDowntimeRequired] != ""), "contradictory exclusive writer annotations: %#v", annotations)
	template := spec["template"].(map[string]any)["spec"].(map[string]any)
	tolerations := template["tolerations"].([]map[string]any)
	for _, toleration := range tolerations {
		testkit.Requiref(t, !(toleration["effect"] == "NoExecute" && toleration["tolerationSeconds"] != nil), "exclusive writer must wait for an unreachable node: %#v", tolerations)
	}
}

func TestStoppedDurableWorkloadScalesAllReplicaSetsWithoutSurge(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "registry.example/app:stable", Replicas: 0, Ports: []int{8080}, PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, Mounts: []model.AppPersistentStorageMount{{Path: "/state"}}}}}
	for _, policy := range []string{"", model.AppStorageWriterPolicyExclusive} {
		app.Spec.PersistentStorage.WriterPolicy = policy
		deployment := firstObjectByKind(t, buildAppObjects(app, SchedulingConstraints{}), "Deployment")
		spec := deployment["spec"].(map[string]any)
		strategy := spec["strategy"].(map[string]any)
		rolling, _ := strategy["rollingUpdate"].(map[string]any)
		testkit.Requiref(t, !(spec["replicas"] != 0 || strategy["type"] != "RollingUpdate" || rolling["maxSurge"] != 0 || rolling["maxUnavailable"] != 1), "writer policy %q must drain all ReplicaSets without a surge: %#v", policy, strategy)
	}
}
