package declarativerelease

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestProductionRegistryNamesEveryRuntimeLane(t *testing.T) {
	filename := "../../deploy/releases/components.json"
	raw, err := os.ReadFile(filename)
	if err != nil {
		t.Fatalf("read production component registry: %v", err)
	}
	file, err := os.Open(filename)
	if err != nil {
		t.Fatalf("open production component registry: %v", err)
	}
	defer file.Close()
	registry, err := DecodeRegistry(file)
	if err != nil {
		t.Fatalf("decode production component registry: %v", err)
	}
	edgeRaw, err := os.ReadFile(filepath.Join("../..", registry.EdgeGroupRegistryPath))
	if err != nil {
		t.Fatalf("read edge group registry: %v", err)
	}
	edgeRegistry, err := DecodeEdgeGroupRegistry(bytes.NewReader(edgeRaw))
	if err != nil {
		t.Fatalf("decode edge group registry: %v", err)
	}
	registry, err = MergeEdgeGroupRegistry(registry, edgeRegistry)
	if err != nil {
		t.Fatalf("merge edge group registry: %v", err)
	}
	got := make([]string, 0, len(registry.Components))
	for _, component := range registry.Components {
		got = append(got, component.ID)
	}
	want := []string{"api", "automation-shadow-worker", "backup-execution-worker", "backup-inventory-worker", "controller", "database-import-worker", "edge-client-front-public-a", "edge-client-front-public-b", "edge-client-front-public-b-primary", "edge-client-front-public-b-secondary", "edge-control-public-a", "edge-control-public-b", "edge-worker-public-a-candidate", "edge-worker-public-b-candidate", "edge-worker-public-b-secondary-candidate"}
	want = append(want, "edge-client-front-public-a-quality", "edge-client-front-public-b-primary-quality", "edge-client-front-public-b-secondary-quality")
	want = append(want, "edge-client-front-public-a-drain", "edge-client-front-public-b-primary-drain")
	want = append(want, "edge-client-front-us-managed", "edge-client-front-us-managed-quality")
	want = append(want, "edge-client-dns-us-e")
	want = append(want, "edge-client-dns-de-f", "edge-client-dns-us-f")
	want = append(want, "edge-client-dns-de-g", "edge-client-dns-de-h")
	want = append(want, "edge-client-dns-independent-a", "edge-client-dns-independent-b")
	want = append(want, "edge-worker-us-bwg-b-hosted", "edge-worker-us-primary-a", "edge-worker-us-primary-a-hosted", "edge-worker-us-primary-a-vip", "edge-worker-us-primary-b-hosted", "edge-worker-us-primary-prewarm")
	want = append(want, "edge-worker-de-independent", "edge-worker-de-overlap-prewarm", "edge-worker-us-primary-independent")
	for _, group := range edgeRegistry.Groups {
		want = append(want, group.Client.ID, group.Control.ID, group.Worker.ID)
	}
	want = append(want, "edge-image-gc", "hosted-dns-worker", "image-cache", "observation-identity", "observation-worker", "release-guardian", "runtime-agent-canary", "schema", "ssh-control", "storage-audit-worker", "telemetry", "tls-issuer")
	want = append(want, "direct-observation")
	sort.Strings(want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("runtime lane inventory mismatch: got=%v want=%v", got, want)
	}
	byID := make(map[string]Component, len(registry.Components))
	for _, component := range registry.Components {
		byID[component.ID] = component
	}
	// This release only stages a parked listener. The kubelet already
	// verifies /livez without requiring a cross-node HTTP exception.
	// Serving readiness is verified separately by the exact Front handoff.
	for _, entry := range []struct{ id, authority string }{
		{"edge-worker-de-independent", "de"},
		{"edge-worker-us-primary-independent", "us"},
	} {
		t.Run(entry.id, func(t *testing.T) { assertParkedWorker(t, byID[entry.id], entry.authority) })
	}
	schema := byID["schema"]
	if schema.ManifestPath != "deploy/releases/schema/deployment.json" || schema.Workload.Kind != "Deployment" ||
		schema.Workload.Name != "fugue-schema-migrator" || schema.Workload.Replicas != 1 || schema.Workload.RolloutMode != "rolling" {
		t.Fatalf("schema lane is not a repeatable declarative Deployment: %+v", schema)
	}
	imageCache := byID["image-cache"]
	if imageCache.Workload.PreservedUnavailable != 0 {
		t.Fatalf("image-cache lane still preserves an unavailable node after the cluster returned to full readiness: %+v", imageCache)
	}
	for filename, contract := range map[string]struct {
		strategy    string
		unavailable int64
	}{
		"../../deploy/releases/image-cache/lkg.json":       {strategy: "OnDelete"},
		"../../deploy/releases/image-cache/daemonset.json": {strategy: "RollingUpdate", unavailable: 2},
	} {
		raw, err := os.ReadFile(filename)
		if err != nil {
			t.Fatalf("read image-cache resource set %s: %v", filename, err)
		}
		resourceSet, err := DecodeResourceSet(bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("decode image-cache resource set %s: %v", filename, err)
		}
		workload := imageCache.Workload
		if contract.strategy == "OnDelete" {
			workload.RolloutMode = "on-delete"
		}
		primary, err := resourceSet.Primary(workload)
		if err != nil {
			t.Fatalf("select image-cache primary from %s: %v", filename, err)
		}
		spec, err := objectField(primary, "spec")
		if err != nil {
			t.Fatal(err)
		}
		updateStrategy, err := objectField(spec, "updateStrategy")
		if err != nil || stringField(updateStrategy, "type") != contract.strategy {
			t.Fatalf("image-cache strategy in %s = %+v, %v", filename, updateStrategy, err)
		}
		if contract.unavailable == 0 {
			if _, present := updateStrategy["rollingUpdate"]; present {
				t.Fatalf("bootstrap LKG must retain the observed OnDelete strategy: %+v", updateStrategy)
			}
			if _, present := spec["minReadySeconds"]; present {
				t.Fatal("bootstrap LKG invented minReadySeconds absent from the live predecessor")
			}
			template, err := objectField(spec, "template")
			if err != nil {
				t.Fatal(err)
			}
			podSpec, err := objectField(template, "spec")
			if err != nil {
				t.Fatal(err)
			}
			containers, ok := podSpec["containers"].([]any)
			if !ok || len(containers) != 1 {
				t.Fatalf("bootstrap LKG image-cache containers are invalid: %+v", podSpec["containers"])
			}
			container, ok := containers[0].(map[string]any)
			if !ok || stringField(container, "name") != "image-cache" {
				t.Fatalf("bootstrap LKG image-cache container is invalid: %+v", containers[0])
			}
			wantImage := imageCache.Artifact.Repository + "@sha256:18bf0bcc6d3b69a73aed8118acbb98b508216977ddf5b4c4d0d9f6ee3c5494d4"
			if stringField(container, "image") != wantImage {
				t.Fatalf("bootstrap LKG image is not the declared immutable predecessor: %q", stringField(container, "image"))
			}
			templateMetadata, err := objectField(template, "metadata")
			if err != nil {
				t.Fatal(err)
			}
			annotations := ensureReadStringMap(templateMetadata, "annotations")
			wantSource := "e8f3781e3c9282e9daf24842c10cef3eab9f5497"
			if annotations["fugue.pro/source-commit"] != wantSource || annotations["fugue.pro/oci-revision"] != wantSource {
				t.Fatalf("bootstrap LKG source identity is not the declared predecessor: %+v", annotations)
			}
			for _, field := range []string{"livenessProbe", "readinessProbe", "startupProbe"} {
				if _, present := container[field]; present {
					t.Fatalf("bootstrap LKG invented %s absent from the live predecessor", field)
				}
			}
			continue
		}
		rollingUpdate, err := objectField(updateStrategy, "rollingUpdate")
		gotUnavailable, ok := integerField(rollingUpdate["maxUnavailable"])
		if err != nil || !ok || gotUnavailable != contract.unavailable {
			t.Fatalf("forward image-cache rollout does not reserve one offline plus one active slot: %+v", updateStrategy)
		}
	}
	for _, group := range edgeRegistry.Groups {
		for _, component := range []Component{byID[group.Control.ID], byID[group.Worker.ID]} {
			if !strings.HasPrefix(component.ManifestPath, "internal/edge") {
				t.Fatalf("%s still depends on a legacy manifest path: %s", component.ID, component.ManifestPath)
			}
			for _, root := range component.SourceRoots {
				if strings.HasPrefix(root, "deploy/helm/") {
					t.Fatalf("%s still depends on a legacy Chart source root: %s", component.ID, root)
				}
			}
		}
	}
	for _, group := range edgeRegistry.Groups {
		component := byID[group.Worker.ID]
		if !containsString(component.SourceRoots, "internal/observability/config.go") || containsString(component.SourceRoots, "internal/observability") {
			t.Fatalf("%s does not isolate its exact observability config dependency: %v", component.ID, component.SourceRoots)
		}
	}
	for _, group := range edgeRegistry.Groups {
		componentID := group.Worker.ID
		caddyTargets := 0
		for _, target := range byID[componentID].ArtifactTargets {
			if target.Container == "caddy" && target.ContainerType == "container" {
				caddyTargets++
			}
		}
		if caddyTargets != 0 {
			t.Fatalf("%s incorrectly binds external Caddy containers to its Edge artifact", componentID)
		}
	}
	baseFile, err := os.Open(filename)
	if err != nil {
		t.Fatal(err)
	}
	baseRegistry, err := DecodeRegistry(baseFile)
	_ = baseFile.Close()
	if err != nil {
		t.Fatal(err)
	}
	canonical, err := CanonicalJSON(baseRegistry)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, append(canonical, '\n')) {
		t.Fatal("production component registry is not canonical JSON")
	}
	edgeCanonical, err := CanonicalJSON(edgeRegistry)
	if err != nil || !bytes.Equal(edgeRaw, append(edgeCanonical, '\n')) {
		t.Fatal("edge group registry is not canonical JSON")
	}
	toolingPlan, err := BuildPlan(
		registry,
		"1111111111111111111111111111111111111111",
		"2222222222222222222222222222222222222222",
		[]string{".github/workflows/ci.yml"},
	)
	if err != nil || len(toolingPlan.Releases) != 0 {
		t.Fatalf("registry activated a tooling-only migration commit: plan=%+v err=%v", toolingPlan, err)
	}
	guardianPlan, err := BuildPlan(
		registry,
		"1111111111111111111111111111111111111111",
		"2222222222222222222222222222222222222222",
		[]string{"cmd/fugue-declarative-release/main.go", "internal/declarativerelease/spec.go", "deploy/releases/guardian/intent.json"},
	)
	if err != nil || len(guardianPlan.Releases) != 1 || guardianPlan.Releases[0].ComponentID != "release-guardian" {
		t.Fatalf("Guardian runtime dependencies are not release-bound: plan=%+v err=%v", guardianPlan, err)
	}
	for _, component := range registry.Components {
		manifestRaw, err := os.ReadFile(filepath.Join("../..", component.ManifestPath))
		if err != nil {
			t.Fatalf("read %s manifest: %v", component.ID, err)
		}
		manifestRaw, err = MaterializeManifestTemplate(manifestRaw, component.ManifestVariables)
		if err != nil {
			t.Fatalf("materialize %s manifest: %v", component.ID, err)
		}
		resourceSet, err := DecodeResourceSet(bytes.NewReader(manifestRaw))
		if err != nil {
			t.Fatalf("decode %s manifest: %v", component.ID, err)
		}
		if _, err := resourceSet.Primary(component.Workload); err != nil {
			t.Fatalf("validate %s primary workload: %v", component.ID, err)
		}
		intentRaw, err := os.ReadFile(filepath.Join("../..", component.IntentPath))
		if err != nil {
			t.Fatalf("read %s intent: %v", component.ID, err)
		}
		intent, err := DecodeIntent(bytes.NewReader(intentRaw))
		if err != nil || intent.Component != component.ID {
			t.Fatalf("decode %s intent: intent=%+v err=%v", component.ID, intent, err)
		}
		canonicalIntent, err := CanonicalJSON(intent)
		if err != nil || !bytes.Equal(intentRaw, append(canonicalIntent, '\n')) {
			t.Fatalf("%s intent is not canonical JSON", component.ID)
		}
	}
}

func assertParkedWorker(t *testing.T, parked Component, authority string) {
	t.Helper()
	if parked.Workload.Kind != "Deployment" || parked.Transition != nil ||
		len(parked.Health) != 1 || parked.Health[0].Type != "deployment" || parked.Health[0].Name != parked.Workload.Name {
		t.Fatalf("parked Worker release must only verify its Deployment: %+v", parked)
	}
	probeExists, preparationRequired := false, false
	for _, item := range materializedResourceSetItems(t, parked.ManifestPath, parked.ManifestVariables) {
		if item["kind"] == "Service" {
			t.Fatal("parked Worker must not create a serving Service")
		}
		if item["kind"] != parked.Workload.Kind {
			continue
		}
		spec, _ := objectField(item, "spec")
		template, _ := objectField(spec, "template")
		podSpec, _ := objectField(template, "spec")
		wantSecrets := map[string]string{
			"route-reader":       "fugue-edge-worker-reader-" + authority,
			"bundle-verifier":    "fugue-edge-control-signing-" + authority,
			"inventory-identity": "fugue-edge-control-inventory-writer-" + authority,
		}
		volumes, _ := podSpec["volumes"].([]any)
		for _, raw := range volumes {
			volume, _ := raw.(map[string]any)
			name := stringField(volume, "name")
			if want, ok := wantSecrets[name]; ok {
				secret, _ := objectField(volume, "secret")
				if got := stringField(secret, "secretName"); got != want {
					t.Errorf("%s credential is for a different route authority: got %q, want %q", name, got, want)
				}
				delete(wantSecrets, name)
			}
		}
		if len(wantSecrets) != 0 {
			t.Errorf("missing parked Worker authority credentials: %v", wantSecrets)
		}
		authorityURL := "https://edge-control-" + authority + ".fugue-system.svc:8443/v1/edge/"
		wantSources := map[string]string{
			"FUGUE_EDGE_ROUTE_BUNDLE_URL":           authorityURL + "routes",
			"FUGUE_EDGE_CANDIDATE_ROUTE_BUNDLE_URL": authorityURL + "candidate-routes",
		}
		containers, _ := podSpec["containers"].([]any)
		for _, raw := range containers {
			container, _ := raw.(map[string]any)
			if stringField(container, "name") != parked.Workload.Container {
				continue
			}
			readiness, _ := objectField(container, "readinessProbe")
			httpGet, _ := objectField(readiness, "httpGet")
			probeExists = stringField(httpGet, "path") == "/livez" && stringField(httpGet, "port") == "health"
			env, _ := container["env"].([]any)
			for _, rawEnv := range env {
				entry, _ := rawEnv.(map[string]any)
				name := stringField(entry, "name")
				if want, ok := wantSources[name]; ok {
					if got := stringField(entry, "value"); got != want {
						t.Errorf("%s does not point to the credential's route authority: got %q, want %q", name, got, want)
					}
					delete(wantSources, name)
				}
				switch name {
				case "FUGUE_EDGE_REQUIRE_LISTENER_PREPARATION":
					preparationRequired = stringField(entry, "value") == "true"
				case "FUGUE_EDGE_ORIGIN_BINDING_MODE":
					if stringField(entry, "value") == "direct" {
						t.Fatal("reader preparation must not activate direct dispatch")
					}
				}
			}
		}
		if len(wantSources) != 0 {
			t.Errorf("missing parked Worker route authority sources: %v", wantSources)
		}
	}
	if !probeExists {
		t.Fatal("parked Worker requires a kubelet readiness probe on the liveness endpoint")
	}
	if !preparationRequired {
		t.Fatal("parked Worker must require activation-bound listener preparation")
	}
}

func TestIndependentFrontBootstrapCannotAcquirePublicPortsOrWriteActivation(t *testing.T) {
	for _, cell := range []string{"a", "b", "b-primary", "b-secondary"} {
		t.Run(cell, func(t *testing.T) {
			raw, err := os.ReadFile("../../deploy/releases/edge-client-front-public-" + cell + "/resources.json")
			if err != nil {
				t.Fatal(err)
			}
			var set struct {
				Items []map[string]any `json:"items"`
			}
			if err := json.Unmarshal(raw, &set); err != nil || len(set.Items) != 1 {
				t.Fatal("independent Front bootstrap must contain only its executor", err)
			}
			workload := set.Items[0]
			if workload["kind"] != "DaemonSet" {
				t.Fatal("independent Front created public transport")
			}
			spec, _ := objectField(workload, "spec")
			template, _ := objectField(spec, "template")
			pod, _ := objectField(template, "spec")
			if pod["hostNetwork"] == true || pod["automountServiceAccountToken"] != false {
				t.Fatal("shadow Front acquired node network or API mutation credentials")
			}
			selector, _ := objectField(pod, "nodeSelector")
			metadata, _ := objectField(template, "metadata")
			labels, _ := objectField(metadata, "labels")
			if node, ok := labels["fugue.io/edge-node"].(string); ok {
				workloadSelector, _ := objectField(spec, "selector")
				matchLabels, _ := objectField(workloadSelector, "matchLabels")
				if node == "" || selector["kubernetes.io/hostname"] != node || matchLabels["fugue.io/edge-node"] != node {
					t.Fatal("address-specific Front selector must be bound to its exact scheduling node")
				}
			}
			if selector["fugue.io/location-country-code"] != nil {
				t.Fatal("shadow Front placement still infers identity from country")
			}
			if selector["kubernetes.io/hostname"] == nil {
				affinity, _ := objectField(pod, "affinity")
				node, _ := objectField(affinity, "nodeAffinity")
				required, _ := objectField(node, "requiredDuringSchedulingIgnoredDuringExecution")
				terms, ok := required["nodeSelectorTerms"].([]any)
				if !ok || len(terms) != 1 {
					t.Fatal("explicit bounded node placement required")
				}
				expressions, ok := terms[0].(map[string]any)["matchExpressions"].([]any)
				if !ok || len(expressions) != 1 {
					t.Fatal("explicit node identity selector required")
				}
				e := expressions[0].(map[string]any)
				values, ok := e["values"].([]any)
				if e["key"] != "kubernetes.io/hostname" || e["operator"] != "In" || !ok || len(values) == 0 || len(values) > 16 {
					t.Fatal("Front placement is not explicit node identity")
				}
			}
			containers := pod["containers"].([]any)
			if len(containers) != 1 {
				t.Fatal("unexpected Front bootstrap containers")
			}
			container := containers[0].(map[string]any)
			for _, raw := range container["ports"].([]any) {
				if _, present := raw.(map[string]any)["hostPort"]; present {
					t.Fatal("shadow Front reserves an existing public listener")
				}
			}
			requireIndependentFrontMounts(t, pod, container, labels, selector)
		})
	}
}

func requireIndependentFrontMounts(t *testing.T, pod, container, labels, selector map[string]any) {
	t.Helper()
	const activation = "/var/lib/fugue-edge-front"
	const drain = "/var/run/fugue-worker-drain"
	const journal = "/var/run/fugue-worker-transaction"
	env := map[string]map[string]any{}
	for _, raw := range container["env"].([]any) {
		entry := raw.(map[string]any)
		env[entry["name"].(string)] = entry
	}
	bounded := env["FUGUE_EDGE_FRONT_WORKER_DRAIN_GRANT_PATH"]["value"] == drain+"/grant.json"
	mounts := container["volumeMounts"].([]any)
	volumes := pod["volumes"].([]any)
	if !bounded {
		for _, raw := range mounts {
			if raw.(map[string]any)["readOnly"] != true {
				t.Fatal("unqualified Front has a writable activation mount")
			}
		}
		for _, raw := range volumes {
			host, _ := objectField(raw.(map[string]any), "hostPath")
			if host["type"] != "Directory" {
				t.Fatal("Front can manufacture an empty activation directory")
			}
		}
		return
	}
	node, _ := labels["fugue.io/edge-node"].(string)
	group, _ := labels["fugue.io/edge-group-id"].(string)
	sec, _ := objectField(container, "securityContext")
	caps, _ := objectField(sec, "capabilities")
	byUID, _ := objectField(env["FUGUE_EDGE_FRONT_WORKER_DRAIN_FRONT_UID"], "valueFrom")
	field, _ := objectField(byUID, "fieldRef")
	if node == "" || group == "" || selector["kubernetes.io/hostname"] != node || field["fieldPath"] != "metadata.uid" ||
		env["FUGUE_EDGE_FRONT_REQUIRE_ACTIVATION_STATE"]["value"] != "true" ||
		env["FUGUE_EDGE_FRONT_ACTIVE_SLOT_FILE"]["value"] != activation+"/activation.json" ||
		sec["allowPrivilegeEscalation"] != false || sec["readOnlyRootFilesystem"] != true || sec["privileged"] == true ||
		caps["add"] != nil || !reflect.DeepEqual(caps["drop"], []any{"ALL"}) || len(mounts) != 3 || len(volumes) != 3 {
		t.Fatal("bounded Front is not a confined, single-node activation participant")
	}
	volumeByName := map[any]map[string]any{}
	for _, raw := range volumes {
		v := raw.(map[string]any)
		volumeByName[v["name"]] = v
	}
	suffix := digestOf([]byte(group + "\n" + node))[7:39]
	want := map[string][2]string{
		journal: {"fugue-node-worker-projection-" + suffix, "journal.json"},
		drain:   {"fugue-node-worker-drain-" + suffix, "grant.json"},
	}
	seen := map[string]bool{}
	for _, raw := range mounts {
		m := raw.(map[string]any)
		path, _ := m["mountPath"].(string)
		v := volumeByName[m["name"]]
		if seen[path] || len(v) != 2 || m["subPath"] != nil || m["subPathExpr"] != nil || m["mountPropagation"] != nil {
			t.Fatal("ambiguous bounded Front volume")
		}
		seen[path] = true
		if path == activation {
			host, _ := objectField(v, "hostPath")
			if host["type"] != "Directory" || host["path"] != "/var/lib/fugue/edge-owned/"+group+"/front" || m["readOnly"] == true {
				t.Fatal("bounded Front must access only its existing node activation directory")
			}
			continue
		}
		expected, ok := want[path]
		cm, _ := objectField(v, "configMap")
		items, _ := cm["items"].([]any)
		if !ok || m["readOnly"] != true || cm["name"] != expected[0] || cm["optional"] != true ||
			len(items) != 1 || !reflect.DeepEqual(items[0], map[string]any{"key": expected[1], "path": expected[1]}) {
			t.Fatal("Front may only read the exact Guardian journal and grant ConfigMaps")
		}
	}
}

func TestProductionAPIHasGenericPublicRouteCanaryForEveryEdgeGroup(t *testing.T) {
	baseFile, err := os.Open("../../deploy/releases/components.json")
	if err != nil {
		t.Fatal(err)
	}
	base, err := DecodeRegistry(baseFile)
	_ = baseFile.Close()
	if err != nil {
		t.Fatal(err)
	}
	edgeFile, err := os.Open("../../deploy/releases/edge-groups.json")
	if err != nil {
		t.Fatal(err)
	}
	edge, err := DecodeEdgeGroupRegistry(edgeFile)
	_ = edgeFile.Close()
	if err != nil {
		t.Fatal(err)
	}
	merged, err := MergeEdgeGroupRegistry(base, edge)
	if err != nil {
		t.Fatal(err)
	}
	var api Component
	for _, component := range merged.Components {
		if component.ID == "api" {
			api = component
			break
		}
	}
	apiCanaries := map[string]HealthProbe{}
	for _, probe := range api.Health {
		if probe.Type == "public-route-http" {
			apiCanaries[probe.Address] = probe
		}
	}
	if len(apiCanaries) != len(edge.Groups) {
		t.Fatalf("API public route canaries=%d edge groups=%d", len(apiCanaries), len(edge.Groups))
	}
	for _, group := range edge.Groups {
		var address string
		for _, probe := range group.Worker.Health {
			if probe.Type == "public-route-http" {
				address = probe.Address
				break
			}
		}
		probe, ok := apiCanaries[address]
		if !ok || probe.Host != "api.fugue.pro" || probe.Path != "/healthz" || probe.Expected != "\"status\":\"ok\"" {
			t.Fatalf("API lacks the generic route canary for group %s: %+v", group.ID, probe)
		}
	}
}

func TestProductionTrafficEpochCompilerOwnersAreExplicit(t *testing.T) {
	file, err := os.Open("../../deploy/releases/components.json")
	if err != nil {
		t.Fatal(err)
	}
	registry, decodeErr := DecodeRegistry(file)
	closeErr := file.Close()
	if decodeErr != nil || closeErr != nil {
		t.Fatalf("decode production registry: %v close: %v", decodeErr, closeErr)
	}
	owners := map[string]Component{}
	for _, component := range registry.Components {
		owners[component.ID] = component
	}
	for _, componentID := range []string{"api", "controller"} {
		component, ok := owners[componentID]
		if !ok {
			t.Fatalf("production component %s is absent", componentID)
		}
		for _, root := range []string{"internal/releaseflow", "internal/trafficepoch", "internal/runtime"} {
			if !containsString(component.SourceRoots, root) {
				t.Fatalf("%s does not own compiled traffic dependency %s: %v", componentID, root, component.SourceRoots)
			}
		}
	}
	if !containsString(owners["api"].SourceRoots, "internal/releasetraffic") {
		t.Fatal("API must declare the production release traffic planner")
	}
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
